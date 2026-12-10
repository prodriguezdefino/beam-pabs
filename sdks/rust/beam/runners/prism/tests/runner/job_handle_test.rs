/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! Tests for the job handle that `PrismRunner::submit` returns.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use beam::metrics::Metrics;
use beam::options::PipelineOptions;
use beam::pipeline::{
    Pipeline, URN_ARTIFACT_TYPE_FILE, URN_ENV_EXTERNAL, URN_RUST_ARTIFACT_ROLE_WORKER_BINARY,
};
use beam::prelude::*;
use beam::runners::{JobHandle, JobState, PipelineResult, PipelineRunner, RunnerError};
use beam::transforms::PeriodicImpulse;
use beam_model::job_management::artifact_staging_service_server::{
    ArtifactStagingService, ArtifactStagingServiceServer,
};
use beam_model::job_management::job_service_server::{JobService, JobServiceServer};
use beam_model::job_management::{
    ArtifactRequestWrapper, ArtifactResponseWrapper, CancelJobRequest, CancelJobResponse,
    DescribePipelineOptionsRequest, DescribePipelineOptionsResponse, DrainJobRequest,
    DrainJobResponse, GetJobMetricsRequest, GetJobMetricsResponse, GetJobPipelineRequest,
    GetJobPipelineResponse, GetJobStateRequest, GetJobsRequest, GetJobsResponse,
    JobMessagesRequest, JobMessagesResponse, JobStateEvent, PrepareJobRequest, PrepareJobResponse,
    RunJobRequest, RunJobResponse, job_state,
};
use beam_model::pipeline::{ArtifactFilePayload, ExternalPayload};
use beam_runner_prism::{PrismRunner, PrismRunnerError};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

/// Longest time a test waits for Prism to start a job or to report a value.
const PATIENCE: Duration = Duration::from_secs(60);

fn runner(job_name: &str) -> PrismRunner {
    let mut options = PipelineOptions::with_runner("prism");
    options.job_name = Some(job_name.to_string());
    PrismRunner::with_options(options)
}

/// An unbounded pipeline that counts each tick in `handle/ticks`. It does not end on its own.
fn ticking_pipeline() -> Pipeline {
    let p = Pipeline::new();
    let _ = p
        .apply("Ticks", PeriodicImpulse::new(Duration::from_millis(20)))
        .apply(
            "CountTicks",
            Map::new(|tick: i64| {
                Metrics::counter("handle", "ticks").inc();
                tick
            }),
        );
    p
}

/// A bounded pipeline that counts five elements in `handle/elements`.
fn counting_pipeline() -> Pipeline {
    let p = Pipeline::new();
    let _ = p
        .apply("Create", Create::new((1i64..=5).collect::<Vec<_>>()))
        .apply(
            "CountElements",
            Map::new(|x: i64| {
                Metrics::counter("handle", "elements").inc();
                x
            }),
        );
    p
}

/// Polls `probe` every 100 ms until it gives `Some`, and fails the test after [`PATIENCE`].
async fn eventually<T, F: Future<Output = Option<T>>>(what: &str, probe: impl Fn() -> F) -> T {
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(value) = probe().await {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

#[tokio::test]
async fn test_streaming_job_runs_reports_live_metrics_and_cancels() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let handle = runner("prism_handle_streaming")
        .submit(&ticking_pipeline())
        .await
        .unwrap();
    let job: &dyn JobHandle = &*handle;
    assert!(job.job_id().starts_with("job-"), "{}", job.job_id());

    eventually("the Running state", || async move {
        (job.state().await.unwrap() == JobState::Running).then_some(())
    })
    .await;

    let ticks = eventually("a tick counter above zero", || async move {
        let metrics = job.metrics().await.unwrap();
        metrics.counter("handle", "ticks").filter(|&n| n > 0)
    })
    .await;
    assert!(ticks > 0);

    let pending = job
        .wait_until_finish(Some(Duration::from_millis(300)))
        .await
        .unwrap();
    assert_eq!(pending.job_id, job.job_id());
    assert!(!pending.state.is_terminal(), "{:?}", pending.state);

    assert!(
        matches!(
            job.drain().await,
            Err(RunnerError::Unsupported {
                runner: "prism",
                operation: "drain"
            })
        ),
        "Prism cannot drain a job"
    );

    job.cancel().await.unwrap();
    let finished = job.wait_until_finish(Some(PATIENCE)).await.unwrap();
    assert_eq!(finished.state, JobState::Cancelled);
    assert_eq!(job.state().await.unwrap(), JobState::Cancelled);
}

#[tokio::test]
async fn test_bounded_job_submit_and_wait_matches_run() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let ran = runner("prism_handle_run")
        .run(&counting_pipeline())
        .await
        .unwrap();

    let job = runner("prism_handle_submit")
        .submit(&counting_pipeline())
        .await
        .unwrap();
    let waited = job.wait_until_finish(None).await.unwrap();

    assert_eq!(waited.state, JobState::Done);
    assert_eq!(waited.job_id, job.job_id());
    let count = |result: &PipelineResult| result.metrics().unwrap().counter("handle", "elements");
    assert_eq!(count(&ran), Some(5));
    assert_eq!(count(&waited), count(&ran));
    assert_eq!(
        job.metrics().await.unwrap().counter("handle", "elements"),
        Some(5)
    );
}

#[tokio::test]
async fn test_external_environment_async_job_binds_trimmed_endpoint_and_worker_binary() {
    struct FakeJobService {
        prepared: Arc<Mutex<Option<PrepareJobRequest>>>,
    }

    #[tonic::async_trait]
    impl JobService for FakeJobService {
        type GetStateStreamStream = ReceiverStream<Result<JobStateEvent, Status>>;
        type GetMessageStreamStream = ReceiverStream<Result<JobMessagesResponse, Status>>;

        async fn prepare(
            &self,
            request: Request<PrepareJobRequest>,
        ) -> Result<Response<PrepareJobResponse>, Status> {
            *self.prepared.lock().unwrap() = Some(request.into_inner());
            Ok(Response::new(PrepareJobResponse {
                preparation_id: "prep-1".to_string(),
                ..Default::default()
            }))
        }

        async fn run(
            &self,
            _request: Request<RunJobRequest>,
        ) -> Result<Response<RunJobResponse>, Status> {
            Ok(Response::new(RunJobResponse {
                job_id: "job-ext-1".to_string(),
            }))
        }

        async fn get_jobs(
            &self,
            _request: Request<GetJobsRequest>,
        ) -> Result<Response<GetJobsResponse>, Status> {
            Err(Status::unimplemented("get_jobs"))
        }

        async fn get_state(
            &self,
            _request: Request<GetJobStateRequest>,
        ) -> Result<Response<JobStateEvent>, Status> {
            Ok(Response::new(JobStateEvent {
                state: job_state::Enum::Running as i32,
                ..Default::default()
            }))
        }

        async fn get_pipeline(
            &self,
            _request: Request<GetJobPipelineRequest>,
        ) -> Result<Response<GetJobPipelineResponse>, Status> {
            Err(Status::unimplemented("get_pipeline"))
        }

        async fn cancel(
            &self,
            _request: Request<CancelJobRequest>,
        ) -> Result<Response<CancelJobResponse>, Status> {
            Err(Status::unimplemented("cancel"))
        }

        async fn drain(
            &self,
            _request: Request<DrainJobRequest>,
        ) -> Result<Response<DrainJobResponse>, Status> {
            Err(Status::unimplemented("drain"))
        }

        async fn get_state_stream(
            &self,
            _request: Request<GetJobStateRequest>,
        ) -> Result<Response<Self::GetStateStreamStream>, Status> {
            Err(Status::unimplemented("get_state_stream"))
        }

        async fn get_message_stream(
            &self,
            _request: Request<JobMessagesRequest>,
        ) -> Result<Response<Self::GetMessageStreamStream>, Status> {
            Err(Status::unimplemented("get_message_stream"))
        }

        async fn get_job_metrics(
            &self,
            _request: Request<GetJobMetricsRequest>,
        ) -> Result<Response<GetJobMetricsResponse>, Status> {
            Err(Status::unimplemented("get_job_metrics"))
        }

        async fn describe_pipeline_options(
            &self,
            _request: Request<DescribePipelineOptionsRequest>,
        ) -> Result<Response<DescribePipelineOptionsResponse>, Status> {
            Err(Status::unimplemented("describe_pipeline_options"))
        }
    }

    struct FakeStagingService;

    #[tonic::async_trait]
    impl ArtifactStagingService for FakeStagingService {
        type ReverseArtifactRetrievalServiceStream =
            ReceiverStream<Result<ArtifactRequestWrapper, Status>>;

        async fn reverse_artifact_retrieval_service(
            &self,
            request: Request<Streaming<ArtifactResponseWrapper>>,
        ) -> Result<Response<Self::ReverseArtifactRetrievalServiceStream>, Status> {
            let mut inbound = request.into_inner();
            let (_tx, rx) = mpsc::channel(1);
            tokio::spawn(async move {
                let _ = inbound.message().await;
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }
    }

    let prepared = Arc::new(Mutex::new(None));
    let prepared_srv = Arc::clone(&prepared);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let server = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(JobServiceServer::new(FakeJobService {
                prepared: prepared_srv,
            }))
            .add_service(ArtifactStagingServiceServer::new(FakeStagingService))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let worker_binary =
        std::env::temp_dir().join(format!("beam_prism_external_worker_{}", std::process::id()));
    std::fs::write(&worker_binary, b"fake-worker").expect("write dummy worker binary");
    let worker_binary_str = worker_binary.to_string_lossy().into_owned();

    let options = PipelineOptions::parse_from([
        "app",
        "--runner=prism",
        "--async_job",
        &format!("--endpoint={endpoint}"),
        "--environment_type=EXTERNAL",
        "--environment_config=  worker-pool:50000  ",
        &format!("--worker_binary={worker_binary_str}"),
    ]);
    let run_result = PrismRunner::with_options(options)
        .run(&counting_pipeline())
        .await;
    let _ = std::fs::remove_file(&worker_binary);
    let result = run_result.expect("async EXTERNAL submission succeeds");
    assert_eq!(result.job_id, "job-ext-1");
    assert_eq!(result.state, JobState::Running);

    let req = prepared
        .lock()
        .unwrap()
        .take()
        .expect("PrepareJobRequest recorded");
    let envs = req
        .pipeline
        .expect("pipeline")
        .components
        .expect("components")
        .environments;
    let ext = envs
        .get("env_portable_external")
        .expect("external environment bound");
    assert_eq!(ext.urn, URN_ENV_EXTERNAL);
    let payload = ExternalPayload::decode(ext.payload.as_slice()).expect("ExternalPayload");
    assert_eq!(payload.endpoint.expect("endpoint").url, "worker-pool:50000");
    assert_eq!(ext.dependencies.len(), 1);
    assert_eq!(ext.dependencies[0].type_urn, URN_ARTIFACT_TYPE_FILE);
    assert_eq!(
        ext.dependencies[0].role_urn,
        URN_RUST_ARTIFACT_ROLE_WORKER_BINARY
    );
    let file = ArtifactFilePayload::decode(ext.dependencies[0].type_payload.as_slice())
        .expect("ArtifactFilePayload");
    assert_eq!(file.path, worker_binary_str);

    // Waiting run errors from job.complete() must also downcast to PrismRunnerError.
    let wait_options = PipelineOptions::parse_from([
        "app",
        "--runner=prism",
        &format!("--endpoint={endpoint}"),
        "--environment_type=EXTERNAL",
        "--environment_config=worker-pool:50000",
    ]);
    let wait_err = PrismRunner::with_options(wait_options.clone())
        .run(&counting_pipeline())
        .await
        .expect_err("get_message_stream error must surface");
    assert!(
        matches!(&wait_err, RunnerError::Execution(src) if src.downcast_ref::<PrismRunnerError>().is_some()),
        "PrismRunner::run completion errors must downcast to PrismRunnerError, got: {wait_err:?}"
    );

    // PrismRunner::submit handles must also wrap JobHandle errors in PrismRunnerError while
    // preserving RunnerError::Unsupported on drain().
    let handle = PrismRunner::with_options(wait_options)
        .submit(&counting_pipeline())
        .await
        .expect("submit succeeds against fake JobService");
    assert_eq!(handle.job_id(), "job-ext-1");
    assert_eq!(
        handle.state().await.expect("state delegates to JobService"),
        JobState::Running
    );
    for (op, err) in [
        ("metrics", handle.metrics().await.unwrap_err()),
        ("cancel", handle.cancel().await.unwrap_err()),
        (
            "wait_until_finish",
            handle.wait_until_finish(None).await.unwrap_err(),
        ),
    ] {
        assert!(
            matches!(&err, RunnerError::Execution(src) if src.downcast_ref::<PrismRunnerError>().is_some()),
            "PrismRunner::submit handle {op}() error must downcast to PrismRunnerError, got: {err:?}"
        );
    }
    let drain_err = handle.drain().await.unwrap_err();
    assert!(
        matches!(
            drain_err,
            RunnerError::Unsupported {
                runner: "prism",
                operation: "drain"
            }
        ),
        "drain unimplemented must stay RunnerError::Unsupported, got: {drain_err:?}"
    );

    server.abort();
}
