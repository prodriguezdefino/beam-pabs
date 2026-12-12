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

//! In-process fake `JobService` and separate `ArtifactStagingService` for portable runner tests.

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process;
use std::sync::{Arc, Mutex};

use beam::pipeline::Pipeline;
use beam::transforms::Create;
use beam_model::job_management::artifact_staging_service_server::{
    ArtifactStagingService, ArtifactStagingServiceServer,
};
use beam_model::job_management::job_service_server::{JobService, JobServiceServer};
use beam_model::job_management::{
    ArtifactRequestWrapper, ArtifactResponseWrapper, CancelJobRequest, CancelJobResponse,
    DescribePipelineOptionsRequest, DescribePipelineOptionsResponse, DrainJobRequest,
    DrainJobResponse, GetArtifactRequest, GetJobMetricsRequest, GetJobMetricsResponse,
    GetJobPipelineRequest, GetJobPipelineResponse, GetJobStateRequest, GetJobsRequest,
    GetJobsResponse, JobMessagesRequest, JobMessagesResponse, JobStateEvent, PrepareJobRequest,
    PrepareJobResponse, RunJobRequest, RunJobResponse, artifact_request_wrapper,
    artifact_response_wrapper, job_messages_response, job_state,
};
use beam_model::pipeline::ApiServiceDescriptor;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

pub(crate) struct TempFile(PathBuf);

impl TempFile {
    pub(crate) fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("beam_portable_runner_{name}_{}", process::id()));
        fs::write(&path, b"elf").unwrap();
        Self(path)
    }

    pub(crate) fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

struct FakeJobService {
    prepared: Arc<Mutex<Option<PrepareJobRequest>>>,
    cancelled: Arc<Mutex<Vec<String>>>,
    staged_bytes: Arc<Mutex<Vec<u8>>>,
    staging_endpoint: Option<String>,
    final_state: job_state::Enum,
    drain_unimplemented: bool,
    keep_open: bool,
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
        let artifact_staging_endpoint =
            self.staging_endpoint
                .as_ref()
                .map(|url| ApiServiceDescriptor {
                    url: format!("  {url}  "),
                    authentication: None,
                });
        Ok(Response::new(PrepareJobResponse {
            preparation_id: "prep-1".to_string(),
            artifact_staging_endpoint,
            staging_session_token: "stage-1".to_string(),
        }))
    }

    async fn run(
        &self,
        _request: Request<RunJobRequest>,
    ) -> Result<Response<RunJobResponse>, Status> {
        Ok(Response::new(RunJobResponse {
            job_id: "job-1".to_string(),
        }))
    }

    async fn get_jobs(
        &self,
        _request: Request<GetJobsRequest>,
    ) -> Result<Response<GetJobsResponse>, Status> {
        Ok(Response::new(GetJobsResponse::default()))
    }

    async fn get_state(
        &self,
        _request: Request<GetJobStateRequest>,
    ) -> Result<Response<JobStateEvent>, Status> {
        Ok(Response::new(JobStateEvent {
            state: job_state::Enum::Running as i32,
            timestamp: None,
        }))
    }

    async fn get_pipeline(
        &self,
        _request: Request<GetJobPipelineRequest>,
    ) -> Result<Response<GetJobPipelineResponse>, Status> {
        Err(Status::unimplemented("fake"))
    }

    async fn cancel(
        &self,
        request: Request<CancelJobRequest>,
    ) -> Result<Response<CancelJobResponse>, Status> {
        self.cancelled
            .lock()
            .unwrap()
            .push(request.into_inner().job_id);
        Ok(Response::new(CancelJobResponse {
            state: job_state::Enum::Cancelled as i32,
        }))
    }

    async fn drain(
        &self,
        _request: Request<DrainJobRequest>,
    ) -> Result<Response<DrainJobResponse>, Status> {
        if self.drain_unimplemented {
            return Err(Status::unimplemented("drain unsupported"));
        }
        Ok(Response::new(DrainJobResponse {
            state: job_state::Enum::Draining as i32,
        }))
    }

    async fn get_state_stream(
        &self,
        _request: Request<GetJobStateRequest>,
    ) -> Result<Response<Self::GetStateStreamStream>, Status> {
        let (_tx, rx) = mpsc::channel(1);
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn get_message_stream(
        &self,
        _request: Request<JobMessagesRequest>,
    ) -> Result<Response<Self::GetMessageStreamStream>, Status> {
        let (tx, rx) = mpsc::channel(4);
        let final_state = self.final_state;
        let keep_open = self.keep_open;
        tokio::spawn(async move {
            let _ = tx
                .send(Ok(JobMessagesResponse {
                    response: Some(job_messages_response::Response::StateResponse(
                        JobStateEvent {
                            state: job_state::Enum::Running as i32,
                            timestamp: None,
                        },
                    )),
                }))
                .await;
            let _ = tx
                .send(Ok(JobMessagesResponse {
                    response: Some(job_messages_response::Response::StateResponse(
                        JobStateEvent {
                            state: final_state as i32,
                            timestamp: None,
                        },
                    )),
                }))
                .await;
            if keep_open {
                std::future::pending::<()>().await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn get_job_metrics(
        &self,
        _request: Request<GetJobMetricsRequest>,
    ) -> Result<Response<GetJobMetricsResponse>, Status> {
        Ok(Response::new(GetJobMetricsResponse::default()))
    }

    async fn describe_pipeline_options(
        &self,
        _request: Request<DescribePipelineOptionsRequest>,
    ) -> Result<Response<DescribePipelineOptionsResponse>, Status> {
        Ok(Response::new(DescribePipelineOptionsResponse::default()))
    }
}

#[tonic::async_trait]
impl ArtifactStagingService for FakeJobService {
    type ReverseArtifactRetrievalServiceStream =
        ReceiverStream<Result<ArtifactRequestWrapper, Status>>;

    async fn reverse_artifact_retrieval_service(
        &self,
        request: Request<Streaming<ArtifactResponseWrapper>>,
    ) -> Result<Response<Self::ReverseArtifactRetrievalServiceStream>, Status> {
        let mut inbound = request.into_inner();
        let artifact = self
            .prepared
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|req| req.pipeline.as_ref())
            .and_then(|p| p.components.as_ref())
            .and_then(|c| c.environments.values().find_map(|e| e.dependencies.first()))
            .cloned();
        let staged_bytes = Arc::clone(&self.staged_bytes);
        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(async move {
            let _ = inbound.message().await;
            if let Some(artifact) = artifact {
                let _ = tx
                    .send(Ok(ArtifactRequestWrapper {
                        request: Some(artifact_request_wrapper::Request::GetArtifact(
                            GetArtifactRequest {
                                artifact: Some(artifact),
                            },
                        )),
                    }))
                    .await;
                while let Ok(Some(msg)) = inbound.message().await {
                    if let Some(artifact_response_wrapper::Response::GetArtifactResponse(chunk)) =
                        msg.response
                    {
                        staged_bytes.lock().unwrap().extend_from_slice(&chunk.data);
                    }
                    if msg.is_last {
                        break;
                    }
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

pub(crate) struct FakeServer {
    pub(crate) endpoint: String,
    pub(crate) prepared: Arc<Mutex<Option<PrepareJobRequest>>>,
    pub(crate) cancelled: Arc<Mutex<Vec<String>>>,
    pub(crate) staged_bytes: Arc<Mutex<Vec<u8>>>,
    handles: Vec<JoinHandle<()>>,
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        for handle in &self.handles {
            handle.abort();
        }
    }
}

pub(crate) async fn start_fake_job_service(
    final_state: job_state::Enum,
    drain_unimplemented: bool,
    keep_open: bool,
) -> FakeServer {
    let prepared = Arc::new(Mutex::new(None));
    let cancelled = Arc::new(Mutex::new(Vec::new()));
    let staged_bytes = Arc::new(Mutex::new(Vec::new()));
    let job_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("127.0.0.1:{}", job_listener.local_addr().unwrap().port());
    // Host ArtifactStagingService on a separate port (matching Flink JobServer topology).
    let staging_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let staging_endpoint = format!(
        "127.0.0.1:{}",
        staging_listener.local_addr().unwrap().port()
    );
    let service = FakeJobService {
        prepared: Arc::clone(&prepared),
        cancelled: Arc::clone(&cancelled),
        staged_bytes: Arc::clone(&staged_bytes),
        staging_endpoint: Some(staging_endpoint),
        final_state,
        drain_unimplemented,
        keep_open,
    };
    let staging = FakeJobService {
        prepared: Arc::clone(&prepared),
        cancelled: Arc::clone(&cancelled),
        staged_bytes: Arc::clone(&staged_bytes),
        staging_endpoint: None,
        final_state,
        drain_unimplemented,
        keep_open,
    };
    let job_handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(JobServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(job_listener))
            .await;
    });
    let staging_handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(ArtifactStagingServiceServer::new(staging))
            .serve_with_incoming(TcpListenerStream::new(staging_listener))
            .await;
    });
    FakeServer {
        endpoint,
        prepared,
        cancelled,
        staged_bytes,
        handles: vec![job_handle, staging_handle],
    }
}

pub(crate) fn seed_pipeline() -> Pipeline {
    let p = Pipeline::new();
    let _ = p.apply("Seed", Create::new(vec![1i64, 2, 3]));
    p
}
