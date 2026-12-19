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

//! In-process fake `JobService` and `ArtifactStagingService` for portable runner tests.

use std::sync::{Arc, Mutex};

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

/// Configuration for [`FakeJobServer::start`].
#[derive(Clone, Debug)]
pub struct FakeJobServiceConfig {
    /// Job ID returned from `Run`.
    pub job_id: String,
    /// Terminal or steady state emitted after `Running` on `GetMessageStream`.
    pub final_state: job_state::Enum,
    /// When `true`, `Drain` returns `Status::unimplemented`.
    pub drain_unimplemented: bool,
    /// When `true`, `GetMessageStream` stays open after emitting `final_state`.
    pub keep_open: bool,
    /// When `true`, hosts `ArtifactStagingService` on a second port and advertises its URL
    /// with surrounding whitespace in `PrepareJobResponse`. When `false`, hosts both services
    /// on one port and omits `artifact_staging_endpoint`.
    pub separate_staging_port: bool,
    /// When `true`, requests the first dependency artifact and stores its chunks in
    /// [`FakeJobServer::staged_bytes`].
    pub stage_artifacts: bool,
    /// When `true`, `GetMessageStream`, `GetJobMetrics`, `Cancel`, and `Drain` return
    /// `Status::unimplemented` (for testing runner error wrapping).
    pub unimplemented_operations: bool,
}

impl Default for FakeJobServiceConfig {
    fn default() -> Self {
        Self {
            job_id: "job-1".to_string(),
            final_state: job_state::Enum::Done,
            drain_unimplemented: false,
            keep_open: false,
            separate_staging_port: true,
            stage_artifacts: true,
            unimplemented_operations: false,
        }
    }
}

#[derive(Clone)]
struct FakeJobService {
    config: FakeJobServiceConfig,
    prepared: Arc<Mutex<Option<PrepareJobRequest>>>,
    cancelled: Arc<Mutex<Vec<String>>>,
    staged_bytes: Arc<Mutex<Vec<u8>>>,
    staging_endpoint: Option<String>,
}

#[tonic::async_trait]
impl JobService for FakeJobService {
    type GetStateStreamStream = ReceiverStream<Result<JobStateEvent, Status>>;
    type GetMessageStreamStream = ReceiverStream<Result<JobMessagesResponse, Status>>;

    async fn prepare(
        &self,
        request: Request<PrepareJobRequest>,
    ) -> Result<Response<PrepareJobResponse>, Status> {
        *self.prepared.lock().expect("prepared lock") = Some(request.into_inner());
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
            staging_session_token: if self.staging_endpoint.is_some() {
                "stage-1".to_string()
            } else {
                String::new()
            },
        }))
    }

    async fn run(
        &self,
        _request: Request<RunJobRequest>,
    ) -> Result<Response<RunJobResponse>, Status> {
        Ok(Response::new(RunJobResponse {
            job_id: self.config.job_id.clone(),
        }))
    }

    async fn get_jobs(
        &self,
        _request: Request<GetJobsRequest>,
    ) -> Result<Response<GetJobsResponse>, Status> {
        if self.config.unimplemented_operations {
            return Err(Status::unimplemented("get_jobs"));
        }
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
        Err(Status::unimplemented("get_pipeline"))
    }

    async fn cancel(
        &self,
        request: Request<CancelJobRequest>,
    ) -> Result<Response<CancelJobResponse>, Status> {
        if self.config.unimplemented_operations {
            return Err(Status::unimplemented("cancel"));
        }
        self.cancelled
            .lock()
            .expect("cancelled lock")
            .push(request.into_inner().job_id);
        Ok(Response::new(CancelJobResponse {
            state: job_state::Enum::Cancelled as i32,
        }))
    }

    async fn drain(
        &self,
        _request: Request<DrainJobRequest>,
    ) -> Result<Response<DrainJobResponse>, Status> {
        if self.config.drain_unimplemented || self.config.unimplemented_operations {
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
        if self.config.unimplemented_operations {
            return Err(Status::unimplemented("get_state_stream"));
        }
        let (_tx, rx) = mpsc::channel(1);
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn get_message_stream(
        &self,
        _request: Request<JobMessagesRequest>,
    ) -> Result<Response<Self::GetMessageStreamStream>, Status> {
        if self.config.unimplemented_operations {
            return Err(Status::unimplemented("get_message_stream"));
        }
        let (tx, rx) = mpsc::channel(4);
        let final_state = self.config.final_state;
        let keep_open = self.config.keep_open;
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
        if self.config.unimplemented_operations {
            return Err(Status::unimplemented("get_job_metrics"));
        }
        Ok(Response::new(GetJobMetricsResponse::default()))
    }

    async fn describe_pipeline_options(
        &self,
        _request: Request<DescribePipelineOptionsRequest>,
    ) -> Result<Response<DescribePipelineOptionsResponse>, Status> {
        if self.config.unimplemented_operations {
            return Err(Status::unimplemented("describe_pipeline_options"));
        }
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
        let artifact = if self.config.stage_artifacts {
            self.prepared
                .lock()
                .expect("prepared lock")
                .as_ref()
                .and_then(|req| req.pipeline.as_ref())
                .and_then(|p| p.components.as_ref())
                .and_then(|c| c.environments.values().find_map(|e| e.dependencies.first()))
                .cloned()
        } else {
            None
        };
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
                        staged_bytes
                            .lock()
                            .expect("staged_bytes lock")
                            .extend_from_slice(&chunk.data);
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

/// Running fake `JobService` server handle. Dropping it aborts its serving tasks.
pub struct FakeJobServer {
    pub endpoint: String,
    pub prepared: Arc<Mutex<Option<PrepareJobRequest>>>,
    pub cancelled: Arc<Mutex<Vec<String>>>,
    pub staged_bytes: Arc<Mutex<Vec<u8>>>,
    handles: Vec<JoinHandle<()>>,
}

impl FakeJobServer {
    /// Starts a fake `JobService` (and `ArtifactStagingService`) with `config`.
    pub async fn start(config: FakeJobServiceConfig) -> Self {
        let prepared = Arc::new(Mutex::new(None));
        let cancelled = Arc::new(Mutex::new(Vec::new()));
        let staged_bytes = Arc::new(Mutex::new(Vec::new()));
        let job_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind job port");
        let endpoint = format!(
            "127.0.0.1:{}",
            job_listener.local_addr().expect("job local addr").port()
        );

        let handles = if config.separate_staging_port {
            // Host ArtifactStagingService on a separate port (matching Flink JobServer topology).
            let staging_listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind staging port");
            let staging_endpoint = format!(
                "127.0.0.1:{}",
                staging_listener
                    .local_addr()
                    .expect("staging local addr")
                    .port()
            );
            let job_service = FakeJobService {
                config: config.clone(),
                prepared: Arc::clone(&prepared),
                cancelled: Arc::clone(&cancelled),
                staged_bytes: Arc::clone(&staged_bytes),
                staging_endpoint: Some(staging_endpoint),
            };
            let staging_service = FakeJobService {
                config,
                prepared: Arc::clone(&prepared),
                cancelled: Arc::clone(&cancelled),
                staged_bytes: Arc::clone(&staged_bytes),
                staging_endpoint: None,
            };
            let job_handle = tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(JobServiceServer::new(job_service))
                    .serve_with_incoming(TcpListenerStream::new(job_listener))
                    .await;
            });
            let staging_handle = tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(ArtifactStagingServiceServer::new(staging_service))
                    .serve_with_incoming(TcpListenerStream::new(staging_listener))
                    .await;
            });
            vec![job_handle, staging_handle]
        } else {
            let service = FakeJobService {
                config,
                prepared: Arc::clone(&prepared),
                cancelled: Arc::clone(&cancelled),
                staged_bytes: Arc::clone(&staged_bytes),
                staging_endpoint: None,
            };
            let handle = tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(JobServiceServer::new(service.clone()))
                    .add_service(ArtifactStagingServiceServer::new(service))
                    .serve_with_incoming(TcpListenerStream::new(job_listener))
                    .await;
            });
            vec![handle]
        };

        Self {
            endpoint,
            prepared,
            cancelled,
            staged_bytes,
            handles,
        }
    }
}

impl Drop for FakeJobServer {
    fn drop(&mut self) {
        for handle in &self.handles {
            handle.abort();
        }
    }
}
