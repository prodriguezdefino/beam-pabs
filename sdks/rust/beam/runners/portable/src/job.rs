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

//! Live handle to a job running on a portable Beam JobService.

use std::any::Any;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use beam::metrics::MetricResults;
use beam::runners::{JobHandle, JobState, PipelineResult, RunnerError};
use beam_model::job_management::job_service_client::JobServiceClient;
use beam_model::job_management::{
    CancelJobRequest, DrainJobRequest, GetJobMetricsRequest, GetJobStateRequest,
    JobMessagesRequest, job_state,
};
use tokio::time;
use tonic::transport::Channel;
use tonic::{Code, Response, Status};
use tracing::warn;

use crate::runner::{JobFollowMode, PortableRunnerError, follow_job};
use crate::worker_pool::WorkerPool;

/// Live handle to a submitted portable job and any local services it owns.
///
/// The loopback worker pool stops when the job finishes or this handle drops. Any attached
/// local job server guard drops after the worker pool stops.
pub struct PortableJob {
    job_id: String,
    runner_name: &'static str,
    follow_mode: JobFollowMode,
    client: JobServiceClient<Channel>,
    /// Held only to take the pool out, never across an `.await`.
    /// Declared before `_keep_alive` so the worker pool drops before any local job server.
    worker_pool: Mutex<Option<WorkerPool>>,
    _keep_alive: Option<Arc<dyn Any + Send + Sync>>,
}

impl PortableJob {
    pub(crate) fn new(
        job_id: String,
        runner_name: &'static str,
        follow_mode: JobFollowMode,
        client: JobServiceClient<Channel>,
        worker_pool: Option<WorkerPool>,
        keep_alive: Option<Arc<dyn Any + Send + Sync>>,
    ) -> Self {
        Self {
            job_id,
            runner_name,
            follow_mode,
            client,
            worker_pool: Mutex::new(worker_pool),
            _keep_alive: keep_alive,
        }
    }

    /// Returns a cloned gRPC client sharing the underlying channel.
    fn client(&self) -> JobServiceClient<Channel> {
        self.client.clone()
    }

    /// Waits for job completion when `wait` is true, or returns the current job state immediately.
    ///
    /// Maps a `Cancelled` terminal state to [`PortableRunnerError::JobCancelled`] for
    /// `PipelineRunner::run` callers.
    #[doc(hidden)]
    pub async fn complete(self, wait: bool) -> Result<PipelineResult, PortableRunnerError> {
        if !wait {
            return Ok(PipelineResult::new(
                self.job_id.as_str(),
                self.state_typed().await?,
            ));
        }
        let result = self.finish().await?;
        if result.state == JobState::Cancelled {
            return Err(PortableRunnerError::JobCancelled(result.job_id));
        }
        Ok(result)
    }

    /// Follows the job until it ends, stops local workers, and reads final metrics.
    pub(crate) async fn finish(&self) -> Result<PipelineResult, PortableRunnerError> {
        let outcome = follow_job(
            &self.job_id,
            self.runner_name,
            self.follow_mode,
            || {
                let mut client = self.client();
                let request = JobMessagesRequest {
                    job_id: self.job_id.clone(),
                };
                async move {
                    client
                        .get_message_stream(request)
                        .await
                        .map(Response::into_inner)
                }
            },
            || {
                let mut client = self.client();
                let request = GetJobStateRequest {
                    job_id: self.job_id.clone(),
                };
                async move {
                    client
                        .get_state(request)
                        .await
                        .map(|response| response.into_inner().state)
                }
            },
        )
        .await;
        self.stop_workers().await;

        let result = match outcome {
            Err(PortableRunnerError::JobCancelled(job_id)) => {
                PipelineResult::new(job_id, JobState::Cancelled)
            }
            outcome => outcome?,
        };
        if result.state == JobState::Unknown {
            return Ok(result);
        }
        Ok(match self.read_metrics().await {
            Ok(metrics) => metrics
                .into_iter()
                .fold(result, PipelineResult::with_metrics),
            Err(err) => {
                warn!(
                    "Failed to read the metrics of {} job '{}': {err}",
                    self.runner_name, self.job_id
                );
                result
            }
        })
    }

    async fn stop_workers(&self) {
        let pool = self
            .worker_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(mut pool) = pool {
            pool.stop().await;
        }
    }

    /// Reads the current job state, returning the runner's typed error.
    pub(crate) async fn state_typed(&self) -> Result<JobState, PortableRunnerError> {
        let event = self
            .client()
            .get_state(GetJobStateRequest {
                job_id: self.job_id.clone(),
            })
            .await?
            .into_inner();
        Ok(job_state::Enum::try_from(event.state).map_or(JobState::Unknown, JobState::from))
    }

    /// Reads attempted and committed metrics, returning `None` when the runner reports none.
    async fn read_metrics(&self) -> Result<Option<MetricResults>, PortableRunnerError> {
        let response = self
            .client()
            .get_job_metrics(GetJobMetricsRequest {
                job_id: self.job_id.clone(),
            })
            .await?
            .into_inner();
        Ok(response.metrics.map(|metrics| {
            MetricResults::from_monitoring_infos(&metrics.attempted, &metrics.committed)
        }))
    }
}

fn grpc_error(status: Status) -> RunnerError {
    RunnerError::execution(PortableRunnerError::Grpc(status))
}

#[async_trait]
impl JobHandle for PortableJob {
    fn job_id(&self) -> &str {
        &self.job_id
    }

    async fn state(&self) -> Result<JobState, RunnerError> {
        self.state_typed().await.map_err(RunnerError::execution)
    }

    async fn metrics(&self) -> Result<MetricResults, RunnerError> {
        self.read_metrics()
            .await
            .map(Option::unwrap_or_default)
            .map_err(RunnerError::execution)
    }

    async fn cancel(&self) -> Result<(), RunnerError> {
        self.client()
            .cancel(CancelJobRequest {
                job_id: self.job_id.clone(),
            })
            .await
            .map(drop)
            .map_err(grpc_error)
    }

    async fn drain(&self) -> Result<(), RunnerError> {
        match self
            .client()
            .drain(DrainJobRequest {
                job_id: self.job_id.clone(),
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(status) if status.code() == Code::Unimplemented => Err(RunnerError::Unsupported {
                runner: self.runner_name,
                operation: "drain",
            }),
            Err(status) => Err(grpc_error(status)),
        }
    }

    async fn wait_until_finish(
        &self,
        timeout: Option<Duration>,
    ) -> Result<PipelineResult, RunnerError> {
        let finished = match timeout {
            None => Some(self.finish().await),
            Some(limit) => time::timeout(limit, self.finish()).await.ok(),
        };
        match finished {
            Some(result) => result.map_err(RunnerError::execution),
            None => Ok(PipelineResult::new(
                self.job_id.as_str(),
                self.state().await?,
            )),
        }
    }
}
