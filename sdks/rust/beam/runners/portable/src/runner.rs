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

//! Generic portable Beam JobService runner and shared submission workflow.

use std::any::Any;
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use beam::internals::{MAX_MESSAGE_BYTES, PipelineInternals};
use beam::metrics::MetricResults;
use beam::options::{
    DebugOptions, OptionsError, PipelineOptionGroup, PipelineOptions, WorkerOptions,
};
use beam::pipeline::Pipeline;
use beam::runners::{JobState, PipelineResult, PipelineRunner, RunnerError, RunnerRegistration};
use beam_harness::grpc;
use beam_model::job_management::job_service_client::JobServiceClient;
use beam_model::job_management::{
    GetJobMetricsRequest, GetJobStateRequest, JobMessagesRequest, JobMessagesResponse,
    PrepareJobRequest, RunJobRequest, job_message::MessageImportance, job_messages_response,
    job_state,
};
use prost_types::{Struct, value::Kind};
use thiserror::Error;
use tokio::time;
use tokio_stream::{Stream, StreamExt};
use tonic::{Response, Status};
use tracing::{debug, info, warn};

use crate::environment::{
    ResolvedEnvironment, apply_container_image_overrides, bind_pipeline_environment,
    external_environment, merge_identical_environments, resolve_environment,
};
use crate::options::{PortableOptions, portable_pipeline_options};
use crate::staging::{
    StagingError, declares_dependencies, localize_deferred_dependencies, stage_artifacts,
};
use crate::worker_pool::{WorkerPool, WorkerPoolError};

/// Errors returned when submitting or monitoring a job on a portable JobService.
#[derive(Error, Debug)]
pub enum PortableRunnerError {
    /// Failed to start or run the loopback worker pool.
    #[error("Worker pool error: {0}")]
    WorkerPool(#[from] WorkerPoolError),
    /// Pipeline or environment options failed validation.
    #[error("Invalid pipeline options: {0}")]
    Options(#[from] OptionsError),
    /// The JobService returned a gRPC status error.
    #[error("gRPC error: {0}")]
    Grpc(#[from] Status),
    /// Failed to dial the portable job service endpoint.
    #[error("Failed to connect to the portable job service: {0}")]
    Channel(#[from] grpc::ChannelError),
    /// Reverse artifact staging failed.
    #[error("Artifact staging error: {0}")]
    Staging(#[from] StagingError),
    /// The job ended in the `FAILED` state.
    #[error("Job '{0}' failed during execution")]
    JobFailed(String),
    /// The job ended in the `CANCELLED` state.
    #[error("Job '{0}' was cancelled")]
    JobCancelled(String),
    /// The job message stream closed without reporting a terminal state.
    #[error("Job state stream ended prematurely without reaching terminal state")]
    PrematureStreamEnd,
    /// The job message stream broke too many times to recover.
    #[error("Lost the message stream of job '{job_id}' after {breaks} break(s): {cause}")]
    MessageStreamLost {
        job_id: String,
        breaks: u32,
        cause: Status,
    },
}

/// How [`follow_job`] handles non-terminal `UNSPECIFIED` states.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobFollowMode {
    /// Wait until a terminal state (`DONE`, `DRAINED`, `UPDATED`, `FAILED`, `CANCELLED`).
    Attached,
    /// Also return `JobState::Unknown` when `UNSPECIFIED` follows `STARTING` or `RUNNING`.
    Detached,
}

/// Runner-specific parameters supplied when submitting a job through [`PreparedLaunch`].
#[doc(hidden)]
pub struct SubmissionConfig {
    /// Short runner name used in logs and unsupported-operation errors.
    pub runner_name: &'static str,
    /// JobService gRPC endpoint URL (with or without scheme).
    pub endpoint: String,
    /// How to monitor the message stream.
    pub follow_mode: JobFollowMode,
    /// Optional local server guard kept alive until the run finishes.
    pub keep_alive: Option<Arc<dyn Any + Send + Sync>>,
}

/// Validated launch parameters resolved before dialing or spawning a job server.
#[doc(hidden)]
pub struct PreparedLaunch {
    worker: WorkerOptions,
    environment: ResolvedEnvironment,
    configured_endpoint: Option<String>,
    job_name: String,
    pipeline_options: Struct,
    detached: bool,
    wait: bool,
}

fn is_detached_option(pipeline_options: &Struct) -> bool {
    match pipeline_options
        .fields
        .get("beam:option:attached_mode:v1")
        .and_then(|value| value.kind.as_ref())
    {
        Some(Kind::BoolValue(false)) => true,
        Some(Kind::StringValue(raw)) => raw.trim().eq_ignore_ascii_case("false"),
        _ => false,
    }
}

impl PreparedLaunch {
    /// Parses and validates options and portable wire options without touching the network or
    /// spawning local servers.
    pub fn prepare(
        pipeline: &Pipeline,
        options: &PipelineOptions,
        default_job_name: &'static str,
    ) -> Result<Self, PortableRunnerError> {
        let debug: DebugOptions = options.view_as()?;
        let wait = debug.should_wait_until_finish();
        let portable: PortableOptions = options.view_as()?;
        let worker: WorkerOptions = options.view_as()?;
        let environment = resolve_environment(&portable, &worker)?;
        let configured_endpoint = options
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|ep| !ep.is_empty())
            .map(str::to_string);

        if environment.is_loopback() && portable.output_executable_path().is_some() {
            return Err(OptionsError::Validation {
                group: PortableOptions::group_name(),
                message: "--output_executable_path cannot be used with LOOPBACK environment; \
                          pass --environment_type=DOCKER, EXTERNAL, or PROCESS"
                    .to_string(),
            }
            .into());
        }
        if !wait && environment.is_loopback() {
            return Err(OptionsError::Validation {
                group: DebugOptions::group_name(),
                message: "--async_job cannot be used with LOOPBACK environment; pass \
                          --environment_type=DOCKER, EXTERNAL, or PROCESS"
                    .to_string(),
            }
            .into());
        }

        let job_name = match options.job_name.as_deref() {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(OptionsError::Validation {
                        group: PortableOptions::group_name(),
                        message: "--job_name cannot be blank".to_string(),
                    }
                    .into());
                }
                trimmed.to_string()
            }
            None => default_job_name.to_string(),
        };

        // Fork so setting the default job name never mutates the caller's shared GroupCache.
        let mut job_options = options.fork();
        job_options.job_name = Some(job_name.clone());
        let snapshot = job_options.snapshot_with_groups_of(&pipeline.options())?;
        let pipeline_options = portable_pipeline_options(&snapshot, &portable.runner_option)?;
        let detached = is_detached_option(&pipeline_options);
        if detached && environment.is_loopback() {
            return Err(OptionsError::Validation {
                group: PortableOptions::group_name(),
                message: "--attached_mode=false cannot be used with LOOPBACK environment; \
                          pass --environment_type=DOCKER, EXTERNAL, or PROCESS"
                    .to_string(),
            }
            .into());
        }

        Ok(Self {
            worker,
            environment,
            configured_endpoint,
            job_name,
            pipeline_options,
            detached,
            wait,
        })
    }

    /// Returns `true` when the caller should wait until the job completes.
    pub fn should_wait(&self) -> bool {
        self.wait
    }

    /// Returns [`JobFollowMode::Detached`] when `attached_mode=false` is configured.
    pub fn follow_mode(&self) -> JobFollowMode {
        if self.detached {
            JobFollowMode::Detached
        } else {
            JobFollowMode::Attached
        }
    }

    /// Returns the trimmed `--endpoint` option, if configured.
    pub fn configured_endpoint(&self) -> Option<&str> {
        self.configured_endpoint.as_deref()
    }

    /// Returns the configured endpoint or fails with a validation error naming `runner_group`.
    pub fn require_endpoint(&self, runner_group: &'static str) -> Result<String, OptionsError> {
        self.configured_endpoint
            .clone()
            .ok_or_else(|| OptionsError::Validation {
                group: runner_group,
                message: "--endpoint is required (for example --endpoint=localhost:8099)"
                    .to_string(),
            })
    }

    /// Submits `pipeline` to the portable JobService and waits for completion when enabled.
    pub async fn run(
        self,
        pipeline: &Pipeline,
        config: SubmissionConfig,
    ) -> Result<PipelineResult, PortableRunnerError> {
        let _keep_alive = config.keep_alive;
        let job_endpoint = grpc::with_scheme(&config.endpoint);
        let mut worker_pool_opt: Option<WorkerPool> = None;
        let mut proto_pipeline = pipeline.to_proto();

        // Drop expansion clients outside the pipeline lock so their services stop first.
        let expansion_clients = mem::take(&mut pipeline.lock().expansion_clients);
        drop(expansion_clients);
        let default_environment_id = pipeline.default_environment_id();

        match self.environment {
            ResolvedEnvironment::Docker(environment) => {
                if let Some(ref mut components) = proto_pipeline.components {
                    bind_pipeline_environment(
                        components,
                        &default_environment_id,
                        "env_portable_docker",
                        environment,
                    );
                }
            }
            ResolvedEnvironment::External(environment) => {
                if let Some(ref mut components) = proto_pipeline.components {
                    bind_pipeline_environment(
                        components,
                        &default_environment_id,
                        "env_portable_external",
                        environment,
                    );
                }
            }
            ResolvedEnvironment::Process(environment) => {
                if let Some(ref mut components) = proto_pipeline.components {
                    bind_pipeline_environment(
                        components,
                        &default_environment_id,
                        "env_portable_process",
                        environment,
                    );
                }
            }
            ResolvedEnvironment::Loopback => {
                let worker_pool =
                    WorkerPool::start(None, Arc::new(pipeline.transform_handlers())).await?;
                let pool_endpoint = worker_pool.endpoint().to_string();
                worker_pool_opt = Some(worker_pool);

                if let Some(ref mut components) = proto_pipeline.components {
                    bind_pipeline_environment(
                        components,
                        &default_environment_id,
                        "env_portable_external",
                        external_environment(pool_endpoint, Vec::new()),
                    );
                }
            }
        }

        // Restate foreign dependencies as files this process can serve before deduplicating.
        let expansion_artifacts = pipeline.lock().xlang_artifacts.clone();
        if let Some(ref mut components) = proto_pipeline.components {
            localize_deferred_dependencies(components, &expansion_artifacts)?;
            apply_container_image_overrides(
                components,
                &self.worker.sdk_harness_container_image_overrides,
            );
            merge_identical_environments(components);
        }

        let serves_artifacts = proto_pipeline
            .components
            .as_ref()
            .is_some_and(declares_dependencies);

        let mut job_client = JobServiceClient::new(grpc::channel(&job_endpoint).await?)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);

        let prep_req = PrepareJobRequest {
            pipeline: Some(proto_pipeline),
            pipeline_options: Some(self.pipeline_options),
            job_name: self.job_name,
        };

        let prep_resp = job_client.prepare(prep_req).await?.into_inner();
        let prep_id = prep_resp.preparation_id;

        if serves_artifacts {
            let staging_endpoint = prep_resp
                .artifact_staging_endpoint
                .as_ref()
                .map(|descriptor| descriptor.url.trim())
                .filter(|url| !url.is_empty())
                .unwrap_or(&job_endpoint);
            info!(
                "Serving pipeline artifacts to {} at {staging_endpoint}",
                config.runner_name
            );
            stage_artifacts(staging_endpoint, &prep_resp.staging_session_token).await?;
        }

        let run_req = RunJobRequest {
            preparation_id: prep_id,
            retrieval_token: prep_resp.staging_session_token,
        };

        let run_resp = job_client.run(run_req).await?.into_inner();
        let job_id = run_resp.job_id;
        info!(
            "Submitted job '{job_id}' to {} on {job_endpoint}",
            config.runner_name
        );

        if !self.wait {
            let event = job_client
                .get_state(GetJobStateRequest {
                    job_id: job_id.clone(),
                })
                .await?
                .into_inner();
            let state =
                job_state::Enum::try_from(event.state).map_or(JobState::Unknown, JobState::from);
            return Ok(PipelineResult::new(job_id, state));
        }

        let outcome = follow_job(
            &job_id,
            config.runner_name,
            config.follow_mode,
            || {
                let mut client = job_client.clone();
                let request = JobMessagesRequest {
                    job_id: job_id.clone(),
                };
                async move {
                    client
                        .get_message_stream(request)
                        .await
                        .map(Response::into_inner)
                }
            },
            || {
                let mut client = job_client.clone();
                let request = GetJobStateRequest {
                    job_id: job_id.clone(),
                };
                async move {
                    client
                        .get_state(request)
                        .await
                        .map(|resp| resp.into_inner().state)
                }
            },
        )
        .await;

        if let Some(mut pool) = worker_pool_opt {
            pool.stop().await;
        }
        let mut res = outcome?;
        if res.state == JobState::Done
            && let Ok(metrics_resp) = job_client
                .get_job_metrics(GetJobMetricsRequest { job_id })
                .await
            && let Some(metric_results) = metrics_resp.into_inner().metrics
        {
            res.metrics = Some(MetricResults::from_monitoring_infos(
                &metric_results.attempted,
                &metric_results.committed,
            ));
        }
        Ok(res)
    }
}

/// Generic portable Beam runner that submits pipelines to any JobService endpoint.
#[derive(Debug, Clone)]
pub struct PortableRunner {
    options: PipelineOptions,
}

impl PortableRunner {
    /// Creates a portable runner with default options.
    pub fn new() -> Self {
        Self::with_options(PipelineOptions::with_runner("portable"))
    }

    /// Creates a portable runner from `options`.
    pub fn with_options(options: PipelineOptions) -> Self {
        Self { options }
    }

    /// Returns the pipeline options configured for this runner.
    pub fn options(&self) -> &PipelineOptions {
        &self.options
    }

    async fn run_typed(&self, pipeline: &Pipeline) -> Result<PipelineResult, PortableRunnerError> {
        let launch = PreparedLaunch::prepare(pipeline, &self.options, "rust_beam_job")?;
        let endpoint = launch.require_endpoint(PortableOptions::group_name())?;
        let follow_mode = launch.follow_mode();
        launch
            .run(
                pipeline,
                SubmissionConfig {
                    runner_name: "portable",
                    endpoint,
                    follow_mode,
                    keep_alive: None,
                },
            )
            .await
    }
}

impl Default for PortableRunner {
    fn default() -> Self {
        Self::new()
    }
}

impl From<&PipelineOptions> for PortableRunner {
    fn from(options: &PipelineOptions) -> Self {
        Self::with_options(options.clone())
    }
}

fn create_portable_runner(options: &PipelineOptions) -> Box<dyn PipelineRunner> {
    Box::new(PortableRunner::from(options))
}

// Selectable as `--runner=portable` or `--runner=portablerunner` whenever this crate is linked.
inventory::submit! { RunnerRegistration { name: "portable", factory: create_portable_runner } }
inventory::submit! { RunnerRegistration { name: "portablerunner", factory: create_portable_runner } }

#[async_trait]
impl PipelineRunner for PortableRunner {
    async fn run(&self, pipeline: &Pipeline) -> Result<PipelineResult, RunnerError> {
        self.run_typed(pipeline)
            .await
            .map_err(RunnerError::execution)
    }
}

fn failed_outcome(
    job_id: &str,
    last_error_message: &str,
) -> Result<PipelineResult, PortableRunnerError> {
    terminal_outcome(job_state::Enum::Failed as i32, job_id, last_error_message)
        .unwrap_or(Err(PortableRunnerError::PrematureStreamEnd))
}

/// Maps a job state to its terminal outcome, or `None` while the job is still in progress.
#[doc(hidden)]
pub fn terminal_outcome(
    state: i32,
    job_id: &str,
    last_error_message: &str,
) -> Option<Result<PipelineResult, PortableRunnerError>> {
    match job_state::Enum::try_from(state).ok()? {
        job_state::Enum::Done => {
            info!("Job '{job_id}' completed successfully (DONE)");
            Some(Ok(PipelineResult::new(job_id, JobState::Done)))
        }
        job_state::Enum::Drained => {
            info!("Job '{job_id}' drained (DRAINED)");
            Some(Ok(PipelineResult::new(job_id, JobState::Drained)))
        }
        job_state::Enum::Updated => {
            info!("Job '{job_id}' updated (UPDATED)");
            Some(Ok(PipelineResult::new(job_id, JobState::Updated)))
        }
        job_state::Enum::Failed => {
            let err_detail = if last_error_message.is_empty() {
                job_id.to_string()
            } else {
                format!("{job_id}: {last_error_message}")
            };
            Some(Err(PortableRunnerError::JobFailed(err_detail)))
        }
        job_state::Enum::Cancelled => {
            Some(Err(PortableRunnerError::JobCancelled(job_id.to_string())))
        }
        job_state::Enum::Unspecified
        | job_state::Enum::Stopped
        | job_state::Enum::Running
        | job_state::Enum::Starting
        | job_state::Enum::Cancelling
        | job_state::Enum::Draining
        | job_state::Enum::Updating => None,
    }
}

/// Returns the detached result when `state` is `UNSPECIFIED` after an active job state.
fn detached_outcome(
    follow_mode: JobFollowMode,
    seen_active: bool,
    state: i32,
    job_id: &str,
) -> Option<PipelineResult> {
    if follow_mode == JobFollowMode::Detached
        && seen_active
        && state == job_state::Enum::Unspecified as i32
    {
        info!("Job '{job_id}' submitted in detached mode");
        Some(PipelineResult::new(job_id, JobState::Unknown))
    } else {
        None
    }
}

/// Maximum number of message-stream reopens after transport errors.
const MESSAGE_STREAM_REOPENS: u32 = 3;
const MESSAGE_STREAM_REOPEN_DELAY: Duration = Duration::from_millis(100);

/// Reads the message stream of `job_id` until it ends or detaches.
///
/// Calls `get_state` if the stream closes cleanly before a terminal state so runners that
/// close `GetMessageStream` early on already-finished jobs still return their terminal
/// outcome with any error messages replayed before EOF.
#[doc(hidden)]
pub async fn follow_job<S, F, GFut>(
    job_id: &str,
    runner_name: &str,
    follow_mode: JobFollowMode,
    mut open: impl FnMut() -> F,
    get_state: impl FnOnce() -> GFut,
) -> Result<PipelineResult, PortableRunnerError>
where
    F: Future<Output = Result<S, Status>>,
    S: Stream<Item = Result<JobMessagesResponse, Status>> + Unpin,
    GFut: Future<Output = Result<i32, Status>>,
{
    let mut stream = open().await?;
    let mut last_error_message = String::new();
    let mut failed = false;
    let mut seen_active = false;
    let mut breaks = 0;
    loop {
        match stream
            .next()
            .await
            .map(|item| item.map(|item| item.response))
        {
            Some(Ok(Some(job_messages_response::Response::MessageResponse(msg)))) => {
                info!("[{runner_name}] {}", msg.message_text);
                if msg.importance == MessageImportance::JobMessageError as i32 {
                    last_error_message = msg.message_text;
                }
            }
            Some(Ok(Some(job_messages_response::Response::StateResponse(event)))) => {
                debug!("Job '{job_id}' state transition: {:?}", event.state);
                if matches!(
                    job_state::Enum::try_from(event.state),
                    Ok(job_state::Enum::Starting | job_state::Enum::Running)
                ) {
                    seen_active = true;
                }
                if !failed
                    && let Some(result) =
                        detached_outcome(follow_mode, seen_active, event.state, job_id)
                {
                    return Ok(result);
                }
                // Runners may send the failure cause after FAILED, then close the stream.
                failed |= event.state == job_state::Enum::Failed as i32;
                if !failed
                    && let Some(outcome) =
                        terminal_outcome(event.state, job_id, &last_error_message)
                {
                    return outcome;
                }
            }
            Some(Ok(None)) => {}
            None if failed => return failed_outcome(job_id, &last_error_message),
            None => {
                let state = get_state().await?;
                if let Some(result) = detached_outcome(follow_mode, seen_active, state, job_id) {
                    return Ok(result);
                }
                return terminal_outcome(state, job_id, &last_error_message)
                    .unwrap_or(Err(PortableRunnerError::PrematureStreamEnd));
            }
            Some(Err(cause)) if breaks == MESSAGE_STREAM_REOPENS => {
                if failed {
                    return failed_outcome(job_id, &last_error_message);
                }
                return Err(PortableRunnerError::MessageStreamLost {
                    job_id: job_id.to_string(),
                    breaks: breaks + 1,
                    cause,
                });
            }
            Some(Err(cause)) => {
                breaks += 1;
                warn!("The message stream of job '{job_id}' broke, opening it again: {cause}");
                time::sleep(MESSAGE_STREAM_REOPEN_DELAY * breaks).await;
                stream = match open().await {
                    Ok(reopened) => reopened,
                    Err(_) if failed => return failed_outcome(job_id, &last_error_message),
                    Err(cause) => {
                        return Err(PortableRunnerError::MessageStreamLost {
                            job_id: job_id.to_string(),
                            breaks,
                            cause,
                        });
                    }
                };
            }
        }
    }
}
