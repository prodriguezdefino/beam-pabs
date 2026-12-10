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

//! Prism runner delegating JobService submission to `apache-beam-runner-portable`.

use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use beam::metrics::MetricResults;
use beam::options::{DebugOptions, OptionsError, PipelineOptionGroup, PipelineOptions};
use beam::pipeline::Pipeline;
use beam::runners::{
    JobHandle, JobState, PipelineResult, PipelineRunner, RunnerError, RunnerRegistration,
};
use beam_runner_portable::{
    JobFollowMode, PortableJob, PortableRunnerError, PreparedLaunch, SubmissionConfig,
};
use thiserror::Error;

use crate::server::{PrismServer, PrismServerError};

/// Errors returned when starting Prism or running a pipeline on it.
#[derive(Error, Debug)]
pub enum PrismRunnerError {
    /// Failed to connect to or spawn the local Prism server process.
    #[error("Failed to connect or spawn Prism runner: {0}")]
    Server(#[from] PrismServerError),
    /// Portable job submission, staging, or monitoring failed.
    #[error(transparent)]
    Portable(#[from] PortableRunnerError),
}

/// Apache Beam Prism portable runner.
#[derive(Debug, Clone)]
pub struct PrismRunner {
    options: PipelineOptions,
}

impl PrismRunner {
    /// Creates a Prism runner with default options.
    pub fn new() -> Self {
        Self::with_options(PipelineOptions::with_runner("prism"))
    }

    /// Creates a Prism runner from `options`.
    pub fn with_options(options: PipelineOptions) -> Self {
        Self { options }
    }

    /// Returns the pipeline options configured for this runner.
    pub fn options(&self) -> &PipelineOptions {
        &self.options
    }

    async fn start(
        &self,
        pipeline: &Pipeline,
        keeps_handle: bool,
    ) -> Result<(PortableJob, bool), PrismRunnerError> {
        // Resolve options first so a misconfigured launch fails before Prism spawns.
        let launch =
            PreparedLaunch::prepare(pipeline, &self.options, "rust_beam_job", keeps_handle)?;
        let wait = launch.should_wait();
        let (endpoint, keep_alive): (String, Option<Arc<dyn Any + Send + Sync>>) =
            match launch.configured_endpoint() {
                Some(ep) => (ep.to_string(), None),
                None if !keeps_handle && !wait => {
                    return Err(PortableRunnerError::Options(OptionsError::Validation {
                        group: DebugOptions::group_name(),
                        message: "--async_job requires --endpoint (an auto-started Prism server \
                                  stops when the command exits)"
                            .to_string(),
                    })
                    .into());
                }
                None => {
                    let server = PrismServer::start_or_connect(None).await?;
                    let ep = server.endpoint().to_string();
                    (ep, Some(server))
                }
            };

        let job = launch
            .submit(
                pipeline,
                SubmissionConfig {
                    runner_name: "prism",
                    endpoint,
                    follow_mode: JobFollowMode::Attached,
                    keep_alive,
                },
            )
            .await?;
        Ok((job, wait))
    }
}

impl Default for PrismRunner {
    fn default() -> Self {
        Self::new()
    }
}

impl From<&PipelineOptions> for PrismRunner {
    fn from(options: &PipelineOptions) -> Self {
        Self::with_options(options.clone())
    }
}

fn create_prism_runner(options: &PipelineOptions) -> Box<dyn PipelineRunner> {
    Box::new(PrismRunner::from(options))
}

// Selectable as `--runner=prism` or `--runner=prismrunner` whenever this crate is linked.
inventory::submit! { RunnerRegistration { name: "prism", factory: create_prism_runner } }
inventory::submit! { RunnerRegistration { name: "prismrunner", factory: create_prism_runner } }

struct PrismJob {
    inner: PortableJob,
}

fn map_prism_error(err: RunnerError) -> RunnerError {
    match err {
        RunnerError::Execution(source) => match source.downcast::<PortableRunnerError>() {
            Ok(portable) => RunnerError::execution(PrismRunnerError::Portable(*portable)),
            Err(other) => RunnerError::Execution(other),
        },
        other => other,
    }
}

#[async_trait]
impl JobHandle for PrismJob {
    fn job_id(&self) -> &str {
        self.inner.job_id()
    }

    async fn state(&self) -> Result<JobState, RunnerError> {
        self.inner.state().await.map_err(map_prism_error)
    }

    async fn metrics(&self) -> Result<MetricResults, RunnerError> {
        self.inner.metrics().await.map_err(map_prism_error)
    }

    async fn cancel(&self) -> Result<(), RunnerError> {
        self.inner.cancel().await.map_err(map_prism_error)
    }

    async fn drain(&self) -> Result<(), RunnerError> {
        self.inner.drain().await.map_err(map_prism_error)
    }

    async fn wait_until_finish(
        &self,
        timeout: Option<Duration>,
    ) -> Result<PipelineResult, RunnerError> {
        self.inner
            .wait_until_finish(timeout)
            .await
            .map_err(map_prism_error)
    }
}

#[async_trait]
impl PipelineRunner for PrismRunner {
    async fn run(&self, pipeline: &Pipeline) -> Result<PipelineResult, RunnerError> {
        let (job, wait) = self
            .start(pipeline, false)
            .await
            .map_err(RunnerError::execution)?;
        job.complete(wait)
            .await
            .map_err(PrismRunnerError::from)
            .map_err(RunnerError::execution)
    }

    async fn submit(&self, pipeline: &Pipeline) -> Result<Box<dyn JobHandle>, RunnerError> {
        let (job, _) = self
            .start(pipeline, true)
            .await
            .map_err(RunnerError::execution)?;
        Ok(Box::new(PrismJob { inner: job }))
    }
}
