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

//! Worker lifecycle: opens the control, data and logging streams with the runner and runs
//! the loops that serve instructions and data.

mod connect;
mod logging;
mod watchdog;

use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use std::time::Duration;

use beam::internals::TransformFn;
use beam::options::{DebugOptions, HarnessOptions, PipelineOptions, WorkerOptions};
use thiserror::Error;
use tonic::Status;
use tonic::codegen::http::uri::InvalidUri;
use tracing::{info, warn};

use crate::bundle_processor::{
    BATCH_PROCESSOR_IDLE_TIMEOUT, BundleProcessor, DataSampler, STREAMING_PROCESSOR_IDLE_TIMEOUT,
    set_element_processing_timeout, spawn_finalizer_sweeper, spawn_idle_processor_sweeper,
};
use crate::control::ControlClient;
use crate::data::{FlushLimits, OUTBOUND_FLUSH_BYTES};
use crate::grpc;
use crate::logging::{LogLevels, init_logging, set_log_levels};
use crate::memory::spawn_memory_monitor;
use crate::provisioning::RunnerCapabilities;
use crate::state::{StateCache, default_state_cache_bytes};
use crate::status::{WorkerMetrics, WorkerStatusHandler};

use connect::{Endpoints, connect_control, connect_data, provision_endpoints, serve_control};
use logging::GlobalLoggingClient;

pub use watchdog::spawn_watchdog;

/// The time between two sweeps of the expired bundle finalization callbacks.
const FINALIZER_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

/// The longest time between two checks for idle bundle processors.
const IDLE_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Error, Debug)]
pub enum WorkerError {
    #[error("Worker started without --id")]
    MissingWorkerId,
    #[error("Incomplete provision info: {0}")]
    IncompleteProvisionInfo(&'static str),
    #[error("Failed to connect to gRPC endpoint: {0}")]
    Connection(#[from] tonic::transport::Error),
    #[error(transparent)]
    Dial(#[from] grpc::ChannelError),
    #[error("Invalid endpoint URI: {0}")]
    Uri(#[from] InvalidUri),
    #[error("gRPC status error: {0}")]
    Status(Box<Status>),
    #[error("Channel error")]
    Channel,
}

impl From<Status> for WorkerError {
    fn from(status: Status) -> Self {
        Self::Status(Box::new(status))
    }
}

/// The worker settings that come from the pipeline options.
#[derive(Clone, Debug, Default)]
pub struct WorkerConfig {
    worker_options: WorkerOptions,
    experiments: Vec<String>,
    streaming: bool,
}

impl From<&PipelineOptions> for WorkerConfig {
    /// Reads the worker options, the experiments and the streaming flag. A group that does
    /// not parse gives its defaults.
    fn from(options: &PipelineOptions) -> Self {
        Self {
            worker_options: options.view_as::<WorkerOptions>().unwrap_or_default(),
            experiments: options
                .view_as::<DebugOptions>()
                .map(|debug| debug.experiments)
                .unwrap_or_default(),
            streaming: options.streaming,
        }
    }
}

impl WorkerConfig {
    /// Turns on logging and sets the log levels and the element processing timeout.
    ///
    /// These settings are process-wide. The first call sets them, and later calls do not
    /// change them.
    pub fn apply_to_process(&self) {
        let options = &self.worker_options;
        init_logging();
        set_log_levels(LogLevels::resolve(
            env::var("RUST_LOG").ok().as_deref(),
            options.default_sdk_harness_log_level.as_deref(),
            &options.sdk_harness_log_level_overrides,
        ));
        if let Some(minutes) = options
            .element_processing_timeout_minutes
            .filter(|&minutes| minutes > 0)
        {
            set_element_processing_timeout(Duration::from_secs(minutes.saturating_mul(60)));
        }
    }
}

/// The top-level worker harness coordinator.
pub struct Worker {
    args: HarnessOptions,
    worker_options: WorkerOptions,
    experiments: Vec<String>,
    transform_handlers: HashMap<String, TransformFn>,
    metrics: WorkerMetrics,
    processor_idle_timeout: Duration,
}

impl Worker {
    pub fn new(args: HarnessOptions) -> Self {
        Self {
            args,
            worker_options: WorkerOptions::default(),
            experiments: Vec::new(),
            transform_handlers: HashMap::new(),
            metrics: WorkerMetrics::new(),
            processor_idle_timeout: BATCH_PROCESSOR_IDLE_TIMEOUT,
        }
    }

    /// Applies the worker options, the experiments and the idle processor timeout of
    /// `config`. Call [`WorkerConfig::apply_to_process`] for the process-wide settings.
    pub fn with_config(self, config: &WorkerConfig) -> Self {
        let WorkerConfig {
            worker_options,
            experiments,
            streaming,
        } = config;
        let idle_timeout = worker_options
            .bundle_processor_cache_timeout_secs
            .map(Duration::from_secs)
            .unwrap_or(if *streaming {
                STREAMING_PROCESSOR_IDLE_TIMEOUT
            } else {
                BATCH_PROCESSOR_IDLE_TIMEOUT
            });
        self.with_worker_options(worker_options.clone())
            .with_processor_idle_timeout(idle_timeout)
            .with_experiments(experiments.clone())
    }

    /// Sets how long an idle bundle processor stays set up for reuse.
    pub fn with_processor_idle_timeout(mut self, timeout: Duration) -> Self {
        self.processor_idle_timeout = timeout;
        self
    }

    fn with_worker_options(mut self, worker_options: WorkerOptions) -> Self {
        self.worker_options = worker_options;
        self
    }

    pub fn with_handlers(mut self, transform_handlers: HashMap<String, TransformFn>) -> Self {
        self.transform_handlers = transform_handlers;
        self
    }

    fn with_experiments(mut self, experiments: Vec<String>) -> Self {
        self.experiments = experiments;
        self
    }

    pub fn metrics(&self) -> &WorkerMetrics {
        &self.metrics
    }

    /// Connects to runner endpoints and runs the worker harness execution loop.
    pub async fn run(&self) -> Result<(), WorkerError> {
        let worker_id = self.args.id.clone().ok_or(WorkerError::MissingWorkerId)?;

        info!("Starting Apache Beam Rust Worker Harness (id: '{worker_id}')");

        // The graph is rebuilt from these. If a transform later has no handler, this line
        // tells "the runner sent wrong arguments" apart from "the pipeline code is wrong".
        info!(
            "Replayed pipeline arguments: {:?}",
            env::args().skip(1).collect::<Vec<_>>()
        );

        let endpoints = self.resolve_endpoints(&worker_id).await?;

        // Set up logging first, so later failures show in the runner's console and not only
        // on the container's stderr.
        let logging = match &endpoints.logging {
            Some(endpoint) => Some(GlobalLoggingClient::connect(endpoint, &worker_id)),
            None => {
                warn!("No logging endpoint supplied; worker logs stay local to the container");
                None
            }
        };

        if let Some(client) = logging.as_ref().and_then(GlobalLoggingClient::client) {
            let _ = client.info(format!(
                "Rust SDK worker '{worker_id}' starting with {} registered transform handlers",
                self.transform_handlers.len()
            ));
        }

        // The Fn API requires the control stream (and worker_id) before data or state.
        let control = connect_control(&endpoints.control, &worker_id).await?;
        let flush_time_limit = self
            .worker_options
            .data_buffer_time_limit_ms
            .filter(|&ms| ms > 0)
            .map(Duration::from_millis);
        let flush = FlushLimits {
            bytes: self
                .worker_options
                .data_buffer_size_limit
                .filter(|&bytes| bytes > 0)
                .unwrap_or(OUTBOUND_FLUSH_BYTES),
            time: flush_time_limit,
        };
        let data_manager = connect_data(&endpoints.control, &worker_id, flush);

        let data_sampler = DataSampler::from_experiments(&self.experiments).map(Arc::new);

        let state_cache_bytes = self
            .worker_options
            .state_cache_size_mb
            .map_or_else(default_state_cache_bytes, |mb| mb << 20);

        // The handlers are prototypes; each descriptor gets its own copies on its first bundle.
        let bundle_processor = Arc::new(
            BundleProcessor::with_handlers(data_manager, self.transform_handlers.clone())
                .with_worker_id(worker_id.clone())
                .with_runner_capabilities(endpoints.capabilities)
                .with_state_cache(Arc::new(StateCache::new(state_cache_bytes)))
                .with_data_sampler(data_sampler)
                .with_processor_idle_timeout(self.processor_idle_timeout),
        );
        let status_handler = endpoints.status.as_ref().map(|ep| {
            WorkerStatusHandler::connect(
                ep,
                &worker_id,
                self.metrics.clone(),
                Arc::downgrade(&bundle_processor),
            )
        });
        spawn_watchdog(self.metrics.clone(), Arc::downgrade(&bundle_processor));
        spawn_finalizer_sweeper(Arc::downgrade(&bundle_processor), FINALIZER_SWEEP_INTERVAL);
        spawn_idle_processor_sweeper(
            Arc::downgrade(&bundle_processor),
            self.processor_idle_timeout.min(IDLE_SWEEP_INTERVAL),
        );
        let memory_monitor = spawn_memory_monitor(Arc::downgrade(&bundle_processor));
        let control_client = ControlClient::with_client(
            Arc::clone(&bundle_processor),
            control.client,
            worker_id.clone(),
        )
        .with_metrics(self.metrics.clone());

        // A control stream error still runs the shutdown, so the last logs reach the runner.
        let control_result =
            serve_control(control.requests, control.responses, control_client).await;

        info!("Control stream terminated. Shutting down worker harness.");
        bundle_processor.shutdown();
        memory_monitor.abort();
        if let Some(handler) = &status_handler {
            handler.stop();
        }
        if let Some(logging) = logging {
            logging.shutdown().await;
        }
        control_result
    }

    /// Resolves the control, logging and status endpoints from the arguments or the
    /// ProvisionService.
    async fn resolve_endpoints(&self, worker_id: &str) -> Result<Endpoints, WorkerError> {
        let from_args = |endpoint: &Option<String>| endpoint.as_deref().map(grpc::with_scheme);
        let given = |control: &str, capabilities| Endpoints {
            control: grpc::with_scheme(control),
            logging: None,
            status: None,
            capabilities,
        };
        let endpoints = match (&self.args.control_endpoint, &self.args.provision_endpoint) {
            (Some(ctrl), prov) => {
                let capabilities = match (RunnerCapabilities::from_env(), prov) {
                    (Some(capabilities), _) => capabilities,
                    // A worker without boot, for example in LOOPBACK mode, asks the runner.
                    (None, Some(prov)) => provision_endpoints(prov, worker_id)
                        .await
                        .map(|provisioned| provisioned.capabilities)
                        .unwrap_or_else(|e| {
                            warn!("No runner capabilities from '{prov}': {e}");
                            RunnerCapabilities::default()
                        }),
                    (None, None) => RunnerCapabilities::default(),
                };
                given(ctrl, capabilities)
            }
            (None, Some(prov)) => provision_endpoints(prov, worker_id).await?,
            (None, None) => {
                let fallback = "127.0.0.1:50001";
                info!("No control or provision endpoint supplied; defaulting to '{fallback}'");
                given(fallback, RunnerCapabilities::from_env().unwrap_or_default())
            }
        };
        info!("Using BeamFnControl endpoint '{}'", endpoints.control);
        Ok(Endpoints {
            logging: from_args(&self.args.logging_endpoint).or(endpoints.logging),
            status: from_args(&self.args.status_endpoint).or(endpoints.status),
            ..endpoints
        })
    }
}
