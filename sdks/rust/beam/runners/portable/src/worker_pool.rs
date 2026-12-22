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

//! External Worker Pool gRPC service for running SDK workers in loopback mode.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use beam::internals::TransformFn;
use beam::options::{HarnessOptions, PipelineOptions};
use beam_harness::worker::{Worker, WorkerConfig};
use beam_harness::worker_pool::{
    ExternalWorkerPool, WorkerEndpoints, WorkerLauncher, parse_worker_endpoints,
};
use beam_model::fn_execution::StartWorkerRequest;
use tokio::sync::oneshot;
use tracing::{info, warn};

pub use beam_harness::worker_pool::WorkerPoolError;

struct LoopbackLauncher {
    transform_handlers: Arc<HashMap<String, TransformFn>>,
    /// The worker settings from the pipeline options.
    config: WorkerConfig,
}

impl WorkerLauncher for LoopbackLauncher {
    type Prepared = WorkerEndpoints;

    fn prepare(&self, request: StartWorkerRequest) -> Result<(String, Self::Prepared), String> {
        let endpoints = parse_worker_endpoints(&request)?;
        Ok((endpoints.worker_id.clone(), endpoints))
    }

    fn launch(
        &self,
        worker_id: &str,
        endpoints: Self::Prepared,
        stop_rx: oneshot::Receiver<()>,
    ) -> Result<Pin<Box<dyn Future<Output = ()> + Send>>, String> {
        info!(
            "WorkerPool received StartWorker for '{worker_id}' (control: '{}')",
            endpoints.control_endpoint
        );

        let args = HarnessOptions {
            worker: true,
            id: Some(endpoints.worker_id),
            control_endpoint: Some(endpoints.control_endpoint),
            logging_endpoint: endpoints.logging_endpoint,
            artifact_endpoint: endpoints.artifact_endpoint,
            provision_endpoint: endpoints.provision_endpoint,
            ..Default::default()
        };

        self.config.apply_to_process();
        let worker = Worker::new(args)
            .with_config(&self.config)
            .with_handlers((*self.transform_handlers).clone());
        let worker_id = worker_id.to_string();

        Ok(Box::pin(async move {
            tokio::select! {
                biased;
                _ = stop_rx => {
                    info!("Worker '{worker_id}' stopped by WorkerPool");
                }
                result = worker.run() => match result {
                    Err(e) => warn!("Worker '{worker_id}' stopped with error: {e:?}"),
                    Ok(()) => info!("Worker '{worker_id}' exited cleanly"),
                }
            }
        }))
    }
}

/// Handle of a running external worker pool gRPC server. Drop signals shutdown and cancels
/// workers without waiting for tasks to exit; call [`stop`](Self::stop) to await completion.
pub struct WorkerPool {
    inner: ExternalWorkerPool,
}

impl WorkerPool {
    /// Starts the loopback worker pool server on an ephemeral or requested port.
    ///
    /// Workers run in this process with the worker settings of `options`. Log levels and
    /// element processing timeouts apply process-wide.
    pub async fn start(
        requested_port: Option<u16>,
        transform_handlers: Arc<HashMap<String, TransformFn>>,
        options: &PipelineOptions,
    ) -> Result<Self, WorkerPoolError> {
        let bind_addr = SocketAddr::from(([127, 0, 0, 1], requested_port.unwrap_or(0)));
        let inner = ExternalWorkerPool::start(
            bind_addr,
            LoopbackLauncher {
                transform_handlers,
                config: WorkerConfig::from(options),
            },
        )
        .await?;
        info!("WorkerPool listening on {}", inner.endpoint());
        Ok(Self { inner })
    }

    /// Returns the `host:port` endpoint that the worker pool listens on.
    pub fn endpoint(&self) -> &str {
        self.inner.endpoint()
    }

    /// Returns the bound TCP port.
    pub fn port(&self) -> u16 {
        self.inner.port()
    }

    /// Stops the server, cancels all workers, and waits for all tasks to exit.
    pub async fn stop(&mut self) {
        self.inner.stop().await;
    }
}
