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
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use beam::internals::TransformFn;
use beam::options::{HarnessOptions, PipelineOptions};
use beam_harness::worker::{Worker, WorkerConfig};
use beam_model::fn_execution::beam_fn_external_worker_pool_server::{
    BeamFnExternalWorkerPool, BeamFnExternalWorkerPoolServer,
};
use beam_model::fn_execution::{
    StartWorkerRequest, StartWorkerResponse, StopWorkerRequest, StopWorkerResponse,
};
use beam_model::pipeline::ApiServiceDescriptor;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tonic::transport::{Server, server::TcpIncoming};
use tonic::{Request, Response, Status};
use tracing::{info, warn};

/// Errors returned when starting the loopback worker pool gRPC server.
#[derive(Error, Debug)]
pub enum WorkerPoolError {
    /// Failed to bind the loopback TCP listener.
    #[error("Failed to bind TCP listener: {0}")]
    Bind(#[from] io::Error),
}

struct RunningWorker {
    generation: u64,
    stop: Option<oneshot::Sender<()>>,
    done: watch::Receiver<bool>,
}

struct WorkerMap {
    accepting: bool,
    next_generation: u64,
    tasks: HashMap<String, RunningWorker>,
}

impl Default for WorkerMap {
    fn default() -> Self {
        Self {
            accepting: true,
            next_generation: 0,
            tasks: HashMap::new(),
        }
    }
}

/// Removes a worker slot (guarded by generation) and signals waiters on exit, cancel, or panic.
struct WorkerCleanup {
    workers: Workers,
    worker_id: String,
    generation: u64,
    done_tx: watch::Sender<bool>,
}

impl Drop for WorkerCleanup {
    fn drop(&mut self) {
        let mut guard = lock(&self.workers);
        if guard
            .tasks
            .get(&self.worker_id)
            .is_some_and(|entry| entry.generation == self.generation)
        {
            guard.tasks.remove(&self.worker_id);
        }
        drop(guard);
        let _ = self.done_tx.send(true);
    }
}

fn non_empty_url(endpoint: Option<ApiServiceDescriptor>) -> Option<String> {
    endpoint
        .map(|ep| ep.url.trim().to_string())
        .filter(|url| !url.is_empty())
}

/// The tasks of the running workers, keyed by worker id.
type Workers = Arc<Mutex<WorkerMap>>;

/// Locks `workers`. A worker task that panics does not hold the lock, so a poisoned lock
/// still has a valid map.
fn lock(workers: &Workers) -> MutexGuard<'_, WorkerMap> {
    workers.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Internal gRPC service implementation for BeamFnExternalWorkerPool.
struct WorkerPoolService {
    workers: Workers,
    transform_handlers: Arc<HashMap<String, TransformFn>>,
    /// The worker settings from the pipeline options.
    config: WorkerConfig,
}

#[tonic::async_trait]
impl BeamFnExternalWorkerPool for WorkerPoolService {
    async fn start_worker(
        &self,
        request: Request<StartWorkerRequest>,
    ) -> Result<Response<StartWorkerResponse>, Status> {
        let req = request.into_inner();
        let worker_id = req.worker_id;
        if worker_id.is_empty() || worker_id.trim() != worker_id {
            return Ok(Response::new(StartWorkerResponse {
                error: "StartWorkerRequest requires a non-empty trimmed worker_id".to_string(),
            }));
        }
        let Some(control_endpoint) = non_empty_url(req.control_endpoint) else {
            return Ok(Response::new(StartWorkerResponse {
                error: format!("Missing control_endpoint for worker '{worker_id}'"),
            }));
        };

        // Reserve the slot before cloning handlers or spawning so duplicate starts fail fast
        // and `tokio::spawn` never runs while holding the mutex.
        let (stop_tx, stop_rx) = oneshot::channel();
        let (done_tx, done_rx) = watch::channel(false);
        let generation = {
            let mut guard = lock(&self.workers);
            if !guard.accepting {
                return Ok(Response::new(StartWorkerResponse {
                    error: "WorkerPool is shutting down".to_string(),
                }));
            }
            if guard.tasks.contains_key(&worker_id) {
                return Ok(Response::new(StartWorkerResponse {
                    error: format!("Worker '{worker_id}' is already running"),
                }));
            }
            guard.next_generation += 1;
            let generation = guard.next_generation;
            guard.tasks.insert(
                worker_id.clone(),
                RunningWorker {
                    generation,
                    stop: Some(stop_tx),
                    done: done_rx,
                },
            );
            generation
        };

        let cleanup = WorkerCleanup {
            workers: Arc::clone(&self.workers),
            worker_id: worker_id.clone(),
            generation,
            done_tx,
        };

        let logging_endpoint = non_empty_url(req.logging_endpoint);
        let artifact_endpoint = non_empty_url(req.artifact_endpoint);
        let provision_endpoint = non_empty_url(req.provision_endpoint);

        info!(
            "WorkerPool received StartWorker for '{}' (control: '{}')",
            worker_id, control_endpoint
        );

        let args = HarnessOptions {
            worker: true,
            id: Some(worker_id.clone()),
            control_endpoint: Some(control_endpoint),
            logging_endpoint,
            artifact_endpoint,
            provision_endpoint,
            ..Default::default()
        };

        self.config.apply_to_process();
        let worker = Worker::new(args)
            .with_config(&self.config)
            .with_handlers((*self.transform_handlers).clone());

        tokio::spawn(async move {
            let _cleanup = cleanup;
            tokio::select! {
                biased;
                _ = stop_rx => {
                    info!("Worker '{}' stopped by WorkerPool", worker_id);
                }
                result = worker.run() => match result {
                    Err(e) => warn!("Worker '{}' stopped with error: {:?}", worker_id, e),
                    Ok(()) => info!("Worker '{}' exited cleanly", worker_id),
                }
            }
        });

        Ok(Response::new(StartWorkerResponse {
            error: String::new(),
        }))
    }

    async fn stop_worker(
        &self,
        request: Request<StopWorkerRequest>,
    ) -> Result<Response<StopWorkerResponse>, Status> {
        let req = request.into_inner();
        info!("WorkerPool received StopWorker for '{}'", req.worker_id);

        // Keep the slot until the task unwinds so concurrent StopWorker calls wait and
        // duplicate StartWorker calls fail.
        let stop_handle = {
            let mut guard = lock(&self.workers);
            guard
                .tasks
                .get_mut(&req.worker_id)
                .map(|running| (running.stop.take(), running.done.clone()))
        };
        if let Some((stop_tx, mut done)) = stop_handle {
            if let Some(tx) = stop_tx {
                let _ = tx.send(());
            }
            let _ = done.wait_for(|&exited| exited).await;
        }

        Ok(Response::new(StopWorkerResponse {
            error: String::new(),
        }))
    }
}

/// Handle of a running external worker pool gRPC server. Drop signals shutdown and cancels
/// workers without waiting for tasks to exit; call [`stop`](Self::stop) to await completion.
pub struct WorkerPool {
    endpoint: String,
    port: u16,
    workers: Workers,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server: Option<JoinHandle<()>>,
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
        let port = requested_port.unwrap_or(0);
        let bind_addr = SocketAddr::from(([127, 0, 0, 1], port));
        let listener = TcpListener::bind(bind_addr).await?;
        let actual_port = listener.local_addr()?.port();
        let endpoint = format!("127.0.0.1:{actual_port}");

        info!("WorkerPool listening on {}", endpoint);

        let workers = Workers::default();
        let service = BeamFnExternalWorkerPoolServer::new(WorkerPoolService {
            workers: Arc::clone(&workers),
            transform_handlers,
            config: WorkerConfig::from(options),
        });

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
            let _ = Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        Ok(Self {
            endpoint,
            port: actual_port,
            workers,
            shutdown_tx: Some(shutdown_tx),
            server: Some(server),
        })
    }

    /// Returns the `host:port` endpoint that the worker pool listens on.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Returns the bound TCP port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Stops the server, cancels all workers, and waits for all tasks to exit.
    pub async fn stop(&mut self) {
        let done_rxs = self.shut_down();
        if let Some(server) = self.server.take() {
            let _ = server.await;
        }
        for mut done in done_rxs {
            let _ = done.wait_for(|&exited| exited).await;
        }
    }

    fn shut_down(&mut self) -> Vec<watch::Receiver<bool>> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let signals: Vec<_> = {
            let mut guard = lock(&self.workers);
            guard.accepting = false;
            guard
                .tasks
                .values_mut()
                .map(|running| (running.stop.take(), running.done.clone()))
                .collect()
        };
        signals
            .into_iter()
            .map(|(stop_tx, done)| {
                if let Some(tx) = stop_tx {
                    let _ = tx.send(());
                }
                done
            })
            .collect()
    }
}

impl Drop for WorkerPool {
    fn drop(&mut self) {
        let _ = self.shut_down();
    }
}
