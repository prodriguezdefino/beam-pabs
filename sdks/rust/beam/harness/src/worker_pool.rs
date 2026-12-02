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

//! Process-spawning `BeamFnExternalWorkerPool` server for `boot --worker_pool`.
//!
//! Each `StartWorker` request launches the container `boot` executable as a child process
//! with the runner's endpoints. `StopWorker` stops and reaps the child and deletes its
//! per-worker staging directory.

use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use thiserror::Error;
use tokio::fs;
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::signal;
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinHandle};
use tonic::transport::{self, Server, server::TcpIncoming};
use tonic::{Request, Response, Status, async_trait};
use tracing::{info, warn};

use beam_model::fn_execution::beam_fn_external_worker_pool_server::{
    BeamFnExternalWorkerPool, BeamFnExternalWorkerPoolServer,
};
use beam_model::fn_execution::{
    StartWorkerRequest, StartWorkerResponse, StopWorkerRequest, StopWorkerResponse,
};
use beam_model::pipeline::ApiServiceDescriptor;

use crate::provisioning::worker_dir;

/// Default port that `boot --worker_pool` listens on.
pub const DEFAULT_WORKER_POOL_PORT: u16 = 50_000;

/// Errors returned while binding or running [`ProcessWorkerPool`].
#[derive(Error, Debug)]
pub enum WorkerPoolError {
    #[error("Failed to bind worker pool listener on {addr}: {source}")]
    Bind { addr: SocketAddr, source: io::Error },
    #[error("Worker pool gRPC server failed: {0}")]
    Serve(#[from] transport::Error),
    #[error("Worker pool gRPC server task panicked: {0}")]
    ServerPanicked(String),
}

struct RunningWorker {
    generation: u64,
    stop: Option<oneshot::Sender<()>>,
    done: watch::Receiver<bool>,
}

struct WorkerRegistry {
    accepting: bool,
    workers: HashMap<String, RunningWorker>,
}

impl Default for WorkerRegistry {
    fn default() -> Self {
        Self {
            accepting: true,
            workers: HashMap::new(),
        }
    }
}

impl WorkerRegistry {
    fn reserve(
        &mut self,
        worker_id: &str,
        generation: u64,
        stop: oneshot::Sender<()>,
        done: watch::Receiver<bool>,
    ) -> Result<(), String> {
        if !self.accepting {
            return Err("Worker pool is shutting down".to_string());
        }
        if self.workers.contains_key(worker_id) {
            return Err(format!("Worker '{worker_id}' is already running"));
        }
        self.workers.insert(
            worker_id.to_string(),
            RunningWorker {
                generation,
                stop: Some(stop),
                done,
            },
        );
        Ok(())
    }

    fn begin_stop(
        &mut self,
        worker_id: &str,
    ) -> Option<(Option<oneshot::Sender<()>>, watch::Receiver<bool>)> {
        let entry = self.workers.get_mut(worker_id)?;
        Some((entry.stop.take(), entry.done.clone()))
    }

    fn remove_if_generation(&mut self, worker_id: &str, generation: u64) {
        if self
            .workers
            .get(worker_id)
            .is_some_and(|entry| entry.generation == generation)
        {
            self.workers.remove(worker_id);
        }
    }

    fn begin_shutdown(&mut self) -> (Vec<oneshot::Sender<()>>, Vec<watch::Receiver<bool>>) {
        self.accepting = false;
        let mut stops = Vec::with_capacity(self.workers.len());
        let mut dones = Vec::with_capacity(self.workers.len());
        for entry in self.workers.values_mut() {
            if let Some(tx) = entry.stop.take() {
                stops.push(tx);
            }
            dones.push(entry.done.clone());
        }
        (stops, dones)
    }
}

type SharedRegistry = Arc<Mutex<WorkerRegistry>>;

fn lock_registry(registry: &SharedRegistry) -> MutexGuard<'_, WorkerRegistry> {
    registry.lock().unwrap_or_else(PoisonError::into_inner)
}

fn has_auth(endpoint: &Option<ApiServiceDescriptor>) -> bool {
    endpoint
        .as_ref()
        .is_some_and(|desc| desc.authentication.is_some())
}

fn non_empty_url(endpoint: &Option<ApiServiceDescriptor>) -> Option<&str> {
    endpoint
        .as_ref()
        .map(|desc| desc.url.trim())
        .filter(|url| !url.is_empty())
}

fn start_error(message: impl Into<String>) -> Response<StartWorkerResponse> {
    Response::new(StartWorkerResponse {
        error: message.into(),
    })
}

/// Builds the CLI flags forwarded from a `StartWorkerRequest` to the child `boot` process.
pub fn child_boot_args(req: &StartWorkerRequest) -> Result<Vec<String>, String> {
    if req.worker_id.trim().is_empty() || req.worker_id != req.worker_id.trim() {
        return Err(
            "StartWorkerRequest requires a non-empty worker_id without surrounding whitespace"
                .to_string(),
        );
    }
    let endpoints = [
        &req.control_endpoint,
        &req.logging_endpoint,
        &req.artifact_endpoint,
        &req.provision_endpoint,
    ];
    if endpoints.into_iter().any(has_auth) {
        return Err("Secure runner endpoints are not supported by the worker pool".to_string());
    }
    let Some(control_url) = non_empty_url(&req.control_endpoint) else {
        return Err(format!(
            "Missing control_endpoint for worker '{}'",
            req.worker_id
        ));
    };

    let required = [
        format!("--id={}", req.worker_id),
        format!("--control_endpoint={control_url}"),
    ];
    let optional = [
        ("logging_endpoint", &req.logging_endpoint),
        ("artifact_endpoint", &req.artifact_endpoint),
        ("provision_endpoint", &req.provision_endpoint),
    ]
    .into_iter()
    .filter_map(|(flag, endpoint)| non_empty_url(endpoint).map(|url| format!("--{flag}={url}")));

    Ok(required.into_iter().chain(optional).collect())
}

struct ProcessWorkerPoolService {
    container_executable: PathBuf,
    work_root: PathBuf,
    registry: SharedRegistry,
    next_generation: AtomicU64,
}

impl ProcessWorkerPoolService {
    fn watch_child(
        registry: SharedRegistry,
        worker_id: String,
        generation: u64,
        work_dir: PathBuf,
        mut child: Child,
        stop_rx: oneshot::Receiver<()>,
        done_tx: watch::Sender<bool>,
    ) {
        tokio::spawn(async move {
            tokio::select! {
                status = child.wait() => {
                    match status {
                        Ok(exit) => info!("Worker '{worker_id}' exited with {exit}"),
                        Err(e) => warn!("Failed to wait on worker '{worker_id}': {e}"),
                    }
                }
                _ = stop_rx => {
                    info!("Stopping worker process '{worker_id}'");
                    if let Err(e) = child.start_kill() {
                        warn!("Failed to kill worker '{worker_id}': {e}");
                    }
                    let _ = child.wait().await;
                }
            }

            if let Err(e) = fs::remove_dir_all(&work_dir).await
                && e.kind() != ErrorKind::NotFound
            {
                warn!(
                    "Failed to remove staging dir {} for worker '{worker_id}': {e}",
                    work_dir.display()
                );
            }
            lock_registry(&registry).remove_if_generation(&worker_id, generation);
            let _ = done_tx.send(true);
        });
    }
}

#[async_trait]
impl BeamFnExternalWorkerPool for ProcessWorkerPoolService {
    async fn start_worker(
        &self,
        request: Request<StartWorkerRequest>,
    ) -> Result<Response<StartWorkerResponse>, Status> {
        let req = request.into_inner();
        let args = match child_boot_args(&req) {
            Ok(args) => args,
            Err(message) => return Ok(start_error(message)),
        };
        let worker_id = req.worker_id;
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let (done_tx, done_rx) = watch::channel(false);

        // Reserve the slot before spawning so concurrent duplicate starts cannot race.
        if let Err(message) =
            lock_registry(&self.registry).reserve(&worker_id, generation, stop_tx, done_rx)
        {
            return Ok(start_error(message));
        }

        let child = match Command::new(&self.container_executable)
            .args(&args)
            .kill_on_drop(true)
            .spawn()
        {
            Ok(child) => child,
            Err(e) => {
                lock_registry(&self.registry).remove_if_generation(&worker_id, generation);
                let _ = done_tx.send(true);
                return Ok(start_error(format!(
                    "Failed to spawn '{}' for worker '{worker_id}': {e}",
                    self.container_executable.display()
                )));
            }
        };

        info!(
            "Spawned worker '{worker_id}' using {}",
            self.container_executable.display()
        );
        let work_dir = worker_dir(&self.work_root, Some(&worker_id));
        Self::watch_child(
            Arc::clone(&self.registry),
            worker_id,
            generation,
            work_dir,
            child,
            stop_rx,
            done_tx,
        );

        Ok(Response::new(StartWorkerResponse {
            error: String::new(),
        }))
    }

    async fn stop_worker(
        &self,
        request: Request<StopWorkerRequest>,
    ) -> Result<Response<StopWorkerResponse>, Status> {
        let worker_id = request.into_inner().worker_id;
        let stopping = lock_registry(&self.registry).begin_stop(&worker_id);
        match stopping {
            Some((stop_tx, mut done_rx)) => {
                if let Some(tx) = stop_tx {
                    let _ = tx.send(());
                }
                let _ = done_rx.wait_for(|&finished| finished).await;
            }
            None => info!("StopWorker for '{worker_id}': worker already stopped"),
        }
        Ok(Response::new(StopWorkerResponse {
            error: String::new(),
        }))
    }
}

/// Running external worker pool server that spawns child processes per `StartWorker`.
pub struct ProcessWorkerPool {
    addr: SocketAddr,
    registry: SharedRegistry,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server: Option<JoinHandle<Result<(), transport::Error>>>,
}

impl ProcessWorkerPool {
    /// Binds `bind_addr` and starts serving `BeamFnExternalWorkerPool`.
    pub async fn start(
        bind_addr: SocketAddr,
        container_executable: PathBuf,
        work_root: PathBuf,
    ) -> Result<Self, WorkerPoolError> {
        let listener =
            TcpListener::bind(bind_addr)
                .await
                .map_err(|source| WorkerPoolError::Bind {
                    addr: bind_addr,
                    source,
                })?;
        let addr = listener
            .local_addr()
            .map_err(|source| WorkerPoolError::Bind {
                addr: bind_addr,
                source,
            })?;
        info!(
            "External worker pool listening on {addr} (executable: {})",
            container_executable.display()
        );

        let registry = SharedRegistry::default();
        let service = BeamFnExternalWorkerPoolServer::new(ProcessWorkerPoolService {
            container_executable,
            work_root,
            registry: Arc::clone(&registry),
            next_generation: AtomicU64::new(1),
        });
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        Ok(Self {
            addr,
            registry,
            shutdown_tx: Some(shutdown_tx),
            server: Some(server),
        })
    }

    /// Returns the `host:port` endpoint string for `ExternalPayload`.
    pub fn endpoint(&self) -> String {
        self.addr.to_string()
    }

    /// Returns the number of currently active child workers.
    pub fn active_workers(&self) -> usize {
        lock_registry(&self.registry).workers.len()
    }

    /// Runs the pool until SIGINT/SIGTERM or server failure, then stops and reaps all workers.
    pub async fn serve_until_shutdown(mut self) -> Result<(), WorkerPoolError> {
        let result = match self.server.take() {
            Some(mut handle) => {
                let shutdown = wait_for_signal();
                tokio::pin!(shutdown);
                tokio::select! {
                    joined = &mut handle => map_server_join(joined),
                    () = &mut shutdown => {
                        info!("Shutdown signal received; stopping external worker pool");
                        self.signal_listener_shutdown();
                        let dones = self.signal_workers_stop();
                        let server_res = map_server_join(handle.await);
                        await_workers(dones).await;
                        server_res
                    }
                }
            }
            None => Ok(()),
        };
        let dones = self.signal_workers_stop();
        await_workers(dones).await;
        result
    }

    /// Stops all active child workers, awaits their cleanup, and shuts down the gRPC listener.
    pub async fn stop(&mut self) {
        self.signal_listener_shutdown();
        let dones = self.signal_workers_stop();
        if let Some(server) = self.server.take() {
            let _ = server.await;
        }
        await_workers(dones).await;
    }

    fn signal_listener_shutdown(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }

    fn signal_workers_stop(&self) -> Vec<watch::Receiver<bool>> {
        let (stops, dones) = lock_registry(&self.registry).begin_shutdown();
        stops.into_iter().for_each(|tx| {
            let _ = tx.send(());
        });
        dones
    }
}

impl Drop for ProcessWorkerPool {
    fn drop(&mut self) {
        let _ = self.signal_workers_stop();
        self.signal_listener_shutdown();
    }
}

async fn await_workers(dones: Vec<watch::Receiver<bool>>) {
    for mut done in dones {
        let _ = done.wait_for(|&finished| finished).await;
    }
}

fn map_server_join(
    joined: Result<Result<(), transport::Error>, JoinError>,
) -> Result<(), WorkerPoolError> {
    match joined {
        Ok(res) => res.map_err(WorkerPoolError::Serve),
        Err(err) if err.is_panic() => Err(WorkerPoolError::ServerPanicked(err.to_string())),
        Err(_) => Ok(()),
    }
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        match sigterm.as_mut() {
            Some(term) => {
                tokio::select! {
                    _ = signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            None => {
                let _ = signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = signal::ctrl_c().await;
    }
}
