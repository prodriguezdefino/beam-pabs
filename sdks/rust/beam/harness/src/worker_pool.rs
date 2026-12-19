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

//! Generic and process-spawning `BeamFnExternalWorkerPool` servers.
//!
//! [`ExternalWorkerPool`] implements the `BeamFnExternalWorkerPool` gRPC service and manages
//! worker slot reservation, generation-guarded cleanup, and graceful shutdown for any
//! [`WorkerLauncher`]. [`ProcessWorkerPool`] pairs it with a child-process launcher for
//! `boot --worker_pool`, spawning the container `boot` executable per `StartWorker` and removing
//! each worker's staging directory on exit or `StopWorker`.

use std::collections::HashMap;
use std::future::Future;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use thiserror::Error;
use tokio::fs;
use tokio::net::TcpListener;
use tokio::process::Command;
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

/// Errors returned while binding or running an [`ExternalWorkerPool`].
#[derive(Error, Debug)]
pub enum WorkerPoolError {
    #[error("Failed to bind worker pool listener on {addr}: {source}")]
    Bind { addr: SocketAddr, source: io::Error },
    #[error("Worker pool gRPC server failed: {0}")]
    Serve(#[from] transport::Error),
    #[error("Worker pool gRPC server task panicked: {0}")]
    ServerPanicked(String),
}

/// Validated worker identity and runner endpoints extracted from a [`StartWorkerRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerEndpoints {
    /// Unique worker ID assigned by the runner.
    pub worker_id: String,
    /// Control API endpoint URL.
    pub control_endpoint: String,
    /// Optional logging API endpoint URL.
    pub logging_endpoint: Option<String>,
    /// Optional artifact retrieval API endpoint URL.
    pub artifact_endpoint: Option<String>,
    /// Optional provision API endpoint URL.
    pub provision_endpoint: Option<String>,
}

/// Strategy that validates `StartWorker` requests and drives each launched worker.
pub trait WorkerLauncher: Send + Sync + 'static {
    /// Prepared launch state constructed before reserving the worker slot.
    type Prepared: Send + 'static;

    /// Validates `request` and returns `(worker_id, prepared)` before slot reservation.
    fn prepare(&self, request: StartWorkerRequest) -> Result<(String, Self::Prepared), String>;

    /// Launches a worker after its slot is reserved.
    ///
    /// The returned future drives the worker until it exits on its own or `stop_rx` resolves,
    /// including any cleanup that must finish before `StopWorker` returns. Returning `Err` fails
    /// `StartWorker` immediately and releases the reserved slot.
    fn launch(
        &self,
        worker_id: &str,
        prepared: Self::Prepared,
        stop_rx: oneshot::Receiver<()>,
    ) -> Result<Pin<Box<dyn Future<Output = ()> + Send>>, String>;
}

struct RunningWorker {
    generation: u64,
    stop: Option<oneshot::Sender<()>>,
    done: watch::Receiver<bool>,
}

struct WorkerRegistry {
    accepting: bool,
    next_generation: u64,
    workers: HashMap<String, RunningWorker>,
}

impl Default for WorkerRegistry {
    fn default() -> Self {
        Self {
            accepting: true,
            next_generation: 0,
            workers: HashMap::new(),
        }
    }
}

impl WorkerRegistry {
    fn reserve(
        &mut self,
        worker_id: &str,
        stop: oneshot::Sender<()>,
        done: watch::Receiver<bool>,
    ) -> Result<u64, String> {
        if !self.accepting {
            return Err("Worker pool is shutting down".to_string());
        }
        if self.workers.contains_key(worker_id) {
            return Err(format!("Worker '{worker_id}' is already running"));
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.workers.insert(
            worker_id.to_string(),
            RunningWorker {
                generation,
                stop: Some(stop),
                done,
            },
        );
        Ok(generation)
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

/// Removes a worker slot (guarded by generation) and signals waiters on exit, cancel, or panic.
struct WorkerCleanup {
    registry: SharedRegistry,
    worker_id: String,
    generation: u64,
    done_tx: watch::Sender<bool>,
}

impl Drop for WorkerCleanup {
    fn drop(&mut self) {
        lock_registry(&self.registry).remove_if_generation(&self.worker_id, self.generation);
        let _ = self.done_tx.send(true);
    }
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

/// Validates a `StartWorkerRequest` and extracts trimmed runner endpoint URLs.
pub fn parse_worker_endpoints(req: &StartWorkerRequest) -> Result<WorkerEndpoints, String> {
    if req.worker_id.trim().is_empty() || req.worker_id != req.worker_id.trim() {
        return Err(
            "StartWorkerRequest requires a non-empty worker_id without surrounding whitespace"
                .to_string(),
        );
    }
    let Some(control_endpoint) = non_empty_url(&req.control_endpoint) else {
        return Err(format!(
            "Missing control_endpoint for worker '{}'",
            req.worker_id
        ));
    };
    Ok(WorkerEndpoints {
        worker_id: req.worker_id.clone(),
        control_endpoint: control_endpoint.to_string(),
        logging_endpoint: non_empty_url(&req.logging_endpoint).map(str::to_string),
        artifact_endpoint: non_empty_url(&req.artifact_endpoint).map(str::to_string),
        provision_endpoint: non_empty_url(&req.provision_endpoint).map(str::to_string),
    })
}

/// Builds the CLI flags forwarded from a `StartWorkerRequest` to the child `boot` process.
pub fn child_boot_args(req: &StartWorkerRequest) -> Result<Vec<String>, String> {
    let endpoints = parse_worker_endpoints(req)?;
    let descriptors = [
        &req.control_endpoint,
        &req.logging_endpoint,
        &req.artifact_endpoint,
        &req.provision_endpoint,
    ];
    if descriptors.into_iter().any(has_auth) {
        return Err("Secure runner endpoints are not supported by the worker pool".to_string());
    }

    let required = [
        format!("--id={}", endpoints.worker_id),
        format!("--control_endpoint={}", endpoints.control_endpoint),
    ];
    let optional = [
        ("logging_endpoint", endpoints.logging_endpoint),
        ("artifact_endpoint", endpoints.artifact_endpoint),
        ("provision_endpoint", endpoints.provision_endpoint),
    ]
    .into_iter()
    .filter_map(|(flag, endpoint)| endpoint.map(|url| format!("--{flag}={url}")));

    Ok(required.into_iter().chain(optional).collect())
}

struct WorkerPoolService<L> {
    launcher: L,
    registry: SharedRegistry,
}

#[async_trait]
impl<L: WorkerLauncher> BeamFnExternalWorkerPool for WorkerPoolService<L> {
    async fn start_worker(
        &self,
        request: Request<StartWorkerRequest>,
    ) -> Result<Response<StartWorkerResponse>, Status> {
        let (worker_id, prepared) = match self.launcher.prepare(request.into_inner()) {
            Ok(ready) => ready,
            Err(message) => return Ok(start_error(message)),
        };

        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let (done_tx, done_rx) = watch::channel(false);

        // Reserve the slot before launching so concurrent duplicate starts cannot race and
        // launch/spawn never runs while holding the mutex.
        let generation = match lock_registry(&self.registry).reserve(&worker_id, stop_tx, done_rx) {
            Ok(generation) => generation,
            Err(message) => return Ok(start_error(message)),
        };

        let cleanup = WorkerCleanup {
            registry: Arc::clone(&self.registry),
            worker_id: worker_id.clone(),
            generation,
            done_tx,
        };

        let task = match self.launcher.launch(&worker_id, prepared, stop_rx) {
            Ok(task) => task,
            Err(message) => {
                drop(cleanup);
                return Ok(start_error(message));
            }
        };

        tokio::spawn(async move {
            let _cleanup = cleanup;
            task.await;
        });

        Ok(Response::new(StartWorkerResponse {
            error: String::new(),
        }))
    }

    async fn stop_worker(
        &self,
        request: Request<StopWorkerRequest>,
    ) -> Result<Response<StopWorkerResponse>, Status> {
        let worker_id = request.into_inner().worker_id;
        // Keep the slot until the task unwinds so concurrent StopWorker calls wait and
        // duplicate StartWorker calls fail.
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

/// Running `BeamFnExternalWorkerPool` gRPC server backed by a [`WorkerLauncher`].
///
/// Dropping the handle signals shutdown and cancels active workers without awaiting exit; call
/// [`stop`](Self::stop) or [`serve_until_shutdown`](Self::serve_until_shutdown) to wait for
/// cleanup.
pub struct ExternalWorkerPool {
    addr: SocketAddr,
    endpoint: String,
    registry: SharedRegistry,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server: Option<JoinHandle<Result<(), transport::Error>>>,
}

impl ExternalWorkerPool {
    /// Binds `bind_addr` and starts serving `BeamFnExternalWorkerPool` using `launcher`.
    pub async fn start<L: WorkerLauncher>(
        bind_addr: SocketAddr,
        launcher: L,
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
        let endpoint = addr.to_string();

        let registry = SharedRegistry::default();
        let service = BeamFnExternalWorkerPoolServer::new(WorkerPoolService {
            launcher,
            registry: Arc::clone(&registry),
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
            endpoint,
            registry,
            shutdown_tx: Some(shutdown_tx),
            server: Some(server),
        })
    }

    /// Returns the `host:port` endpoint string for `ExternalPayload`.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Returns the bound TCP port.
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Returns the number of currently active workers.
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

    /// Stops all active workers, awaits their cleanup, and shuts down the gRPC listener.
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
        for tx in stops {
            let _ = tx.send(());
        }
        dones
    }
}

impl Drop for ExternalWorkerPool {
    fn drop(&mut self) {
        let _ = self.signal_workers_stop();
        self.signal_listener_shutdown();
    }
}

struct ProcessLauncher {
    container_executable: PathBuf,
    work_root: PathBuf,
}

impl WorkerLauncher for ProcessLauncher {
    type Prepared = Vec<String>;

    fn prepare(&self, request: StartWorkerRequest) -> Result<(String, Self::Prepared), String> {
        let args = child_boot_args(&request)?;
        Ok((request.worker_id, args))
    }

    fn launch(
        &self,
        worker_id: &str,
        args: Self::Prepared,
        stop_rx: oneshot::Receiver<()>,
    ) -> Result<Pin<Box<dyn Future<Output = ()> + Send>>, String> {
        let mut child = Command::new(&self.container_executable)
            .args(&args)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                format!(
                    "Failed to spawn '{}' for worker '{worker_id}': {e}",
                    self.container_executable.display()
                )
            })?;

        info!(
            "Spawned worker '{worker_id}' using {}",
            self.container_executable.display()
        );
        let worker_id = worker_id.to_string();
        let work_dir = worker_dir(&self.work_root, Some(&worker_id));
        Ok(Box::pin(async move {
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
        }))
    }
}

/// Running external worker pool server that spawns child processes per `StartWorker`.
pub struct ProcessWorkerPool {
    inner: ExternalWorkerPool,
}

impl ProcessWorkerPool {
    /// Binds `bind_addr` and starts serving `BeamFnExternalWorkerPool`.
    pub async fn start(
        bind_addr: SocketAddr,
        container_executable: PathBuf,
        work_root: PathBuf,
    ) -> Result<Self, WorkerPoolError> {
        let executable_display = container_executable.display().to_string();
        let inner = ExternalWorkerPool::start(
            bind_addr,
            ProcessLauncher {
                container_executable,
                work_root,
            },
        )
        .await?;
        info!(
            "External worker pool listening on {} (executable: {executable_display})",
            inner.endpoint()
        );
        Ok(Self { inner })
    }

    /// Returns the `host:port` endpoint string for `ExternalPayload`.
    pub fn endpoint(&self) -> String {
        self.inner.endpoint().to_string()
    }

    /// Returns the number of currently active child workers.
    pub fn active_workers(&self) -> usize {
        self.inner.active_workers()
    }

    /// Runs the pool until SIGINT/SIGTERM or server failure, then stops and reaps all workers.
    pub async fn serve_until_shutdown(self) -> Result<(), WorkerPoolError> {
        self.inner.serve_until_shutdown().await
    }

    /// Stops all active child workers, awaits their cleanup, and shuts down the gRPC listener.
    pub async fn stop(&mut self) {
        self.inner.stop().await;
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
