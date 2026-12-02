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

//! Shared in-process mock Fn API runner (`ProvisionService`, `BeamFnControl`, `BeamFnData`,
//! and `BeamFnLogging`) for worker harness and portable worker-pool tests.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use beam_model::fn_execution::beam_fn_control_server::{BeamFnControl, BeamFnControlServer};
use beam_model::fn_execution::beam_fn_data_server::{BeamFnData, BeamFnDataServer};
use beam_model::fn_execution::beam_fn_logging_server::{BeamFnLogging, BeamFnLoggingServer};
use beam_model::fn_execution::provision_service_server::{
    ProvisionService, ProvisionServiceServer,
};
use beam_model::fn_execution::{
    Elements, GetProcessBundleDescriptorRequest, GetProvisionInfoRequest, GetProvisionInfoResponse,
    InstructionRequest, InstructionResponse, LogControl, ProcessBundleDescriptor,
    ProcessBundleRequest, ProvisionInfo, RegisterRequest, elements, instruction_request, log_entry,
};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_stream::Stream;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};

/// Instruction ID of the `Register` instruction sent by [`ControlBehavior::Script`].
pub const REGISTER_ID: &str = "register-1";

/// Default data source transform ID used when emitting synthetic `is_last` data messages.
const DEFAULT_DATA_SOURCE_ID: &str = "data_source";

/// A server-streaming reply.
type Replies<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Runner-side senders kept alive until the mock server stops.
type OpenStreams<T> = Arc<Mutex<Vec<mpsc::Sender<Result<T, Status>>>>>;

/// Lifecycle event observed on `BeamFnControl` when using [`ControlBehavior::TrackEvents`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlEvent {
    Connected(String),
    Closed(String),
}

/// How [`MockFnApiRunner`] handles each incoming `BeamFnControl` stream.
#[derive(Clone)]
pub enum ControlBehavior {
    /// Closes the control stream immediately without sending any instructions.
    CloseImmediately,
    /// Sends one `Register` (id [`REGISTER_ID`]), then each `(instruction_id, descriptor_id)`
    /// in `bundles`, waiting for one response after each. Hangs up afterwards unless
    /// `hold_open` is set.
    Script {
        register: RegisterRequest,
        bundles: Vec<(String, String)>,
        hold_open: bool,
    },
    /// Drains inbound responses and keeps the control stream open until `close` is notified.
    WaitForClose(Arc<Notify>),
    /// Stays open until the worker closes the stream, emitting [`ControlEvent`]s.
    TrackEvents(mpsc::UnboundedSender<ControlEvent>),
}

impl Default for ControlBehavior {
    fn default() -> Self {
        Self::Script {
            register: RegisterRequest::default(),
            bundles: Vec::new(),
            hold_open: false,
        }
    }
}

/// How [`MockFnApiRunner`] handles each incoming `BeamFnLogging` stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LoggingBehavior {
    /// Accepts the stream, records incoming log messages, and stays open until EOF.
    #[default]
    Accept,
    /// Rejects every logging call with `Status::unavailable`.
    Reject,
    /// Accepts the stream and closes the server side immediately.
    CloseImmediately,
    /// Sleeps `Duration` before recording each incoming batch, then marks EOF on close.
    Delayed(Duration),
}

/// Recorded observations shared between [`MockFnApiRunner`] services and the test.
#[derive(Clone, Default)]
pub struct FnApiRecorder {
    pub provision_ids: Arc<Mutex<Vec<String>>>,
    pub control_ids: Arc<Mutex<Vec<String>>>,
    pub data_ids: Arc<Mutex<Vec<String>>>,
    pub data_stream_ids: Arc<Mutex<Vec<Option<String>>>>,
    pub logging_ids: Arc<Mutex<Vec<String>>>,
    pub logging_calls: Arc<Mutex<Vec<Instant>>>,
    pub log_messages: Arc<Mutex<Vec<String>>>,
    pub register_response: Arc<Mutex<Option<InstructionResponse>>>,
    pub bundle_responses: Arc<Mutex<Vec<InstructionResponse>>>,
    pub control_connected: Arc<Notify>,
    pub logging_connected: Arc<Notify>,
    pub saw_logging_eof: Arc<AtomicBool>,
}

impl FnApiRecorder {
    /// Snapshot of a recorded metadata ID list.
    pub fn ids(list: &Mutex<Vec<String>>) -> Vec<String> {
        list.lock().expect("recorder lock").clone()
    }

    /// Number of recorded log messages containing `text`.
    pub fn log_count(&self, text: &str) -> usize {
        self.log_messages
            .lock()
            .expect("log_messages lock")
            .iter()
            .filter(|message| message.contains(text))
            .count()
    }
}

/// Configurable in-process Fn API mock server serving provision, control, data, and logging.
#[derive(Clone)]
pub struct MockFnApiRunner {
    pub rec: FnApiRecorder,
    pub provision_info: ProvisionInfo,
    pub control: ControlBehavior,
    pub logging: LoggingBehavior,
    /// Transform ID for synthetic empty `is_last` data messages sent for scripted bundles.
    pub data_source_id: String,
    /// Bundles for which `BeamFnData` sends an empty `is_last: true` message.
    pub data_bundles: Vec<String>,
    /// How many more data calls to reject with `Status::unavailable`.
    pub data_rejections: Arc<AtomicUsize>,
    /// How many accepted data streams to hang up immediately without sending `is_last`.
    pub data_hangups: Arc<AtomicUsize>,
    open_control: OpenStreams<InstructionRequest>,
    open_data: OpenStreams<Elements>,
}

impl Default for MockFnApiRunner {
    fn default() -> Self {
        Self {
            rec: FnApiRecorder::default(),
            provision_info: ProvisionInfo::default(),
            control: ControlBehavior::default(),
            logging: LoggingBehavior::default(),
            data_source_id: DEFAULT_DATA_SOURCE_ID.to_string(),
            data_bundles: Vec::new(),
            data_rejections: Arc::new(AtomicUsize::new(0)),
            data_hangups: Arc::new(AtomicUsize::new(0)),
            open_control: OpenStreams::default(),
            open_data: OpenStreams::default(),
        }
    }
}

impl MockFnApiRunner {
    /// Sets the `BeamFnControl` behavior.
    pub fn with_control(mut self, control: ControlBehavior) -> Self {
        self.control = control;
        self
    }

    /// Sets the `BeamFnLogging` behavior.
    pub fn with_logging(mut self, logging: LoggingBehavior) -> Self {
        self.logging = logging;
        self
    }

    /// Configures scripted `Register` + `ProcessBundle` control and matching empty `is_last`
    /// data messages.
    pub fn with_script(
        mut self,
        register: RegisterRequest,
        bundles: Vec<(String, String)>,
    ) -> Self {
        self.data_bundles = bundles.iter().map(|(id, _)| id.clone()).collect();
        self.control = ControlBehavior::Script {
            register,
            bundles,
            hold_open: false,
        };
        self
    }

    /// Serves all four services (`Provision`, `Control`, `Data`, `Logging`) on `listener`.
    pub async fn run_all(self, listener: TcpListener) {
        tonic::transport::Server::builder()
            .add_service(ProvisionServiceServer::new(self.clone()))
            .add_service(BeamFnControlServer::new(self.clone()))
            .add_service(BeamFnDataServer::new(self.clone()))
            .add_service(BeamFnLoggingServer::new(self))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("mock Fn API runner failed");
    }

    /// Spawns [`Self::run_all`] on a background task.
    pub fn serve_all(self, listener: TcpListener) -> JoinHandle<()> {
        tokio::spawn(self.run_all(listener))
    }

    /// Serves only `ProvisionService` and `BeamFnControl` (no `BeamFnData`).
    pub fn serve_control_only(self, listener: TcpListener) -> JoinHandle<()> {
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(ProvisionServiceServer::new(self.clone()))
                .add_service(BeamFnControlServer::new(self))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("control-only mock failed");
        })
    }

    /// Serves only `BeamFnData`.
    pub fn serve_data_only(self, listener: TcpListener) -> JoinHandle<()> {
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(BeamFnDataServer::new(self))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("data-only mock failed");
        })
    }

    /// Serves only `BeamFnControl` and `BeamFnData`.
    pub fn serve_control_and_data(self, listener: TcpListener) -> JoinHandle<()> {
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(BeamFnControlServer::new(self.clone()))
                .add_service(BeamFnDataServer::new(self))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("control+data mock failed");
        })
    }

    /// Serves only `BeamFnControl` and `BeamFnLogging`.
    pub fn serve_control_and_logging(self, listener: TcpListener) -> JoinHandle<()> {
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(BeamFnControlServer::new(self.clone()))
                .add_service(BeamFnLoggingServer::new(self))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("control+logging mock failed");
        })
    }
}

/// Binds an ephemeral local TCP port, returning the listener and its `host:port` address.
pub async fn bind_local() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("should bind local port");
    let addr = listener
        .local_addr()
        .expect("should get address")
        .to_string();
    (listener, addr)
}

fn decrement_counter(counter: &AtomicUsize) -> bool {
    counter
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
        .is_ok()
}

fn worker_id<T>(request: &Request<T>) -> Option<String> {
    request
        .metadata()
        .get("worker_id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

fn record_worker_id<T>(list: &Mutex<Vec<String>>, request: &Request<T>) {
    let id = worker_id(request).unwrap_or_else(|| "<missing>".to_string());
    list.lock().expect("recorder lock").push(id);
}

#[tonic::async_trait]
impl ProvisionService for MockFnApiRunner {
    async fn get_provision_info(
        &self,
        request: Request<GetProvisionInfoRequest>,
    ) -> Result<Response<GetProvisionInfoResponse>, Status> {
        record_worker_id(&self.rec.provision_ids, &request);
        Ok(Response::new(GetProvisionInfoResponse {
            info: Some(self.provision_info.clone()),
        }))
    }
}

#[tonic::async_trait]
impl BeamFnControl for MockFnApiRunner {
    type ControlStream = Replies<InstructionRequest>;

    async fn control(
        &self,
        request: Request<Streaming<InstructionResponse>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        record_worker_id(&self.rec.control_ids, &request);
        let id = worker_id(&request).unwrap_or_default();
        self.rec.control_connected.notify_one();

        match &self.control {
            ControlBehavior::CloseImmediately => Ok(Response::new(Box::pin(tokio_stream::empty()))),
            ControlBehavior::WaitForClose(close) => {
                let mut responses = request.into_inner();
                tokio::spawn(async move { while let Ok(Some(_)) = responses.message().await {} });
                let (tx, rx) = mpsc::channel(1);
                let close = Arc::clone(close);
                tokio::spawn(async move {
                    close.notified().await;
                    drop(tx);
                });
                Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
            }
            ControlBehavior::TrackEvents(events) => {
                let mut responses = request.into_inner();
                let events = events.clone();
                let (tx, rx) = mpsc::channel(1);
                let _ = events.send(ControlEvent::Connected(id.clone()));
                tokio::spawn(async move {
                    while let Ok(Some(_)) = responses.message().await {}
                    drop(tx);
                    let _ = events.send(ControlEvent::Closed(id));
                });
                Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
            }
            ControlBehavior::Script {
                register,
                bundles,
                hold_open,
            } => {
                let mut responses = request.into_inner();
                let register_response = Arc::clone(&self.rec.register_response);
                let bundle_responses = Arc::clone(&self.rec.bundle_responses);
                let register = register.clone();
                let bundles = bundles.clone();
                let (hold_open, open_control) = (*hold_open, Arc::clone(&self.open_control));
                let (tx, rx) = mpsc::channel(4);
                tokio::spawn(async move {
                    let req = InstructionRequest {
                        instruction_id: REGISTER_ID.to_string(),
                        request: Some(instruction_request::Request::Register(register)),
                    };
                    if tx.send(Ok(req)).await.is_err() {
                        return;
                    }
                    if let Ok(Some(response)) = responses.message().await {
                        *register_response.lock().expect("recorder lock") = Some(response);
                    }
                    for (inst_id, desc_id) in bundles {
                        let req = InstructionRequest {
                            instruction_id: inst_id,
                            request: Some(instruction_request::Request::ProcessBundle(
                                ProcessBundleRequest {
                                    process_bundle_descriptor_id: desc_id,
                                    ..Default::default()
                                },
                            )),
                        };
                        if tx.send(Ok(req)).await.is_err() {
                            return;
                        }
                        if let Ok(Some(response)) = responses.message().await {
                            bundle_responses
                                .lock()
                                .expect("recorder lock")
                                .push(response);
                        }
                    }
                    if hold_open {
                        open_control.lock().expect("open control lock").push(tx);
                    }
                });
                Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
            }
        }
    }

    async fn get_process_bundle_descriptor(
        &self,
        _request: Request<GetProcessBundleDescriptorRequest>,
    ) -> Result<Response<ProcessBundleDescriptor>, Status> {
        Err(Status::unimplemented(
            "the mock runner registers no descriptors",
        ))
    }
}

#[tonic::async_trait]
impl BeamFnData for MockFnApiRunner {
    type DataStream = Replies<Elements>;

    async fn data(
        &self,
        request: Request<Streaming<Elements>>,
    ) -> Result<Response<Self::DataStream>, Status> {
        record_worker_id(&self.rec.data_ids, &request);
        let stream_id = request
            .metadata()
            .get("data_stream_id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        self.rec
            .data_stream_ids
            .lock()
            .expect("recorder lock")
            .push(stream_id);
        if decrement_counter(&self.data_rejections) {
            return Err(Status::unavailable("the mock runner is not ready"));
        }
        let mut inbound = request.into_inner();
        tokio::spawn(async move { while let Ok(Some(_)) = inbound.message().await {} });
        let (tx, rx) = mpsc::channel(8);
        if !decrement_counter(&self.data_hangups) {
            for inst_id in &self.data_bundles {
                let _ = tx
                    .send(Ok(Elements {
                        data: vec![elements::Data {
                            instruction_id: inst_id.clone(),
                            transform_id: self.data_source_id.clone(),
                            data: Vec::new(),
                            is_last: true,
                        }],
                        timers: Vec::new(),
                    }))
                    .await;
            }
            self.open_data.lock().expect("open data lock").push(tx);
        }
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

#[tonic::async_trait]
impl BeamFnLogging for MockFnApiRunner {
    type LoggingStream = Replies<LogControl>;

    async fn logging(
        &self,
        request: Request<Streaming<log_entry::List>>,
    ) -> Result<Response<Self::LoggingStream>, Status> {
        record_worker_id(&self.rec.logging_ids, &request);
        self.rec
            .logging_calls
            .lock()
            .expect("recorder lock")
            .push(Instant::now());
        if self.logging == LoggingBehavior::Reject {
            return Err(Status::unavailable("the mock runner rejects logging"));
        }
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(1);
        self.rec.logging_connected.notify_one();
        if self.logging == LoggingBehavior::CloseImmediately {
            drop(tx);
            return Ok(Response::new(Box::pin(ReceiverStream::new(rx))));
        }
        let messages = Arc::clone(&self.rec.log_messages);
        let saw_eof = Arc::clone(&self.rec.saw_logging_eof);
        let delay = match self.logging {
            LoggingBehavior::Delayed(d) => Some(d),
            LoggingBehavior::Accept
            | LoggingBehavior::Reject
            | LoggingBehavior::CloseImmediately => None,
        };
        tokio::spawn(async move {
            while let Ok(Some(batch)) = inbound.message().await {
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                messages
                    .lock()
                    .expect("log_messages lock")
                    .extend(batch.log_entries.into_iter().map(|entry| entry.message));
            }
            saw_eof.store(true, Ordering::SeqCst);
            drop(tx);
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}
