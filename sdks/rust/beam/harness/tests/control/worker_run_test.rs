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

//! End-to-end tests of `Worker::run` against an in-process mock runner: endpoint
//! resolution, the worker identity it presents, connection retries, and shutdown when the
//! runner hangs up. Also `beam::runners::run` in worker mode, which selects `WorkerRunner`.

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{Notify, mpsc};
use tokio_stream::Stream;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};

use beam::options::{HarnessOptions, PipelineOptions};
use beam::pipeline::Pipeline;
use beam::runners::{JobState, PipelineResult, RunnerError};
use beam_harness::bundle_processor::{ExecutionSampler, set_element_processing_timeout};
use beam_harness::worker::{Worker, WorkerError};
use beam_model::fn_execution::beam_fn_control_server::{BeamFnControl, BeamFnControlServer};
use beam_model::fn_execution::beam_fn_data_server::{BeamFnData, BeamFnDataServer};
use beam_model::fn_execution::beam_fn_logging_server::{BeamFnLogging, BeamFnLoggingServer};
use beam_model::fn_execution::provision_service_server::{
    ProvisionService, ProvisionServiceServer,
};
use beam_model::fn_execution::{
    Elements, GetProcessBundleDescriptorRequest, GetProvisionInfoRequest, GetProvisionInfoResponse,
    InstructionRequest, InstructionResponse, LogControl, ProcessBundleDescriptor,
    ProcessBundleRequest, ProvisionInfo, RegisterRequest, RemoteGrpcPort, elements,
    instruction_request, log_entry,
};
use beam_model::pipeline::ApiServiceDescriptor;

use crate::common;
use common::{SINK_ID, SOURCE_ID, STAGE_ID, identity_handlers, linear_descriptor, within};

/// Id of the `Register` instruction the mock runner sends.
const REGISTER_ID: &str = "register-1";

/// A server-streaming reply.
type Replies<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Runner-side senders of streams the mock keeps open until the server stops.
type OpenStreams<T> = Arc<Mutex<Vec<mpsc::Sender<Result<T, Status>>>>>;

/// What the mock runner saw, shared between the services and the test.
#[derive(Clone, Default)]
struct Recorder {
    /// `worker_id` metadata of each call, per service.
    provision_ids: Arc<Mutex<Vec<String>>>,
    control_ids: Arc<Mutex<Vec<String>>>,
    data_ids: Arc<Mutex<Vec<String>>>,
    /// `data_stream_id` header of each `BeamFnData` call (`None` when omitted).
    data_stream_ids: Arc<Mutex<Vec<Option<String>>>>,
    logging_ids: Arc<Mutex<Vec<String>>>,
    /// When each logging call arrived.
    logging_calls: Arc<Mutex<Vec<Instant>>>,
    /// The worker's answer to the `Register` instruction.
    register_response: Arc<Mutex<Option<InstructionResponse>>>,
    /// The worker's answers to each `ProcessBundle` instruction.
    bundle_responses: Arc<Mutex<Vec<InstructionResponse>>>,
    /// Signalled when a logging stream opens.
    logging_connected: Arc<Notify>,
}

impl Recorder {
    fn ids(list: &Mutex<Vec<String>>) -> Vec<String> {
        list.lock().expect("recorder lock").clone()
    }
}

/// An in-process runner serving provision, control, data and logging. Control sends one
/// `Register` with `register`, runs each `(instruction_id, descriptor_id)` in `bundles`,
/// then hangs up unless `hold_control` is set.
#[derive(Clone, Default)]
struct MockRunner {
    rec: Recorder,
    provision_info: ProvisionInfo,
    register: RegisterRequest,
    /// Bundles to execute after `Register`: `(instruction_id, descriptor_id)`.
    bundles: Vec<(String, String)>,
    /// How many more data calls to reject as unavailable.
    data_rejections: Arc<AtomicUsize>,
    /// How many accepted data streams to hang up immediately without sending `is_last`.
    data_hangups: Arc<AtomicUsize>,
    /// Rejects every logging call as unavailable.
    reject_logging: bool,
    /// Keeps the control stream open after `Register` and `bundles`, so the worker keeps running.
    hold_control: bool,
    open_control: OpenStreams<InstructionRequest>,
    open_data: OpenStreams<Elements>,
    open_logging: OpenStreams<LogControl>,
}

fn decrement_counter(counter: &AtomicUsize) -> bool {
    counter
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
        .is_ok()
}

fn record_worker_id<T>(list: &Mutex<Vec<String>>, request: &Request<T>) {
    let id = request
        .metadata()
        .get("worker_id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("<missing>")
        .to_string();
    list.lock().expect("recorder lock").push(id);
}

#[tonic::async_trait]
impl ProvisionService for MockRunner {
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
impl BeamFnControl for MockRunner {
    type ControlStream = Replies<InstructionRequest>;

    async fn control(
        &self,
        request: Request<Streaming<InstructionResponse>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        record_worker_id(&self.rec.control_ids, &request);
        let mut responses = request.into_inner();
        let register_response = Arc::clone(&self.rec.register_response);
        let bundle_responses = Arc::clone(&self.rec.bundle_responses);
        let register = self.register.clone();
        let bundles = self.bundles.clone();
        let (hold_control, open_control) = (self.hold_control, Arc::clone(&self.open_control));
        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(async move {
            let register = InstructionRequest {
                instruction_id: REGISTER_ID.to_string(),
                request: Some(instruction_request::Request::Register(register)),
            };
            if tx.send(Ok(register)).await.is_err() {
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
            if hold_control {
                open_control.lock().expect("open control lock").push(tx);
            }
            // Otherwise dropping `tx` here ends the stream: the runner hangs up.
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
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
impl BeamFnData for MockRunner {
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
            for (inst_id, _) in &self.bundles {
                let _ = tx
                    .send(Ok(Elements {
                        data: vec![elements::Data {
                            instruction_id: inst_id.clone(),
                            transform_id: SOURCE_ID.to_string(),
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
impl BeamFnLogging for MockRunner {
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
        if self.reject_logging {
            return Err(Status::unavailable("the mock runner rejects logging"));
        }
        let mut inbound = request.into_inner();
        tokio::spawn(async move { while let Ok(Some(_)) = inbound.message().await {} });
        let (tx, rx) = mpsc::channel(1);
        self.open_logging
            .lock()
            .expect("open logging lock")
            .push(tx);
        self.rec.logging_connected.notify_one();
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

/// Binds a local port, returning the listener and its `host:port` address.
async fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("should bind local port");
    let addr = listener
        .local_addr()
        .expect("should get address")
        .to_string();
    (listener, addr)
}

/// Serves every mock service of `runner` on `listener`.
async fn run_server(listener: TcpListener, runner: MockRunner) {
    tonic::transport::Server::builder()
        .add_service(ProvisionServiceServer::new(runner.clone()))
        .add_service(BeamFnControlServer::new(runner.clone()))
        .add_service(BeamFnDataServer::new(runner.clone()))
        .add_service(BeamFnLoggingServer::new(runner))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await
        .expect("mock runner failed");
}

/// Serves every mock service of `runner` on `listener` until the task is aborted.
fn serve(listener: TcpListener, runner: MockRunner) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run_server(listener, runner))
}

/// Serves only `ProvisionService` and `BeamFnControl` (no `BeamFnData`), matching runners
/// like Flink and Spark that host data on a separate gRPC server.
fn serve_control_only(listener: TcpListener, runner: MockRunner) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ProvisionServiceServer::new(runner.clone()))
            .add_service(BeamFnControlServer::new(runner))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("control-only mock failed");
    })
}

/// Serves only `BeamFnData` on `listener`.
fn serve_data_only(listener: TcpListener, runner: MockRunner) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(BeamFnDataServer::new(runner))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("data-only mock failed");
    })
}

/// Builds a linear descriptor whose source and sink `RemoteGrpcPort`s point at `data_addr`.
fn linear_descriptor_at(id: &str, data_addr: &str) -> ProcessBundleDescriptor {
    let mut desc = linear_descriptor(id);
    for port_id in [SOURCE_ID, SINK_ID] {
        let spec = desc
            .transforms
            .get_mut(port_id)
            .expect("port transform")
            .spec
            .as_mut()
            .expect("port spec");
        let mut port = RemoteGrpcPort::decode(spec.payload.as_slice()).expect("port payload");
        port.api_service_descriptor = descriptor(data_addr);
        spec.payload = port.encode_to_vec();
    }
    desc
}

fn descriptor(addr: &str) -> Option<ApiServiceDescriptor> {
    Some(ApiServiceDescriptor {
        url: addr.to_string(),
        ..Default::default()
    })
}

fn worker(args: HarnessOptions) -> Worker {
    Worker::new(args).with_handlers(identity_handlers(&[STAGE_ID]))
}

/// The worker must fail before contacting the runner.
#[tokio::test]
async fn a_worker_without_an_id_is_rejected() {
    let (listener, addr) = listen().await;
    let runner = MockRunner::default();
    let rec = runner.rec.clone();
    let server = serve(listener, runner);

    let result = within(
        "the worker to reject its arguments",
        worker(HarnessOptions {
            control_endpoint: Some(addr),
            ..Default::default()
        })
        .run(),
    )
    .await;

    match result {
        Err(WorkerError::MissingWorkerId) => {}
        other => panic!("expected WorkerError::MissingWorkerId, got {other:?}"),
    }
    assert!(Recorder::ids(&rec.control_ids).is_empty());
    server.abort();
}

/// The worker sends its id on every stream, and `--logging_endpoint` overrides provisioning.
#[tokio::test]
async fn endpoints_are_resolved_from_provisioning_when_no_control_endpoint_is_given() {
    let (runner_listener, runner_addr) = listen().await;
    let (flag_logging_listener, flag_logging_addr) = listen().await;

    let runner = MockRunner {
        provision_info: ProvisionInfo {
            control_endpoint: descriptor(&runner_addr),
            logging_endpoint: descriptor(&runner_addr),
            ..Default::default()
        },
        register: RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor("desc_prov")],
        },
        bundles: vec![("bundle_prov".to_string(), "desc_prov".to_string())],
        ..Default::default()
    };
    let rec = runner.rec.clone();
    let flag_logging = MockRunner::default();
    let flag_logging_rec = flag_logging.rec.clone();
    let servers = [
        serve(runner_listener, runner),
        serve(flag_logging_listener, flag_logging),
    ];

    let result = within(
        "the worker to run until the runner hangs up",
        worker(HarnessOptions {
            id: Some("worker-provisioned".to_string()),
            provision_endpoint: Some(runner_addr),
            logging_endpoint: Some(flag_logging_addr),
            ..Default::default()
        })
        .run(),
    )
    .await;
    assert!(result.is_ok(), "{result:?}");

    let expected = vec!["worker-provisioned".to_string()];
    assert_eq!(Recorder::ids(&rec.provision_ids), expected);
    assert_eq!(Recorder::ids(&rec.control_ids), expected);
    assert_eq!(Recorder::ids(&rec.data_ids), expected);

    within(
        "the logging stream to the flag's endpoint",
        flag_logging_rec.logging_connected.notified(),
    )
    .await;
    assert_eq!(Recorder::ids(&flag_logging_rec.logging_ids), expected);
    assert!(
        Recorder::ids(&rec.logging_ids).is_empty(),
        "the provisioned logging endpoint is overridden by the flag"
    );

    servers.iter().for_each(tokio::task::JoinHandle::abort);
}

/// The worker answers what it was sent, then `run` returns `Ok` instead of hanging.
#[tokio::test]
async fn a_closed_control_stream_shuts_the_worker_down_cleanly() {
    let (listener, addr) = listen().await;
    let runner = MockRunner {
        register: RegisterRequest {
            process_bundle_descriptor: vec![
                linear_descriptor("desc_a"),
                linear_descriptor("desc_b"),
            ],
        },
        ..Default::default()
    };
    let rec = runner.rec.clone();
    let server = serve(listener, runner);

    let worker = worker(HarnessOptions {
        id: Some("worker-closing".to_string()),
        control_endpoint: Some(addr),
        ..Default::default()
    });
    let result = within(
        "the worker to shut down after the control stream closes",
        worker.run(),
    )
    .await;
    assert!(result.is_ok(), "{result:?}");

    let response = rec
        .register_response
        .lock()
        .expect("recorder lock")
        .clone()
        .expect("the worker answers the Register instruction");
    assert_eq!(response.instruction_id, REGISTER_ID);
    assert!(response.error.is_empty(), "{}", response.error);
    assert_eq!(
        Recorder::ids(&rec.control_ids),
        vec!["worker-closing".to_string()]
    );
    assert_eq!(worker.metrics().descriptors_count(), 2);
    server.abort();
}

/// When a data stream hangs up mid-bundle, that bundle fails and the next bundle opens a
/// fresh data stream and succeeds.
#[tokio::test]
async fn a_closed_data_stream_fails_its_bundle_and_reconnects_for_the_next() {
    let (listener, addr) = listen().await;
    let runner = MockRunner {
        register: RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor("desc_reconnect")],
        },
        bundles: vec![
            ("bundle_1".to_string(), "desc_reconnect".to_string()),
            ("bundle_2".to_string(), "desc_reconnect".to_string()),
        ],
        data_hangups: Arc::new(AtomicUsize::new(1)),
        ..Default::default()
    };
    let rec = runner.rec.clone();
    let server = serve(listener, runner);

    let result = within(
        "the worker to fail bundle 1 and reconnect for bundle 2",
        worker(HarnessOptions {
            id: Some("worker-data-closed".to_string()),
            control_endpoint: Some(addr),
            ..Default::default()
        })
        .run(),
    )
    .await;
    assert!(result.is_ok(), "{result:?}");

    let responses = rec.bundle_responses.lock().expect("recorder lock").clone();
    assert_eq!(responses.len(), 2);
    assert!(
        !responses[0].error.is_empty(),
        "bundle 1 must fail when its data stream hangs up"
    );
    assert!(
        responses[1].error.is_empty(),
        "bundle 2 must succeed after reconnecting: {}",
        responses[1].error
    );
    assert_eq!(Recorder::ids(&rec.data_ids).len(), 2);
    server.abort();
}

/// Portable runners can host `BeamFnControl` and `BeamFnData` on distinct ports and leave
/// `ProcessBundleRequest.data_stream_id` empty. The worker dials the descriptor's
/// `RemoteGrpcPort` URL lazily without sending a `data_stream_id` metadata header.
#[tokio::test]
async fn separate_control_and_data_servers_with_empty_data_stream_id() {
    let (control_listener, control_addr) = listen().await;
    let (data_listener, data_addr) = listen().await;

    let bundles = vec![
        ("bundle_a".to_string(), "desc_split".to_string()),
        ("bundle_b".to_string(), "desc_split".to_string()),
    ];
    let control = MockRunner {
        register: RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor_at("desc_split", &data_addr)],
        },
        bundles: bundles.clone(),
        ..Default::default()
    };
    let data = MockRunner {
        bundles,
        ..Default::default()
    };
    let control_rec = control.rec.clone();
    let data_rec = data.rec.clone();
    let servers = [
        serve_control_only(control_listener, control),
        serve_data_only(data_listener, data),
    ];

    let result = within(
        "worker on separate control and data servers",
        worker(HarnessOptions {
            id: Some("worker-flink".to_string()),
            control_endpoint: Some(control_addr),
            ..Default::default()
        })
        .run(),
    )
    .await;
    assert!(result.is_ok(), "{result:?}");

    let responses = control_rec
        .bundle_responses
        .lock()
        .expect("recorder lock")
        .clone();
    assert_eq!(responses.len(), 2);
    assert!(
        responses.iter().all(|resp| resp.error.is_empty()),
        "{responses:?}"
    );
    assert_eq!(
        Recorder::ids(&data_rec.data_ids),
        vec!["worker-flink".to_string()],
        "both bundles must reuse one data stream on the RemoteGrpcPort endpoint"
    );
    assert_eq!(
        *data_rec.data_stream_ids.lock().expect("recorder lock"),
        vec![None],
        "empty data_stream_id must not attach a data_stream_id metadata header"
    );
    servers.iter().for_each(tokio::task::JoinHandle::abort);
}

#[tokio::test]
async fn endpoints_that_come_up_late_are_still_reached() {
    // Hold the port bound so no other process can take it; listen once the runner starts.
    let socket = TcpSocket::new_v4().expect("should create a socket");
    socket
        .bind(([127, 0, 0, 1], 0).into())
        .expect("should bind local port");
    let addr = socket.local_addr().expect("should get address").to_string();
    let runner = MockRunner {
        register: RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor("desc_late")],
        },
        bundles: vec![("bundle_late".to_string(), "desc_late".to_string())],
        data_rejections: Arc::new(AtomicUsize::new(2)),
        ..Default::default()
    };
    let rec = runner.rec.clone();
    let server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let listener = socket
            .listen(1024)
            .expect("should listen on the bound port");
        run_server(listener, runner).await;
    });

    let result = within(
        "the worker to reach the late runner",
        worker(HarnessOptions {
            id: Some("worker-late".to_string()),
            control_endpoint: Some(addr),
            ..Default::default()
        })
        .run(),
    )
    .await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(Recorder::ids(&rec.control_ids).len(), 1);
    assert_eq!(
        Recorder::ids(&rec.data_ids).len(),
        3,
        "two rejected data calls, then one accepted"
    );
    server.abort();
}

/// A malformed endpoint fails to dial without I/O, so only the retry sleeps advance the
/// paused clock. A refused connection would let it auto-advance to the connect timeout.
#[tokio::test(start_paused = true)]
async fn control_dial_failures_are_retried_60_times_500ms_apart() {
    let started = tokio::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(120),
        worker(HarnessOptions {
            id: Some("worker-unreachable".to_string()),
            control_endpoint: Some("not a valid endpoint".to_string()),
            ..Default::default()
        })
        .run(),
    )
    .await
    .expect("the worker gives up instead of retrying forever");
    assert!(matches!(result, Err(WorkerError::Dial(_))), "{result:?}");
    assert_eq!(started.elapsed(), Duration::from_secs(30));
}

/// Runs on the real clock (about 5s): paused time would jump to gRPC timers during I/O.
#[tokio::test]
async fn a_data_stream_the_runner_keeps_rejecting_fails_after_20_retries() {
    let (listener, addr) = listen().await;
    let runner = MockRunner {
        register: RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor("desc_reject")],
        },
        bundles: vec![("bundle_reject".to_string(), "desc_reject".to_string())],
        data_rejections: Arc::new(AtomicUsize::new(usize::MAX)),
        ..Default::default()
    };
    let rec = runner.rec.clone();
    let server = serve(listener, runner);

    let result = tokio::time::timeout(
        Duration::from_secs(20),
        worker(HarnessOptions {
            id: Some("worker-rejected".to_string()),
            control_endpoint: Some(addr),
            ..Default::default()
        })
        .run(),
    )
    .await
    .expect("the worker gives up instead of retrying forever");
    assert!(result.is_ok(), "{result:?}");
    let responses = rec.bundle_responses.lock().expect("recorder lock").clone();
    assert_eq!(responses.len(), 1);
    assert!(
        responses[0].error.contains("not ready"),
        "expected unavailable rejection in bundle error, got: {}",
        responses[0].error
    );
    assert_eq!(
        Recorder::ids(&rec.data_ids).len(),
        21,
        "the first call and 20 retries"
    );
    server.abort();
}

#[tokio::test]
async fn a_rejected_logging_stream_reconnects_with_a_doubling_backoff() {
    let (listener, addr) = listen().await;
    let (logging_listener, logging_addr) = listen().await;
    let logging = MockRunner {
        reject_logging: true,
        ..Default::default()
    };
    let logging_rec = logging.rec.clone();
    let control = MockRunner {
        hold_control: true,
        ..Default::default()
    };
    let servers = [serve(listener, control), serve(logging_listener, logging)];

    // The worker keeps running, so it keeps its logging client. The process-wide logging
    // handle keeps only the first client set in the process, which may belong to another
    // test's worker.
    let worker = worker(HarnessOptions {
        id: Some("worker-logging".to_string()),
        control_endpoint: Some(addr),
        logging_endpoint: Some(logging_addr),
        ..Default::default()
    });
    let running = tokio::spawn(async move { worker.run().await });

    let calls = within("three logging calls", async {
        loop {
            let calls = logging_rec
                .logging_calls
                .lock()
                .expect("recorder lock")
                .clone();
            if calls.len() >= 3 {
                break calls;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let (first, second) = (calls[1] - calls[0], calls[2] - calls[1]);
    assert!(first >= Duration::from_millis(500), "first wait {first:?}");
    assert!(
        second >= Duration::from_secs(1),
        "second wait {second:?} should double"
    );
    running.abort();
    servers.iter().for_each(tokio::task::JoinHandle::abort);
}

/// Runs an empty pipeline through `beam::runners::run` as a worker with the harness `flags`.
/// The job options come from the snapshot of a driver started with `job_flags`.
async fn run_as_worker(flags: &[&str], job_flags: &[&str]) -> Result<PipelineResult, RunnerError> {
    static SNAPSHOTS: AtomicUsize = AtomicUsize::new(0);
    let driver = PipelineOptions::try_parse_from(["pipeline"].iter().chain(job_flags).copied())
        .expect("valid driver command line");
    let path = std::env::temp_dir().join(format!(
        "beam_worker_run_test_{}_{}.json",
        std::process::id(),
        SNAPSHOTS.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&path, driver.snapshot().expect("snapshot").encode()).expect("writable");
    let options_file = format!("--options_file={}", path.display());
    let args = ["pipeline", "--worker", &options_file]
        .into_iter()
        .chain(flags.iter().copied());
    let options = PipelineOptions::try_parse_from(args).expect("valid command line");
    beam::runners::run(&Pipeline::new(), &options).await
}

#[tokio::test]
async fn worker_flags_serve_the_pipeline_and_report_done_with_the_worker_id() {
    let (listener, addr) = listen().await;
    let runner = MockRunner::default();
    let rec = runner.rec.clone();
    let server = serve(listener, runner);

    let result = within(
        "the worker runner to finish",
        run_as_worker(
            &["--id=worker-runner", &format!("--control_endpoint={addr}")],
            &[],
        ),
    )
    .await
    .expect("a clean shutdown succeeds");

    assert_eq!(result, PipelineResult::new("worker-runner", JobState::Done));
    assert_eq!(
        Recorder::ids(&rec.control_ids),
        vec!["worker-runner".to_string()]
    );
    assert!(tracing::dispatcher::has_been_set(), "init_logging must run");
    server.abort();
}

#[tokio::test]
async fn a_worker_failure_is_an_execution_error_wrapping_the_worker_error() {
    let (listener, addr) = listen().await;
    let server = serve(listener, MockRunner::default());

    let result = within(
        "the worker runner to fail",
        run_as_worker(&[&format!("--control_endpoint={addr}")], &[]),
    )
    .await;

    let Err(RunnerError::Execution(source)) = result else {
        panic!("expected an execution error, got {result:?}");
    };
    match source.downcast_ref::<WorkerError>() {
        Some(WorkerError::MissingWorkerId) => {}
        other => panic!("expected WorkerError::MissingWorkerId, got {other:?}"),
    }
    server.abort();
}

/// Set in a child's environment to make it act out the timeout-wiring test.
const TIMEOUT_CHILD_ENV: &str = "BEAM_WORKER_RUNNER_TIMEOUT_CHILD";

/// The timeout is set once per process and fires by exiting it, so this runs in a child.
/// The child's own later 200ms timeout must lose to the 1 minute from the flag, so a
/// 3s stuck element (past the 2s a terminating worker waits) leaves it running.
#[test]
fn the_element_processing_timeout_flag_is_applied_before_serving() {
    const TEST: &str =
        "worker_run_test::the_element_processing_timeout_flag_is_applied_before_serving";
    if std::env::var_os(TIMEOUT_CHILD_ENV).is_some() {
        tokio::runtime::Runtime::new()
            .expect("tokio runtime")
            .block_on(async {
                let (listener, addr) = listen().await;
                let server = serve(listener, MockRunner::default());
                let flags = ["--id=worker-timeout", &format!("--control_endpoint={addr}")];
                let job_flags = ["--element_processing_timeout_minutes=1"];
                within(
                    "the worker runner to finish",
                    run_as_worker(&flags, &job_flags),
                )
                .await
                .expect("a clean shutdown succeeds");
                server.abort();
            });
        set_element_processing_timeout(Duration::from_millis(200));
        let sampler = ExecutionSampler::new("inst_stuck", Arc::from(["stuck".to_string()]));
        let previous = sampler.enter(0);
        std::thread::sleep(Duration::from_secs(3));
        sampler.exit(previous);
        return;
    }

    let exe = std::env::current_exe().expect("path of the running test binary");
    let mut child = std::process::Command::new(exe)
        .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
        .env(TIMEOUT_CHILD_ENV, "1")
        .spawn()
        .expect("spawn the child test process");
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll the child") {
            break status;
        }
        if Instant::now() >= deadline {
            // Best effort: the child may exit between the poll and the kill.
            let _ = child.kill();
            panic!("child still running after 30s; killed it");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(
        status.success(),
        "the 1 minute timeout must win, got {status}"
    );
}

#[tokio::test]
async fn missing_control_endpoint_in_provision_reports_incomplete_provision_info() {
    let (listener, addr) = listen().await;
    let runner = MockRunner::default();
    let server = serve(listener, runner);

    let result = within(
        "the worker to fail provision resolution",
        run_as_worker(
            &["--id=worker-1", &format!("--provision_endpoint={addr}")],
            &[],
        ),
    )
    .await;

    let Err(RunnerError::Execution(source)) = result else {
        panic!("expected an execution error, got {result:?}");
    };
    match source.downcast_ref::<WorkerError>() {
        Some(WorkerError::IncompleteProvisionInfo(msg)) => {
            assert!(msg.contains("control endpoint"), "{msg}");
        }
        other => panic!("expected IncompleteProvisionInfo, got {other:?}"),
    }
    server.abort();
}
