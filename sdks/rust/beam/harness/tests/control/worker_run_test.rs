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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::net::TcpSocket;

use beam::options::{HarnessOptions, PipelineOptions};
use beam::pipeline::Pipeline;
use beam::runners::{JobState, PipelineResult, RunnerError};
use beam_harness::bundle_processor::{ExecutionSampler, set_element_processing_timeout};
use beam_harness::worker::{Worker, WorkerError};
use beam_model::fn_execution::{
    ProcessBundleDescriptor, ProvisionInfo, RegisterRequest, RemoteGrpcPort,
};
use beam_model::pipeline::ApiServiceDescriptor;
use beam_test_utils::mock_fn_api::{
    ControlBehavior, FnApiRecorder as Recorder, LoggingBehavior, MockFnApiRunner as MockRunner,
    REGISTER_ID, bind_local as listen,
};

use crate::common;
use common::{SINK_ID, SOURCE_ID, STAGE_ID, identity_handlers, linear_descriptor, within};

fn runner_with_script(register: RegisterRequest, bundles: Vec<(String, String)>) -> MockRunner {
    let mut runner = MockRunner::default().with_script(register, bundles);
    runner.data_source_id = SOURCE_ID.to_string();
    runner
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
    let server = runner.serve_all(listener);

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

    let mut runner = runner_with_script(
        RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor("desc_prov")],
        },
        vec![("bundle_prov".to_string(), "desc_prov".to_string())],
    );
    runner.provision_info = ProvisionInfo {
        control_endpoint: descriptor(&runner_addr),
        logging_endpoint: descriptor(&runner_addr),
        ..Default::default()
    };
    let rec = runner.rec.clone();
    let flag_logging = MockRunner::default();
    let flag_logging_rec = flag_logging.rec.clone();
    let servers = [
        runner.serve_all(runner_listener),
        flag_logging.serve_all(flag_logging_listener),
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
    let runner = runner_with_script(
        RegisterRequest {
            process_bundle_descriptor: vec![
                linear_descriptor("desc_a"),
                linear_descriptor("desc_b"),
            ],
        },
        Vec::new(),
    );
    let rec = runner.rec.clone();
    let server = runner.serve_all(listener);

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
    let mut runner = runner_with_script(
        RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor("desc_reconnect")],
        },
        vec![
            ("bundle_1".to_string(), "desc_reconnect".to_string()),
            ("bundle_2".to_string(), "desc_reconnect".to_string()),
        ],
    );
    runner.data_hangups = Arc::new(AtomicUsize::new(1));
    let rec = runner.rec.clone();
    let server = runner.serve_all(listener);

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
    let control = runner_with_script(
        RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor_at("desc_split", &data_addr)],
        },
        bundles.clone(),
    );
    let data = runner_with_script(RegisterRequest::default(), bundles);
    let control_rec = control.rec.clone();
    let data_rec = data.rec.clone();
    let servers = [
        control.serve_control_only(control_listener),
        data.serve_data_only(data_listener),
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
    let mut runner = runner_with_script(
        RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor("desc_late")],
        },
        vec![("bundle_late".to_string(), "desc_late".to_string())],
    );
    runner.data_rejections = Arc::new(AtomicUsize::new(2));
    let rec = runner.rec.clone();
    let server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let listener = socket
            .listen(1024)
            .expect("should listen on the bound port");
        runner.run_all(listener).await;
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
    let mut runner = runner_with_script(
        RegisterRequest {
            process_bundle_descriptor: vec![linear_descriptor("desc_reject")],
        },
        vec![("bundle_reject".to_string(), "desc_reject".to_string())],
    );
    runner.data_rejections = Arc::new(AtomicUsize::new(usize::MAX));
    let rec = runner.rec.clone();
    let server = runner.serve_all(listener);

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
    let logging = MockRunner::default().with_logging(LoggingBehavior::Reject);
    let logging_rec = logging.rec.clone();
    let control = MockRunner::default().with_control(ControlBehavior::Script {
        register: RegisterRequest::default(),
        bundles: Vec::new(),
        hold_open: true,
    });
    let servers = [
        control.serve_all(listener),
        logging.serve_all(logging_listener),
    ];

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
    let server = runner.serve_all(listener);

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
    let server = MockRunner::default().serve_all(listener);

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
                let server = MockRunner::default().serve_all(listener);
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
    let server = runner.serve_all(listener);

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
