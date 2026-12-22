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

//! Two workers that run one after the other in one process each send logs to their own
//! runner. The global logging handle is process-global, so the case runs in a child process.

use std::process::Command;
use std::time::Duration;

use beam::options::HarnessOptions;
use beam_harness::logging::{global_handle, init_logging};
use beam_harness::worker::Worker;
use beam_test_utils::mock_fn_api::{ControlBehavior, FnApiRecorder, MockFnApiRunner, bind_local};

use crate::common::within;

const CHILD_ENV: &str = "BEAM_WORKER_LOGGING_TEST_CHILD";
const TEST: &str = "worker_logging_test::a_second_worker_sends_its_logs_to_its_own_runner";
/// The message each worker logs through `tracing` when its control stream ends.
const SHUTDOWN: &str = "Control stream terminated";
/// The test logs this while no worker runs.
const BETWEEN: &str = "logged between the workers";

/// Serves a mock runner that hangs up the control stream at once and records log messages.
async fn serve_mock() -> (String, FnApiRecorder) {
    let (listener, addr) = bind_local().await;
    let runner = MockFnApiRunner::default().with_control(ControlBehavior::CloseImmediately);
    let rec = runner.rec.clone();
    let _server = runner.serve_all(listener);
    (addr, rec)
}

/// Runs one worker against the runner at `addr` until the runner hangs up.
async fn run_worker(id: &str, addr: &str) {
    let worker = Worker::new(HarnessOptions {
        id: Some(id.to_string()),
        control_endpoint: Some(addr.to_string()),
        logging_endpoint: Some(addr.to_string()),
        ..Default::default()
    });
    within("the worker to stop", worker.run())
        .await
        .expect("the worker stops cleanly");
}

/// Waits until `rec` got `count` messages that contain `text`.
async fn wait_for(rec: &FnApiRecorder, text: &str, count: usize) {
    within(text, async {
        while rec.log_count(text) < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

async fn act() {
    init_logging();
    let (first_addr, first) = serve_mock().await;
    let (second_addr, second) = serve_mock().await;

    run_worker("worker-1", &first_addr).await;
    assert!(
        !global_handle().has_client(),
        "a stopped worker clears its client"
    );
    tracing::info!("{BETWEEN}");
    run_worker("worker-2", &second_addr).await;
    assert!(!global_handle().has_client());

    wait_for(&first, SHUTDOWN, 1).await;
    wait_for(&second, SHUTDOWN, 1).await;
    wait_for(&second, BETWEEN, 1).await;
    // Wait for late entries before the counts.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        first.log_count(SHUTDOWN),
        1,
        "the second worker logs to its own runner"
    );
    assert_eq!(first.log_count(BETWEEN), 0);
    assert_eq!(second.log_count(SHUTDOWN), 1);
}

#[tokio::test]
async fn a_second_worker_sends_its_logs_to_its_own_runner() {
    if std::env::var_os(CHILD_ENV).is_some() {
        act().await;
        return;
    }

    let exe = std::env::current_exe().expect("path of the running test binary");
    let out = Command::new(exe)
        .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, "1")
        .env_remove("RUST_LOG")
        .output()
        .expect("run the child test process");
    assert!(
        out.status.success(),
        "child failed:\n{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
