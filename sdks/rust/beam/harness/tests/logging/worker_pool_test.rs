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

//! Tests for `ProcessWorkerPool` (`boot --worker_pool`).

use std::env;
use std::fs::{self, Permissions};
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::time::sleep;

use beam_harness::grpc;
use beam_harness::provisioning::worker_dir;
use beam_harness::worker_pool::{ProcessWorkerPool, child_boot_args};
use beam_model::fn_execution::beam_fn_external_worker_pool_client::BeamFnExternalWorkerPoolClient;
use beam_model::fn_execution::{StartWorkerRequest, StopWorkerRequest};
use beam_model::pipeline::{ApiServiceDescriptor, AuthenticationSpec};

use crate::common::within;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = env::temp_dir().join(format!(
            "beam_worker_pool_test_{tag}_{}_{}",
            process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn desc(url: &str) -> Option<ApiServiceDescriptor> {
    Some(ApiServiceDescriptor {
        url: url.to_string(),
        authentication: None,
    })
}

#[test]
fn child_boot_args_validates_and_forwards_endpoints() {
    let empty_id = child_boot_args(&StartWorkerRequest {
        worker_id: String::new(),
        control_endpoint: desc("localhost:1"),
        ..Default::default()
    });
    assert!(empty_id.is_err());

    let untrimmed_id = child_boot_args(&StartWorkerRequest {
        worker_id: " w1 ".to_string(),
        control_endpoint: desc("localhost:1"),
        ..Default::default()
    });
    assert!(untrimmed_id.is_err());

    let missing_control = child_boot_args(&StartWorkerRequest {
        worker_id: "w1".to_string(),
        ..Default::default()
    });
    assert!(missing_control.is_err());

    let secure = child_boot_args(&StartWorkerRequest {
        worker_id: "w1".to_string(),
        control_endpoint: Some(ApiServiceDescriptor {
            url: "localhost:1".to_string(),
            authentication: Some(AuthenticationSpec::default()),
        }),
        ..Default::default()
    });
    assert!(secure.is_err());

    let args = child_boot_args(&StartWorkerRequest {
        worker_id: "w1".to_string(),
        control_endpoint: desc("localhost:100"),
        logging_endpoint: desc("localhost:101"),
        artifact_endpoint: desc("localhost:102"),
        provision_endpoint: desc("localhost:103"),
        ..Default::default()
    })
    .expect("valid request");
    assert_eq!(
        args,
        [
            "--id=w1",
            "--control_endpoint=localhost:100",
            "--logging_endpoint=localhost:101",
            "--artifact_endpoint=localhost:102",
            "--provision_endpoint=localhost:103",
        ]
    );
}

#[tokio::test]
async fn worker_pool_spawns_forwards_args_rejects_duplicates_and_cleans_up_on_stop() {
    let root_guard = TempDirGuard::new("lifecycle");
    let root = root_guard.path();
    let args_file = root.join("args.txt");
    let script_path = root.join("fake_boot.sh");
    let script = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > {}\nexec sleep 60\n",
        args_file.display()
    );
    fs::write(&script_path, script).expect("write script");
    fs::set_permissions(&script_path, Permissions::from_mode(0o755)).expect("chmod script");

    let work_root = root.join("work");
    let mut pool = ProcessWorkerPool::start(
        SocketAddr::from(([127, 0, 0, 1], 0)),
        script_path,
        work_root.clone(),
    )
    .await
    .expect("start worker pool");

    let mut client = BeamFnExternalWorkerPoolClient::new(
        grpc::channel(&pool.endpoint())
            .await
            .expect("dial worker pool"),
    );

    // Pre-create a worker staging directory to verify StopWorker removes it.
    let w1_dir = worker_dir(&work_root, Some("worker-1"));
    fs::create_dir_all(&w1_dir).expect("create staging dir");
    fs::write(w1_dir.join("worker"), b"bin").expect("write marker");

    let req = StartWorkerRequest {
        worker_id: "worker-1".to_string(),
        control_endpoint: desc("localhost:4001"),
        logging_endpoint: desc("localhost:4002"),
        artifact_endpoint: desc("localhost:4003"),
        provision_endpoint: desc("localhost:4004"),
        ..Default::default()
    };
    let start_resp = client
        .start_worker(req.clone())
        .await
        .expect("start_worker RPC")
        .into_inner();
    assert!(start_resp.error.is_empty(), "{}", start_resp.error);
    assert_eq!(pool.active_workers(), 1);

    // Duplicate start of an active worker_id fails cleanly.
    let dup_resp = client
        .start_worker(req.clone())
        .await
        .expect("duplicate start_worker RPC")
        .into_inner();
    assert!(
        dup_resp.error.contains("already running"),
        "expected duplicate error, got: {}",
        dup_resp.error
    );

    within("child script to record forwarded flags", async {
        while !args_file.exists() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let recorded = fs::read_to_string(&args_file).expect("read recorded args");
    assert_eq!(
        recorded.lines().collect::<Vec<_>>(),
        [
            "--id=worker-1",
            "--control_endpoint=localhost:4001",
            "--logging_endpoint=localhost:4002",
            "--artifact_endpoint=localhost:4003",
            "--provision_endpoint=localhost:4004",
        ]
    );

    // StopWorker must reap the child and remove its staging directory before returning.
    let stop_resp = client
        .stop_worker(StopWorkerRequest {
            worker_id: "worker-1".to_string(),
        })
        .await
        .expect("stop_worker RPC")
        .into_inner();
    assert!(stop_resp.error.is_empty(), "{}", stop_resp.error);
    assert_eq!(pool.active_workers(), 0);
    assert!(!w1_dir.exists());

    // Immediate restart of the same worker_id succeeds without racing teardown.
    fs::create_dir_all(&w1_dir).expect("recreate staging dir");
    fs::write(w1_dir.join("marker"), b"new").expect("write new marker");
    let restart_resp = client
        .start_worker(req)
        .await
        .expect("restart start_worker RPC")
        .into_inner();
    assert!(restart_resp.error.is_empty(), "{}", restart_resp.error);
    assert_eq!(pool.active_workers(), 1);
    assert!(w1_dir.join("marker").exists());

    // pool.stop() reaps all active children and removes their staging dirs before returning.
    pool.stop().await;
    assert_eq!(pool.active_workers(), 0);
    assert!(!w1_dir.exists());
}

#[tokio::test]
async fn worker_pool_cleans_up_when_child_exits_on_its_own() {
    let root_guard = TempDirGuard::new("self_exit");
    let root = root_guard.path();
    let script_path = root.join("exit_now.sh");
    fs::write(&script_path, "#!/bin/sh\nexit 0\n").expect("write script");
    fs::set_permissions(&script_path, Permissions::from_mode(0o755)).expect("chmod script");

    let work_root = root.join("work");
    let mut pool = ProcessWorkerPool::start(
        SocketAddr::from(([127, 0, 0, 1], 0)),
        script_path,
        work_root.clone(),
    )
    .await
    .expect("start worker pool");

    let w_dir = worker_dir(&work_root, Some("ephemeral"));
    fs::create_dir_all(&w_dir).expect("create staging dir");
    let mut client = BeamFnExternalWorkerPoolClient::new(
        grpc::channel(&pool.endpoint())
            .await
            .expect("dial worker pool"),
    );
    let resp = client
        .start_worker(StartWorkerRequest {
            worker_id: "ephemeral".to_string(),
            control_endpoint: desc("localhost:4001"),
            ..Default::default()
        })
        .await
        .expect("start_worker RPC")
        .into_inner();
    assert!(resp.error.is_empty(), "{}", resp.error);

    within("self-exiting child cleanup", async {
        while w_dir.exists() || pool.active_workers() > 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(pool.active_workers(), 0);
    assert!(!w_dir.exists());

    // Stopping an already exited worker is idempotent.
    let stop_again = client
        .stop_worker(StopWorkerRequest {
            worker_id: "ephemeral".to_string(),
        })
        .await
        .expect("stop_worker RPC")
        .into_inner();
    assert!(stop_again.error.is_empty(), "{}", stop_again.error);
    pool.stop().await;
}

#[test]
fn boot_accepts_explicit_false_for_worker_pool_flag() {
    let output = process::Command::new(env!("CARGO_BIN_EXE_boot"))
        .arg("--worker_pool=false")
        .output()
        .expect("run boot binary");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("No --provision_endpoint supplied"),
        "expected worker boot path when --worker_pool=false, got stderr: {stderr}"
    );
}
