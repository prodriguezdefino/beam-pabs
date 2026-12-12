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

//! Tests for the in-process loopback `WorkerPool` gRPC server.

use std::collections::HashMap;
use std::env;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use beam::options::PipelineOptions;
use beam_model::fn_execution::beam_fn_control_server::{BeamFnControl, BeamFnControlServer};
use beam_model::fn_execution::beam_fn_data_server::{BeamFnData, BeamFnDataServer};
use beam_model::fn_execution::beam_fn_external_worker_pool_client::BeamFnExternalWorkerPoolClient;
use beam_model::fn_execution::{
    Elements, GetProcessBundleDescriptorRequest, InstructionRequest, InstructionResponse,
    ProcessBundleDescriptor, StartWorkerRequest, StopWorkerRequest,
};
use beam_model::pipeline::ApiServiceDescriptor;
use beam_runner_portable::WorkerPool;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

#[derive(Debug, Clone, PartialEq, Eq)]
enum ControlEvent {
    Connected(String),
    Closed(String),
}

struct FakeFnApi {
    events: mpsc::UnboundedSender<ControlEvent>,
}

fn worker_id_of<T>(request: &Request<T>) -> String {
    request
        .metadata()
        .get("worker_id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

#[tonic::async_trait]
impl BeamFnControl for FakeFnApi {
    type ControlStream = ReceiverStream<Result<InstructionRequest, Status>>;

    async fn control(
        &self,
        request: Request<Streaming<InstructionResponse>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        let id = worker_id_of(&request);
        let mut inbound = request.into_inner();
        let events = self.events.clone();
        let (tx, rx) = mpsc::channel(1);
        let _ = events.send(ControlEvent::Connected(id.clone()));
        tokio::spawn(async move {
            while let Ok(Some(_)) = inbound.message().await {}
            drop(tx);
            let _ = events.send(ControlEvent::Closed(id));
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn get_process_bundle_descriptor(
        &self,
        _request: Request<GetProcessBundleDescriptorRequest>,
    ) -> Result<Response<ProcessBundleDescriptor>, Status> {
        Err(Status::unimplemented("fake"))
    }
}

#[tonic::async_trait]
impl BeamFnData for FakeFnApi {
    type DataStream = ReceiverStream<Result<Elements, Status>>;

    async fn data(
        &self,
        request: Request<Streaming<Elements>>,
    ) -> Result<Response<Self::DataStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(async move {
            while let Ok(Some(_)) = inbound.message().await {}
            drop(tx);
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

async fn start_fake_fn_api() -> (String, mpsc::UnboundedReceiver<ControlEvent>) {
    let (events_tx, events_rx) = mpsc::unbounded_channel();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        Server::builder()
            .add_service(BeamFnControlServer::new(FakeFnApi {
                events: events_tx.clone(),
            }))
            .add_service(BeamFnDataServer::new(FakeFnApi { events: events_tx }))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (endpoint, events_rx)
}

async fn next_event(rx: &mut mpsc::UnboundedReceiver<ControlEvent>) -> ControlEvent {
    time::timeout(Duration::from_secs(20), rx.recv())
        .await
        .expect("timed out waiting for a control event")
        .expect("fake Fn API stopped")
}

fn start_request(worker_id: &str, control: &str) -> StartWorkerRequest {
    StartWorkerRequest {
        worker_id: worker_id.to_string(),
        control_endpoint: Some(ApiServiceDescriptor {
            url: control.to_string(),
            authentication: None,
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn test_worker_pool_lifecycle() {
    let (control, mut events) = start_fake_fn_api().await;
    let mut pool = WorkerPool::start(None, Arc::new(HashMap::new()), &PipelineOptions::default())
        .await
        .expect("WorkerPool must start on ephemeral port");
    assert_eq!(pool.endpoint(), format!("127.0.0.1:{}", pool.port()));

    let mut client = BeamFnExternalWorkerPoolClient::connect(format!("http://{}", pool.endpoint()))
        .await
        .expect("pool must serve gRPC");

    let resp = client
        .start_worker(start_request("w1", &control))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.error, "");
    assert_eq!(
        next_event(&mut events).await,
        ControlEvent::Connected("w1".into())
    );

    let dup = client
        .start_worker(start_request("w1", &control))
        .await
        .unwrap()
        .into_inner();
    assert!(dup.error.contains("already running"), "{}", dup.error);

    let resp = client
        .stop_worker(StopWorkerRequest {
            worker_id: "w1".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.error, "");

    let reused = client
        .start_worker(start_request("w1", &control))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reused.error, "");
    let pair = [next_event(&mut events).await, next_event(&mut events).await];
    assert!(
        pair.contains(&ControlEvent::Closed("w1".into())),
        "{pair:?}"
    );
    assert!(
        pair.contains(&ControlEvent::Connected("w1".into())),
        "{pair:?}"
    );
    let stop_reused = client
        .stop_worker(StopWorkerRequest {
            worker_id: "w1".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stop_reused.error, "");
    assert_eq!(
        next_event(&mut events).await,
        ControlEvent::Closed("w1".into())
    );

    let resp = client
        .stop_worker(StopWorkerRequest {
            worker_id: "nope".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.error, "");

    client
        .start_worker(start_request("w2", &control))
        .await
        .unwrap();
    assert_eq!(
        next_event(&mut events).await,
        ControlEvent::Connected("w2".into())
    );
    drop(client);
    pool.stop().await;
    assert_eq!(
        next_event(&mut events).await,
        ControlEvent::Closed("w2".into())
    );

    let mut refused = false;
    for _ in 0..50 {
        if BeamFnExternalWorkerPoolClient::connect(format!("http://{}", pool.endpoint()))
            .await
            .is_err()
        {
            refused = true;
            break;
        }
        time::sleep(Duration::from_millis(100)).await;
    }
    assert!(refused, "pool still accepting connections after stop()");
}

#[tokio::test]
async fn dropping_the_worker_pool_stops_its_workers() {
    let (control, mut events) = start_fake_fn_api().await;
    let pool = WorkerPool::start(None, Arc::new(HashMap::new()), &PipelineOptions::default())
        .await
        .expect("WorkerPool must start on ephemeral port");
    let mut client = BeamFnExternalWorkerPoolClient::connect(format!("http://{}", pool.endpoint()))
        .await
        .expect("pool must serve gRPC");
    client
        .start_worker(start_request("w1", &control))
        .await
        .unwrap();
    assert_eq!(
        next_event(&mut events).await,
        ControlEvent::Connected("w1".into())
    );

    drop(client);
    drop(pool);

    assert_eq!(
        next_event(&mut events).await,
        ControlEvent::Closed("w1".into())
    );
}

#[tokio::test]
async fn test_worker_pool_rejects_invalid_start_worker_requests() {
    let mut pool = WorkerPool::start(None, Arc::default(), &PipelineOptions::default())
        .await
        .expect("start WorkerPool");
    let mut client = BeamFnExternalWorkerPoolClient::connect(format!("http://{}", pool.endpoint()))
        .await
        .expect("connect to WorkerPool");

    let empty_id = client
        .start_worker(start_request("  ", "127.0.0.1:9000"))
        .await
        .expect("start_worker RPC")
        .into_inner();
    assert!(empty_id.error.contains("worker_id"), "{}", empty_id.error);

    let untrimmed_id = client
        .start_worker(start_request(" w1 ", "127.0.0.1:9000"))
        .await
        .expect("start_worker RPC")
        .into_inner();
    assert!(
        untrimmed_id.error.contains("worker_id"),
        "{}",
        untrimmed_id.error
    );

    let missing_control = client
        .start_worker(start_request("w1", "   "))
        .await
        .expect("start_worker RPC")
        .into_inner();
    assert!(
        missing_control.error.contains("control_endpoint"),
        "{}",
        missing_control.error
    );

    pool.stop().await;
}

const OPTIONS_CHILD_ENV: &str = "BEAM_PORTABLE_WORKER_OPTIONS_TEST_CHILD";
const OPTIONS_TEST: &str = "worker_pool_test::a_loopback_worker_gets_the_pipeline_options";

async fn start_a_worker_with_debug_logs() {
    assert!(!tracing::enabled!(tracing::Level::DEBUG));
    let (control, mut events) = start_fake_fn_api().await;
    let options = PipelineOptions::parse_from(["test", "--default_sdk_harness_log_level=debug"]);
    let mut pool = WorkerPool::start(None, Arc::new(HashMap::new()), &options)
        .await
        .expect("WorkerPool must start on ephemeral port");
    let mut client = BeamFnExternalWorkerPoolClient::connect(format!("http://{}", pool.endpoint()))
        .await
        .expect("pool must serve gRPC");
    client
        .start_worker(start_request("w1", &control))
        .await
        .unwrap();
    assert_eq!(
        next_event(&mut events).await,
        ControlEvent::Connected("w1".into())
    );

    assert!(
        tracing::enabled!(tracing::Level::DEBUG),
        "the worker sets the log level of the options"
    );
    pool.stop().await;
}

#[tokio::test]
async fn a_loopback_worker_gets_the_pipeline_options() {
    if env::var_os(OPTIONS_CHILD_ENV).is_some() {
        start_a_worker_with_debug_logs().await;
        return;
    }

    let exe = env::current_exe().expect("path of the running test binary");
    let out = Command::new(exe)
        .args(["--exact", OPTIONS_TEST, "--nocapture", "--test-threads=1"])
        .env(OPTIONS_CHILD_ENV, "1")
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
