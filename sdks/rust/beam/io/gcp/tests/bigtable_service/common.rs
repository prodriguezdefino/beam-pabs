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

//! The mock Bigtable gRPC server and the output sinks of the tests.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use beam::internals::ElementSink;
use beam_io_gcp::bigtable::proto::mutate_rows_response::Entry as MutateRespEntry;
use beam_io_gcp::bigtable::proto::{
    MutateRowsRequest, MutateRowsResponse, RateLimitInfo, ReadRowsRequest, ReadRowsResponse,
    SampleRowKeysRequest, SampleRowKeysResponse, Status as RpcStatus,
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tonic::codegen::http::{Request as HttpRequest, Response as HttpResponse};
use tonic::codegen::{Body, BoxFuture, Service};
use tonic::server::{NamedService, ServerStreamingService};
use tonic::{Request, Response, Status};

#[derive(Default)]
pub(crate) struct VecSink(pub(crate) Vec<Vec<u8>>);

impl ElementSink for VecSink {
    fn push(&mut self, element: Vec<u8>) -> Result<(), String> {
        self.0.push(element);
        Ok(())
    }
}

/// Keeps the main output and the `errors` output of a `Result` output apart.
#[derive(Default)]
pub(crate) struct TaggedSink {
    pub(crate) output: Vec<Vec<u8>>,
    pub(crate) errors: Vec<Vec<u8>>,
}

impl ElementSink for TaggedSink {
    fn push(&mut self, element: Vec<u8>) -> Result<(), String> {
        self.output.push(element);
        Ok(())
    }

    fn push_tagged(&mut self, tag: &str, element: Vec<u8>) -> Result<(), String> {
        match tag {
            "errors" => self.errors.push(element),
            _ => self.output.push(element),
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct MockBigtableState {
    pub(crate) routing_headers: Mutex<Vec<String>>,
    pub(crate) sample_requests: Mutex<Vec<SampleRowKeysRequest>>,
    pub(crate) read_requests: Mutex<Vec<ReadRowsRequest>>,
    pub(crate) mutate_requests: Mutex<Vec<MutateRowsRequest>>,
    pub(crate) samples: Vec<SampleRowKeysResponse>,
    pub(crate) read_responses: Vec<ReadRowsResponse>,
    /// One script per `ReadRows` call, in call order. After the scripts, calls use
    /// `read_responses`.
    pub(crate) read_scripts: Mutex<VecDeque<Vec<Result<ReadRowsResponse, Status>>>>,
    /// One script per `MutateRows` call, in call order. After the scripts, calls use
    /// the default per-row behavior.
    pub(crate) mutate_scripts: Mutex<VecDeque<Vec<Result<MutateRowsResponse, Status>>>>,
    pub(crate) read_delay: Option<Duration>,
    pub(crate) mutate_rate_limit: Option<RateLimitInfo>,
    pub(crate) mutate_calls: AtomicUsize,
    pub(crate) flaky_calls: AtomicUsize,
}

#[derive(Clone)]
struct MockBigtableService {
    state: Arc<MockBigtableState>,
}

impl NamedService for MockBigtableService {
    const NAME: &'static str = "google.bigtable.v2.Bigtable";
}

type BoxStream<T> = Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send + 'static>>;

struct ReceiverStream<T>(mpsc::Receiver<Result<T, Status>>);

impl<T> tokio_stream::Stream for ReceiverStream<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

struct SampleSvc(Arc<MockBigtableState>);
impl ServerStreamingService<SampleRowKeysRequest> for SampleSvc {
    type Response = SampleRowKeysResponse;
    type ResponseStream = BoxStream<SampleRowKeysResponse>;
    type Future =
        Pin<Box<dyn Future<Output = Result<Response<Self::ResponseStream>, Status>> + Send>>;

    fn call(&mut self, request: Request<SampleRowKeysRequest>) -> Self::Future {
        let state = Arc::clone(&self.0);
        Box::pin(async move {
            if let Some(h) = request.metadata().get("x-goog-request-params") {
                state
                    .routing_headers
                    .lock()
                    .unwrap()
                    .push(h.to_str().unwrap().to_string());
            }
            state
                .sample_requests
                .lock()
                .unwrap()
                .push(request.into_inner());
            let (tx, rx) = mpsc::channel(16);
            for s in state.samples.clone() {
                tx.send(Ok(s)).await.unwrap();
            }
            Ok(Response::new(
                Box::pin(ReceiverStream(rx)) as Self::ResponseStream
            ))
        })
    }
}

struct ReadSvc(Arc<MockBigtableState>);
impl ServerStreamingService<ReadRowsRequest> for ReadSvc {
    type Response = ReadRowsResponse;
    type ResponseStream = BoxStream<ReadRowsResponse>;
    type Future =
        Pin<Box<dyn Future<Output = Result<Response<Self::ResponseStream>, Status>> + Send>>;

    fn call(&mut self, request: Request<ReadRowsRequest>) -> Self::Future {
        let state = Arc::clone(&self.0);
        Box::pin(async move {
            if let Some(h) = request.metadata().get("x-goog-request-params") {
                state
                    .routing_headers
                    .lock()
                    .unwrap()
                    .push(h.to_str().unwrap().to_string());
            }
            state
                .read_requests
                .lock()
                .unwrap()
                .push(request.into_inner());
            let (tx, rx) = mpsc::channel(16);
            let script = state.read_scripts.lock().unwrap().pop_front();
            let responses =
                script.unwrap_or_else(|| state.read_responses.iter().cloned().map(Ok).collect());
            let delay = state.read_delay;
            tokio::spawn(async move {
                for resp in responses {
                    if let Some(d) = delay {
                        tokio::time::sleep(d).await;
                    }
                    if tx.send(resp).await.is_err() {
                        break;
                    }
                }
            });
            Ok(Response::new(
                Box::pin(ReceiverStream(rx)) as Self::ResponseStream
            ))
        })
    }
}

struct MutateSvc(Arc<MockBigtableState>);
impl ServerStreamingService<MutateRowsRequest> for MutateSvc {
    type Response = MutateRowsResponse;
    type ResponseStream = BoxStream<MutateRowsResponse>;
    type Future =
        Pin<Box<dyn Future<Output = Result<Response<Self::ResponseStream>, Status>> + Send>>;

    fn call(&mut self, request: Request<MutateRowsRequest>) -> Self::Future {
        let state = Arc::clone(&self.0);
        Box::pin(async move {
            if let Some(h) = request.metadata().get("x-goog-request-params") {
                state
                    .routing_headers
                    .lock()
                    .unwrap()
                    .push(h.to_str().unwrap().to_string());
            }
            let req = request.into_inner();
            state.mutate_calls.fetch_add(1, Ordering::SeqCst);
            state.mutate_requests.lock().unwrap().push(req.clone());

            if let Some(responses) = state.mutate_scripts.lock().unwrap().pop_front() {
                let (tx, rx) = mpsc::channel(responses.len().max(1));
                tokio::spawn(async move {
                    for resp in responses {
                        if tx.send(resp).await.is_err() {
                            break;
                        }
                    }
                });
                return Ok(Response::new(
                    Box::pin(ReceiverStream(rx)) as Self::ResponseStream
                ));
            }

            let entries = req
                .entries
                .iter()
                .enumerate()
                .map(|(idx, entry)| {
                    let status = if entry.row_key.as_ref() == b"bad-key" {
                        RpcStatus {
                            code: 3, // INVALID_ARGUMENT (permanent)
                            message: "bad row key".to_string(),
                            ..Default::default()
                        }
                    } else if entry.row_key.as_ref() == b"flaky-key"
                        && state.flaky_calls.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        RpcStatus {
                            code: 14, // UNAVAILABLE (transient on first call)
                            message: "tablet busy".to_string(),
                            ..Default::default()
                        }
                    } else {
                        RpcStatus {
                            code: 0,
                            message: String::new(),
                            ..Default::default()
                        }
                    };
                    MutateRespEntry {
                        index: idx as i64,
                        status: Some(status),
                    }
                })
                .collect();

            let (tx, rx) = mpsc::channel(4);
            tx.send(Ok(MutateRowsResponse {
                entries,
                rate_limit_info: state.mutate_rate_limit,
            }))
            .await
            .unwrap();
            Ok(Response::new(
                Box::pin(ReceiverStream(rx)) as Self::ResponseStream
            ))
        })
    }
}

impl<B> Service<HttpRequest<B>> for MockBigtableService
where
    B: Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = HttpResponse<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        let state = Arc::clone(&self.state);
        match req.uri().path() {
            "/google.bigtable.v2.Bigtable/SampleRowKeys" => {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Box::pin(async move { Ok(grpc.server_streaming(SampleSvc(state), req).await) })
            }
            "/google.bigtable.v2.Bigtable/ReadRows" => {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Box::pin(async move { Ok(grpc.server_streaming(ReadSvc(state), req).await) })
            }
            "/google.bigtable.v2.Bigtable/MutateRows" => {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Box::pin(async move { Ok(grpc.server_streaming(MutateSvc(state), req).await) })
            }
            _ => Box::pin(async move {
                Ok(HttpResponse::builder()
                    .status(404)
                    .body(tonic::body::Body::empty())
                    .unwrap())
            }),
        }
    }
}

pub(crate) fn start_mock_bigtable(state: Arc<MockBigtableState>) -> String {
    let rt = beam_io_gcp::runtime::client_runtime().unwrap();
    let listener = rt
        .block_on(TcpListener::bind("127.0.0.1:0"))
        .expect("bind local port");
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let svc = MockBigtableService { state };
    rt.spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await;
    });
    format!("http://{addr}")
}
