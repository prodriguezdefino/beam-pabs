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

//! Routed Bigtable writes on PrismRunner against an in-process mock Bigtable server. Prism
//! runs the workers in this process, so the write reaches the mock on a local port.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use beam::destinations::DestinationErrors;
use beam::io::gcp::bigtable::proto::mutate_rows_response::Entry;
use beam::io::gcp::bigtable::proto::{MutateRowsRequest, MutateRowsResponse, Status as RpcStatus};
use beam::io::gcp::bigtable::{
    BigtableMutation, WriteOptions, WriteRows, WriteTarget, mutation_schema,
};
use beam::pipeline::Pipeline;
use beam::schema::Row;
use beam::transforms::Create;
use beam_fluent::prelude::PCollectionExt;
use beam_runner_prism::PrismRunner;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tonic::codegen::http::{Request as HttpRequest, Response as HttpResponse};
use tonic::codegen::{Body, BoxFuture, Service};
use tonic::server::{NamedService, ServerStreamingService};
use tonic::{Request, Response, Status};

/// A `MutateRows` service that keeps each request. It answers a table named `missing` with
/// `NOT_FOUND`, and rejects the row key `bad-key` with `INVALID_ARGUMENT`.
#[derive(Clone, Default)]
struct MockMutate {
    requests: Arc<Mutex<Vec<MutateRowsRequest>>>,
}

impl NamedService for MockMutate {
    const NAME: &'static str = "google.bigtable.v2.Bigtable";
}

type ResponseStream =
    Pin<Box<dyn tokio_stream::Stream<Item = Result<MutateRowsResponse, Status>> + Send>>;

struct ReceiverStream(mpsc::Receiver<Result<MutateRowsResponse, Status>>);

impl tokio_stream::Stream for ReceiverStream {
    type Item = Result<MutateRowsResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

impl ServerStreamingService<MutateRowsRequest> for MockMutate {
    type Response = MutateRowsResponse;
    type ResponseStream = ResponseStream;
    type Future = BoxFuture<Response<ResponseStream>, Status>;

    fn call(&mut self, request: Request<MutateRowsRequest>) -> Self::Future {
        let requests = Arc::clone(&self.requests);
        Box::pin(async move {
            let request = request.into_inner();
            requests.lock().unwrap().push(request.clone());
            if request.table_name.ends_with("/missing") {
                return Err(Status::not_found("table missing not found"));
            }
            let entries = request
                .entries
                .iter()
                .enumerate()
                .map(|(index, entry)| {
                    let code = if entry.row_key.as_ref() == b"bad-key" {
                        3
                    } else {
                        0
                    };
                    Entry {
                        index: index as i64,
                        status: Some(RpcStatus {
                            code,
                            message: "bad row key".to_string(),
                            ..RpcStatus::default()
                        }),
                    }
                })
                .collect();
            let (tx, rx) = mpsc::channel(1);
            tx.send(Ok(MutateRowsResponse {
                entries,
                rate_limit_info: None,
            }))
            .await
            .unwrap();
            Ok(Response::new(Box::pin(ReceiverStream(rx)) as ResponseStream))
        })
    }
}

impl<B> Service<HttpRequest<B>> for MockMutate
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
        let service = self.clone();
        Box::pin(async move {
            if req.uri().path() == "/google.bigtable.v2.Bigtable/MutateRows" {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.server_streaming(service, req).await)
            } else {
                Ok(HttpResponse::builder()
                    .status(404)
                    .body(tonic::body::Body::empty())
                    .unwrap())
            }
        })
    }
}

/// Serves `mock` on a local port and returns its endpoint.
async fn start(mock: MockMutate) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(mock)
            .serve_with_incoming(incoming)
            .await;
    });
    endpoint
}

#[tokio::test(flavor = "multi_thread")]
async fn routed_write_sends_each_row_to_its_table_and_names_the_table_in_failures() {
    let mock = MockMutate::default();
    let endpoint = start(mock.clone()).await;

    let p = Pipeline::new();
    let rows = p
        .apply(
            "Create",
            Create::new(vec![
                Row::from(BigtableMutation::set_cell("k1", "eu", "q", "v")),
                Row::from(BigtableMutation::set_cell("k2", "us", "q", "v")),
                Row::from(BigtableMutation::set_cell("bad-key", "us", "q", "v")),
                Row::from(BigtableMutation::set_cell("k3", "missing", "q", "v")),
            ]),
        )
        .with_row_schema(&mutation_schema());
    let written = rows.apply(
        "Write",
        WriteRows::new(WriteOptions::from_table("p", "i", "base").with_endpoint(&endpoint))
            .with_destination(
                |row: &Row| {
                    let family = row.get_string("family_name").ok().flatten();
                    family.unwrap_or_default().to_string()
                },
                |family: &String, _| Ok(WriteTarget::table("p", "i", family)),
            )
            .with_destination_errors(DestinationErrors::ToFailures),
    );
    let failures = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&failures);
    written.failures.inspect("Capture", move |row: &Row| {
        let field = |name: &str| row.get_string(name).unwrap().unwrap().to_string();
        captured
            .lock()
            .unwrap()
            .push((field("destination"), field("error_message")));
    });
    p.run_with_runner(&PrismRunner::new())
        .await
        .expect("routed write succeeds");

    let mut written_keys: Vec<(String, String)> = mock
        .requests
        .lock()
        .unwrap()
        .iter()
        .flat_map(|request| {
            request.entries.iter().map(|entry| {
                let key = String::from_utf8_lossy(&entry.row_key).into_owned();
                (request.table_name.clone(), key)
            })
        })
        .collect();
    written_keys.sort();
    assert_eq!(
        written_keys,
        [
            ("projects/p/instances/i/tables/eu", "k1"),
            ("projects/p/instances/i/tables/missing", "k3"),
            ("projects/p/instances/i/tables/us", "bad-key"),
            ("projects/p/instances/i/tables/us", "k2"),
        ]
        .map(|(table, key)| (table.to_string(), key.to_string()))
    );

    let mut failures = failures.lock().unwrap().clone();
    failures.sort();
    assert_eq!(failures.len(), 2, "{failures:?}");
    assert_eq!(failures[0].0, "projects/p/instances/i/tables/missing");
    assert!(
        failures[0].1.contains("table missing not found"),
        "{}",
        failures[0].1
    );
    assert_eq!(failures[1].0, "projects/p/instances/i/tables/us");
    assert!(failures[1].1.contains("bad row key"), "{}", failures[1].1);
}
