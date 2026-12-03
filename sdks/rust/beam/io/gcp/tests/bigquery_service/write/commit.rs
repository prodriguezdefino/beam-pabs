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

//! The `BatchCommitWriteStreams` call of exactly-once writes against a local fake of the
//! BigQuery Write service: the routing header, the retries and the stream errors.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use beam_io_gcp::bigquery::write::commit::{CommitClient, MAX_STREAMS_PER_COMMIT};
use beam_io_gcp::runtime::{block_on_async, client_runtime};
use tonic::codegen::{BoxFuture, http};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Code, Status};
use tonic_prost::ProstCodec;

use beam_io_gcp_googleapis::google::cloud::bigquery::storage::v1::{
    BatchCommitWriteStreamsRequest, BatchCommitWriteStreamsResponse, StorageError,
    storage_error::StorageErrorCode,
};
use beam_io_gcp_googleapis::google::protobuf::Timestamp;

use crate::common::SERVICE;

const TABLE: &str = "projects/p/datasets/d/tables/t";
const STREAM: &str = "projects/p/datasets/d/tables/t/streams/s";
const PATH: &str = "/google.cloud.bigquery.storage.v1.BigQueryWrite/BatchCommitWriteStreams";

const STREAM_ALREADY_COMMITTED: i32 = StorageErrorCode::StreamAlreadyCommitted as i32;
const STREAM_NOT_FOUND: i32 = StorageErrorCode::StreamNotFound as i32;

/// A call that the fake service received: the routing header and the request.
#[derive(Clone, Debug, PartialEq)]
struct Call {
    routing: Option<String>,
    request: BatchCommitWriteStreamsRequest,
}

/// The answers of the fake service, one for each call in order, and the calls it received.
#[derive(Default)]
struct Answers {
    answers: Mutex<VecDeque<Result<BatchCommitWriteStreamsResponse, Status>>>,
    calls: Mutex<Vec<Call>>,
}

#[derive(Clone)]
struct FakeCommit(Arc<Answers>);

impl NamedService for FakeCommit {
    const NAME: &'static str = SERVICE;
}

impl UnaryService<BatchCommitWriteStreamsRequest> for FakeCommit {
    type Response = BatchCommitWriteStreamsResponse;
    type Future = BoxFuture<tonic::Response<Self::Response>, Status>;

    fn call(&mut self, request: tonic::Request<BatchCommitWriteStreamsRequest>) -> Self::Future {
        let routing = request
            .metadata()
            .get("x-goog-request-params")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let Answers { answers, calls } = self.0.as_ref();
        calls.lock().expect("no test thread panics").push(Call {
            routing,
            request: request.into_inner(),
        });
        let answer = answers
            .lock()
            .expect("no test thread panics")
            .pop_front()
            .unwrap_or_else(|| Err(Status::internal("no answer left")))
            .map(tonic::Response::new);
        Box::pin(async move { answer })
    }
}

impl<B> tonic::codegen::Service<http::Request<B>> for FakeCommit
where
    B: tonic::codegen::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Infallible>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let service = self.clone();
        let path = request.uri().path().to_string();
        Box::pin(async move {
            let response = match path.as_str() {
                PATH => {
                    Grpc::new(ProstCodec::default())
                        .unary(service, request)
                        .await
                }
                _ => Status::unimplemented(path).into_http(),
            };
            Ok(response)
        })
    }
}

/// Commits `streams` of `TABLE` against a fake service with `answers`, and returns the result
/// and the calls that the service received.
fn commit_streams_with(
    streams: Vec<String>,
    answers: Vec<Result<BatchCommitWriteStreamsResponse, Status>>,
) -> (std::io::Result<()>, Vec<Call>) {
    let answers = Arc::new(Answers {
        answers: Mutex::new(answers.into()),
        calls: Mutex::default(),
    });
    let runtime = client_runtime().expect("starts the client runtime");
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .expect("binds a local port");
    let endpoint = format!(
        "http://{}",
        listener.local_addr().expect("the listener has an address")
    );
    let server = runtime.spawn(
        tonic::transport::Server::builder()
            .add_service(FakeCommit(Arc::clone(&answers)))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let result = block_on_async(async move {
        let client = CommitClient::connect(Some(&endpoint)).await?;
        client.commit_streams(TABLE, streams).await
    });
    server.abort();
    let calls = answers.calls.lock().expect("no test thread panics").clone();
    (result, calls)
}

fn commit(
    answers: Vec<Result<BatchCommitWriteStreamsResponse, Status>>,
) -> (std::io::Result<()>, Vec<Call>) {
    commit_streams_with(vec![STREAM.to_string()], answers)
}

fn committed() -> BatchCommitWriteStreamsResponse {
    BatchCommitWriteStreamsResponse {
        commit_time: Some(Timestamp {
            seconds: 1,
            nanos: 0,
        }),
        stream_errors: Vec::new(),
    }
}

/// An answer that commits nothing, with the error `code` for each of `streams`.
fn stream_errors(code: i32, streams: &[&str]) -> BatchCommitWriteStreamsResponse {
    BatchCommitWriteStreamsResponse {
        commit_time: None,
        stream_errors: streams
            .iter()
            .map(|stream| StorageError {
                code,
                entity: stream.to_string(),
                error_message: "stream error".to_string(),
            })
            .collect(),
    }
}

fn stream_error(code: i32) -> BatchCommitWriteStreamsResponse {
    stream_errors(code, &[STREAM])
}

/// `count` stream names that sort in the order of their number.
fn numbered_streams(count: usize) -> Vec<String> {
    (0..count).map(|i| format!("{STREAM}_{i:05}")).collect()
}

#[test]
fn a_commit_routes_on_the_percent_encoded_table() {
    let (result, calls) = commit(vec![Ok(committed())]);
    result.expect("commits the stream");
    assert_eq!(
        calls,
        vec![Call {
            routing: Some("parent=projects%2Fp%2Fdatasets%2Fd%2Ftables%2Ft".to_string()),
            request: BatchCommitWriteStreamsRequest {
                parent: TABLE.to_string(),
                write_streams: vec![STREAM.to_string()],
            },
        }]
    );
}

#[test]
fn a_transient_error_is_retried_with_the_same_request() {
    let (result, calls) = commit(vec![
        Err(Status::new(Code::Unavailable, "try later")),
        Ok(committed()),
    ]);
    result.expect("commits the stream on the retry");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], calls[1]);
}

#[test]
fn a_permanent_error_fails_at_once() {
    let (result, calls) = commit(vec![Err(Status::new(Code::PermissionDenied, "denied"))]);
    let error = result.expect_err("a permanent error fails the commit");
    assert!(error.to_string().contains("denied"), "{error}");
    assert_eq!(calls.len(), 1);
}

#[test]
fn streams_that_are_already_committed_count_as_committed() {
    let (result, _) = commit(vec![Ok(stream_error(STREAM_ALREADY_COMMITTED))]);
    result.expect("an earlier call committed the stream");
}

#[test]
fn other_stream_errors_fail_the_commit() {
    let (result, _) = commit(vec![Ok(stream_error(STREAM_NOT_FOUND))]);
    let error = result.expect_err("a missing stream fails the commit");
    assert!(
        error
            .to_string()
            .contains(&format!("{STREAM}: stream error")),
        "{error}"
    );
}

#[test]
fn a_commit_at_max_streams_per_commit_uses_one_atomic_call() {
    let streams = numbered_streams(MAX_STREAMS_PER_COMMIT);
    let (result, calls) = commit_streams_with(streams.clone(), vec![Ok(committed())]);
    result.expect("commits 10,000 streams in one call");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].request.write_streams, streams);
}

#[test]
fn a_commit_above_max_streams_per_commit_splits_into_sorted_chunks() {
    let streams = numbered_streams(MAX_STREAMS_PER_COMMIT + 5);
    let reversed = streams.iter().rev().cloned().collect();
    let (result, calls) = commit_streams_with(reversed, vec![Ok(committed()), Ok(committed())]);
    result.expect("commits 10,005 streams in two chunks");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].request.write_streams.len(), MAX_STREAMS_PER_COMMIT);
    assert_eq!(calls[1].request.write_streams.len(), 5);
    let combined: Vec<String> = calls
        .iter()
        .flat_map(|call| call.request.write_streams.iter().cloned())
        .collect();
    assert_eq!(combined, streams);
}

#[test]
fn a_commit_stops_at_the_first_failed_chunk() {
    let streams = numbered_streams(2 * MAX_STREAMS_PER_COMMIT + 1);
    let (result, calls) = commit_streams_with(
        streams,
        vec![
            Ok(committed()),
            Err(Status::new(Code::PermissionDenied, "denied on chunk 2")),
            Ok(committed()),
        ],
    );
    let err = result.expect_err("the failure of the second chunk stops the commit");
    assert!(err.to_string().contains("denied on chunk 2"), "{err}");
    assert_eq!(calls.len(), 2);
}

#[test]
fn a_retry_commits_again_the_streams_that_no_earlier_call_committed() {
    let streams = numbered_streams(3);
    let (result, calls) = commit_streams_with(
        streams.clone(),
        vec![
            Ok(stream_errors(
                STREAM_ALREADY_COMMITTED,
                &[streams[1].as_str()],
            )),
            Ok(committed()),
        ],
    );
    result.expect("commits the streams that are not committed");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].request.write_streams, streams);
    assert_eq!(
        calls[1].request.write_streams,
        [streams[0].clone(), streams[2].clone()]
    );
}

#[test]
fn a_mixed_answer_with_another_stream_error_fails_the_commit() {
    let streams = numbered_streams(2);
    let mut answer = stream_errors(STREAM_ALREADY_COMMITTED, &[streams[0].as_str()]);
    answer
        .stream_errors
        .extend(stream_errors(STREAM_NOT_FOUND, &[streams[1].as_str()]).stream_errors);
    let (result, calls) = commit_streams_with(streams, vec![Ok(answer)]);
    let error = result.expect_err("a missing stream fails the commit");
    assert!(error.to_string().contains("stream error"), "{error}");
    assert_eq!(calls.len(), 1);
}
