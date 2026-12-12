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

//! A local fake of the BigQuery Write service on the generated Storage Write messages. The
//! generated crate has no server, so this module routes the calls by hand.

use std::collections::HashMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use beam_io_arrow::arrow_array::cast::AsArray;
use beam_io_arrow::arrow_array::types::Int64Type;
use beam_io_arrow::arrow_buffer::Buffer;
use beam_io_arrow::arrow_ipc::reader::StreamDecoder;
use beam_io_gcp_googleapis::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, AppendRowsResponse, BatchCommitWriteStreamsRequest,
    BatchCommitWriteStreamsResponse, CreateWriteStreamRequest, FinalizeWriteStreamRequest,
    FinalizeWriteStreamResponse, FlushRowsRequest, FlushRowsResponse, GetWriteStreamRequest,
    RowError, WriteStream,
    append_rows_request::Rows,
    append_rows_response::{AppendResult, Response as AppendOutcome},
    row_error::RowErrorCode,
};
use beam_io_gcp_googleapis::google::protobuf::{Int64Value, Timestamp};
use beam_io_gcp_googleapis::google::rpc::Status as RpcStatus;
use prost::bytes::Bytes;
use tokio::sync::mpsc;
use tonic::codegen::{BoxFuture, http};
use tonic::server::{Grpc, NamedService, StreamingService, UnaryService};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;

/// The gRPC service name of the BigQuery Write service.
pub(crate) const SERVICE: &str = "google.cloud.bigquery.storage.v1.BigQueryWrite";

/// The `google.rpc.Code` of a request that is not valid.
const INVALID_ARGUMENT: i32 = 3;

/// The `google.rpc.Code` of an append at an offset that the stream holds already.
const ALREADY_EXISTS: i32 = 6;

/// The `google.rpc.Code` of an append at an offset after the end of the stream.
const OUT_OF_RANGE: i32 = 11;

/// What the fake Write service received and holds. An `id` column below 0 is a row that the
/// service rejects.
#[derive(Default)]
pub(crate) struct FakeWriteState {
    next_stream_id: AtomicUsize,
    stream_types: Mutex<HashMap<String, i32>>,
    stream_schemas: Mutex<HashMap<String, Bytes>>,
    pub(crate) appended_ids: Mutex<HashMap<String, Vec<i64>>>,
    pub(crate) flushed_offsets: Mutex<HashMap<String, i64>>,
    pub(crate) finalized_streams: Mutex<Vec<String>>,
    pub(crate) committed_by_table: Mutex<HashMap<String, Vec<String>>>,
    /// The method of each call, in order.
    pub(crate) methods: Mutex<Vec<String>>,
}

impl FakeWriteState {
    fn decode_ids(schema_ipc: &[u8], batch_ipc: &[u8]) -> Vec<i64> {
        let mut decoder = StreamDecoder::new();
        let mut schema = Buffer::from(schema_ipc.to_vec());
        while !schema.is_empty() {
            decoder
                .decode(&mut schema)
                .expect("decodes the Arrow schema");
        }
        let mut batch = Buffer::from(batch_ipc.to_vec());
        let mut ids = Vec::new();
        while !batch.is_empty() {
            if let Some(decoded) = decoder.decode(&mut batch).expect("decodes the Arrow batch") {
                let column = decoded
                    .column_by_name("id")
                    .expect("the batch has an id column")
                    .as_primitive::<Int64Type>();
                ids.extend(column.values().iter().copied());
            }
        }
        ids
    }

    /// The ids of every stream of `table_resource`, sorted.
    pub(crate) fn table_ids(&self, table_resource: &str) -> Vec<i64> {
        let prefix = format!("{table_resource}/streams/");
        let mut ids: Vec<i64> = self
            .appended_ids
            .lock()
            .expect("no test thread panics")
            .iter()
            .filter(|(stream, _)| stream.starts_with(&prefix))
            .flat_map(|(_, values)| values.iter().copied())
            .collect();
        ids.sort_unstable();
        ids
    }

    /// The calls that are not appends: the opens, flushes, finalizes and commits.
    pub(crate) fn calls_other_than_appends(&self) -> usize {
        self.methods
            .lock()
            .expect("no test thread panics")
            .iter()
            .filter(|method| *method != "AppendRows")
            .count()
    }

    /// The answer to one append request on `stream`.
    fn append(&self, stream: &str, request: AppendRowsRequest) -> Option<AppendRowsResponse> {
        let Some(Rows::ArrowRows(arrow)) = request.rows else {
            return None;
        };
        if let Some(schema) = arrow
            .writer_schema
            .filter(|s| !s.serialized_schema.is_empty())
        {
            self.stream_schemas
                .lock()
                .expect("no test thread panics")
                .insert(stream.to_string(), schema.serialized_schema);
        }
        let schema_ipc = self
            .stream_schemas
            .lock()
            .expect("no test thread panics")
            .get(stream)
            .cloned()
            .expect("the first append of a stream has its schema");
        let batch = arrow
            .rows
            .map(|r| r.serialized_record_batch)
            .unwrap_or_default();
        let ids = Self::decode_ids(&schema_ipc, &batch);
        let error = |code: i32, message: &str, row_errors: Vec<RowError>| AppendRowsResponse {
            response: Some(AppendOutcome::Error(RpcStatus {
                code,
                message: message.to_string(),
                ..RpcStatus::default()
            })),
            row_errors,
            write_stream: stream.to_string(),
            ..AppendRowsResponse::default()
        };
        let bad: Vec<RowError> = ids
            .iter()
            .enumerate()
            .filter(|(_, id)| **id < 0)
            .map(|(index, _)| RowError {
                index: index as i64,
                code: RowErrorCode::FieldsError as i32,
                message: "negative id rejected".to_string(),
            })
            .collect();
        if !bad.is_empty() {
            return Some(error(INVALID_ARGUMENT, "row errors", bad));
        }
        let mut appended = self.appended_ids.lock().expect("no test thread panics");
        let rows = appended.entry(stream.to_string()).or_default();
        let end = rows.len() as i64;
        match request.offset.map(|offset| offset.value) {
            Some(offset) if offset < end => {
                return Some(error(ALREADY_EXISTS, "offset already exists", Vec::new()));
            }
            Some(offset) if offset > end => {
                return Some(error(OUT_OF_RANGE, "offset after the end", Vec::new()));
            }
            Some(_) | None => {}
        }
        rows.extend(ids);
        Some(AppendRowsResponse {
            response: Some(AppendOutcome::AppendResult(AppendResult {
                offset: Some(Int64Value { value: end }),
            })),
            write_stream: stream.to_string(),
            ..AppendRowsResponse::default()
        })
    }
}

struct RxStream<T>(mpsc::Receiver<Result<T, Status>>);

impl<T> tokio_stream::Stream for RxStream<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

struct UnaryFn<Req, Resp>(
    Arc<FakeWriteState>,
    fn(&FakeWriteState, Req) -> Result<Resp, Status>,
);

impl<Req: Send + 'static, Resp: Send + 'static> UnaryService<Req> for UnaryFn<Req, Resp> {
    type Response = Resp;
    type Future = BoxFuture<Response<Resp>, Status>;

    fn call(&mut self, request: Request<Req>) -> Self::Future {
        let answer = (self.1)(&self.0, request.into_inner()).map(Response::new);
        Box::pin(async move { answer })
    }
}

struct AppendSvc(Arc<FakeWriteState>);

impl StreamingService<AppendRowsRequest> for AppendSvc {
    type Response = AppendRowsResponse;
    type ResponseStream = RxStream<AppendRowsResponse>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;

    fn call(&mut self, request: Request<tonic::Streaming<AppendRowsRequest>>) -> Self::Future {
        let state = Arc::clone(&self.0);
        Box::pin(async move {
            let mut inbound = request.into_inner();
            let (tx, rx) = mpsc::channel(32);
            tokio::spawn(async move {
                let mut stream = String::new();
                while let Ok(Some(request)) = inbound.message().await {
                    if !request.write_stream.is_empty() {
                        stream.clone_from(&request.write_stream);
                    }
                    let Some(response) = state.append(&stream, request) else {
                        continue;
                    };
                    if tx.send(Ok(response)).await.is_err() {
                        break;
                    }
                }
            });
            Ok(Response::new(RxStream(rx)))
        })
    }
}

/// A fake of the BigQuery Write service that keeps every stream in [`FakeWriteState`].
#[derive(Clone)]
pub(crate) struct FakeWriteServer(pub(crate) Arc<FakeWriteState>);

impl NamedService for FakeWriteServer {
    const NAME: &'static str = SERVICE;
}

impl<B> tonic::codegen::Service<http::Request<B>> for FakeWriteServer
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
        let state = Arc::clone(&self.0);
        let method = request
            .uri()
            .path()
            .strip_prefix(&format!("/{SERVICE}/"))
            .unwrap_or_default()
            .to_string();
        state
            .methods
            .lock()
            .expect("no test thread panics")
            .push(method.clone());
        Box::pin(async move {
            // Each method decodes its own request type, so each takes its own codec.
            let response = match method.as_str() {
                "CreateWriteStream" => {
                    let svc = UnaryFn(state, |st, req: CreateWriteStreamRequest| {
                        let id = st.next_stream_id.fetch_add(1, Ordering::Relaxed);
                        let kind = req.write_stream.map_or(2, |ws| ws.r#type);
                        let name = format!("{}/streams/s_{id}", req.parent);
                        st.stream_types
                            .lock()
                            .expect("no test thread panics")
                            .insert(name.clone(), kind);
                        Ok(WriteStream {
                            name,
                            r#type: kind,
                            ..WriteStream::default()
                        })
                    });
                    Grpc::new(ProstCodec::default()).unary(svc, request).await
                }
                "GetWriteStream" => {
                    let svc = UnaryFn(state, |st, req: GetWriteStreamRequest| {
                        let kind = st
                            .stream_types
                            .lock()
                            .expect("no test thread panics")
                            .get(&req.name)
                            .copied()
                            .unwrap_or(1);
                        Ok(WriteStream {
                            name: req.name,
                            r#type: kind,
                            ..WriteStream::default()
                        })
                    });
                    Grpc::new(ProstCodec::default()).unary(svc, request).await
                }
                "AppendRows" => {
                    Grpc::new(ProstCodec::default())
                        .streaming(AppendSvc(state), request)
                        .await
                }
                "FinalizeWriteStream" => {
                    let svc = UnaryFn(state, |st, req: FinalizeWriteStreamRequest| {
                        let count = st
                            .appended_ids
                            .lock()
                            .expect("no test thread panics")
                            .get(&req.name)
                            .map_or(0, |ids| ids.len() as i64);
                        st.finalized_streams
                            .lock()
                            .expect("no test thread panics")
                            .push(req.name);
                        Ok(FinalizeWriteStreamResponse { row_count: count })
                    });
                    Grpc::new(ProstCodec::default()).unary(svc, request).await
                }
                "FlushRows" => {
                    let svc = UnaryFn(state, |st, req: FlushRowsRequest| {
                        let offset = req.offset.map_or(0, |o| o.value);
                        st.flushed_offsets
                            .lock()
                            .expect("no test thread panics")
                            .insert(req.write_stream, offset);
                        Ok(FlushRowsResponse { offset })
                    });
                    Grpc::new(ProstCodec::default()).unary(svc, request).await
                }
                "BatchCommitWriteStreams" => {
                    let svc = UnaryFn(state, |st, req: BatchCommitWriteStreamsRequest| {
                        st.committed_by_table
                            .lock()
                            .expect("no test thread panics")
                            .entry(req.parent)
                            .or_default()
                            .extend(req.write_streams);
                        Ok(BatchCommitWriteStreamsResponse {
                            commit_time: Some(Timestamp {
                                seconds: 1,
                                nanos: 0,
                            }),
                            stream_errors: Vec::new(),
                        })
                    });
                    Grpc::new(ProstCodec::default()).unary(svc, request).await
                }
                _ => Status::unimplemented(method).into_http(),
            };
            Ok(response)
        })
    }
}
