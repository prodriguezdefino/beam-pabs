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

//! The exactly-once writer of an unbounded input against a local fake of the BigQuery Write
//! service: the retire of a stream, the timers, the routed writer and the writer cache.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use beam::Instant;
use beam::coders::{DefaultCoder, TimerAction, TimerRecord};
use beam::destinations::routed_failure_schema;
use beam::internals::{HandlerContext, TimerChange, TimerCollector, UserStateBackend};
use beam::prelude::{Create, Pipeline};
use beam::schema::{FieldType, FieldValue, Row, RowElement, Schema};
use beam::transforms::IntoParDoFn;
use beam::values::SideInputWindowing;
use beam_io_arrow::arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use beam_io_arrow::{FieldSelection, SchemaRowCodec, schema_bytes};
use beam_io_gcp::bigquery::write::buffered::{StreamState, WriteBufferedFn};
use beam_io_gcp::bigquery::write::encode::Encoder;
use beam_io_gcp::bigquery::write::projection::Selection;
use beam_io_gcp::bigquery::write::table::{Destination, ResolvedTable, TableClientId, TableLoader};
use beam_io_gcp::bigquery::{WriteOptions, write_failure_schema};
use beam_io_gcp::runtime::{block_on_async, client_runtime};
use bytes::Bytes;
use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
use google_cloud_bigquery::client::Write;
use tonic::codegen::{BoxFuture, http};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Code, Status};
use tonic_prost::ProstCodec;

use beam_io_gcp_googleapis::google::cloud::bigquery::storage::v1::{
    FinalizeWriteStreamRequest, FinalizeWriteStreamResponse, FlushRowsRequest, FlushRowsResponse,
    GetWriteStreamRequest, WriteStream,
};

use crate::common::{HarnessEnv, KeyedStateBackend, SERVICE, SingleState, SingletonSideInput};

const TABLE: &str = "projects/p/datasets/d/tables/t";
const STREAM: &str = "projects/p/datasets/d/tables/t/streams/s";

fn state(next_offset: i64, flushed: i64) -> StreamState {
    StreamState {
        next_offset,
        flushed,
        ..StreamState::new(STREAM.to_string())
    }
}

/// A call that the fake service received.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Call {
    Get(String),
    Flush(String, i64),
    Finalize(String),
}

/// The answers of the fake service, and the calls that it received.
struct Answers {
    /// The offset that a flush confirms, or the error of the flush.
    flush: Result<i64, Status>,
    /// The row count after a finalize, or the error of the finalize.
    finalize: Result<i64, Status>,
    calls: Mutex<Vec<Call>>,
}

impl Answers {
    fn record(&self, call: Call) {
        self.calls.lock().expect("no test thread panics").push(call);
    }
}

/// One unary method of the fake service.
struct Method<Req, Resp>(Arc<Answers>, fn(&Answers, Req) -> Result<Resp, Status>);

impl<Req: Send + 'static, Resp: Send + 'static> UnaryService<Req> for Method<Req, Resp> {
    type Response = Resp;
    type Future = BoxFuture<tonic::Response<Resp>, Status>;

    fn call(&mut self, request: tonic::Request<Req>) -> Self::Future {
        let answer = (self.1)(&self.0, request.into_inner()).map(tonic::Response::new);
        Box::pin(async move { answer })
    }
}

/// A fake of the BigQuery Write service with the calls that a retire makes.
#[derive(Clone)]
struct FakeWrite(Arc<Answers>);

impl NamedService for FakeWrite {
    const NAME: &'static str = SERVICE;
}

impl<B> tonic::codegen::Service<http::Request<B>> for FakeWrite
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
        let answers = Arc::clone(&self.0);
        let method = request
            .uri()
            .path()
            .strip_prefix(&format!("/{SERVICE}/"))
            .unwrap_or_default()
            .to_string();
        Box::pin(async move {
            // Each method decodes its own request type, so each takes its own codec.
            let response = match method.as_str() {
                "GetWriteStream" => {
                    let method = Method(answers, get);
                    Grpc::new(ProstCodec::default())
                        .unary(method, request)
                        .await
                }
                "FlushRows" => {
                    let method = Method(answers, flush);
                    Grpc::new(ProstCodec::default())
                        .unary(method, request)
                        .await
                }
                "FinalizeWriteStream" => {
                    let method = Method(answers, finalize);
                    Grpc::new(ProstCodec::default())
                        .unary(method, request)
                        .await
                }
                _ => Status::unimplemented(method).into_http(),
            };
            Ok(response)
        })
    }
}

fn get(answers: &Answers, request: GetWriteStreamRequest) -> Result<WriteStream, Status> {
    answers.record(Call::Get(request.name.clone()));
    // `WriteStream.Type` 3 is `BUFFERED`.
    Ok(WriteStream {
        name: request.name,
        r#type: 3,
        ..WriteStream::default()
    })
}

fn flush(answers: &Answers, request: FlushRowsRequest) -> Result<FlushRowsResponse, Status> {
    let offset = request.offset.map_or(0, |offset| offset.value);
    answers.record(Call::Flush(request.write_stream, offset));
    answers
        .flush
        .clone()
        .map(|offset| FlushRowsResponse { offset })
}

fn finalize(
    answers: &Answers,
    request: FinalizeWriteStreamRequest,
) -> Result<FinalizeWriteStreamResponse, Status> {
    answers.record(Call::Finalize(request.name));
    answers
        .finalize
        .clone()
        .map(|row_count| FinalizeWriteStreamResponse { row_count })
}

/// Retires `state` against a fake service with the given answers, and returns the result and
/// the calls in their order.
fn retire(
    state: &StreamState,
    flush: Result<i64, Status>,
    finalize: Result<i64, Status>,
) -> (beam::Result, Vec<Call>) {
    let answers = Arc::new(Answers {
        flush,
        finalize,
        calls: Mutex::new(Vec::new()),
    });
    let listener = client_runtime()
        .expect("starts the client runtime")
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .expect("binds a local port");
    let endpoint = format!(
        "http://{}",
        listener.local_addr().expect("the listener has an address")
    );
    let server = client_runtime().expect("starts the client runtime").spawn(
        tonic::transport::Server::builder()
            .add_service(FakeWrite(Arc::clone(&answers)))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let client = block_on_async(async move {
        Write::builder()
            .with_endpoint(endpoint)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .map_err(std::io::Error::other)
    })
    .expect("builds a Write client");

    let input = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .build()
            .expect("valid schema"),
    );
    let selection =
        Selection::new(Arc::clone(&input), &FieldSelection::All, false).expect("selects id");
    let errors = Arc::new(write_failure_schema(&input));
    let columns = ArrowSchema::new(vec![ArrowField::new("id", DataType::Int64, true)]);
    let destination = Destination {
        table: TABLE.to_string(),
        arrow_schema: Bytes::from(schema_bytes(&columns).expect("encodes the schema")),
    };
    let encoder =
        Encoder::new(&selection, Arc::clone(&errors), &destination).expect("maps id to a column");
    let pipeline = Pipeline::new();
    let view = pipeline
        .apply("Destination", Create::new([destination]))
        .as_singleton();
    let mut writer = WriteBufferedFn::new(
        view,
        Arc::new(selection),
        errors,
        Some(Arc::new(client)),
        Duration::from_secs(1),
        Duration::from_secs(10),
    );
    let result = writer.retire(&(encoder, TABLE.to_string()), state);
    server.abort();
    let calls = answers.calls.lock().expect("no test thread panics").clone();
    (result, calls)
}

fn stream() -> String {
    STREAM.to_string()
}

#[test]
fn retire_flushes_the_committed_rows_before_it_finalizes() {
    let (result, calls) = retire(&state(10, 3), Ok(9), Ok(10));
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        calls,
        [
            Call::Get(stream()),
            Call::Flush(stream(), 9),
            Call::Finalize(stream())
        ]
    );
}

#[test]
fn retire_of_a_flushed_stream_only_finalizes() {
    let (result, calls) = retire(&state(10, 9), Ok(9), Ok(10));
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(calls, [Call::Get(stream()), Call::Finalize(stream())]);
}

#[test]
fn retire_accepts_rows_of_failed_attempts_after_the_committed_rows() {
    let (result, _) = retire(&state(10, -1), Ok(9), Ok(25));
    assert!(result.is_ok(), "{result:?}");
}

#[test]
fn retire_fails_and_does_not_finalize_if_the_flush_stops_early() {
    let (result, calls) = retire(&state(10, 3), Ok(5), Ok(10));
    let error = result.expect_err("a short flush loses rows").to_string();
    assert!(error.contains("stopped at offset 5"), "{error}");
    assert_eq!(calls, [Call::Get(stream()), Call::Flush(stream(), 9)]);
}

#[test]
fn retire_fails_and_does_not_finalize_if_the_flush_finds_no_stream() {
    let (result, calls) = retire(&state(10, 3), Err(Status::not_found("no stream")), Ok(10));
    let error = result.expect_err("the rows are not visible").to_string();
    assert!(error.contains("Cannot flush"), "{error}");
    assert_eq!(calls, [Call::Get(stream()), Call::Flush(stream(), 9)]);
}

#[test]
fn retire_fails_if_the_stream_holds_fewer_rows_than_the_committed_bundles() {
    let (result, calls) = retire(&state(10, 9), Ok(9), Ok(7));
    let error = result.expect_err("committed rows are missing").to_string();
    assert!(
        error.contains("has 7 rows after finalize, but the committed bundles wrote 10"),
        "{error}"
    );
    assert_eq!(calls, [Call::Get(stream()), Call::Finalize(stream())]);
}

#[test]
fn retire_accepts_a_flush_that_an_earlier_flush_went_past() {
    let (result, calls) = retire(
        &state(10, 3),
        Err(Status::already_exists("offset already flushed")),
        Ok(10),
    );
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(calls.last(), Some(&Call::Finalize(stream())));
}

#[test]
fn retire_accepts_a_stream_that_is_already_finalized() {
    let finalized = || Status::new(Code::FailedPrecondition, "Stream is finalized");
    let (result, calls) = retire(&state(10, 3), Err(finalized()), Err(finalized()));
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(calls.len(), 3, "{calls:?}");
}

#[test]
fn retire_fails_on_another_finalize_error() {
    let (result, _) = retire(
        &state(10, 9),
        Ok(9),
        Err(Status::permission_denied("no access")),
    );
    let error = result.expect_err("the finalize failed").to_string();
    assert!(error.contains("Cannot finalize"), "{error}");
}

#[test]
fn opening_a_buffered_stream_records_sink_lineage() {
    use std::collections::BTreeSet;

    use beam::internals::{MetricsContainer, MetricsScope};
    use beam::metrics::{LINEAGE_NAMESPACE, LINEAGE_SINKS, MetricResults};

    let container = Arc::new(MetricsContainer::new());
    let (result, _) = {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("WriteBuffered"));
        retire(&state(10, 9), Ok(9), Ok(10))
    };
    assert!(result.is_ok(), "{result:?}");
    let metrics = MetricResults::from_container(&container);
    let sinks = metrics
        .string_set(LINEAGE_NAMESPACE, LINEAGE_SINKS)
        .expect("sink lineage recorded");
    assert_eq!(
        sinks.values(),
        &BTreeSet::from(["bigquery:p.d.t".to_string()])
    );
}

/// Fires `family` (`"flush"` or `"expiry"`) on a `WriteBufferedFn` holding `initial` state.
fn fire_timer(
    family: &str,
    initial: &StreamState,
) -> (Vec<TimerChange>, Option<Vec<u8>>, Vec<Call>) {
    let answers = Arc::new(Answers {
        flush: Ok(9),
        finalize: Ok(10),
        calls: Mutex::new(Vec::new()),
    });
    let listener = client_runtime()
        .expect("starts the client runtime")
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .expect("binds a local port");
    let endpoint = format!(
        "http://{}",
        listener.local_addr().expect("the listener has an address")
    );
    let server = client_runtime().expect("starts the client runtime").spawn(
        tonic::transport::Server::builder()
            .add_service(FakeWrite(Arc::clone(&answers)))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let client = block_on_async(async move {
        Write::builder()
            .with_endpoint(endpoint)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .map_err(std::io::Error::other)
    })
    .expect("builds a Write client");

    let input = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .build()
            .expect("valid schema"),
    );
    let selection =
        Selection::new(Arc::clone(&input), &FieldSelection::All, false).expect("selects id");
    let errors = Arc::new(write_failure_schema(selection.error_input()));
    let columns = ArrowSchema::new(vec![ArrowField::new("id", DataType::Int64, true)]);
    let destination = Destination {
        table: TABLE.to_string(),
        arrow_schema: Bytes::from(schema_bytes(&columns).expect("encodes the schema")),
    };
    let pipeline = Pipeline::new();
    let view = pipeline
        .apply("Destination", Create::new([destination.clone()]))
        .as_singleton();
    let writer = WriteBufferedFn::new(
        view,
        Arc::new(selection),
        errors,
        Some(Arc::new(client)),
        Duration::from_secs(1),
        Duration::from_secs(10),
    );

    let mut handler = writer.into_handler().instantiate();
    let side_input = SingletonSideInput {
        value: Bytes::from(destination.encode().expect("encodes destination")),
        windowing: SideInputWindowing::Global,
    };
    let state_store = Arc::new(SingleState::new(initial));
    let backend: Arc<dyn UserStateBackend> = Arc::clone(&state_store) as Arc<dyn UserStateBackend>;
    let timers = Arc::new(TimerCollector::new());
    let mut sink = Vec::<Vec<u8>>::new();
    let fired = TimerRecord::new_set(
        0_i64.encode().expect("encodes shard key"),
        "",
        Instant::from_millis(10),
        Instant::from_millis(10),
    );
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_side_inputs(Some(&side_input))
            .with_state_backend(Some(&backend))
            .with_timer_collector(Some(&timers));
        handler
            .on_timer(family, &fired, &mut ctx)
            .expect("on_timer succeeds");
    }
    server.abort();
    let calls = answers.calls.lock().expect("no test thread panics").clone();
    (timers.drain(), state_store.current(), calls)
}

#[test]
fn idle_flush_clears_expiry_timer_and_expiry_clears_flush_timer() {
    let (flush_timers, flush_state, flush_calls) = fire_timer("flush", &state(10, 9));
    assert!(flush_state.is_none(), "idle flush clears stream state");
    assert_eq!(flush_calls, [Call::Get(stream()), Call::Finalize(stream())]);
    assert_eq!(flush_timers.len(), 1, "{flush_timers:?}");
    assert_eq!(flush_timers[0].family, "expiry");
    assert_eq!(flush_timers[0].record.action, TimerAction::Clear);

    let (expiry_timers, expiry_state, expiry_calls) = fire_timer("expiry", &state(10, 3));
    assert!(expiry_state.is_none(), "expiry clears stream state");
    assert_eq!(
        expiry_calls,
        [
            Call::Get(stream()),
            Call::Flush(stream(), 9),
            Call::Finalize(stream()),
        ]
    );
    assert_eq!(expiry_timers.len(), 1, "{expiry_timers:?}");
    assert_eq!(expiry_timers[0].family, "flush");
    assert_eq!(expiry_timers[0].record.action, TimerAction::Clear);
}

#[derive(Debug, Default)]
struct FakeRoutedTableService {
    gets: Mutex<usize>,
}

impl google_cloud_bigquery_v2::stub::TableService for FakeRoutedTableService {
    async fn get_table(
        &self,
        req: google_cloud_bigquery_v2::model::GetTableRequest,
        _options: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_gax::Result<
        google_cloud_gax::response::Response<google_cloud_bigquery_v2::model::Table>,
    > {
        *self.gets.lock().expect("no test thread panics") += 1;
        let table = google_cloud_bigquery_v2::model::Table::new()
            .set_table_reference(
                google_cloud_bigquery_v2::model::TableReference::new()
                    .set_project_id(&req.project_id)
                    .set_dataset_id(&req.dataset_id)
                    .set_table_id(&req.table_id),
            )
            .set_schema(
                google_cloud_bigquery_v2::model::TableSchema::new().set_fields([
                    google_cloud_bigquery_v2::model::TableFieldSchema::new()
                        .set_name("id")
                        .set_type("INTEGER")
                        .set_mode("REQUIRED"),
                ]),
            );
        Ok(google_cloud_gax::response::Response::from(table))
    }
}

#[test]
fn routed_buffered_idle_timer_flushes_then_finalizes_and_clears_state() {
    use beam::destinations::encode_key_bytes;
    use google_cloud_bigquery_v2::client::TableService;

    let answers = Arc::new(Answers {
        flush: Ok(9),
        finalize: Ok(10),
        calls: Mutex::new(Vec::new()),
    });
    let listener = client_runtime()
        .expect("starts the client runtime")
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .expect("binds a local port");
    let endpoint = format!(
        "http://{}",
        listener.local_addr().expect("the listener has an address")
    );
    let server = client_runtime().expect("starts the client runtime").spawn(
        tonic::transport::Server::builder()
            .add_service(FakeWrite(Arc::clone(&answers)))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let client = block_on_async(async move {
        Write::builder()
            .with_endpoint(endpoint)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .map_err(std::io::Error::other)
    })
    .expect("builds a Write client");

    let fake_tables = Arc::new(FakeRoutedTableService::default());
    let table_service = TableService::from_stub::<FakeRoutedTableService>(Arc::clone(&fake_tables));
    let input = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .build()
            .expect("valid schema"),
    );
    let selection = Arc::new(
        Selection::new(Arc::clone(&input), &FieldSelection::All, false).expect("selects id"),
    );
    let static_errors = Arc::new(write_failure_schema(selection.error_input()));
    let routed_errors = Arc::new(routed_failure_schema(FieldType::row(Arc::clone(
        selection.error_input(),
    ))));
    let options = WriteOptions::new("p.d.base");
    let loader = TableLoader::new(
        &options,
        Some((TableClientId::unique(), table_service)),
        None,
        selection,
        static_errors,
    );
    let resolve = Arc::new(|bytes: &[u8]| {
        let tenant = beam::destinations::decode_key_bytes::<String>(bytes)?;
        ResolvedTable::parse(format!("p.d.{tenant}"), None)
    });
    let writer = WriteBufferedFn::routed(
        loader,
        resolve,
        routed_errors,
        Some(Arc::new(client)),
        Duration::from_secs(1),
        Duration::from_secs(10),
    );
    let mut handler = writer.into_handler().instantiate();

    let mut tenant_bytes = Vec::new();
    encode_key_bytes(&"t".to_string(), &mut tenant_bytes).expect("encodes tenant");
    let user_key = (tenant_bytes, 2_i64)
        .encode()
        .expect("encodes (key_bytes, shard)");

    // The first flush timer flushes rows 0..=9 and sets the idle timer of one hour.
    let state_store = Arc::new(SingleState::new(&state(10, 3)));
    let backend: Arc<dyn UserStateBackend> = Arc::clone(&state_store) as Arc<dyn UserStateBackend>;
    let timers = Arc::new(TimerCollector::new());
    let mut sink = Vec::<Vec<u8>>::new();
    let fired = TimerRecord::new_set(
        user_key,
        "",
        Instant::from_millis(100),
        Instant::from_millis(100),
    );
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_state_backend(Some(&backend))
            .with_timer_collector(Some(&timers));
        handler
            .on_timer("flush", &fired, &mut ctx)
            .expect("first flush timer succeeds");
    }
    let first_timers = timers.drain();
    assert_eq!(first_timers.len(), 1);
    assert_eq!(first_timers[0].family, "flush");
    let updated = StreamState::decode(&state_store.current().expect("state remains after flush"))
        .expect("decodes updated state");
    assert_eq!(updated.flushed, 9);
    assert!(!updated.flush_pending);
    assert_eq!(*fake_tables.gets.lock().expect("no test thread panics"), 1);

    // The second flush timer finds no new row, so it retires the stream and clears the state.
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_state_backend(Some(&backend))
            .with_timer_collector(Some(&timers));
        handler
            .on_timer("flush", &fired, &mut ctx)
            .expect("idle flush timer succeeds");
    }
    server.abort();
    assert!(
        state_store.current().is_none(),
        "idle timer clears stream state"
    );
    let second_timers = timers.drain();
    assert_eq!(second_timers.len(), 1);
    assert_eq!(second_timers[0].family, "expiry");
    assert_eq!(second_timers[0].record.action, TimerAction::Clear);
    assert_eq!(
        *fake_tables.gets.lock().expect("no test thread panics"),
        1,
        "MetadataCache serves the second timer without another get_table RPC"
    );
    let calls = answers.calls.lock().expect("no test thread panics").clone();
    assert_eq!(
        calls,
        [
            Call::Get(stream()),
            Call::Flush(stream(), 9),
            Call::Finalize(stream()),
        ]
    );
}

#[test]
fn a_full_writer_cache_drops_only_the_least_recently_used_stream() {
    let env = HarnessEnv::start();
    let input = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .build()
            .expect("valid schema"),
    );
    let selection =
        Selection::new(Arc::clone(&input), &FieldSelection::All, false).expect("selects id");
    let errors = Arc::new(write_failure_schema(&input));
    let columns = ArrowSchema::new(vec![ArrowField::new("id", DataType::Int64, true)]);
    let destination = Destination {
        table: TABLE.to_string(),
        arrow_schema: Bytes::from(schema_bytes(&columns).expect("encodes the schema")),
    };
    let encoder =
        Encoder::new(&selection, Arc::clone(&errors), &destination).expect("maps id to a column");
    let codec = SchemaRowCodec::new(Arc::clone(&input));
    let element = |shard: i64, id: i64| {
        let row = Row::new(Arc::clone(&input), vec![Some(FieldValue::Int64(id))]).unwrap();
        let mut encoded = encoder.encode(&codec, &[RowElement::Row(row)]).unwrap();
        (shard, encoded.batches.remove(0)).encode().unwrap()
    };
    let pipeline = Pipeline::new();
    let view = pipeline
        .apply("Destination", Create::new([destination.clone()]))
        .as_singleton();
    let writer = WriteBufferedFn::new(
        view,
        Arc::new(selection),
        errors,
        Some(Arc::new(env.write_client())),
        Duration::from_secs(1),
        Duration::from_secs(10),
    );
    let mut handler = writer.into_handler().instantiate();
    let side_input = SingletonSideInput {
        value: Bytes::from(destination.encode().expect("encodes destination")),
        windowing: SideInputWindowing::Global,
    };
    let state = Arc::new(KeyedStateBackend::default());
    let backend: Arc<dyn UserStateBackend> = Arc::clone(&state) as Arc<dyn UserStateBackend>;
    let timers = Arc::new(TimerCollector::new());
    let header = beam::coders::WindowedHeader::global(0, beam::coders::PaneInfo::NO_FIRING);
    let mut sink = Vec::<Vec<u8>>::new();
    let mut append = |shard: i64, id: i64| {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_header(&header)
            .with_side_inputs(Some(&side_input))
            .with_state_backend(Some(&backend))
            .with_timer_collector(Some(&timers));
        handler
            .process(&element(shard, id), &mut ctx)
            .expect("appends the batch");
    };

    // 257 shards open one stream each, one more than the cache keeps.
    (0..=256).for_each(|shard| append(shard, shard));
    let calls = env.write_state.calls_other_than_appends();
    (1..=256).for_each(|shard| append(shard, 1_000 + shard));
    assert_eq!(
        env.write_state.calls_other_than_appends(),
        calls,
        "the 256 most recent streams keep their writers"
    );
    append(0, 2_000);
    assert!(
        env.write_state.calls_other_than_appends() > calls,
        "the least recently used stream opens its writer again"
    );
}
