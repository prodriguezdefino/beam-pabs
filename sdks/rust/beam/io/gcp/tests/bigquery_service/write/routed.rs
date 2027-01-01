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

//! Routed Storage writes against a local fake of the BigQuery Write service and a fake
//! table service. Each test runs the steps of the write in the test, one bundle at a time.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use beam::Instant;
use beam::coders::{DefaultCoder, PaneInfo, RowCoder, TimerRecord, WindowedHeader};
use beam::destinations::{DestinationErrors, routed_failure_schema};
use beam::internals::{
    ElementSink, HandlerContext, PipelineInternals, TimerCollector, UserStateBackend,
};
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, FieldType, FieldValue, Row, Schema};
use beam::transforms::{Create, Map, PeriodicImpulse};
use beam::windowing::{FixedWindows, WindowFn};
use beam_io_arrow::EncodedBatch;
use beam_io_gcp::bigquery::write::commit::CommitClient;
use beam_io_gcp::bigquery::{CreateDisposition, Semantics, Write, WriteOptions, WriteRows};
use beam_io_gcp::runtime::block_on_async;

use crate::common::{HarnessEnv, KeyedStateBackend};

/// An element of the routed write tests: `tenant` selects the table.
#[derive(Clone, Debug, PartialEq, Eq, BeamRow)]
struct RoutedEvent {
    id: i64,
    tenant: String,
}

impl RoutedEvent {
    fn new(id: i64, tenant: &str) -> Self {
        Self {
            id,
            tenant: tenant.to_string(),
        }
    }
}

#[derive(Default)]
struct TaggedSink {
    output: Vec<Vec<u8>>,
    errors: Vec<Vec<u8>>,
}

impl ElementSink for TaggedSink {
    fn push(&mut self, element: Vec<u8>) -> Result<(), String> {
        self.output.push(element);
        Ok(())
    }

    fn push_tagged(&mut self, tag: &str, element: Vec<u8>) -> Result<(), String> {
        if tag == "errors" {
            self.errors.push(element);
        } else {
            self.output.push(element);
        }
        Ok(())
    }
}

/// Runs one bundle of the stateless step `transform_name` over the encoded `elements`.
fn run_stateless_bundle(
    pipeline: &Pipeline,
    transform_name: &str,
    elements: &[Vec<u8>],
    header: &WindowedHeader,
    input_schema: Option<&Arc<Schema>>,
) -> Result<TaggedSink, String> {
    let handlers = pipeline.transform_handlers();
    let mut handler = handlers
        .get(transform_name)
        .unwrap_or_else(|| panic!("missing handler '{transform_name}'"))
        .instantiate();
    handler.setup()?;
    handler.start_bundle()?;
    let mut sink = TaggedSink::default();
    for element in elements {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_header(header)
            .with_input_schema(input_schema);
        handler.process(element, &mut ctx)?;
    }
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_header(header)
            .with_input_schema(input_schema);
        handler.finish_bundle(&mut ctx)?;
    }
    handler.teardown()?;
    Ok(sink)
}

/// Runs one bundle of the buffered stateful step over the encoded `batches`, with state in
/// `state` and timers in `timers`. Returns the rejected rows.
fn run_buffered_bundle(
    pipeline: &Pipeline,
    transform_name: &str,
    batches: &[Vec<u8>],
    state: &Arc<KeyedStateBackend>,
    timers: &Arc<TimerCollector>,
) -> Result<Vec<Vec<u8>>, String> {
    let handlers = pipeline.transform_handlers();
    let mut handler = handlers
        .get(transform_name)
        .unwrap_or_else(|| panic!("missing handler '{transform_name}'"))
        .instantiate();
    let backend: Arc<dyn UserStateBackend> = Arc::clone(state) as Arc<dyn UserStateBackend>;
    let header = global_header();
    handler.setup()?;
    handler.start_bundle()?;
    let mut sink = TaggedSink::default();
    for batch in batches {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_header(&header)
            .with_state_backend(Some(&backend))
            .with_timer_collector(Some(timers));
        handler.process(batch, &mut ctx)?;
    }
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_header(&header)
            .with_state_backend(Some(&backend))
            .with_timer_collector(Some(timers));
        handler.finish_bundle(&mut ctx)?;
    }
    Ok(sink.output)
}

fn global_header() -> WindowedHeader {
    WindowedHeader::global(1_700_000_000_000, PaneInfo::NO_FIRING)
}

fn encode_all<T: DefaultCoder>(elements: &[T]) -> Vec<Vec<u8>> {
    elements
        .iter()
        .map(|element| element.encode().expect("encodes the element"))
        .collect()
}

fn event_errors() -> Arc<Schema> {
    Arc::new(routed_failure_schema(FieldType::row(
        RoutedEvent::beam_schema(),
    )))
}

/// The failure rows of `errors`, by the `id` of the failed row: the destination and the
/// message.
fn failures_by_id(schema: &Arc<Schema>, errors: &[Vec<u8>]) -> HashMap<i64, (String, String)> {
    errors
        .iter()
        .map(|bytes| {
            let row = RowCoder::decode_row(schema, &mut bytes.as_slice()).expect("decodes");
            let Some(Some(FieldValue::Row(failed))) = row.get_value("failed_row") else {
                panic!("missing failed_row: {row:?}");
            };
            let id = failed.get_i64("id").unwrap().unwrap();
            let text = |name: &str| row.get_string(name).unwrap().unwrap().to_string();
            (id, (text("destination"), text("error_message")))
        })
        .collect()
}

fn tenant_tables(
    base: &str,
) -> impl Fn(&String, &str) -> beam::Result<String> + Send + Sync + 'static {
    let base = base.to_string();
    move |tenant: &String, _: &str| match tenant.as_str() {
        "fail_resolve" | "bad" => Err(beam::Error::msg("blocked tenant")),
        "bad_spec" => Ok("not_a_valid_table".to_string()),
        tenant => Ok(format!("{base}_{tenant}")),
    }
}

#[test]
fn routed_at_least_once_writes_per_table_caches_metadata_and_tags_failures() {
    let env = HarnessEnv::start();
    let pipeline = Pipeline::new();
    let input = pipeline.apply("Events", Create::new([RoutedEvent::new(1, "us")]));
    let written = input.apply(
        "WriteAlo",
        Write::<RoutedEvent>::new(
            WriteOptions::new("p.d.events").with_semantics(Semantics::AtLeastOnce),
        )
        .with_client(env.write_client())
        .with_table_client(env.table_service())
        .with_destination(
            |e: &RoutedEvent| e.tenant.clone(),
            tenant_tables("p.d.events"),
        ),
    );
    let err_schema = written
        .failures
        .row_schema()
        .expect("routed failure schema");
    assert_eq!(err_schema, event_errors());

    let events = [
        RoutedEvent::new(10, "us"),
        RoutedEvent::new(20, "eu"),
        RoutedEvent::new(-5, "eu"),
        RoutedEvent::new(30, "us"),
        RoutedEvent::new(99, "fail_resolve"),
        RoutedEvent::new(100, "bad_spec"),
    ];
    let schema = RoutedEvent::beam_schema();
    let write_out = run_stateless_bundle(
        &pipeline,
        "WriteAlo/WriteDefaultStreams",
        &encode_all(&events),
        &global_header(),
        Some(&schema),
    )
    .expect("the first bundle writes");

    let state = &env.write_state;
    assert_eq!(
        state.table_ids("projects/p/datasets/d/tables/events_us"),
        [10, 30]
    );
    assert_eq!(
        state.table_ids("projects/p/datasets/d/tables/events_eu"),
        [20]
    );
    assert_eq!(env.tables.inserts.lock().unwrap().len(), 2);
    let opens = state.calls_other_than_appends();

    // The second bundle takes the table metadata and the default stream writer from the caches.
    run_stateless_bundle(
        &pipeline,
        "WriteAlo/WriteDefaultStreams",
        &encode_all(&[RoutedEvent::new(40, "us")]),
        &global_header(),
        Some(&schema),
    )
    .expect("the second bundle writes");
    assert_eq!(env.tables.gets.lock().unwrap().len(), 2);
    assert_eq!(state.calls_other_than_appends(), opens);
    assert_eq!(
        state.table_ids("projects/p/datasets/d/tables/events_us"),
        [10, 30, 40]
    );

    // A resolve error and a table spec that is not valid have no destination.
    let by_id = failures_by_id(&err_schema, &write_out.errors);
    assert_eq!(by_id.len(), 3, "{by_id:?}");
    assert_eq!(by_id[&99].0, "");
    assert!(by_id[&99].1.contains("blocked tenant"));
    assert_eq!(by_id[&100].0, "");
    assert!(by_id[&100].1.contains("Invalid table spec"));
    assert_eq!(by_id[&-5].0, "p.d.events_eu");
}

fn region_rows() -> (Arc<Schema>, impl Fn(i64, Option<&str>) -> Row) {
    let schema = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .nullable_field("region", FieldType::string())
            .build()
            .expect("valid schema"),
    );
    let row_schema = Arc::clone(&schema);
    let row = move |id: i64, region: Option<&str>| {
        Row::new(
            Arc::clone(&row_schema),
            vec![
                Some(FieldValue::Int64(id)),
                region.map(|s| FieldValue::String(s.to_string())),
            ],
        )
        .unwrap()
    };
    (schema, row)
}

#[test]
fn write_rows_destination_template_interpolates_encoded_rows_without_decoding() {
    let env = HarnessEnv::start();
    let (schema, row) = region_rows();
    let pipeline = Pipeline::new();
    let input = pipeline
        .apply("Rows", Create::new([row(1, Some("us"))]))
        .with_row_schema(&schema);
    let written = input.apply(
        "WriteTpl",
        WriteRows::new(WriteOptions::new("p.d.events").with_semantics(Semantics::AtLeastOnce))
            .with_client(env.write_client())
            .with_table_client(env.table_service())
            .with_destination_template("{region}"),
    );
    let err_schema = written.failures.row_schema().unwrap();

    let raw_rows = [
        row(1, Some("p.d.events_us")).to_row_bytes().unwrap(),
        row(2, Some("p.d.events_eu")).to_row_bytes().unwrap(),
        // A null region gives the table spec "", so the row fails with no destination.
        row(3, None).to_row_bytes().unwrap(),
    ];
    let write_out = run_stateless_bundle(
        &pipeline,
        "WriteTpl/WriteDefaultStreams",
        &raw_rows,
        &global_header(),
        Some(&schema),
    )
    .expect("the template write reads the encoded rows");

    let state = &env.write_state;
    assert_eq!(
        state.table_ids("projects/p/datasets/d/tables/events_us"),
        [1]
    );
    assert_eq!(
        state.table_ids("projects/p/datasets/d/tables/events_eu"),
        [2]
    );
    assert_eq!(write_out.errors.len(), 1);
    let err_row = RowCoder::decode_row(&err_schema, &mut write_out.errors[0].as_slice()).unwrap();
    assert_eq!(err_row.get_string("destination").unwrap(), Some(""));
}

#[test]
fn a_window_template_names_the_window_of_each_row() {
    let env = HarnessEnv::start();
    let (schema, row) = region_rows();
    let pipeline = Pipeline::new();
    let input = pipeline
        .apply("Rows", Create::new([row(1, Some("us"))]))
        .with_row_schema(&schema);
    let written = input.apply(
        "WriteWindow",
        WriteRows::new(WriteOptions::new("p.d.events").with_semantics(Semantics::AtLeastOnce))
            .with_client(env.write_client())
            .with_table_client(env.table_service())
            .with_destination_template("p.d.events_{$WINDOW}"),
    );
    let err_schema = written.failures.row_schema().unwrap();

    let timestamp = Instant::from_millis(1_724_846_400_000);
    let windows = FixedWindows::of(Duration::from_secs(60)).assign_windows(timestamp);
    let header = WindowedHeader::global(timestamp.as_millis(), PaneInfo::NO_FIRING)
        .with_windows(&windows)
        .unwrap();
    let write_out = run_stateless_bundle(
        &pipeline,
        "WriteWindow/WriteDefaultStreams",
        &[row(-1, Some("us")).to_row_bytes().unwrap()],
        &header,
        Some(&schema),
    )
    .expect("the window write runs");

    assert_eq!(write_out.errors.len(), 1);
    let err_row = RowCoder::decode_row(&err_schema, &mut write_out.errors[0].as_slice()).unwrap();
    assert_eq!(
        err_row.get_string("destination").unwrap(),
        Some("p.d.events_[2024-08-28T12:00:00.000Z..2024-08-28T12:01:00.000Z)")
    );
}

/// Groups the `(table, stream)` outputs of a pending write by table.
fn streams_by_table(output: &[Vec<u8>]) -> HashMap<String, Vec<String>> {
    output.iter().fold(HashMap::new(), |mut tables, bytes| {
        let (table, stream) = <(String, String)>::decode(bytes).unwrap();
        tables.entry(table).or_default().push(stream);
        tables
    })
}

/// Commits the streams of each table against the fake service, as the commit step does.
fn commit_all(env: &HarnessEnv, tables: HashMap<String, Vec<String>>) {
    let endpoint = env.endpoint.clone();
    block_on_async(async move {
        let client = CommitClient::connect(Some(&endpoint)).await?;
        for (table, streams) in tables {
            client.commit_streams(&table, streams).await?;
        }
        Ok(())
    })
    .expect("commits the streams of each table");
}

#[test]
fn routed_bounded_exactly_once_commits_pending_streams_per_table() {
    let env = HarnessEnv::start();
    let pipeline = Pipeline::new();
    let keyed = pipeline.apply(
        "KeyedEvents",
        Create::new([("us".to_string(), RoutedEvent::new(1, "us"))]),
    );
    keyed.apply(
        "WritePending",
        Write::<RoutedEvent>::new(WriteOptions::new("p.d.orders"))
            .with_client(env.write_client())
            .with_table_client(env.table_service())
            .with_routed_input(|k: &String, base: &str| Ok(format!("{base}_{k}"))),
    );

    let items = [
        ("us".to_string(), RoutedEvent::new(11, "us")),
        ("ap".to_string(), RoutedEvent::new(22, "ap")),
        ("us".to_string(), RoutedEvent::new(33, "us")),
    ];
    let pending_out = run_stateless_bundle(
        &pipeline,
        "WritePending/WritePendingStreams",
        &encode_all(&items),
        &global_header(),
        Some(&RoutedEvent::beam_schema()),
    )
    .expect("the write finalizes the stream of each table");
    assert!(pending_out.errors.is_empty());
    let tables = streams_by_table(&pending_out.output);
    assert_eq!(tables.len(), 2);
    assert_eq!(env.write_state.finalized_streams.lock().unwrap().len(), 2);

    commit_all(&env, tables);
    let state = &env.write_state;
    assert_eq!(
        state.table_ids("projects/p/datasets/d/tables/orders_us"),
        [11, 33]
    );
    assert_eq!(
        state.table_ids("projects/p/datasets/d/tables/orders_ap"),
        [22]
    );
    assert_eq!(state.committed_by_table.lock().unwrap().len(), 2);
}

#[test]
fn more_tables_than_open_writers_close_the_oldest_and_commit_every_stream() {
    let env = HarnessEnv::start();
    let pipeline = Pipeline::new();
    let input = pipeline.apply("Events", Create::new([RoutedEvent::new(1, "t00")]));
    input.apply(
        "WriteMany",
        Write::<RoutedEvent>::new(WriteOptions::new("p.d.many"))
            .with_client(env.write_client())
            .with_table_client(env.table_service())
            .with_destination(
                |e: &RoutedEvent| e.tenant.clone(),
                tenant_tables("p.d.many"),
            ),
    );

    // 25 tables, two rounds: a bundle keeps 20 writers open, so each table gets two streams.
    let events: Vec<RoutedEvent> = (0..50)
        .map(|id| RoutedEvent::new(id, &format!("t{:02}", id % 25)))
        .collect();
    let pending_out = run_stateless_bundle(
        &pipeline,
        "WriteMany/WritePendingStreams",
        &encode_all(&events),
        &global_header(),
        Some(&RoutedEvent::beam_schema()),
    )
    .expect("the write closes the oldest writers");
    let tables = streams_by_table(&pending_out.output);
    assert_eq!(tables.len(), 25);
    assert!(
        tables.values().all(|streams| streams.len() == 2),
        "{tables:?}"
    );

    commit_all(&env, tables);
    let state = &env.write_state;
    let committed = state.committed_by_table.lock().unwrap().clone();
    assert_eq!(committed.len(), 25);
    assert!(
        committed.values().all(|streams| streams.len() == 2),
        "{committed:?}"
    );
    assert_eq!(
        state.table_ids("projects/p/datasets/d/tables/many_t07"),
        [7, 32]
    );
}

/// The batches that the encode step emits, one element for each batch.
fn split_batches(pipeline: &Pipeline, prefix: &str, encoded: &TaggedSink) -> Vec<Vec<u8>> {
    run_stateless_bundle(
        pipeline,
        &format!("{prefix}/SplitBatches"),
        &encoded.output,
        &global_header(),
        None,
    )
    .expect("splits the batches")
    .output
}

fn buffered_write(env: &HarnessEnv, pipeline: &Pipeline, name: &str, streams: u32) -> Arc<Schema> {
    let events = pipeline
        .apply("Ticks", PeriodicImpulse::new(Duration::from_secs(1)))
        .apply("ToEvent", Map::new(|i: i64| RoutedEvent::new(i, "us")));
    let written = events.apply(
        name,
        Write::<RoutedEvent>::new(WriteOptions::new("p.d.stream_events").with_num_streams(streams))
            .with_client(env.write_client())
            .with_table_client(env.table_service())
            .with_destination(
                |e: &RoutedEvent| e.tenant.clone(),
                tenant_tables("p.d.stream_events"),
            ),
    );
    written.failures.row_schema().unwrap()
}

#[test]
fn routed_unbounded_exactly_once_encodes_batches_writes_buffered_and_retires_idle() {
    let env = HarnessEnv::start();
    let pipeline = Pipeline::new();
    let err_schema = buffered_write(&env, &pipeline, "WriteBuf", 2);

    let events = [
        RoutedEvent::new(1, "us"),
        RoutedEvent::new(2, "eu"),
        RoutedEvent::new(-9, "eu"),
        RoutedEvent::new(77, "bad"),
    ];
    let encode_out = run_stateless_bundle(
        &pipeline,
        "WriteBuf/Encode",
        &encode_all(&events),
        &global_header(),
        Some(&RoutedEvent::beam_schema()),
    )
    .expect("the encode step runs");

    // The resolve error of `bad` fails before the shuffle, with no destination.
    assert_eq!(encode_out.errors.len(), 1);
    let encode_err =
        RowCoder::decode_row(&err_schema, &mut encode_out.errors[0].as_slice()).unwrap();
    assert_eq!(encode_err.get_string("destination").unwrap(), Some(""));

    let batches = split_batches(&pipeline, "WriteBuf", &encode_out);
    let keys: Vec<Vec<u8>> = batches
        .iter()
        .map(|bytes| {
            let (key, _) = <((Vec<u8>, i64), EncodedBatch)>::decode(bytes).unwrap();
            key.encode().unwrap()
        })
        .collect();
    let state = Arc::new(KeyedStateBackend::default());
    let timers = Arc::new(TimerCollector::new());
    let rejected = run_buffered_bundle(
        &pipeline,
        "WriteBuf/WriteBufferedStreams",
        &batches,
        &state,
        &timers,
    )
    .expect("the buffered step writes");

    // BigQuery rejects `-9`, so it fails with the table of `eu`, and `2` lands.
    assert_eq!(rejected.len(), 1);
    let rejected = RowCoder::decode_row(&err_schema, &mut rejected[0].as_slice()).unwrap();
    assert_eq!(
        rejected.get_string("destination").unwrap(),
        Some("p.d.stream_events_eu")
    );
    let write_state = &env.write_state;
    assert_eq!(
        write_state.table_ids("projects/p/datasets/d/tables/stream_events_us"),
        [1]
    );
    assert_eq!(
        write_state.table_ids("projects/p/datasets/d/tables/stream_events_eu"),
        [2]
    );

    // The first flush timer of a key flushes its rows, and the second retires the idle stream.
    let _ = timers.drain();
    let handlers = pipeline.transform_handlers();
    let mut handler = handlers
        .get("WriteBuf/WriteBufferedStreams")
        .unwrap()
        .instantiate();
    let backend: Arc<dyn UserStateBackend> = Arc::clone(&state) as Arc<dyn UserStateBackend>;
    let mut sink = TaggedSink::default();
    for key in &keys {
        for _ in 0..2 {
            let fired = TimerRecord::new_set(
                key.clone(),
                "",
                Instant::from_millis(1_000),
                Instant::from_millis(1_000),
            );
            let header = global_header();
            let mut ctx = HandlerContext::new(&mut sink)
                .with_header(&header)
                .with_state_backend(Some(&backend))
                .with_timer_collector(Some(&timers));
            handler.on_timer("flush", &fired, &mut ctx).unwrap();
        }
    }
    assert!(
        state.cells.lock().unwrap().is_empty(),
        "the idle timers clear every state"
    );
    assert_eq!(write_state.finalized_streams.lock().unwrap().len(), 2);
}

#[test]
fn a_retried_buffered_bundle_retires_the_stream_and_writes_to_a_new_one() {
    let env = HarnessEnv::start();
    let pipeline = Pipeline::new();
    buffered_write(&env, &pipeline, "WriteRetry", 1);
    let encode = |events: &[RoutedEvent]| {
        let encoded = run_stateless_bundle(
            &pipeline,
            "WriteRetry/Encode",
            &encode_all(events),
            &global_header(),
            Some(&RoutedEvent::beam_schema()),
        )
        .expect("the encode step runs");
        split_batches(&pipeline, "WriteRetry", &encoded)
    };
    let state = Arc::new(KeyedStateBackend::default());
    let timers = Arc::new(TimerCollector::new());
    let write = |batches: &[Vec<u8>]| {
        run_buffered_bundle(
            &pipeline,
            "WriteRetry/WriteBufferedStreams",
            batches,
            &state,
            &timers,
        )
        .expect("the buffered step writes")
    };

    write(&encode(&[
        RoutedEvent::new(1, "us"),
        RoutedEvent::new(2, "us"),
    ]));
    let committed = state.cells.lock().unwrap().clone();
    let second = encode(&[RoutedEvent::new(3, "us")]);
    write(&second);
    // The runner retries the second bundle with the state of the first one.
    *state.cells.lock().unwrap() = committed;
    write(&second);

    let write_state = &env.write_state;
    let old = "projects/p/datasets/d/tables/stream_events_us/streams/s_0";
    let new = "projects/p/datasets/d/tables/stream_events_us/streams/s_1";
    assert_eq!(
        write_state.flushed_offsets.lock().unwrap().get(old),
        Some(&1)
    );
    assert_eq!(*write_state.finalized_streams.lock().unwrap(), [old]);
    assert_eq!(
        write_state.appended_ids.lock().unwrap().get(new),
        Some(&vec![3])
    );
}

/// An at-least-once write that does not create its tables.
fn never_create_write(env: &HarnessEnv) -> Write<RoutedEvent> {
    Write::<RoutedEvent>::new(
        WriteOptions::new("p.d.events")
            .with_semantics(Semantics::AtLeastOnce)
            .with_create_disposition(CreateDisposition::CreateNever),
    )
    .with_client(env.write_client())
    .with_table_client(env.table_service())
    .with_destination(
        |e: &RoutedEvent| e.tenant.clone(),
        tenant_tables("p.d.events"),
    )
}

#[test]
fn failed_table_metadata_load_fails_the_bundle_and_caches_failure_backoff() {
    let env = HarnessEnv::start();
    let pipeline = Pipeline::new();
    let input = pipeline.apply("Events", Create::new([RoutedEvent::new(1, "missing")]));
    input.apply("WriteNeverCreate", never_create_write(&env));

    let raw = encode_all(&[RoutedEvent::new(1, "missing")]);
    let schema = RoutedEvent::beam_schema();
    let run = || {
        run_stateless_bundle(
            &pipeline,
            "WriteNeverCreate/WriteDefaultStreams",
            &raw,
            &global_header(),
            Some(&schema),
        )
    };
    let Err(error) = run() else {
        panic!("a missing table with CREATE_NEVER fails the bundle");
    };
    assert!(error.contains("CREATE_NEVER"), "{error}");

    // The retry finds the failure in the cache and makes no other table call.
    run().err().expect("the retry fails too");
    assert_eq!(env.tables.gets.lock().unwrap().len(), 1);
}

#[test]
fn a_missing_table_goes_to_the_failures_with_destination_errors_to_failures() {
    let env = HarnessEnv::start();
    let pipeline = Pipeline::new();
    let input = pipeline.apply("Events", Create::new([RoutedEvent::new(1, "missing")]));
    let written = input.apply(
        "WriteToFailures",
        never_create_write(&env).with_destination_errors(DestinationErrors::ToFailures),
    );
    let err_schema = written.failures.row_schema().unwrap();

    let events = [
        RoutedEvent::new(1, "missing"),
        RoutedEvent::new(2, "missing"),
    ];
    let write_out = run_stateless_bundle(
        &pipeline,
        "WriteToFailures/WriteDefaultStreams",
        &encode_all(&events),
        &global_header(),
        Some(&RoutedEvent::beam_schema()),
    )
    .expect("a missing table does not fail the bundle");

    let by_id = failures_by_id(&err_schema, &write_out.errors);
    assert_eq!(by_id.len(), 2, "{by_id:?}");
    for (destination, message) in by_id.values() {
        assert_eq!(destination, "p.d.events_missing");
        assert!(message.contains("CREATE_NEVER"), "{message}");
    }
    assert_eq!(env.tables.gets.lock().unwrap().len(), 1);
}
