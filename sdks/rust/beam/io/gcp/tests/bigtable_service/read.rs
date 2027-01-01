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

//! Bigtable `SampleRowKeys` and `ReadRows` against the mock server.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use beam::coders::DefaultCoder;
use beam::internals::HandlerContext;
use beam::schema::{Row, RowElement};
use beam::transforms::DoFn;
use beam::transforms::sdf::{ProcessContinuation, RestrictionTracker, SplittableDoFn};
use beam_io_gcp::bigtable::proto::read_rows_response::CellChunk;
use beam_io_gcp::bigtable::proto::read_rows_response::cell_chunk::RowStatus;
use beam_io_gcp::bigtable::proto::{
    BytesValue, ReadRowsResponse, RowFilter, SampleRowKeysResponse, StringValue,
};
use beam_io_gcp::bigtable::read::reader::ReadRangesFn;
use beam_io_gcp::bigtable::read::restriction::{KeyRangeRestriction, KeyRangeTracker};
use beam_io_gcp::bigtable::read::sample::SampleKeyRangesFn;
use beam_io_gcp::bigtable::{
    BigtableColumn, ReadOptions, ReadTarget, RowFilterExt as _, flattened_row_schema,
    read_failure_schema,
};
use bytes::Bytes;
use tonic::Status;

use crate::common::{MockBigtableState, TaggedSink, VecSink, start_mock_bigtable};

#[test]
fn sample_and_read_materialized_view_with_databoost_and_value_bitmask_filter() {
    let state = Arc::new(MockBigtableState {
        samples: vec![
            SampleRowKeysResponse {
                row_key: Bytes::from_static(b"k5"),
                offset_bytes: 1000,
            },
            SampleRowKeysResponse {
                row_key: Bytes::new(),
                offset_bytes: 2000,
            },
        ],
        read_responses: vec![ReadRowsResponse {
            chunks: vec![CellChunk {
                row_key: Bytes::from_static(b"k1"),
                family_name: Some(StringValue {
                    value: "agg".to_string(),
                }),
                qualifier: Some(BytesValue {
                    value: Bytes::from_static(b"total"),
                }),
                timestamp_micros: 500,
                labels: Vec::new(),
                value: Bytes::from_static(b"99"),
                value_size: 0,
                row_status: Some(RowStatus::CommitRow(true)),
            }],
            last_scanned_row_key: Bytes::new(),
            ..Default::default()
        }],
        ..MockBigtableState::default()
    });
    let endpoint = start_mock_bigtable(Arc::clone(&state));

    let target = ReadTarget::materialized_view("proj", "inst", "daily_mv");
    let bitmask = RowFilter::column_value_bitmask("agg", "total", vec![0x30, 0x30]);
    let options = ReadOptions::new(target.clone())
        .with_app_profile_id("databoost-isolation")
        .with_row_filter(&bitmask)
        .with_endpoint(&endpoint);

    let mut sample_fn = SampleKeyRangesFn {
        target,
        app_profile_id: Some("databoost-isolation".to_string()),
        start_key: Vec::new(),
        end_key: Vec::new(),
        max_initial_bundles: 16,
        sub_split_tablets: true,
        attempt_timeout: Duration::from_secs(5),
        endpoint: Some(endpoint),
        client: None,
    };
    let mut range_sink = VecSink::default();
    {
        let mut hctx = HandlerContext::new(&mut range_sink);
        let mut sample_ctx = hctx.as_process_context::<KeyRangeRestriction>();
        sample_fn
            .process_element(Vec::new(), &mut sample_ctx)
            .unwrap();
    }
    let emitted_ranges: Vec<KeyRangeRestriction> = range_sink
        .0
        .iter()
        .map(|b| KeyRangeRestriction::decode(b).unwrap())
        .collect();
    assert_eq!(emitted_ranges.len(), 2);

    let read_container = Arc::new(beam::internals::MetricsContainer::new());
    let mut read_fn: ReadRangesFn<RowElement> = ReadRangesFn::new(options, false, None);
    let restriction = KeyRangeRestriction::new(Vec::new(), b"k5".to_vec(), 1000);
    let tracker = read_fn.create_tracker(&restriction);
    let mut row_sink = VecSink::default();
    {
        let _scope = beam::internals::MetricsScope::enter(
            Arc::clone(&read_container),
            Arc::from("ReadRanges"),
        );
        let mut hctx = HandlerContext::new(&mut row_sink);
        let mut read_ctx = hctx.as_process_context::<RowElement>();
        let cont = read_fn
            .process_element(restriction, &tracker, &mut read_ctx)
            .unwrap();
        assert_eq!(cont, ProcessContinuation::Stop);
    }
    tracker.check_done().unwrap();

    let read_metrics = beam::metrics::MetricResults::from_container(&read_container);
    assert_eq!(
        read_metrics.counter_for_transform("ReadRanges", "bigtable", "rows_read"),
        Some(1)
    );
    let sources = read_metrics
        .string_set(
            beam::metrics::LINEAGE_NAMESPACE,
            beam::metrics::LINEAGE_SOURCES,
        )
        .expect("source lineage recorded");
    assert!(sources.values().contains("bigtable:proj.inst.daily_mv"));

    assert_eq!(row_sink.0.len(), 1);
    let decoded_row = Row::from_row_bytes(&flattened_row_schema(), &row_sink.0[0]).unwrap();
    let col = BigtableColumn::try_from(&decoded_row).unwrap();
    assert_eq!(col.key, b"k1");
    assert_eq!(col.family_name, "agg");
    assert_eq!(col.latest_value(), Some(&b"99"[..]));

    // Verify Data Boost + MaterializedView routing headers and proto fields.
    let headers = state.routing_headers.lock().unwrap();
    assert!(
        headers
            .iter()
            .all(|h| h
                == "name=projects%2Fproj%2Finstances%2Finst&app_profile_id=databoost-isolation")
    );
    let read_reqs = state.read_requests.lock().unwrap();
    assert_eq!(
        read_reqs[0].materialized_view_name,
        "projects/proj/instances/inst/materializedViews/daily_mv"
    );
    assert_eq!(read_reqs[0].app_profile_id, "databoost-isolation");
    assert_eq!(read_reqs[0].filter, Some(bitmask));
}

#[test]
fn sparse_scan_advances_progress_on_scanned_heartbeats_and_self_checkpoints() {
    let state = Arc::new(MockBigtableState {
        read_responses: vec![
            ReadRowsResponse {
                chunks: Vec::new(),
                last_scanned_row_key: Bytes::from_static(b"key-0500"),
                ..Default::default()
            },
            ReadRowsResponse {
                chunks: Vec::new(),
                last_scanned_row_key: Bytes::from_static(b"key-0900"),
                ..Default::default()
            },
        ],
        read_delay: Some(Duration::from_millis(15)),
        ..MockBigtableState::default()
    });
    let endpoint = start_mock_bigtable(Arc::clone(&state));

    let options = ReadOptions::new(ReadTarget::table("p", "i", "t"))
        .with_max_silent_scan_duration(Duration::from_millis(5))
        .with_endpoint(&endpoint);

    let mut read_fn: ReadRangesFn<RowElement> = ReadRangesFn::new(options, true, None);
    let restriction = KeyRangeRestriction::new(b"key-0000".to_vec(), b"key-9999".to_vec(), 10_000);
    let tracker = read_fn.create_tracker(&restriction);

    let mut sink = VecSink::default();
    let cont = {
        let mut hctx = HandlerContext::new(&mut sink);
        let mut ctx = hctx.as_process_context::<RowElement>();
        read_fn
            .process_element(restriction, &tracker, &mut ctx)
            .unwrap()
    };

    // Because `max_silent_scan_duration` is 5ms and each heartbeat takes 15ms, the reader
    // claims `"key-0500"`, advances progress, and returns `ProcessContinuation::Resume`.
    assert_eq!(cont, ProcessContinuation::Resume);
    assert_eq!(
        tracker.last_claimed_key().as_deref(),
        Some(&b"key-0500"[..])
    );
    assert!(tracker.current_progress().work_completed > 0.0);

    // Runner checkpoints at 0.0 after `ProcessContinuation::Resume`.
    let (primary, residual) = tracker.try_split(0.0).unwrap();
    assert_eq!(primary.end_key, b"key-0500\0");
    assert_eq!(residual.start_key, b"key-0500\0");
    tracker.check_done().unwrap();
}

fn committed_cell(key: &'static [u8]) -> ReadRowsResponse {
    ReadRowsResponse {
        chunks: vec![CellChunk {
            row_key: Bytes::from_static(key),
            family_name: Some(StringValue {
                value: "cf".to_string(),
            }),
            qualifier: Some(BytesValue {
                value: Bytes::from_static(b"q"),
            }),
            timestamp_micros: 1,
            labels: Vec::new(),
            value: Bytes::from_static(b"v"),
            value_size: 0,
            row_status: Some(RowStatus::CommitRow(true)),
        }],
        last_scanned_row_key: Bytes::new(),
        ..Default::default()
    }
}

/// Runs one `process_element` call of the failures mode and returns its continuation.
fn process_with_failures(
    read_fn: &mut ReadRangesFn<Result<RowElement, Row>>,
    restriction: KeyRangeRestriction,
    tracker: &KeyRangeTracker,
    sink: &mut TaggedSink,
) -> ProcessContinuation {
    let mut hctx = HandlerContext::new(sink);
    let mut ctx = hctx.as_process_context::<Result<RowElement, Row>>();
    read_fn
        .process_element(restriction, tracker, &mut ctx)
        .unwrap()
}

#[test]
fn failures_output_resumes_after_a_permanent_stream_error_and_names_unread_ranges() {
    let state = Arc::new(MockBigtableState {
        read_scripts: Mutex::new(VecDeque::from([
            vec![
                Ok(committed_cell(b"k1")),
                Err(Status::invalid_argument("corrupt tablet")),
            ],
            vec![Err(Status::invalid_argument("corrupt tablet"))],
        ])),
        ..MockBigtableState::default()
    });
    let endpoint = start_mock_bigtable(Arc::clone(&state));
    let options = ReadOptions::new(ReadTarget::table("p", "i", "t")).with_endpoint(&endpoint);
    let mut read_fn: ReadRangesFn<Result<RowElement, Row>> = ReadRangesFn::new(options, true, None);

    // The error after `k1` emits a failure and resumes after `k1`, so the rest is read later.
    let restriction = KeyRangeRestriction::new(b"k0".to_vec(), b"k9".to_vec(), 1000);
    let tracker = read_fn.create_tracker(&restriction);
    let mut sink = TaggedSink::default();
    let cont = process_with_failures(&mut read_fn, restriction, &tracker, &mut sink);
    assert_eq!(cont, ProcessContinuation::Resume);
    assert_eq!(sink.output.len(), 1);
    assert_eq!(sink.errors.len(), 1);
    let err_row = Row::from_row_bytes(read_failure_schema(), &sink.errors[0]).unwrap();
    assert_eq!(err_row.get_bytes("row_key").unwrap(), Some(&b"k1"[..]));
    let (_, residual) = tracker.try_split(0.0).unwrap();
    assert_eq!(residual.start_key, b"k1\0");
    assert_eq!(residual.end_key, b"k9");
    tracker.check_done().unwrap();

    // The same error before the first claimed key stops, and the failure names the unread range.
    let tracker = read_fn.create_tracker(&residual);
    let mut sink = TaggedSink::default();
    let cont = process_with_failures(&mut read_fn, residual, &tracker, &mut sink);
    assert_eq!(cont, ProcessContinuation::Stop);
    assert!(sink.output.is_empty());
    assert_eq!(sink.errors.len(), 1);
    let err_row = Row::from_row_bytes(read_failure_schema(), &sink.errors[0]).unwrap();
    let msg = err_row.get_string("error_message").unwrap().unwrap();
    assert!(msg.contains("corrupt tablet"), "msg = {msg}");
    assert!(msg.contains(r"[k1\x00, k9) is not read"), "msg = {msg}");
    tracker.check_done().unwrap();
}
