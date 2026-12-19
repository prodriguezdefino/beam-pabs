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

//! The static Bigtable write against the mock server: retries, rejections and throttling.

use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use beam::internals::{BundleHandler, DoFnHandler, HandlerContext};
use beam::schema::Row;
use beam_io_gcp::bigtable::proto::mutate_rows_response::Entry as MutateRespEntry;
use beam_io_gcp::bigtable::proto::{
    Duration as ProtoDuration, MutateRowsResponse, RateLimitInfo, Status as RpcStatus,
};
use beam_io_gcp::bigtable::write::decode::MutationInputKind;
use beam_io_gcp::bigtable::write::writer::WriteMutationsFn;
use beam_io_gcp::bigtable::{
    BigtableMutation, WriteOptions, WriteTarget, mutation_schema, write_failure_schema,
};
use tonic::Status;

use crate::common::{MockBigtableState, VecSink, start_mock_bigtable};

#[test]
fn write_mutations_retries_transient_per_row_errors_and_routes_permanent_rejections() {
    let state = Arc::new(MockBigtableState::default());
    let endpoint = start_mock_bigtable(Arc::clone(&state));

    let options = WriteOptions::new(WriteTarget::table("p", "i", "written"))
        .with_app_profile_id("write-profile")
        .with_max_elements_per_batch(2)
        .with_endpoint(&endpoint);

    let in_schema = mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&in_schema));
    let write_fn = WriteMutationsFn::new(
        Arc::new(options),
        MutationInputKind::Flat,
        Arc::clone(&in_schema),
        Arc::clone(&err_schema),
        None,
    );
    let mut handler = DoFnHandler::new(write_fn);

    let rows = [
        Row::from(BigtableMutation::set_cell("ok-key", "cf", "q", "v1")),
        Row::from(BigtableMutation::set_cell("flaky-key", "cf", "q", "v2")),
        Row::from(BigtableMutation::set_cell("bad-key", "cf", "q", "v3")),
    ];

    let write_container = Arc::new(beam::internals::MetricsContainer::new());
    let mut sink = VecSink::default();
    {
        let _scope = beam::internals::MetricsScope::enter(
            Arc::clone(&write_container),
            Arc::from("WriteMutations"),
        );
        handler.start_bundle().unwrap();
        for r in rows {
            let mut hctx = HandlerContext::new(&mut sink);
            handler
                .process(&r.to_row_bytes().unwrap(), &mut hctx)
                .unwrap();
        }
        let mut hctx = HandlerContext::new(&mut sink);
        handler.finish_bundle(&mut hctx).unwrap();
    }

    // `flaky-key` was retried and succeeded on the second call; only `bad-key` was emitted as an error Row.
    assert_eq!(sink.0.len(), 1);
    let err_row = Row::from_row_bytes(&err_schema, &sink.0[0]).unwrap();
    let msg = err_row.get_string("error_message").unwrap().unwrap();
    assert!(msg.contains("bad row key"), "msg = {msg}");
    assert!(state.mutate_calls.load(Ordering::SeqCst) >= 2);

    let write_metrics = beam::metrics::MetricResults::from_container(&write_container);
    assert_eq!(
        write_metrics.counter_for_transform("WriteMutations", "bigtable", "mutations_written"),
        Some(2)
    );
    assert!(
        write_metrics
            .counter_for_transform("WriteMutations", "bigtable", "bytes_written")
            .unwrap_or(0)
            > 0
    );
    assert_eq!(
        write_metrics.counter_for_transform("WriteMutations", "bigtable", "write_retries"),
        Some(1)
    );
    // UNAVAILABLE is not server push-back: the wait is a retry wait, not throttling.
    assert!(
        write_metrics
            .counter_for_transform(
                "WriteMutations",
                "bigtable",
                beam::metrics::RETRY_WAIT_COUNTER_NAME,
            )
            .unwrap_or(0)
            >= 100
    );
    assert_eq!(
        write_metrics.counter_for_transform(
            "WriteMutations",
            beam::metrics::THROTTLE_TIME_NAMESPACE,
            beam::metrics::THROTTLE_TIME_COUNTER_NAME,
        ),
        None
    );
    let sinks = write_metrics
        .string_set(
            beam::metrics::LINEAGE_NAMESPACE,
            beam::metrics::LINEAGE_SINKS,
        )
        .expect("sink lineage recorded");
    assert!(sinks.values().contains("bigtable:p.i.written"));
    // A per-row error does not fail the call.
    let calls = i64::try_from(state.mutate_calls.load(Ordering::SeqCst)).unwrap();
    assert_eq!(
        beam_test_utils::request_counts(
            "//bigtable.googleapis.com/projects/p/instances/i/tables/written"
        ),
        [("ok".to_string(), calls)]
    );
}

/// Writes `rows` one per batch, with up to `max_in_flight` batches at a time, to a mock that
/// answers each batch with a 100 ms `RateLimitInfo`. Returns the outputs, the metrics and the
/// wall time of the bundle in milliseconds.
fn write_with_rate_limit(
    rows: &[Row],
    max_in_flight: usize,
) -> (VecSink, beam::metrics::MetricResults, i64) {
    let state = Arc::new(MockBigtableState {
        mutate_rate_limit: Some(RateLimitInfo {
            period: Some(ProtoDuration {
                seconds: 0,
                nanos: 100_000_000,
            }),
            factor: 0.5,
        }),
        ..MockBigtableState::default()
    });
    let endpoint = start_mock_bigtable(Arc::clone(&state));

    let options = WriteOptions::new(WriteTarget::table("p", "i", "throttled"))
        .with_max_elements_per_batch(1)
        .with_max_in_flight_requests(max_in_flight)
        .with_flow_control(true)
        .with_endpoint(&endpoint);

    let in_schema = mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&in_schema));
    let write_fn = WriteMutationsFn::new(
        Arc::new(options),
        MutationInputKind::Flat,
        Arc::clone(&in_schema),
        Arc::clone(&err_schema),
        None,
    );
    let mut handler = DoFnHandler::new(write_fn);

    let write_container = Arc::new(beam::internals::MetricsContainer::new());
    let mut sink = VecSink::default();
    let started = std::time::Instant::now();
    {
        let _scope = beam::internals::MetricsScope::enter(
            Arc::clone(&write_container),
            Arc::from("WriteMutations"),
        );
        handler.start_bundle().unwrap();
        for r in rows {
            let mut hctx = HandlerContext::new(&mut sink);
            handler
                .process(&r.to_row_bytes().unwrap(), &mut hctx)
                .unwrap();
        }
        let mut hctx = HandlerContext::new(&mut sink);
        handler.finish_bundle(&mut hctx).unwrap();
    }
    let wall_ms = i64::try_from(started.elapsed().as_millis()).unwrap();
    let metrics = beam::metrics::MetricResults::from_container(&write_container);
    (sink, metrics, wall_ms)
}

fn throttling_ms(metrics: &beam::metrics::MetricResults) -> i64 {
    metrics
        .counter_for_transform(
            "WriteMutations",
            beam::metrics::THROTTLE_TIME_NAMESPACE,
            beam::metrics::THROTTLE_TIME_COUNTER_NAME,
        )
        .unwrap_or(0)
}

/// A batch after a `RateLimitInfo` push-back waits at the flow-control gate, and the wait
/// counts as throttling.
#[test]
fn write_mutations_records_throttling_from_rate_limit_info_on_completed_batches() {
    // One all-succeeded batch and one partial batch with only permanent rejections.
    let rows = [
        Row::from(BigtableMutation::set_cell("ok-key", "cf", "q", "v1")),
        Row::from(BigtableMutation::set_cell("bad-key", "cf", "q", "v2")),
    ];
    let (sink, write_metrics, wall_ms) = write_with_rate_limit(&rows, 1);

    assert_eq!(sink.0.len(), 1);
    assert_eq!(
        write_metrics.counter_for_transform("WriteMutations", "bigtable", "mutations_written"),
        Some(1)
    );
    assert_eq!(
        write_metrics.counter_for_transform("WriteMutations", "bigtable", "write_retries"),
        None
    );
    assert_eq!(
        write_metrics.counter_for_transform(
            "WriteMutations",
            "bigtable",
            beam::metrics::RETRY_WAIT_COUNTER_NAME,
        ),
        None
    );
    let throttled = throttling_ms(&write_metrics);
    // The 50 ms deadline starts when batch 1 finishes, so batch 2 waits slightly less.
    assert!(
        (25..=wall_ms).contains(&throttled),
        "{throttled} ms throttling in {wall_ms} ms"
    );
}

/// Concurrent batches wait at one gate per `DoFn` instance, so the throttling time never
/// passes the wall time of the bundle.
#[test]
fn concurrent_batches_count_throttling_at_most_once_per_wall_time() {
    let rows: Vec<Row> = (0..8)
        .map(|i| {
            Row::from(BigtableMutation::set_cell(
                format!("ok-{i}"),
                "cf",
                "q",
                "v",
            ))
        })
        .collect();
    let (_, write_metrics, wall_ms) = write_with_rate_limit(&rows, 4);
    assert_eq!(
        write_metrics.counter_for_transform("WriteMutations", "bigtable", "mutations_written"),
        Some(8)
    );
    let throttled = throttling_ms(&write_metrics);
    assert!(
        (1..=wall_ms).contains(&throttled),
        "{throttled} ms throttling in {wall_ms} ms"
    );
}

#[test]
fn write_mutations_does_not_retry_permanent_stream_error_after_partial_response() {
    let state = Arc::new(MockBigtableState {
        mutate_scripts: Mutex::new(VecDeque::from([vec![
            Ok(MutateRowsResponse {
                entries: vec![MutateRespEntry {
                    index: 0,
                    status: Some(RpcStatus {
                        code: 0,
                        message: String::new(),
                        ..Default::default()
                    }),
                }],
                rate_limit_info: None,
            }),
            Err(Status::permission_denied("missing table permission")),
        ]])),
        ..MockBigtableState::default()
    });
    let endpoint = start_mock_bigtable(Arc::clone(&state));

    let options = WriteOptions::new(WriteTarget::table("p", "i", "denied"))
        .with_max_elements_per_batch(2)
        .with_endpoint(&endpoint);

    let in_schema = mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&in_schema));
    let write_fn = WriteMutationsFn::new(
        Arc::new(options),
        MutationInputKind::Flat,
        Arc::clone(&in_schema),
        Arc::clone(&err_schema),
        None,
    );
    let mut handler = DoFnHandler::new(write_fn);

    let rows = [
        Row::from(BigtableMutation::set_cell("ok-0", "cf", "q", "v1")),
        Row::from(BigtableMutation::set_cell("unreported-1", "cf", "q", "v2")),
    ];

    let mut sink = VecSink::default();
    let result = (|| -> Result<(), String> {
        handler.start_bundle()?;
        for r in rows {
            let mut hctx = HandlerContext::new(&mut sink);
            handler.process(&r.to_row_bytes().unwrap(), &mut hctx)?;
        }
        let mut hctx = HandlerContext::new(&mut sink);
        handler.finish_bundle(&mut hctx)
    })();

    let err = result.expect_err("permanent stream error fails immediately");
    assert!(err.contains("missing table permission"), "{err}");
    assert_eq!(state.mutate_calls.load(Ordering::SeqCst), 1);
}
