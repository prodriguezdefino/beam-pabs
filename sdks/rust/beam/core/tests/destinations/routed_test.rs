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

use std::borrow::Cow;
use std::sync::{Arc, Mutex};

use beam_core::coders::{PaneInfo, WindowedHeader};
use beam_core::destinations::{
    DestinationError, DestinationErrors, DestinationSink, DestinationWriter, HeldOutput,
    RoutedState, WriterLimits, encode_key_bytes, failure_schema, resolve_decoded, resolve_static,
    routed_failure_schema,
};
use beam_core::schema::{FieldType, FieldValue, Row};
use beam_core::windowing::{FixedWindows, WindowFn};

#[derive(Default)]
struct LogSink {
    limits: WriterLimits,
    opens: Mutex<Vec<String>>,
    lineage_calls: Mutex<Vec<String>>,
}

struct LogWriter {
    dest: String,
    items: Vec<i64>,
    bytes_per_item: usize,
}

impl DestinationSink for LogSink {
    type Name = String;
    type Writer = LogWriter;

    fn open(&self, name: &Self::Name, _window: &[u8]) -> beam_core::Result<Self::Writer> {
        if name.ends_with("missing") {
            return Err(DestinationError::new(format!("{name} does not exist")).into());
        }
        self.opens.lock().unwrap().push(name.clone());
        Ok(LogWriter {
            dest: name.clone(),
            items: Vec::new(),
            bytes_per_item: 64,
        })
    }

    fn label(name: &Self::Name) -> Cow<'_, str> {
        Cow::Borrowed(name.as_str())
    }

    fn limits(&self) -> WriterLimits {
        self.limits
    }

    fn lineage(&self, name: &Self::Name) {
        self.lineage_calls.lock().unwrap().push(name.clone());
    }
}

impl DestinationWriter for LogWriter {
    type Record = i64;
    type Output = (String, Vec<i64>);

    fn write(&mut self, record: Self::Record, failures: &mut Vec<Row>) -> beam_core::Result {
        if record < 0 {
            let schema = Arc::new(failure_schema(FieldType::int64()));
            failures.push(Row::new(
                schema,
                vec![
                    Some(FieldValue::Int64(record)),
                    Some(FieldValue::String("negative".to_string())),
                ],
            )?);
            return Ok(());
        }
        self.items.push(record);
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        self.items.len() * self.bytes_per_item
    }

    fn close(self, _failures: &mut Vec<Row>) -> beam_core::Result<Option<Self::Output>> {
        if self.items.is_empty() {
            Ok(None)
        } else {
            Ok(Some((self.dest, self.items)))
        }
    }
}

fn global_header() -> WindowedHeader {
    WindowedHeader::global(1_700_000_000_000, PaneInfo::NO_FIRING)
}

#[test]
fn static_fast_path_opens_once_and_emits_on_finish() {
    let sink = Arc::new(LogSink::default());
    let mut state = RoutedState::new(
        Arc::clone(&sink),
        resolve_static("base_dest".to_string()),
        None,
    );
    state.start_bundle();
    let header = global_header();
    let mut outputs = Vec::new();
    let mut failures = Vec::new();
    for v in [10, 20, 30] {
        state
            .process_record(
                b"",
                v,
                &header,
                |r| Ok(FieldValue::Int64(r)),
                &mut outputs,
                &mut failures,
            )
            .unwrap();
    }
    assert!(outputs.is_empty());
    state.finish_bundle(&mut outputs, &mut failures).unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(
        outputs[0].value,
        ("base_dest".to_string(), vec![10, 20, 30])
    );
    assert_eq!(*sink.opens.lock().unwrap(), vec!["base_dest".to_string()]);
    assert_eq!(
        *sink.lineage_calls.lock().unwrap(),
        vec!["base_dest".to_string()]
    );
}

#[test]
fn lru_writer_eviction_closes_least_recently_used_writer() {
    let sink = Arc::new(LogSink {
        limits: WriterLimits::new().with_max_writers(2),
        ..LogSink::default()
    });
    let resolve = resolve_decoded("tbl".to_string(), |k: &String, base: &String| {
        Ok(format!("{base}_{k}"))
    });
    let err_schema = Arc::new(routed_failure_schema(FieldType::int64()));
    let mut state = RoutedState::new(Arc::clone(&sink), resolve, Some(err_schema));
    state.start_bundle();
    let header = global_header();
    let mut outputs = Vec::new();
    let mut failures = Vec::new();
    let mut key_buf = Vec::new();

    for (k, v) in [("a", 1), ("b", 2), ("a", 3), ("c", 4)] {
        encode_key_bytes(&k.to_string(), &mut key_buf).unwrap();
        state
            .process_record(
                &key_buf,
                v,
                &header,
                |r| Ok(FieldValue::Int64(r)),
                &mut outputs,
                &mut failures,
            )
            .unwrap();
    }
    // Writing "a" again made "b" the least recently used writer, so opening "c" evicted "b".
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].value, ("tbl_b".to_string(), vec![2]));

    state.finish_bundle(&mut outputs, &mut failures).unwrap();
    assert_eq!(outputs.len(), 3);
    assert_eq!(outputs[1].value, ("tbl_a".to_string(), vec![1, 3]));
    assert_eq!(outputs[2].value, ("tbl_c".to_string(), vec![4]));
}

#[test]
fn byte_limit_evicts_buffered_writers() {
    let sink = Arc::new(LogSink {
        limits: WriterLimits::new()
            .without_max_writers()
            .with_max_bytes(128),
        ..LogSink::default()
    });
    let resolve = resolve_decoded("t".to_string(), |k: &String, base: &String| {
        Ok(format!("{base}_{k}"))
    });
    let mut state = RoutedState::new(Arc::clone(&sink), resolve, None);
    state.start_bundle();
    let header = global_header();
    let mut outputs = Vec::new();
    let mut failures = Vec::new();
    let mut key_buf = Vec::new();

    // Each item buffers 64 bytes; three items across two keys reach 192 > 128 and evict "k1".
    for (k, v) in [("k1", 1), ("k1", 2), ("k2", 3)] {
        encode_key_bytes(&k.to_string(), &mut key_buf).unwrap();
        state
            .process_record(
                &key_buf,
                v,
                &header,
                |r| Ok(FieldValue::Int64(r)),
                &mut outputs,
                &mut failures,
            )
            .unwrap();
    }
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].value, ("t_k1".to_string(), vec![1, 2]));
}

#[test]
fn routed_failures_carry_destination_and_resolve_errors_use_empty_destination() {
    let sink = Arc::new(LogSink::default());
    let resolve = resolve_decoded("tbl".to_string(), |k: &String, base: &String| {
        if k == "bad" {
            Err(beam_core::Error::msg("invalid tenant"))
        } else {
            Ok(format!("{base}_{k}"))
        }
    });
    let err_schema = Arc::new(routed_failure_schema(FieldType::int64()));
    let mut state = RoutedState::new(Arc::clone(&sink), resolve, Some(err_schema));
    state.start_bundle();
    let header = global_header();
    let mut outputs = Vec::new();
    let mut failures = Vec::new();
    let mut key_buf = Vec::new();

    encode_key_bytes(&"bad".to_string(), &mut key_buf).unwrap();
    state
        .process_record(
            &key_buf,
            99,
            &header,
            |r| Ok(FieldValue::Int64(r)),
            &mut outputs,
            &mut failures,
        )
        .unwrap();

    encode_key_bytes(&"eu".to_string(), &mut key_buf).unwrap();
    state
        .process_record(
            &key_buf,
            -5,
            &header,
            |r| Ok(FieldValue::Int64(r)),
            &mut outputs,
            &mut failures,
        )
        .unwrap();

    state.finish_bundle(&mut outputs, &mut failures).unwrap();
    let rows: Vec<&Row> = failures.iter().map(|f| &f.value).collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get_i64("failed_row").unwrap(), Some(99));
    assert_eq!(rows[0].get_string("destination").unwrap(), Some(""));
    assert_eq!(rows[1].get_i64("failed_row").unwrap(), Some(-5));
    assert_eq!(rows[1].get_string("destination").unwrap(), Some("tbl_eu"));
}

#[test]
fn lineage_reports_once_per_name_per_bundle_across_cached_resolutions() {
    let sink = Arc::new(LogSink::default());
    let resolve_calls = Arc::new(Mutex::new(0usize));
    let calls_ref = Arc::clone(&resolve_calls);
    let resolve = resolve_decoded("tbl".to_string(), move |k: &String, base: &String| {
        *calls_ref.lock().unwrap() += 1;
        Ok(format!("{base}_{k}"))
    });
    let mut state = RoutedState::new(Arc::clone(&sink), resolve, None);
    let header = global_header();
    let mut key_buf = Vec::new();
    encode_key_bytes(&"us".to_string(), &mut key_buf).unwrap();

    for _bundle in 0..2 {
        state.start_bundle();
        let mut outputs = Vec::new();
        let mut failures = Vec::new();
        for v in [1, 2] {
            state
                .process_record(
                    &key_buf,
                    v,
                    &header,
                    |r| Ok(FieldValue::Int64(r)),
                    &mut outputs,
                    &mut failures,
                )
                .unwrap();
        }
        state.finish_bundle(&mut outputs, &mut failures).unwrap();
    }

    assert_eq!(*resolve_calls.lock().unwrap(), 1);
    assert_eq!(
        *sink.lineage_calls.lock().unwrap(),
        vec!["tbl_us".to_string(), "tbl_us".to_string()]
    );
}

fn write(
    state: &mut RoutedState<LogSink>,
    key: &str,
    value: i64,
    header: &WindowedHeader,
    outputs: &mut Vec<HeldOutput<(String, Vec<i64>)>>,
    failures: &mut Vec<HeldOutput<Row>>,
) -> beam_core::Result {
    let mut key_buf = Vec::new();
    encode_key_bytes(&key.to_string(), &mut key_buf).unwrap();
    state.process_record(
        &key_buf,
        value,
        header,
        |r| Ok(FieldValue::Int64(r)),
        outputs,
        failures,
    )
}

fn tenant_resolve() -> beam_core::destinations::ResolveBytesFn<String> {
    resolve_decoded("t".to_string(), |k: &String, base: &String| {
        Ok(format!("{base}_{k}"))
    })
}

#[test]
fn one_key_in_two_windows_gets_two_writers_with_window_end_headers() {
    let sink = Arc::new(LogSink::default());
    let mut state = RoutedState::new(Arc::clone(&sink), tenant_resolve(), None);
    state.start_bundle();
    let windows = FixedWindows::of(std::time::Duration::from_secs(60));
    let header_at = |millis: i64| {
        global_header()
            .with_windows(&windows.assign_windows(beam_core::Instant::from_millis(millis)))
            .unwrap()
    };
    let (mut outputs, mut failures) = (Vec::new(), Vec::new());
    write(
        &mut state,
        "a",
        1,
        &header_at(0),
        &mut outputs,
        &mut failures,
    )
    .unwrap();
    write(
        &mut state,
        "a",
        2,
        &header_at(61_000),
        &mut outputs,
        &mut failures,
    )
    .unwrap();
    state.finish_bundle(&mut outputs, &mut failures).unwrap();
    let ends: Vec<i64> = outputs
        .iter()
        .map(|o| o.header.timestamp_millis())
        .collect();
    assert_eq!(ends, vec![59_999, 119_999]);
    assert_eq!(sink.opens.lock().unwrap().len(), 2);
}

#[test]
fn failures_of_an_evicted_writer_keep_the_header_of_that_writer() {
    struct RejectOnClose;
    struct RejectWriter;
    impl DestinationSink for RejectOnClose {
        type Name = String;
        type Writer = RejectWriter;
        fn open(&self, _: &String, _: &[u8]) -> beam_core::Result<RejectWriter> {
            Ok(RejectWriter)
        }
        fn label(name: &String) -> Cow<'_, str> {
            Cow::Borrowed(name)
        }
        fn limits(&self) -> WriterLimits {
            WriterLimits::new().with_max_writers(1)
        }
    }
    impl DestinationWriter for RejectWriter {
        type Record = i64;
        type Output = i64;
        fn write(&mut self, _: i64, _: &mut Vec<Row>) -> beam_core::Result {
            Ok(())
        }
        fn close(self, failures: &mut Vec<Row>) -> beam_core::Result<Option<i64>> {
            let schema = Arc::new(failure_schema(FieldType::int64()));
            failures.push(Row::new(
                schema,
                vec![
                    Some(FieldValue::Int64(0)),
                    Some(FieldValue::String("rejected".to_string())),
                ],
            )?);
            Ok(None)
        }
    }
    let err_schema = Arc::new(routed_failure_schema(FieldType::int64()));
    let mut state = RoutedState::new(Arc::new(RejectOnClose), tenant_resolve(), Some(err_schema));
    state.start_bundle();
    let windows = FixedWindows::of(std::time::Duration::from_secs(60));
    let first = global_header()
        .with_windows(&windows.assign_windows(beam_core::Instant::from_millis(0)))
        .unwrap();
    let (mut outputs, mut failures) = (Vec::new(), Vec::new());
    let mut key = Vec::new();
    encode_key_bytes(&"a".to_string(), &mut key).unwrap();
    state
        .process_record(
            &key,
            1,
            &first,
            |r| Ok(FieldValue::Int64(r)),
            &mut outputs,
            &mut failures,
        )
        .unwrap();
    encode_key_bytes(&"b".to_string(), &mut key).unwrap();
    state
        .process_record(
            &key,
            2,
            &global_header(),
            |r| Ok(FieldValue::Int64(r)),
            &mut outputs,
            &mut failures,
        )
        .unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].header.timestamp_millis(), 59_999);
    assert_eq!(
        failures[0].value.get_string("destination").unwrap(),
        Some("t_a")
    );
}

#[test]
fn destination_errors_fail_the_bundle_by_default() {
    let err_schema = Arc::new(routed_failure_schema(FieldType::int64()));
    let mut state = RoutedState::new(
        Arc::new(LogSink::default()),
        tenant_resolve(),
        Some(err_schema),
    );
    state.start_bundle();
    let (mut outputs, mut failures) = (Vec::new(), Vec::new());
    let err = write(
        &mut state,
        "missing",
        1,
        &global_header(),
        &mut outputs,
        &mut failures,
    )
    .unwrap_err();
    assert!(err.to_string().contains("does not exist"), "{err}");
}

#[test]
fn destination_errors_to_failures_route_every_record_of_that_destination() {
    let sink = Arc::new(LogSink::default());
    let err_schema = Arc::new(routed_failure_schema(FieldType::int64()));
    let mut state = RoutedState::new(Arc::clone(&sink), tenant_resolve(), Some(err_schema))
        .with_destination_errors(DestinationErrors::ToFailures);
    state.start_bundle();
    let (mut outputs, mut failures) = (Vec::new(), Vec::new());
    for (key, value) in [("missing", 1), ("ok", 2), ("missing", 3)] {
        write(
            &mut state,
            key,
            value,
            &global_header(),
            &mut outputs,
            &mut failures,
        )
        .unwrap();
    }
    state.finish_bundle(&mut outputs, &mut failures).unwrap();
    let failed: Vec<(Option<i64>, Option<&str>)> = failures
        .iter()
        .map(|f| {
            (
                f.value.get_i64("failed_row").unwrap(),
                f.value.get_string("destination").unwrap(),
            )
        })
        .collect();
    assert_eq!(
        failed,
        vec![(Some(1), Some("t_missing")), (Some(3), Some("t_missing"))]
    );
    assert_eq!(outputs.len(), 1);
    assert_eq!(*sink.opens.lock().unwrap(), vec!["t_ok".to_string()]);
}

#[test]
fn a_writer_over_the_byte_limit_closes_itself() {
    let sink = Arc::new(LogSink {
        limits: WriterLimits::new().with_max_bytes(100),
        ..LogSink::default()
    });
    let mut state = RoutedState::new(Arc::clone(&sink), tenant_resolve(), None);
    state.start_bundle();
    let (mut outputs, mut failures) = (Vec::new(), Vec::new());
    for value in [1, 2, 3] {
        write(
            &mut state,
            "a",
            value,
            &global_header(),
            &mut outputs,
            &mut failures,
        )
        .unwrap();
    }
    state.finish_bundle(&mut outputs, &mut failures).unwrap();
    let values: Vec<Vec<i64>> = outputs.into_iter().map(|o| o.value.1).collect();
    assert_eq!(values, vec![vec![1, 2], vec![3]]);
}

#[test]
fn the_byte_limit_skips_writers_below_the_close_floor() {
    let sink = Arc::new(LogSink {
        limits: WriterLimits::new()
            .with_max_bytes(200)
            .with_min_close_bytes(128),
        ..LogSink::default()
    });
    let mut state = RoutedState::new(Arc::clone(&sink), tenant_resolve(), None);
    state.start_bundle();
    let (mut outputs, mut failures) = (Vec::new(), Vec::new());
    // "b" is the least recently used writer, but it holds 64 bytes, below the floor.
    for (key, value) in [("b", 1), ("a", 2), ("a", 3), ("c", 4)] {
        write(
            &mut state,
            key,
            value,
            &global_header(),
            &mut outputs,
            &mut failures,
        )
        .unwrap();
    }
    let closed: Vec<&str> = outputs.iter().map(|o| o.value.0.as_str()).collect();
    assert_eq!(closed, vec!["t_a"]);
}
