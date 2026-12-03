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

//! Windowing checks that count calls in the test process, so they need a loopback runner.
//! The windowing checks that run on every runner are registry builders.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use beam::prelude::*;
use beam::testing::{TestPipeline, TestStream, passert};
use beam::windowing::{AccumulationMode, Trigger};
use beam_runner_prism::PrismRunner;
use beam_runner_tests::dofns::AssignTimestampDoFn;

/// Extracts the active element's timestamp and sorted values downstream of GroupByKey.
#[derive(Clone, Default)]
struct ExtractTimestampAndValues;

impl DoFn for ExtractTimestampAndValues {
    type In = (String, BeamIterable<i64>);
    type Out = (String, (Instant, Vec<i64>));

    fn process_element(
        &mut self,
        element: Self::In,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> Result {
        let (k, v) = element;
        let mut v = v.into_vec()?;
        v.sort();
        ctx.emit((k, (ctx.timestamp(), v)))
    }
}

#[tokio::test]
async fn test_sliding_windows_oblivious_transform_runs_once_and_preserves_windows() {
    let p = Pipeline::new();
    let invocations = Arc::new(AtomicUsize::new(0));
    let inv = Arc::clone(&invocations);
    let results = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&results);

    // Timestamp 7_000ms falls into two sliding windows ([0, 10_000) and [5_000, 15_000)),
    // but a window-oblivious Map runs once on the compressed multi-window element while
    // preserving membership in both windows for the downstream GroupByKey.
    p.apply(
        "Create",
        Create::new(vec![("k".to_string(), (5i64, 7_000i64))]),
    )
    .par_do("AssignTimestamps", AssignTimestampDoFn)
    .apply(
        "SlidingWindows",
        WindowInto::new(SlidingWindows::of(Duration::from_secs(10)).every(Duration::from_secs(5))),
    )
    .map("ObliviousDouble", move |(k, v): (String, i64)| {
        inv.fetch_add(1, Ordering::SeqCst);
        (k, v * 2)
    })
    .group_by_key("Group")
    .par_do("ExtractTs", ExtractTimestampAndValues)
    .inspect("Capture", move |entry: &(String, (Instant, Vec<i64>))| {
        captured.lock().unwrap().push(entry.clone());
    });

    p.run_with_runner(&PrismRunner::new())
        .await
        .expect("sliding windows oblivious transform pipeline must succeed");

    assert_eq!(invocations.load(Ordering::SeqCst), 1);
    let mut got = results.lock().unwrap().clone();
    got.sort();
    assert_eq!(
        got,
        vec![
            ("k".to_string(), (Instant::from_millis(9_999), vec![10])),
            ("k".to_string(), (Instant::from_millis(14_999), vec![10])),
        ]
    );
}

#[tokio::test]
async fn test_window_into_configure_keeps_windows_and_updates_accumulation_mode() {
    let window = IntervalWindow::new(Instant::from_millis(0), Instant::from_millis(10_000));
    let keyed = |value: i64, millis: i64| (("k".to_string(), value), Instant::from_millis(millis));

    let p = TestPipeline::new();
    let windowed = p
        .apply(
            "TestStream",
            TestStream::new()
                .add_timestamped_elements([keyed(10, 1_000), keyed(20, 2_000)])
                .advance_watermark_to(Instant::from_millis(5_000))
                .add_timestamped_elements([keyed(30, 3_000), keyed(40, 4_000)])
                .advance_watermark_to(Instant::from_millis(6_000))
                .add_timestamped_elements([keyed(50, 4_500)])
                .advance_watermark_to_infinity(),
        )
        .apply(
            "FixedWindows",
            WindowInto::new(FixedWindows::of(Duration::from_secs(10)))
                .with_trigger(
                    Trigger::after_end_of_window().with_early_firings(Trigger::after_count(2)),
                )
                .with_accumulation_mode(AccumulationMode::Accumulating),
        );

    let sum = |(k, v): (String, BeamIterable<i64>)| {
        (
            k,
            v.into_iter()
                .sum::<Result<i64>>()
                .expect("group values decode"),
        )
    };

    // Original branch stays accumulating.
    let accumulating = windowed
        .group_by_key("GroupAccumulating")
        .map("SumAccumulating", sum);
    passert::that("AccumulatingEarly", &accumulating)
        .in_early_panes(window)
        .contains_in_any_order([("k".to_string(), 30), ("k".to_string(), 100)]);
    passert::that("AccumulatingOnTime", &accumulating)
        .in_on_time_pane(window)
        .contains_in_any_order([("k".to_string(), 150)]);

    // Configured branch keeps the fixed windows and trigger, switching only accumulation mode.
    let discarding = windowed
        .apply(
            "SwitchToDiscarding",
            WindowInto::configure().with_accumulation_mode(AccumulationMode::Discarding),
        )
        .group_by_key("GroupDiscarding")
        .map("SumDiscarding", sum);
    passert::that("DiscardingEarly", &discarding)
        .in_early_panes(window)
        .contains_in_any_order([("k".to_string(), 30), ("k".to_string(), 70)]);
    passert::that("DiscardingOnTime", &discarding)
        .in_on_time_pane(window)
        .contains_in_any_order([("k".to_string(), 50)]);

    p.run_with(&PrismRunner::new())
        .await
        .expect("WindowInto::configure pipeline must succeed");
}
