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

//! Windowed reshuffle, redistribute, sessions, output times, combines, and flatten.

use std::time::Duration;

use beam::coders::DefaultCoder;
use beam::prelude::*;
use beam::testing::{TestPipeline, passert};
use beam::transforms::Sum;
use beam::windowing::OutputTime;

use super::super::core_transforms::{Shuffle, sorted_groups};
use super::{interval, sum_groups, timestamped_rows};

/// Applies `shuffle` to `windowed` and checks that the output keeps its windowing strategy.
fn shuffle_in_same_windows<K, V>(
    shuffle: Shuffle,
    windowed: &PCollection<(K, V)>,
    label: &str,
) -> PCollection<(K, V)>
where
    K: DefaultCoder + Clone,
    V: DefaultCoder,
{
    let shuffled = shuffle.apply(format!("{label}/Shuffle"), windowed);
    assert_eq!(
        shuffled.windowing_strategy_id(),
        windowed.windowing_strategy_id(),
        "{label}: the shuffle must keep the windowing strategy"
    );
    shuffled
}

/// Values of [`build_reshuffle_keeps_windows`], with the extremes of `i64`.
const RESHUFFLE_ROWS: &[(&str, i64, i64)] = &[
    ("k1", 3, 1_000),
    ("k5", i64::MAX, 2_000),
    ("k5", i64::MIN, 12_000),
    ("k2", 66, 13_000),
    ("k1", 4, 25_000),
    ("k2", -33, 5_000),
    ("k3", 0, 9_999),
];

/// Checks that `shuffle` keeps the windows of its elements: fixed, sliding (each element in
/// two windows) and unmerged sessions.
fn assert_shuffle_keeps_windows(p: &TestPipeline, shuffle: Shuffle) {
    let name = shuffle.name();
    let input = timestamped_rows(p, &format!("{name}/Input"), RESHUFFLE_ROWS);
    let check = |label: &str,
                 windowed: PCollection<(String, i64)>,
                 expected: Vec<((String, i64), IntervalWindow)>| {
        let shuffled = shuffle_in_same_windows(shuffle, &windowed, label);
        passert::that_windowed(format!("{label}/Assert"), &shuffled)
            .contains_in_any_order(expected);
    };
    let pairs = |windows: fn(i64) -> Vec<IntervalWindow>| -> Vec<((String, i64), IntervalWindow)> {
        RESHUFFLE_ROWS
            .iter()
            .flat_map(|&(k, v, ts)| {
                windows(ts)
                    .into_iter()
                    .map(move |w| ((k.to_string(), v), w))
            })
            .collect()
    };

    check(
        &format!("{name}/Fixed"),
        input.apply(
            format!("{name}/Fixed/Window"),
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        ),
        pairs(|ts| {
            let start = ts - ts.rem_euclid(10_000);
            vec![interval(start, start + 10_000)]
        }),
    );
    check(
        &format!("{name}/Sliding"),
        input.apply(
            format!("{name}/Sliding/Window"),
            WindowInto::new(
                SlidingWindows::of(Duration::from_secs(10)).every(Duration::from_secs(5)),
            ),
        ),
        pairs(|ts| {
            let last = ts - ts.rem_euclid(5_000);
            vec![
                interval(last - 5_000, last + 5_000),
                interval(last, last + 10_000),
            ]
        }),
    );
    check(
        &format!("{name}/Sessions"),
        input.apply(
            format!("{name}/Sessions/Window"),
            WindowInto::new(Sessions::of(Duration::from_secs(5))),
        ),
        pairs(|ts| vec![interval(ts, ts + 5_000)]),
    );
}

/// Validates that `Reshuffle` keeps the windows of its elements.
///
/// Covers `ReshuffleTest.testReshuffleAfterFixedWindows` and
/// `ReshuffleTest.testReshuffleAfterSlidingWindows`.
pub fn build_reshuffle_keeps_windows(p: &TestPipeline) {
    assert_shuffle_keeps_windows(p, Shuffle::Reshuffle);
}

/// Validates that `RedistributeArbitrarily` and `RedistributeByKey` keep the windows of
/// their elements.
///
/// Covers `RedistributeTest.testRedistributeAfterFixedWindows` and
/// `RedistributeTest.testRedistributeAfterSlidingWindows`.
pub fn build_redistribute_keeps_windows(p: &TestPipeline) {
    for shuffle in Shuffle::REDISTRIBUTE {
        assert_shuffle_keeps_windows(p, shuffle);
    }
}

/// Checks that `shuffle` after a `GroupByKey` keeps the groups and their windows: fixed,
/// sliding and merged sessions.
fn assert_shuffle_after_group_by_key_keeps_windows(p: &TestPipeline, shuffle: Shuffle) {
    let name = shuffle.name();
    let input = timestamped_rows(
        p,
        &format!("{name}/Input"),
        &[("k1", 3, 1_000), ("k1", 5, 3_000), ("k2", 4, 12_000)],
    );
    let group = |k: &str, values: &[i64]| (k.to_string(), values.to_vec());
    let check = |label: &str,
                 windowed: PCollection<(String, i64)>,
                 expected: Vec<((String, Vec<i64>), IntervalWindow)>| {
        let grouped = windowed.group_by_key(format!("{label}/Group"));
        let shuffled = shuffle_in_same_windows(shuffle, &grouped, label);
        let sorted = sorted_groups(&shuffled, &format!("{label}/Sort"));
        passert::that_windowed(format!("{label}/Assert"), &sorted).contains_in_any_order(expected);
    };

    check(
        &format!("{name}/Fixed"),
        input.apply(
            format!("{name}/Fixed/Window"),
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        ),
        vec![
            (group("k1", &[3, 5]), interval(0, 10_000)),
            (group("k2", &[4]), interval(10_000, 20_000)),
        ],
    );
    check(
        &format!("{name}/Sliding"),
        input.apply(
            format!("{name}/Sliding/Window"),
            WindowInto::new(
                SlidingWindows::of(Duration::from_secs(10)).every(Duration::from_secs(5)),
            ),
        ),
        vec![
            (group("k1", &[3, 5]), interval(-5_000, 5_000)),
            (group("k1", &[3, 5]), interval(0, 10_000)),
            (group("k2", &[4]), interval(5_000, 15_000)),
            (group("k2", &[4]), interval(10_000, 20_000)),
        ],
    );
    check(
        &format!("{name}/Sessions"),
        input.apply(
            format!("{name}/Sessions/Window"),
            WindowInto::new(Sessions::of(Duration::from_secs(5))),
        ),
        vec![
            (group("k1", &[3, 5]), interval(1_000, 8_000)),
            (group("k2", &[4]), interval(12_000, 17_000)),
        ],
    );
}

/// Validates that `Reshuffle` after a `GroupByKey` keeps the groups and their windows.
///
/// Covers `ReshuffleTest.testReshuffleAfterFixedWindowsAndGroupByKey`,
/// `ReshuffleTest.testReshuffleAfterSlidingWindowsAndGroupByKey` and
/// `ReshuffleTest.testReshuffleAfterSessionsAndGroupByKey`.
pub fn build_reshuffle_after_group_by_key_keeps_windows(p: &TestPipeline) {
    assert_shuffle_after_group_by_key_keeps_windows(p, Shuffle::Reshuffle);
}

/// Validates that `RedistributeArbitrarily` and `RedistributeByKey` after a `GroupByKey` keep
/// the groups and their windows.
///
/// Covers `RedistributeTest.testRedistributeAfterFixedWindowsAndGroupByKey`,
/// `RedistributeTest.testRedistributeAfterSlidingWindowsAndGroupByKey` and
/// `RedistributeTest.testRedistributeAfterSessionsAndGroupByKey`.
pub fn build_redistribute_after_group_by_key_keeps_windows(p: &TestPipeline) {
    for shuffle in Shuffle::REDISTRIBUTE {
        assert_shuffle_after_group_by_key_keeps_windows(p, shuffle);
    }
}

/// Validates that `GroupByKey` merges session windows: values closer than the gap share one
/// session, and a value after a longer pause starts a new one.
///
/// Covers `GroupByKeyTest$WindowTests.testGroupByKeyMergingWindows`.
pub fn build_session_windows_merge_in_group_by_key(p: &TestPipeline) {
    let grouped = timestamped_rows(
        p,
        "Input",
        &[("s", 10, 1_000), ("s", 20, 4_000), ("s", 30, 20_000)],
    )
    .apply(
        "Sessions",
        WindowInto::new(Sessions::of(Duration::from_secs(5))),
    )
    .group_by_key("Group");
    passert::that_windowed("AssertSessions", &sorted_groups(&grouped, "Sort"))
        .contains_in_any_order([
            (("s".to_string(), vec![10, 20]), interval(1_000, 9_000)),
            (("s".to_string(), vec![30]), interval(20_000, 25_000)),
        ]);
}

/// Validates the output timestamp of a `GroupByKey` for each `OutputTime`: the end of the
/// window, the earliest input and the latest input.
///
/// Covers `GroupByKeyTest$BasicTests.testTimestampCombinerEarliest`,
/// `GroupByKeyTest$BasicTests.testTimestampCombinerLatest` and
/// `WindowTest.testTimestampCombinerEndOfWindow`.
pub fn build_group_by_key_output_time(p: &TestPipeline) {
    let input = timestamped_rows(p, "Input", &[("k", 1, 1_000), ("k", 2, 5_000)]);
    for (label, output_time, expected_ts) in [
        ("EndOfWindow", OutputTime::EndOfWindow, 9_999),
        ("Earliest", OutputTime::EarliestInPane, 1_000),
        ("Latest", OutputTime::LatestInPane, 5_000),
    ] {
        let stamped = input
            .apply(
                format!("{label}/Window"),
                WindowInto::new(FixedWindows::of(Duration::from_secs(10)))
                    .with_output_time(output_time),
            )
            .group_by_key(format!("{label}/Group"))
            .par_do_fn(
                format!("{label}/ReadTimestamp"),
                |(k, values): (String, BeamIterable<i64>), ctx| {
                    let mut values = values.into_vec()?;
                    values.sort_unstable();
                    ctx.emit((k, (ctx.timestamp().as_millis(), values)))
                },
            );
        passert::that_windowed(format!("{label}/Assert"), &stamped).contains_in_any_order([(
            ("k".to_string(), (expected_ts, vec![1, 2])),
            interval(0, 10_000),
        )]);
    }
}

/// Buffers each element with its window and timestamp, and emits the buffer in
/// `finish_bundle`.
#[derive(Default)]
struct EmitWindowedInFinishBundleDoFn {
    buffer: Vec<((String, i64), BoundedWindow, Instant)>,
}

/// A copy starts with an empty buffer: the buffer belongs to one bundle.
impl Clone for EmitWindowedInFinishBundleDoFn {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl DoFn for EmitWindowedInFinishBundleDoFn {
    type In = Windowed<(String, i64)>;
    type Out = (String, i64);

    fn process_element(
        &mut self,
        Windowed { value, window }: Self::In,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> Result {
        self.buffer.push((value, window, ctx.timestamp()));
        Ok(())
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, Self::Out>) -> Result {
        self.buffer
            .drain(..)
            .try_for_each(|(value, window, timestamp)| ctx.emit(value, window, timestamp))
    }
}

/// Validates output from `finish_bundle` in interval windows: each element goes back to its
/// own window, so a `GroupByKey` after it groups per window.
///
/// Covers `ParDoTest$LifecycleTests.testWindowingInStartAndFinishBundle`.
pub fn build_finish_bundle_windowed_output(p: &TestPipeline) {
    let grouped = timestamped_rows(
        p,
        "Input",
        &[
            ("k", 1, 1_000),
            ("k", 2, 5_000),
            ("k", 3, 11_000),
            ("k", 4, 15_000),
        ],
    )
    .apply(
        "Window",
        WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
    )
    .par_do(
        "EmitInFinishBundle",
        EmitWindowedInFinishBundleDoFn::default(),
    )
    .group_by_key("Group");
    passert::that_windowed("AssertSums", &sum_groups(&grouped, "Sum")).contains_in_any_order([
        (("k".to_string(), 3), interval(0, 10_000)),
        (("k".to_string(), 7), interval(10_000, 20_000)),
    ]);
}

/// Validates lifted `CombinePerKey` and `count_per_element` in fixed, sliding and session
/// windows: each window gets the result of its own values.
///
/// Covers `CombineTest$WindowingTests.testFixedWindowsCombine`,
/// `CombineTest$WindowingTests.testSlidingWindowsCombine` and
/// `CombineTest$WindowingTests.testSessionsCombine`.
pub fn build_windowed_combine_per_key(p: &TestPipeline) {
    let input = timestamped_rows(
        p,
        "Input",
        &[
            ("a", 1, 1_000),
            ("a", 2, 4_000),
            ("b", 3, 4_000),
            ("a", 4, 12_000),
            ("b", 5, 16_000),
        ],
    );
    let kv = |k: &str, v: i64, start: i64, end: i64| ((k.to_string(), v), interval(start, end));

    let fixed = input
        .apply(
            "Fixed/Window",
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        )
        .combine_per_key("Fixed/Sum", Sum::new());
    passert::that_windowed("Fixed/Assert", &fixed).contains_in_any_order([
        kv("a", 3, 0, 10_000),
        kv("a", 4, 10_000, 20_000),
        kv("b", 3, 0, 10_000),
        kv("b", 5, 10_000, 20_000),
    ]);

    let sliding = input
        .apply(
            "Sliding/Window",
            WindowInto::new(
                SlidingWindows::of(Duration::from_secs(20)).every(Duration::from_secs(10)),
            ),
        )
        .combine_per_key("Sliding/Sum", Sum::new());
    passert::that_windowed("Sliding/Assert", &sliding).contains_in_any_order([
        kv("a", 3, -10_000, 10_000),
        kv("a", 7, 0, 20_000),
        kv("a", 4, 10_000, 30_000),
        kv("b", 3, -10_000, 10_000),
        kv("b", 8, 0, 20_000),
        kv("b", 5, 10_000, 30_000),
    ]);

    let sessions = input
        .apply(
            "Sessions/Window",
            WindowInto::new(Sessions::of(Duration::from_secs(5))),
        )
        .combine_per_key("Sessions/Sum", Sum::new());
    passert::that_windowed("Sessions/Assert", &sessions).contains_in_any_order([
        kv("a", 3, 1_000, 9_000),
        kv("a", 4, 12_000, 17_000),
        kv("b", 3, 4_000, 9_000),
        kv("b", 5, 16_000, 21_000),
    ]);

    let counts = input
        .map("Count/Keys", |(k, _): (String, i64)| k)
        .apply(
            "Count/Window",
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        )
        .count_per_element("Count/PerElement");
    passert::that_windowed("Count/Assert", &counts).contains_in_any_order([
        kv("a", 2, 0, 10_000),
        kv("a", 1, 10_000, 20_000),
        kv("b", 1, 0, 10_000),
        kv("b", 1, 10_000, 20_000),
    ]);
}

/// Validates global combines without defaults in fixed windows: one result per window.
///
/// Covers `CombineTest$WindowingTests.testFixedWindowsCombine` for `CombineGlobally`.
pub fn build_windowed_combine_globally(p: &TestPipeline) {
    let windowed = timestamped_rows(
        p,
        "Input",
        &[
            ("k", 1, 1_000),
            ("k", 2, 5_000),
            ("k", 3, 11_000),
            ("k", 4, 15_000),
        ],
    )
    .map("DropKey", |(_, v): (String, i64)| v)
    .apply(
        "Window",
        WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
    );

    let sums = windowed.apply(
        "SumAll",
        CombineGlobally::new(Sum::new()).without_defaults(),
    );
    passert::that_windowed("AssertSums", &sums)
        .contains_in_any_order([(3, interval(0, 10_000)), (7, interval(10_000, 20_000))]);

    let counts = windowed.apply("CountAll", CountGlobally::new().without_defaults());
    passert::that_windowed("AssertCounts", &counts)
        .contains_in_any_order([(2, interval(0, 10_000)), (2, interval(10_000, 20_000))]);
}

/// Validates that `Flatten` keeps the windowing of its inputs, so a `GroupByKey` after it
/// groups per window.
///
/// Covers `WindowingTest.testWindowPreservation`.
pub fn build_flatten_preserves_windowing(p: &TestPipeline) {
    let window = || WindowInto::new(FixedWindows::of(Duration::from_secs(10)));
    let left = timestamped_rows(p, "Left", &[("k", 1, 1_000), ("k", 3, 11_000)])
        .apply("WindowLeft", window());
    let right = timestamped_rows(p, "Right", &[("k", 2, 5_000), ("k", 4, 15_000)])
        .apply("WindowRight", window());
    let grouped = Flatten::pcollections("FlattenBoth", &[&left, &right]).group_by_key("Group");
    passert::that_windowed("AssertSums", &sum_groups(&grouped, "Sum")).contains_in_any_order([
        (("k".to_string(), 3), interval(0, 10_000)),
        (("k".to_string(), 7), interval(10_000, 20_000)),
    ]);
}
