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

//! Windowing and window-aware grouping.

use std::time::Duration;

use beam::prelude::*;
use beam::testing::{TestPipeline, passert};
use beam::transforms::Sum;
use beam::windowing::OutputTime;

use super::core_transforms::sorted_groups;
use crate::dofns::*;

mod aggregations;

pub use aggregations::*;
/// Validates windowed grouping with `WindowInto` and `group_by_key`: each window's values
/// are grouped separately, and each result lands in the window it belongs to.
pub fn build_windowed_group_by_key(p: &TestPipeline) {
    let sums = p
        .apply(
            "Create",
            Create::new(vec![
                ("k1".to_string(), (1i64, 1_000i64)),
                ("k1".to_string(), (2i64, 2_000i64)),
                ("k1".to_string(), (10i64, 11_000i64)),
                ("k1".to_string(), (20i64, 12_000i64)),
            ]),
        )
        .par_do("AssignTimestamps", AssignTimestampDoFn)
        .apply(
            "WindowInto",
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        )
        .group_by_key("Group")
        .par_do_fn(
            "SumGrouped",
            |(k, values): (String, BeamIterable<i64>),
             ctx: &mut ProcessContext<'_, (String, i64)>| {
                let sum = values.into_iter().sum::<Result<i64>>()?;
                ctx.emit((k, sum))
            },
        );

    passert::that_windowed("AssertSums", &sums).contains_in_any_order([
        (
            ("k1".to_string(), 3),
            IntervalWindow::new(Instant::EPOCH, Instant::from_millis(10_000)),
        ),
        (
            ("k1".to_string(), 30),
            IntervalWindow::new(Instant::from_millis(10_000), Instant::from_millis(20_000)),
        ),
    ]);
}

/// Validates that a window-observing `DoFn` after `SlidingWindows` runs once per
/// assigned window.
pub fn build_sliding_windows_pardo(p: &TestPipeline) {
    let observed = p
        .apply(
            "Create",
            Create::new(vec![("k".to_string(), (1i64, 7_000i64))]),
        )
        .par_do("AssignTimestamps", AssignTimestampDoFn)
        .apply(
            "SlidingWindows",
            WindowInto::new(
                SlidingWindows::of(Duration::from_secs(10)).every(Duration::from_secs(5)),
            ),
        )
        .par_do("ObserveWindow", ValidatesObserveWindowDoFn);

    passert::that_windowed("AssertObserved", &observed).contains_in_any_order([
        (
            ("k".to_string(), (0, 1)),
            IntervalWindow::new(Instant::EPOCH, Instant::from_millis(10_000)),
        ),
        (
            ("k".to_string(), (5_000, 1)),
            IntervalWindow::new(Instant::from_millis(5_000), Instant::from_millis(15_000)),
        ),
    ]);
}

fn magic_square_events(p: &TestPipeline) -> PCollection<(String, i64)> {
    let values = [4i64, 9, 2, 3, 5, 7, 8, 1, 6];
    let rows: Vec<_> = values
        .into_iter()
        .enumerate()
        .map(|(i, v)| ("magic".to_string(), (v, ((i as i64 + 1) * 1_000) - 10)))
        .collect();
    p.apply("MagicSquare", Create::new(rows))
        .par_do("AssignTimestamps", AssignTimestampDoFn)
}

fn assert_window_sums(
    source: &PCollection<(String, i64)>,
    sum_fn: impl Fn(&str, PCollection<(String, i64)>) -> PCollection<i64>,
) {
    let w = Duration::from_secs(3);
    let check = |label: &str, windowed: PCollection<(String, i64)>, expected: &[i64]| {
        let sums = sum_fn(label, windowed)
            .apply(format!("{label}/Global"), WindowInto::new(GlobalWindows));
        passert::that(format!("{label}/Assert"), &sums)
            .contains_in_any_order(expected.iter().copied());
    };

    check(
        "Fixed",
        source.apply("Fixed/Window", WindowInto::new(FixedWindows::of(w))),
        &[15, 15, 15],
    );
    check(
        "SlidingFixed",
        source.apply(
            "SlidingFixed/Window",
            WindowInto::new(SlidingWindows::of(w).every(w)),
        ),
        &[15, 15, 15],
    );
    check(
        "Sliding",
        source.apply(
            "Sliding/Window",
            WindowInto::new(SlidingWindows::of(w * 3).every(w)),
        ),
        &[15, 30, 45, 30, 15],
    );
    check(
        "Session",
        source.apply("Session/Window", WindowInto::new(Sessions::of(w))),
        &[45],
    );
}

/// Validates `FixedWindows`, `SlidingWindows`, and `Sessions` with `GroupByKey`.
pub fn build_window_sums_gbk(p: &TestPipeline) {
    let source = magic_square_events(p);
    assert_window_sums(&source, |label, windowed| {
        windowed.group_by_key(format!("{label}/GBK")).par_do_fn(
            format!("{label}/Sum"),
            |(_, vs): (String, BeamIterable<i64>), ctx: &mut ProcessContext<'_, i64>| {
                ctx.emit(vs.into_iter().sum::<Result<i64>>()?)
            },
        )
    });
}

/// Validates `FixedWindows`, `SlidingWindows`, and `Sessions` with lifted `CombinePerKey`.
pub fn build_window_sums_lifted(p: &TestPipeline) {
    let source = magic_square_events(p);
    assert_window_sums(&source, |label, windowed| {
        windowed
            .combine_per_key(format!("{label}/Combine"), Sum::new())
            .map(format!("{label}/Val"), |(_, sum): (String, i64)| sum)
    });
}

/// Validates that re-windowing after `SlidingWindows` preserves per-window multiplicity.
pub fn build_rewindow_preserves_multiplicity(p: &TestPipeline) {
    let rows: Vec<_> = (0..10i64)
        .map(|k| ("key".to_string(), (k, k * 1_000)))
        .collect();
    let grouped = p
        .apply("Create", Create::new(rows))
        .par_do("AssignTimestamps", AssignTimestampDoFn)
        .apply(
            "Sliding",
            WindowInto::new(
                SlidingWindows::of(Duration::from_secs(6)).every(Duration::from_secs(2)),
            ),
        )
        .apply(
            "Rewindow1",
            WindowInto::new(FixedWindows::of(Duration::from_secs(5))),
        )
        .apply(
            "Rewindow2",
            WindowInto::new(FixedWindows::of(Duration::from_secs(5))),
        )
        .group_by_key("Group");
    let sorted = sorted_groups(&grouped, "Sort").apply("ToGlobal", WindowInto::new(GlobalWindows));

    let w0: Vec<i64> = (0..5).flat_map(|x| [x, x, x]).collect();
    let w1: Vec<i64> = (5..10).flat_map(|x| [x, x, x]).collect();

    passert::that("AssertRewindowed", &sorted)
        .contains_in_any_order([("key".to_string(), w0), ("key".to_string(), w1)]);
}

/// Validates event-time assignment, timestamp shifting before windowing, and window reification.
pub fn build_timestamps_and_window_reify(p: &TestPipeline) {
    let reified = p
        .apply("Create", Create::new(vec![1_000i64, 7_000, 14_000]))
        .par_do_fn("AssignInitial", |ts: i64, ctx| {
            ctx.output(ts).at(Instant::from_millis(ts)).emit()
        })
        .par_do_fn("ShiftForward", |val: i64, ctx| {
            let shifted = ctx.timestamp() + Duration::from_secs(4);
            ctx.output(val).at(shifted).emit()
        })
        .apply(
            "WindowInto",
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        )
        .par_do_fn(
            "Reify",
            |Windowed { value: val, window }: Windowed<i64>, ctx| {
                let win = window.interval().ok_or("expected IntervalWindow")?;
                ctx.emit((
                    val,
                    ctx.timestamp().as_millis(),
                    win.start.as_millis(),
                    win.end.as_millis(),
                ))
            },
        );

    let w0 = IntervalWindow::new(Instant::EPOCH, Instant::from_millis(10_000));
    let w1 = IntervalWindow::new(Instant::from_millis(10_000), Instant::from_millis(20_000));
    passert::that_windowed("AssertReified", &reified).contains_in_any_order([
        ((1_000i64, 5_000i64, 0i64, 10_000i64), w0),
        ((7_000, 11_000, 10_000, 20_000), w1),
        ((14_000, 18_000, 10_000, 20_000), w1),
    ]);
}

/// Validates `Distinct` and `DistinctBy` in global and fixed windows.
pub fn build_distinct_per_window(p: &TestPipeline) {
    let global_unique = p
        .apply(
            "GlobalInput",
            Create::new(["a", "b", "a", "c", "b", "a"].map(String::from).to_vec()),
        )
        .apply("GlobalDistinct", Distinct::new());
    passert::that("AssertGlobalDistinct", &global_unique)
        .contains_in_any_order(["a", "b", "c"].map(String::from));

    let windowed_pairs = p
        .apply(
            "WindowedInput",
            Create::new(vec![
                ("a".to_string(), (1i64, 1_000i64)),
                ("a".to_string(), (2i64, 3_000i64)),
                ("b".to_string(), (3i64, 5_000i64)),
                ("a".to_string(), (4i64, 11_000i64)),
                ("a".to_string(), (5i64, 15_000i64)),
            ]),
        )
        .par_do("AssignTimestamps", AssignTimestampDoFn)
        .apply(
            "WindowInto",
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        );

    let w0 = IntervalWindow::new(Instant::EPOCH, Instant::from_millis(10_000));
    let w1 = IntervalWindow::new(Instant::from_millis(10_000), Instant::from_millis(20_000));

    let windowed_keys = windowed_pairs
        .map("ExtractKey", |(k, _): (String, i64)| k)
        .apply("WindowedDistinct", Distinct::new());
    passert::that_windowed("AssertWindowedDistinct", &windowed_keys).contains_in_any_order([
        ("a".to_string(), w0),
        ("b".to_string(), w0),
        ("a".to_string(), w1),
    ]);

    let distinct_by_key = windowed_pairs
        .apply(
            "DistinctByKey",
            DistinctBy::new(|(k, _): &(String, i64)| k.clone()),
        )
        .map("RepresentativeKey", |(k, _): (String, i64)| k);
    passert::that_windowed("AssertDistinctByKey", &distinct_by_key).contains_in_any_order([
        ("a".to_string(), w0),
        ("b".to_string(), w0),
        ("a".to_string(), w1),
    ]);
}

/// The interval window `[start, end)`, in milliseconds.
pub(super) fn interval(start: i64, end: i64) -> IntervalWindow {
    IntervalWindow::new(Instant::from_millis(start), Instant::from_millis(end))
}

/// `(key, (value, timestamp in milliseconds))` rows as timestamped `(key, value)` elements.
pub(super) fn timestamped_rows(
    p: &TestPipeline,
    name: &str,
    rows: &[(&str, i64, i64)],
) -> PCollection<(String, i64)> {
    let rows: Vec<_> = rows
        .iter()
        .map(|&(k, v, ts)| (k.to_string(), (v, ts)))
        .collect();
    p.apply(format!("{name}/Create"), Create::new(rows))
        .par_do(format!("{name}/Timestamps"), AssignTimestampDoFn)
}

/// Sums the values of each group.
pub(super) fn sum_groups(
    grouped: &PCollection<(String, BeamIterable<i64>)>,
    name: &str,
) -> PCollection<(String, i64)> {
    grouped.par_do_fn(name, |(k, values): (String, BeamIterable<i64>), ctx| {
        let sum = values.into_iter().sum::<Result<i64>>()?;
        ctx.emit((k, sum))
    })
}

/// Validates a re-window after a `GroupByKey` whose output time is the latest timestamp: each
/// group lands in the 1 ms window of its latest input.
///
/// Covers `GroupByKeyTest$WindowTests.testRewindowWithTimestampCombiner`.
pub fn build_rewindow_with_output_time(p: &TestPipeline) {
    let sums = timestamped_rows(
        p,
        "Input",
        &[("foo", 1, 1), ("foo", 4, 4), ("bar", 3, 3), ("foo", 9, 9)],
    )
    .apply(
        "GlobalLatest",
        WindowInto::new(GlobalWindows).with_output_time(OutputTime::LatestInPane),
    )
    .group_by_key("Group");
    let rewindowed = sum_groups(&sums, "Sum").apply(
        "FixedWindows",
        WindowInto::new(FixedWindows::of(Duration::from_millis(1))),
    );
    passert::that_windowed("AssertRewindowed", &rewindowed).contains_in_any_order([
        (("foo".to_string(), 14), interval(9, 10)),
        (("bar".to_string(), 3), interval(3, 4)),
    ]);
}

/// Validates `CoGroupByKey` in fixed windows: each window groups only its own values, and a
/// window with values on one side gets an empty group on the other.
///
/// Covers `CoGroupByKeyTest.testCoGroupByKeyWithWindowing`.
pub fn build_cogroup_by_key_windowed(p: &TestPipeline) {
    let window = || WindowInto::new(FixedWindows::of(Duration::from_millis(4)));
    let clicks = timestamped_rows(p, "Clicks", &[("u1", 10, 0), ("u1", 14, 4), ("u2", 26, 6)])
        .apply("WindowClicks", window());
    let purchases = timestamped_rows(
        p,
        "Purchases",
        &[
            ("u1", 101, 1),
            ("u1", 106, 6),
            ("u2", 207, 7),
            ("u2", 209, 9),
        ],
    )
    .apply("WindowPurchases", window());

    let joined = clicks.co_group_by_key("Join", &purchases).par_do_fn(
        "SortGroups",
        |(k, (clicks, purchases)): (String, (BeamIterable<i64>, BeamIterable<i64>)), ctx| {
            let mut clicks = clicks.into_vec()?;
            clicks.sort_unstable();
            let mut purchases = purchases.into_vec()?;
            purchases.sort_unstable();
            ctx.emit((k, (clicks, purchases)))
        },
    );
    let group = |k: &str, clicks: &[i64], purchases: &[i64]| {
        (k.to_string(), (clicks.to_vec(), purchases.to_vec()))
    };
    passert::that_windowed("AssertJoined", &joined).contains_in_any_order([
        (group("u1", &[10], &[101]), interval(0, 4)),
        (group("u1", &[14], &[106]), interval(4, 8)),
        (group("u2", &[26], &[207]), interval(4, 8)),
        (group("u2", &[], &[209]), interval(8, 12)),
    ]);
}
