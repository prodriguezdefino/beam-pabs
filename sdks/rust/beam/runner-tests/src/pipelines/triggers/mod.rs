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

//! Triggers: early, on-time and late panes, and the accumulation modes.
//!
//! A batch source delivers everything at once and cannot show early firings. These
//! validators drive arrival with a [`TestStream`] and assert on each pane separately.

use std::time::Duration;

use beam::coders::DefaultCoder;
use beam::prelude::*;
use beam::testing::{TestPipeline, TestStream, passert};
use beam::windowing::ClosingBehavior;

use super::core_transforms::{Shuffle, sorted_groups};

mod processing_time;

pub use processing_time::*;
/// The one window every element here falls into.
const WINDOW: IntervalWindow = IntervalWindow {
    start: Instant::EPOCH,
    end: Instant::from_millis(10_000),
};

fn keyed(value: i64, timestamp: i64) -> ((String, i64), Instant) {
    (("k".to_string(), value), Instant::from_millis(timestamp))
}

fn fixed_windows() -> WindowInto<FixedWindows> {
    WindowInto::new(FixedWindows::of(Duration::from_secs(10)))
}

/// Validates a repeated count trigger in discarding mode: every two elements fire a pane
/// holding exactly those two, before the window closes.
pub fn build_trigger_repeated_count_discarding(p: &TestPipeline) {
    let panes = p
        .apply(
            "TestStream",
            TestStream::new()
                .add_timestamped_elements([keyed(1, 1_000), keyed(2, 2_000)])
                .advance_watermark_to(Instant::from_millis(5_000))
                .add_timestamped_elements([keyed(3, 3_000), keyed(4, 4_000)])
                .advance_watermark_to_infinity(),
        )
        .apply(
            "FixedWindows",
            fixed_windows()
                .with_trigger(Trigger::repeatedly(Trigger::after_count(2)))
                .with_accumulation_mode(AccumulationMode::Discarding),
        )
        .group_by_key("Group");
    let panes = sorted_groups(&panes, "SortPanes");

    passert::that("EarlyPanes", &panes)
        .in_early_panes(WINDOW)
        .contains_in_any_order([("k".to_string(), vec![1, 2]), ("k".to_string(), vec![3, 4])]);
    // No other pane fired, in particular no on-time pane repeating discarded elements.
    passert::that("WholeWindow", &panes)
        .in_window(WINDOW)
        .has_count(2);
}

/// Validates early firings with accumulating panes: each early pane includes all the
/// elements seen so far, and the on-time pane the full total.
pub fn build_trigger_early_firings_accumulating(p: &TestPipeline) {
    let sums = p
        .apply(
            "TestStream",
            TestStream::new()
                .add_timestamped_elements([keyed(10, 1_000), keyed(20, 2_000)])
                .advance_watermark_to(Instant::from_millis(5_000))
                .add_timestamped_elements([keyed(30, 3_000), keyed(40, 4_000)])
                .advance_watermark_to(Instant::from_millis(6_000))
                // Too few to fire early; only the on-time pane picks it up.
                .add_timestamped_elements([keyed(50, 4_500)])
                .advance_watermark_to_infinity(),
        )
        .apply(
            "FixedWindows",
            fixed_windows()
                .with_trigger(
                    Trigger::after_end_of_window().with_early_firings(Trigger::after_count(2)),
                )
                .with_accumulation_mode(AccumulationMode::Accumulating),
        )
        .group_by_key("Group")
        .map("Sum", |(k, v): (String, BeamIterable<i64>)| {
            (
                k,
                v.into_iter()
                    .sum::<Result<i64>>()
                    .expect("group values decode"),
            )
        });

    passert::that("EarlyPanes", &sums)
        .in_early_panes(WINDOW)
        .contains_in_any_order([("k".to_string(), 30), ("k".to_string(), 100)]);
    passert::that("OnTimePane", &sums)
        .in_on_time_pane(WINDOW)
        .contains_in_any_order([("k".to_string(), 150)]);
    passert::that("FinalPane", &sums)
        .in_final_pane(WINDOW)
        .contains_in_any_order([("k".to_string(), 150)]);
}

/// Validates late firings within the allowed lateness, in discarding mode.
///
/// The late trigger needs three elements, but only two late ones arrive. They are emitted
/// together in one pane when the window expires at the end of the stream.
pub fn build_trigger_late_firings_discarding(p: &TestPipeline) {
    let panes = p
        .apply(
            "TestStream",
            TestStream::new()
                .add_timestamped_elements([keyed(1, 1_000)])
                .advance_watermark_to(Instant::from_millis(20_000))
                // Behind the watermark, but within the allowed lateness.
                .add_timestamped_elements([keyed(2, 2_000)])
                .advance_watermark_to(Instant::from_millis(21_000))
                .add_timestamped_elements([keyed(3, 3_000)])
                .advance_watermark_to_infinity(),
        )
        .apply(
            "FixedWindows",
            fixed_windows()
                .with_trigger(
                    Trigger::after_end_of_window().with_late_firings(Trigger::after_count(3)),
                )
                .with_accumulation_mode(AccumulationMode::Discarding)
                .with_allowed_lateness(Duration::from_secs(3_600)),
        )
        .group_by_key("Group");
    let panes = sorted_groups(&panes, "SortPanes");

    passert::that("OnTimePane", &panes)
        .in_on_time_pane(WINDOW)
        .contains_in_any_order([("k".to_string(), vec![1])]);
    passert::that("LatePanes", &panes)
        .in_late_panes(WINDOW)
        .contains_in_any_order([("k".to_string(), vec![2, 3])]);
    passert::that("NoEarlyPanes", &panes)
        .in_early_panes(WINDOW)
        .empty();
}

#[derive(State)]
struct TestStreamSumState {
    sum: ValueState<i64>,
}

#[derive(Timers)]
enum TestStreamTimer {
    #[timer(event_time)]
    EarlyCheck,
    #[timer(event_time)]
    WindowEnd,
}

#[derive(Clone)]
struct TestStreamStatefulDoFn;

impl StatefulDoFn for TestStreamStatefulDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, String);
    type State = TestStreamSumState;
    type Timer = TestStreamTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let next = state.sum.read()?.unwrap_or(0) + value;
        state.sum.write(&next)?;
        if ctx.timestamp().as_millis() < 5_000 {
            ctx.timer(TestStreamTimer::EarlyCheck)
                .at(Instant::from_millis(4_000))?;
        }
        ctx.timer(TestStreamTimer::WindowEnd)
            .at(Instant::from_millis(9_999))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let total = state.sum.read()?.unwrap_or(0);
        match timer {
            TestStreamTimer::EarlyCheck => ctx.emit((key.clone(), format!("early:{total}"))),
            TestStreamTimer::WindowEnd => {
                ctx.emit((key.clone(), format!("final:{total}")))?;
                state.sum.clear()
            }
        }
    }
}

/// Validates windowed user state and event-time timers with [`TestStream`].
pub fn build_test_stream_state_and_timers(p: &TestPipeline) {
    let out = p
        .apply(
            "TestStream",
            TestStream::new()
                .add_timestamped_elements([keyed(10, 1_000), keyed(20, 2_000)])
                .advance_watermark_to(Instant::from_millis(5_000))
                .add_timestamped_elements([keyed(5, 6_000)])
                .advance_watermark_to_infinity(),
        )
        .apply("FixedWindows", fixed_windows())
        .apply("StatefulDoFn", ParDo::new(TestStreamStatefulDoFn));

    passert::that_windowed("AssertWindowedOut", &out).contains_in_any_order([
        (("k".to_string(), "early:30".to_string()), WINDOW),
        (("k".to_string(), "final:35".to_string()), WINDOW),
    ]);
}

/// Builds the pane metadata pipeline of [`build_test_stream_pane_info`] and
/// [`build_test_stream_pane_info_accumulating`] with `mode`.
fn pane_info_panes(p: &TestPipeline, mode: AccumulationMode) -> PCollection<(i64, String)> {
    p.apply(
        "TestStream",
        TestStream::new()
            .add_timestamped_elements([keyed(1, 1_000), keyed(2, 2_000)])
            .advance_watermark_to(Instant::from_millis(5_000))
            .add_timestamped_elements([keyed(4, 3_000)])
            .advance_watermark_to(Instant::from_millis(20_000))
            .add_timestamped_elements([keyed(8, 4_000)])
            .advance_watermark_to_infinity(),
    )
    .apply(
        "FixedWindows",
        fixed_windows()
            .with_trigger(
                Trigger::after_end_of_window()
                    .with_early_firings(Trigger::after_count(2))
                    .with_late_firings(Trigger::after_count(1)),
            )
            .with_accumulation_mode(mode)
            .with_allowed_lateness(Duration::from_secs(60)),
    )
    .group_by_key("Group")
    .map("Sum", |(_k, v): (String, BeamIterable<i64>)| {
        v.into_iter()
            .sum::<Result<i64>>()
            .expect("group values decode")
    })
    .par_do_fn("InspectPane", |sum: i64, ctx| {
        let pane = ctx.pane();
        ctx.emit((
            sum,
            format!(
                "{:?}:first={}:index={:?}:non_spec={:?}",
                pane.timing(),
                pane.is_first(),
                pane.index(),
                pane.on_time_index(),
            ),
        ))
    })
}

/// Validates pane metadata (`Timing`, `is_first`, `index` and `on_time_index`) across
/// early, on-time and late trigger firings in discarding mode.
pub fn build_test_stream_pane_info(p: &TestPipeline) {
    let panes = pane_info_panes(p, AccumulationMode::Discarding);

    passert::that("AssertPanes", &panes)
        .in_window(WINDOW)
        .contains_in_any_order([
            (
                3,
                "Early:first=true:index=Some(0):non_spec=None".to_string(),
            ),
            (
                4,
                "OnTime:first=false:index=Some(1):non_spec=Some(0)".to_string(),
            ),
            (
                8,
                "Late:first=false:index=Some(2):non_spec=Some(1)".to_string(),
            ),
        ]);
}

/// Validates pane metadata (`Timing`, `is_first`, `index` and `on_time_index`) across
/// early, on-time and late trigger firings in accumulating mode.
pub fn build_test_stream_pane_info_accumulating(p: &TestPipeline) {
    let panes = pane_info_panes(p, AccumulationMode::Accumulating);

    passert::that("AssertPanes", &panes)
        .in_window(WINDOW)
        .contains_in_any_order([
            (
                3,
                "Early:first=true:index=Some(0):non_spec=None".to_string(),
            ),
            (
                7,
                "OnTime:first=false:index=Some(1):non_spec=Some(0)".to_string(),
            ),
            (
                15,
                "Late:first=false:index=Some(2):non_spec=Some(1)".to_string(),
            ),
        ]);
}

// Late data, processing-time triggers, chained stages and time-sorted input.

/// Groups `input` under one key and gives back its values, in the pane of each firing.
fn grouped_values<T: DefaultCoder>(input: &PCollection<T>, name: &str) -> PCollection<T> {
    input
        .map(format!("{name}Key"), |value: T| (1i64, value))
        .group_by_key(format!("{name}Group"))
        .par_do_fn(
            format!("{name}Values"),
            |(_key, values): (i64, BeamIterable<T>), ctx| {
                values.into_iter().try_for_each(|value| ctx.emit(value?))
            },
        )
}

/// Checks that every value of a pane is in `range`.
fn all_in<T: PartialOrd + std::fmt::Debug>(
    values: &[T],
    range: std::ops::RangeInclusive<T>,
) -> Result {
    if values.iter().all(|value| range.contains(value)) {
        Ok(())
    } else {
        Err(format!("every value must be in {range:?}: {values:?}").into())
    }
}

/// Validates late panes in accumulating mode: late data within the allowed lateness joins
/// the final pane, and droppable data never shows up. Java: `TestStreamTest.testLateDataAccumulating`.
pub fn build_trigger_late_firings_accumulating(p: &TestPipeline) {
    let minutes = |m: u64| Duration::from_secs(60 * m);
    let at_zero = |values: &[i64]| -> Vec<(i64, Instant)> {
        values
            .iter()
            .map(|value| (*value, Instant::EPOCH))
            .collect()
    };
    let windowed = p
        .apply(
            "TestStream",
            TestStream::new()
                .add_timestamped_elements(at_zero(&[1, 2, 3]))
                .advance_watermark_to(Instant::EPOCH + minutes(6))
                // Late, but within the allowed lateness.
                .add_timestamped_elements(at_zero(&[4, 5]))
                .advance_watermark_to(Instant::EPOCH + minutes(20))
                // Droppable: the window expired.
                .add_timestamped_elements(at_zero(&[-1, -2, -3]))
                .advance_watermark_to_infinity(),
        )
        .apply(
            "FixedWindows",
            WindowInto::new(FixedWindows::of(minutes(5)))
                .with_trigger(
                    Trigger::after_end_of_window()
                        .with_early_firings(Trigger::after_processing_time(minutes(2)))
                        .with_late_firings(Trigger::after_count(1)),
                )
                .with_accumulation_mode(AccumulationMode::Accumulating)
                .with_allowed_lateness(minutes(5))
                .with_closing_behavior(ClosingBehavior::EmitAlways),
        );
    let triggered = grouped_values(&windowed, "Triggered");
    let count = windowed.apply("Count", CountGlobally::new().without_defaults());
    let sum = windowed.apply("Sum", CombineGlobally::new(Sum::new()).without_defaults());

    let window = IntervalWindow::new(Instant::EPOCH, Instant::EPOCH + minutes(5));
    passert::that("FinalPane", &triggered)
        .in_final_pane(window)
        .contains_in_any_order([1, 2, 3, 4, 5]);
    passert::that("OnTimePane", &triggered)
        .in_on_time_pane(window)
        .contains_in_any_order([1, 2, 3]);
    passert::that("Counts", &count)
        .in_window(window)
        .satisfies(|counts: &[i64]| all_in(counts, 3..=5));
    passert::that("Sums", &sum)
        .in_window(window)
        .satisfies(|sums: &[i64]| all_in(sums, 6..=15));
}

/// Validates that a first element that is droppable does not open its window, and that
/// the on-time element after it is kept. Java: `TestStreamTest.testFirstElementLate`.
pub fn build_test_stream_first_element_late(p: &TestPipeline) {
    let late_at = Instant::from_millis(-1_000_000);
    let windowed = p
        .apply(
            "TestStream",
            TestStream::new()
                .advance_watermark_to(Instant::EPOCH)
                .add_timestamped_elements([("late".to_string(), late_at)])
                .add_timestamped_elements([("onTime".to_string(), Instant::from_millis(100))])
                .advance_watermark_to_infinity(),
        )
        .apply(
            "FixedWindows",
            WindowInto::new(FixedWindows::of(Duration::from_secs(1)))
                .with_trigger(Trigger::Default)
                .with_accumulation_mode(AccumulationMode::Discarding)
                .with_allowed_lateness(Duration::from_secs(5)),
        );
    let values = grouped_values(&windowed, "Grouped");

    passert::that("LateWindow", &values)
        .in_window(IntervalWindow::new(late_at, Instant::from_millis(-999_000)))
        .empty();
    passert::that("OnTimeWindow", &values)
        .in_window(IntervalWindow::new(
            Instant::EPOCH,
            Instant::from_millis(1_000),
        ))
        .contains_in_any_order(["onTime".to_string()]);
}

/// Validates elements at the last timestamp of the global window, in the fixed window that
/// holds it. Java: `TestStreamTest.testElementsAtAlmostPositiveInfinity`.
pub fn build_test_stream_elements_at_end_of_global_window(p: &TestPipeline) {
    let size = Duration::from_secs(6 * 3_600);
    let end = Instant::END_OF_GLOBAL_WINDOW;
    let windowed = p
        .apply(
            "TestStream",
            TestStream::new()
                .add_timestamped_elements([("foo".to_string(), end), ("bar".to_string(), end)])
                .advance_watermark_to_infinity(),
        )
        .apply("FixedWindows", WindowInto::new(FixedWindows::of(size)));
    let values = grouped_values(&windowed, "Grouped");

    let window = FixedWindows::of(size).assign_windows(end)[0]
        .interval()
        .expect("fixed windows are interval windows");
    passert::that("AssertLastWindow", &values)
        .in_window(window)
        .contains_in_any_order(["foo", "bar"].map(String::from));
}

/// Validates that `RedistributeArbitrarily` and `RedistributeByKey` keep the elements of a
/// `TestStream` in fixed windows, also an element behind the watermark.
///
/// Covers `RedistributeTest.testRedistributeWithTimestampsStreaming`.
pub fn build_test_stream_redistribute(p: &TestPipeline) {
    let span = Duration::from_secs(48 * 86_400);
    let input = p
        .apply(
            "TestStream",
            TestStream::new()
                .advance_watermark_to(Instant::EPOCH + span)
                .add_timestamped_elements([
                    (0i64, Instant::EPOCH),
                    (1, Instant::EPOCH + span),
                    (2, Instant::MAX - span),
                ])
                .advance_watermark_to_infinity(),
        )
        .key_by("WithKeys", |_: &i64| String::new())
        .apply(
            "FixedWindows",
            WindowInto::new(FixedWindows::of(Duration::from_secs(600))),
        );
    for shuffle in Shuffle::REDISTRIBUTE {
        let name = shuffle.name();
        let values = shuffle
            .apply(name, &input)
            .map(format!("{name}/Values"), |(_, value)| value);
        passert::that(format!("{name}/Assert"), &values).contains_in_any_order([0, 1, 2]);
    }
}

/// Validates that a watermark one millisecond past [`Instant::END_OF_GLOBAL_WINDOW`] fires
/// the on-time pane of the global window. An element that comes after it is droppable.
pub fn build_test_stream_watermark_past_end_of_global_window(p: &TestPipeline) {
    let at = |value: &str| (value.to_string(), Instant::EPOCH);
    let values = p.apply(
        "TestStream",
        TestStream::new()
            .add_timestamped_elements([at("onTime")])
            .advance_watermark_to(Instant::END_OF_GLOBAL_WINDOW + Duration::from_millis(1))
            .add_timestamped_elements([at("droppable")])
            .advance_watermark_to_infinity(),
    );
    let panes = grouped_values(&values, "Grouped").par_do_fn("Timing", |value: String, ctx| {
        let timing = format!("{:?}", ctx.pane().timing());
        ctx.emit((value, timing))
    });
    passert::that("AssertOnTimePane", &panes)
        .contains_in_any_order([("onTime".to_string(), "OnTime".to_string())]);
}
