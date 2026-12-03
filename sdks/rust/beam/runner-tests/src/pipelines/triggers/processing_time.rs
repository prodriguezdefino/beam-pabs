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

//! Processing-time triggers, multi-stage TestStream pipelines, and time-sorted input.

use std::time::Duration;

use beam::coders::Timing;
use beam::prelude::*;
use beam::testing::{TestPipeline, TestStream, passert};
use beam::windowing::{ClosingBehavior, GlobalWindow, OnTimeBehavior, OutputTime};

use crate::dofns::TimeSortedDeltaDoFn;

/// Validates early panes from a processing-time trigger: each processing-time advance
/// fires one accumulated early pane. Java: `TestStreamTest.testEarlyPanesOfWindow`.
pub fn build_trigger_processing_time_early_panes(p: &TestPipeline) {
    let minutes = |m: u64| Duration::from_secs(60 * m);
    let sums = p
        .apply(
            "TestStream",
            TestStream::new()
                .add_timestamped_elements([(1i64, Instant::from_millis(1_000))])
                .advance_processing_time(minutes(6))
                .add_timestamped_elements([(2i64, Instant::from_millis(2_000))])
                .advance_processing_time(minutes(6))
                .add_timestamped_elements([(3i64, Instant::from_millis(3_000))])
                .advance_processing_time(minutes(6))
                .advance_watermark_to_infinity(),
        )
        .apply(
            "FixedWindows",
            WindowInto::new(FixedWindows::of(minutes(30)))
                .with_trigger(
                    Trigger::after_end_of_window()
                        .with_early_firings(Trigger::after_processing_time(minutes(5))),
                )
                .with_accumulation_mode(AccumulationMode::Accumulating)
                .with_allowed_lateness(Duration::ZERO),
        )
        .map("Key", |value: i64| ("key".to_string(), value))
        .sum_per_key("Sum");

    let window = IntervalWindow::new(Instant::EPOCH, Instant::EPOCH + minutes(30));
    passert::that("EarlyPanes", &sums)
        .in_early_panes(window)
        .contains_in_any_order([1, 3, 6].map(|sum| ("key".to_string(), sum)));
    passert::that("OnTimePane", &sums)
        .in_on_time_pane(window)
        .contains_in_any_order([("key".to_string(), 6)]);
}

/// The values that [`MultiStageSeenDoFn`] saw for its key.
#[derive(State)]
struct SeenState {
    seen: ValueState<String>,
}

#[derive(Timers)]
enum MultiStageTimer {
    #[timer(event_time, id = "emit")]
    Emit,
}

/// Joins the values of a key in arrival order, and emits them from a timer at 100 s.
#[derive(Clone)]
struct MultiStageSeenDoFn;

impl StatefulDoFn for MultiStageSeenDoFn {
    type Key = String;
    type Value = String;
    type Out = String;
    type State = SeenState;
    type Timer = MultiStageTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let seen = match state.seen.read()? {
            Some(seen) => format!("{seen},{value}"),
            None => value,
        };
        state.seen.write(&seen)?;
        ctx.timer(MultiStageTimer::Emit)
            .at(Instant::from_millis(100_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        _key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            MultiStageTimer::Emit => ctx.emit(state.seen.read()?.unwrap_or_default()),
        }
    }
}

/// Validates that the watermark orders the stages of a pipeline that reads a TestStream:
/// a stateful DoFn sees each value before the grouped copy that the watermark releases.
/// Java: `TestStreamTest.testMultiStage`.
pub fn build_test_stream_multi_stage(p: &TestPipeline) {
    let input = p.apply(
        "TestStream",
        TestStream::new()
            .add_elements(["before".to_string()])
            .advance_watermark_to(Instant::EPOCH)
            .add_timestamped_elements([("after".to_string(), Instant::from_millis(10_000))])
            .advance_watermark_to_infinity(),
    );
    let grouped = input
        .apply(
            "FixedWindows",
            WindowInto::new(FixedWindows::of(Duration::from_secs(1))),
        )
        .map("SelfKey", |value: String| (value.clone(), value))
        .group_by_key("Group")
        .map("Keys", |(key, _values): (String, BeamIterable<String>)| {
            key.to_uppercase()
        })
        .apply("Rewindow", WindowInto::new(GlobalWindows));
    let result = input
        .flatten("Flatten", &[&grouped])
        .map("Key", |value: String| ("key".to_string(), value))
        .apply("Seen", ParDo::new(MultiStageSeenDoFn));

    passert::that("AssertSeen", &result)
        .contains_in_any_order(["before,BEFORE,after,AFTER".to_string()]);
}

/// Keeps the elements of a bundle and emits them in `finish_bundle`, with their timestamps.
#[derive(Clone, Default)]
struct BufferUntilFinishBundleDoFn {
    buffer: Vec<(String, Instant)>,
}

impl DoFn for BufferUntilFinishBundleDoFn {
    type In = String;
    type Out = String;

    fn process_element(
        &mut self,
        element: Self::In,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> Result {
        self.buffer.push((element, ctx.timestamp()));
        Ok(())
    }

    fn finish_bundle(&mut self, out: &mut FinishBundleContext<'_, Self::Out>) -> Result {
        std::mem::take(&mut self.buffer)
            .into_iter()
            .try_for_each(|(element, timestamp)| {
                out.emit(element, BoundedWindow::Global(GlobalWindow), timestamp)
            })
    }
}

/// Validates that the runner does not advance the watermark inside a bundle: outputs of
/// `finish_bundle` at the timestamps of their inputs are never late, so none is dropped.
/// Java: `ParDoTest.testWatermarkUpdateMidBundle`.
pub fn build_test_stream_watermark_advance_inside_bundle(p: &TestPipeline) {
    const BUNDLES: i64 = 100;
    let stream = (0..BUNDLES).fold(
        TestStream::new().advance_watermark_to(Instant::EPOCH),
        |stream, round| {
            stream
                .add_timestamped_elements(
                    (0..=round).map(|value| (value.to_string(), Instant::from_millis(round))),
                )
                .advance_watermark_to(Instant::from_millis(round + 1))
        },
    );
    let total = p
        .apply("TestStream", stream.advance_watermark_to_infinity())
        .apply("Buffer", ParDo::new(BufferUntilFinishBundleDoFn::default()))
        .apply(
            "MilliWindows",
            WindowInto::new(FixedWindows::of(Duration::from_millis(1))),
        )
        .apply("Count", CountGlobally::new().without_defaults())
        .apply(
            "GlobalWindow",
            WindowInto::new(GlobalWindows)
                .with_trigger(Trigger::after_end_of_window())
                .with_allowed_lateness(Duration::ZERO)
                .with_accumulation_mode(AccumulationMode::Discarding),
        )
        .apply("Sum", CombineGlobally::new(Sum::new()).without_defaults());

    passert::that("AssertTotal", &total).contains_in_any_order([(BUNDLES * BUNDLES + BUNDLES) / 2]);
}

/// Validates a repeated processing-time trigger with accumulating panes: a timer that fires
/// after the window expired adds no pane. Java:
/// `GroupByKeyTest.testCombiningAccumulatingProcessingTime`.
pub fn build_trigger_processing_time_accumulating(p: &TestPipeline) {
    let sums = p
        .apply(
            "TestStream",
            TestStream::new()
                .advance_watermark_to(Instant::EPOCH)
                .add_timestamped_elements([
                    (2i64, Instant::from_millis(2)),
                    (5i64, Instant::from_millis(5)),
                ])
                .advance_watermark_to(Instant::from_millis(100))
                .advance_processing_time(Duration::from_millis(10))
                .advance_watermark_to_infinity(),
        )
        .apply(
            "FixedWindows",
            WindowInto::new(FixedWindows::of(Duration::from_millis(100)))
                .with_output_time(OutputTime::EarliestInPane)
                .with_accumulation_mode(AccumulationMode::Accumulating)
                .with_allowed_lateness(Duration::ZERO)
                .with_trigger(Trigger::repeatedly(Trigger::after_processing_time(
                    Duration::from_millis(10),
                ))),
        )
        .apply("Sum", CombineGlobally::new(Sum::new()).without_defaults());

    passert::that("AssertSums", &sums).contains_in_any_order([7]);
}

/// Validates that a processing-time pane flows through a second combine as an early pane,
/// under the continuation trigger that the first combine sets on its output. Java:
/// `GroupByKeyTest.testAfterProcessingTimeContinuationTriggerEarly`.
pub fn build_trigger_processing_time_continuation(p: &TestPipeline) {
    let first_sums = p
        .apply(
            "TestStream",
            TestStream::new()
                .advance_watermark_to(Instant::EPOCH)
                .add_elements([42i64])
                .advance_processing_time(Duration::from_millis(10))
                .advance_processing_time(Duration::from_millis(500))
                .advance_watermark_to_infinity(),
        )
        .apply(
            "GlobalWindow",
            WindowInto::new(GlobalWindows)
                .with_trigger(Trigger::repeatedly(Trigger::after_processing_time(
                    Duration::from_millis(1),
                )))
                .with_accumulation_mode(AccumulationMode::Accumulating)
                .with_on_time_behavior(OnTimeBehavior::FireIfNonempty)
                .with_allowed_lateness(Duration::ZERO),
        )
        .apply(
            "TriggeredSum",
            CombineGlobally::new(Sum::new()).without_defaults(),
        );
    let second_sums = first_sums.apply(
        "SecondTriggeredSum",
        CombineGlobally::new(Sum::new()).without_defaults(),
    );

    passert::that("FirstEarlySums", &early_panes(&first_sums, "FirstEarly"))
        .contains_in_any_order([42]);
    passert::that("SecondEarlySums", &early_panes(&second_sums, "SecondEarly"))
        .contains_in_any_order([42]);
}

/// The values of `input` that early panes emitted.
fn early_panes(input: &PCollection<i64>, name: &str) -> PCollection<i64> {
    input.par_do_fn(name, |sum: i64, ctx| match ctx.pane().timing() {
        Timing::Early => ctx.emit(sum),
        Timing::OnTime | Timing::Late | Timing::Unknown => Ok(()),
    })
}

/// Validates a global combine with a default value under a repeated count trigger. Every
/// pane of the combine reaches the output with its pane info, and the default does not.
/// Java: `CombineTest.testGlobalCombineWithDefaultsAndTriggers`.
///
/// The number of early panes is up to the runner. Their sums grow with the pane index, and
/// only the on-time pane is the last one, with the full sum.
pub fn build_global_combine_with_defaults_and_trigger(p: &TestPipeline) {
    let sums = p
        .apply("Create", Create::new(vec![1i64, 1]))
        .apply(
            "GlobalWindow",
            WindowInto::new(GlobalWindows)
                .with_trigger(Trigger::repeatedly(Trigger::after_count(1)))
                .with_accumulation_mode(AccumulationMode::Accumulating)
                .with_allowed_lateness(Duration::ZERO)
                .with_closing_behavior(ClosingBehavior::EmitAlways),
        )
        .sum_globally("Sum");
    let formatted = sums.par_do_fn("FormatPane", |sum: i64, ctx| {
        let is_last = ctx.pane().is_last();
        ctx.emit(format!("{sum}: {is_last}"))
    });
    let panes = sums.par_do_fn("PaneInfo", |sum: i64, ctx| {
        let pane = ctx.pane();
        let index = pane.index().map_or(-1, |index| index as i64);
        ctx.emit((
            (index, format!("{:?}", pane.timing())),
            (pane.is_last(), sum),
        ))
    });

    passert::that("AssertLastPane", &formatted).satisfies(|panes: &[String]| {
        if panes.iter().any(|pane| pane == "2: true") {
            Ok(())
        } else {
            Err(format!("no last pane with the sum 2: {panes:?}").into())
        }
    });
    passert::that("AssertPanes", &panes).satisfies(check_triggered_sum_panes);
}

/// One pane of [`build_global_combine_with_defaults_and_trigger`]: the index and the timing,
/// then whether it is the last pane and its sum.
type SumPane = ((i64, String), (bool, i64));

/// Checks the panes of a triggered global sum of `[1, 1]` in accumulating mode.
fn check_triggered_sum_panes(panes: &[SumPane]) -> Result {
    let mut sorted = panes.to_vec();
    sorted.sort();
    let Some((last, early)) = sorted.split_last() else {
        return Err("the combine emitted no pane".into());
    };
    let indexes_follow = sorted
        .iter()
        .enumerate()
        .all(|(position, ((index, _), _))| *index == position as i64);
    let last_is_full = *last == ((early.len() as i64, "OnTime".to_string()), (true, 2));
    let early_grow = early.iter().all(|((_, timing), (is_last, sum))| {
        timing == "Early" && !is_last && (1..=2).contains(sum)
    }) && early.windows(2).all(|pair| pair[0].1.1 <= pair[1].1.1);
    if indexes_follow && last_is_full && early_grow {
        Ok(())
    } else {
        Err(format!("unexpected panes: {panes:?}").into())
    }
}

/// One second after [`Instant::END_OF_GLOBAL_WINDOW`].
const PAST_GLOBAL_WINDOW: Instant =
    Instant::from_millis(Instant::END_OF_GLOBAL_WINDOW.as_millis() + 1_000);

/// Numbers `count` down to 1 under the key `k`, each timestamped at its value in
/// milliseconds. After the value `late_after`, the watermark passes the global window, so
/// the smaller values are droppable.
fn descending_stream(count: i64, late_after: Option<i64>) -> TestStream<(String, i64)> {
    (1..=count)
        .rev()
        .fold(TestStream::new(), |stream, value| {
            let stream = stream.add_timestamped_elements([(
                ("k".to_string(), value),
                Instant::from_millis(value),
            )]);
            match late_after {
                Some(late_after) if value == late_after => {
                    stream.advance_watermark_to(PAST_GLOBAL_WINDOW)
                }
                Some(_) | None => stream,
            }
        })
        .advance_watermark_to_infinity()
}

/// The number of values of [`descending_stream`] in the time-sorted input tests.
const SORTED_VALUES: i64 = 200;

/// The value of [`descending_stream`] after which the rest of the values are late.
const LATE_AFTER: i64 = 20;

/// Checks that the number of `deltas` is at least the on-time values and lower than all
/// values, so the runner dropped at least one late value.
fn check_late_count(deltas: &[i64]) -> Result {
    let count = deltas.len() as i64;
    if (SORTED_VALUES - LATE_AFTER..SORTED_VALUES).contains(&count) {
        Ok(())
    } else {
        Err(format!(
            "{count} values, expected {}..{SORTED_VALUES}",
            SORTED_VALUES - LATE_AFTER
        )
        .into())
    }
}

/// Validates `REQUIRES_TIME_SORTED_INPUT` with input from a TestStream in descending time
/// order: every value comes one after the value before it. Java:
/// `ParDoTest.testRequiresTimeSortedInputWithTestStream`.
pub fn build_time_sorted_input_from_test_stream(p: &TestPipeline) {
    let deltas = p
        .apply("TestStream", descending_stream(SORTED_VALUES, None))
        .apply("TimeSorted", ParDo::new(TimeSortedDeltaDoFn));
    passert::that("AssertDeltas", &deltas).contains_in_any_order(vec![1; SORTED_VALUES as usize]);
}

/// Validates that time-sorted input drops values that arrive after the watermark passed
/// the global window. Java: `ParDoTest.testRequiresTimeSortedInputWithLateData`.
pub fn build_time_sorted_input_drops_late_data(p: &TestPipeline) {
    let deltas = p
        .apply(
            "TestStream",
            descending_stream(SORTED_VALUES, Some(LATE_AFTER)),
        )
        .apply("TimeSorted", ParDo::new(TimeSortedDeltaDoFn));
    passert::that("AssertCount", &deltas).satisfies(check_late_count);
}

/// Validates that a second time-sorted stage keeps every value that the first one emits,
/// when late data arrives. Java: `ParDoTest.testTwoRequiresTimeSortedInputWithLateData`.
pub fn build_two_time_sorted_stages_drop_late_data(p: &TestPipeline) {
    let deltas = p
        .apply(
            "TestStream",
            descending_stream(SORTED_VALUES, Some(LATE_AFTER)),
        )
        .apply("FirstTimeSorted", ParDo::new(TimeSortedDeltaDoFn))
        .map("Key", |delta: i64| ("k".to_string(), delta))
        .apply("SecondTimeSorted", ParDo::new(TimeSortedDeltaDoFn));
    passert::that("AssertCount", &deltas).satisfies(check_late_count);
}
