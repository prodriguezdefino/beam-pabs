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

//! Nested iterable, multi-output, stateful, timer, finalization, and triggered side inputs.

use std::collections::BTreeSet;
use std::time::Duration;

use beam::io::file::get_filesystem;
use beam::prelude::*;
use beam::runners::PipelineResult;
use beam::testing::{TestPipeline, TestPipelineError, TestStream, passert};
use beam::transforms::WithFinalizer;
use beam::values::AnySideInput;

use super::super::finalization::{LocalMarkerCleanup, marker_dir, words_in, write_marker};
use super::fixed_10s;
use crate::RunnerKind;
use crate::dofns::{
    AssignTimestampDoFn, BufferSideSingletonDoFn, BufferWithSideListDoFn, SideInputInTimerDoFn,
    SideTaggedPCollections, TaggedSideInputsDoFn,
};

/// Validates an iterable side input whose elements are lists read from another iterable
/// side input.
///
/// Java: `ViewTest.testSideInputWithNestedIterables`.
pub fn build_nested_iterable_side_input(p: &TestPipeline) {
    let inner = p
        .apply("CreateVoid1", Create::new(vec![0i64]))
        .map("OutputOneInteger", |_: i64| 17i64)
        .as_iter();
    let outer = p
        .apply("CreateVoid2", Create::new(vec![0i64]))
        .map_with_side_inputs("OutputSideInput", inner, |_, inner| inner.to_vec())
        .as_iter();
    let out = p
        .apply("CreateVoid3", Create::new(vec![0i64]))
        .par_do_fn_with_side_inputs(
            "ReadIterableSideInput",
            outer,
            |_: i64, outer, ctx: &mut ProcessContext<'_, i64>| {
                outer
                    .iter()?
                    .try_for_each(|list| list?.into_iter().try_for_each(|value| ctx.emit(value)))
            },
        );
    passert::that("AssertOut", &out).contains_in_any_order([17]);
}

/// Validates that each element reads the same values of two singleton views, with a third
/// view in the same transform.
///
/// Java: `ParDoTest$MultipleInputsAndOutputTests.testParDoWithSideInputsIsCumulative`.
pub fn build_side_input_read_by_every_element(p: &TestPipeline) {
    let first = p
        .apply("CreateSideInput1", Create::new(vec![11i64]))
        .as_singleton();
    let other = p
        .apply("CreateSideInputUnread", Create::new(vec![-3333i64]))
        .as_singleton();
    let second = p
        .apply("CreateSideInput2", Create::new(vec![222i64]))
        .as_singleton();
    let out = p
        .apply("Create", Create::new(vec![3i64, -42, 666]))
        .map_with_side_inputs(
            "ReadSideInputs",
            (first, other, second),
            |x, (first, _, second)| Ok(format!("{x}:{first}+{second}")),
        );
    passert::that("AssertOut", &out)
        .contains_in_any_order(["3:11+222", "-42:11+222", "666:11+222"].map(String::from));
}

/// Validates a multi-output DoFn that declares three views and reads two of them.
///
/// Java: `ParDoTest$MultipleInputsAndOutputTests.testMultiOutputParDoWithSideInputs` and
/// `testMultiOutputParDoWithSideInputsIsCumulative`.
pub fn build_multi_output_side_inputs(p: &TestPipeline) {
    let side = |name: &str, value: i64| p.apply(name, Create::new(vec![value])).as_singleton();
    let SideTaggedPCollections { main, extra } =
        p.apply("Create", Create::new(vec![3i64, -42, 666])).par_do(
            "TaggedSideInputs",
            TaggedSideInputsDoFn {
                first: side("CreateSideInput1", 11),
                unread: side("CreateSideInputUnread", -3333),
                second: side("CreateSideInput2", 222),
            },
        );
    passert::that("AssertMain", &main)
        .contains_in_any_order(["3:11+222", "-42:11+222", "666:11+222"].map(String::from));
    passert::that("AssertExtra", &extra).empty();
}

/// Validates a stateful DoFn that reads an iterable side input after its bag state holds
/// four values.
///
/// Java: `ParDoTest$StateTests.testBagStateSideInput`.
pub fn build_bag_state_side_input(p: &TestPipeline) {
    let side = p
        .apply("CreateList", Create::new(vec![2i64, 1, 0]))
        .as_iter();
    let out = p
        .apply(
            "CreateMain",
            Create::new(
                [97i64, 42, 84, 12]
                    .map(|v| ("hello".to_string(), v))
                    .to_vec(),
            ),
        )
        .apply(
            "BufferWithSideList",
            ParDo::new(BufferWithSideListDoFn { side }),
        );
    passert::that("AssertOut", &out).contains_in_any_order([vec![12, 42, 84, 97], vec![0, 1, 2]]);
}

/// Validates a stateful DoFn that writes and reads bag state with a singleton side input.
///
/// Java: `ParDoTest$StateTests.testStateSideInput`.
pub fn build_state_side_input(p: &TestPipeline) {
    let side = p
        .apply("CreateSideInput1", Create::new(vec![2i64]))
        .as_singleton();
    let out = p
        .apply("Create", Create::new(vec![(1i64, 10i64), (1, 20)]))
        .apply(
            "BufferSideSingleton",
            ParDo::new(BufferSideSingletonDoFn { side }),
        );
    passert::that("AssertOut", &out).contains_in_any_order([34]);
}

/// How long the side input of [`build_side_input_not_ready_timer`] waits before it emits.
/// It is longer than the main input takes to reach the DoFn, so the side input is not ready.
const SIDE_INPUT_DELAY: Duration = Duration::from_secs(5);

/// Validates a singleton side input that a slow transform makes, read from
/// `process_element`, from a timer and from `on_window_expiration`.
///
/// Java: `ParDoTest$StateTests.testSideInputNotReadyTimer`.
pub fn build_side_input_not_ready_timer(p: &TestPipeline) {
    let side = p
        .apply("CreateSideSource", Create::new(vec![0i64]))
        .map("DelaySideInput", |_: i64| {
            std::thread::sleep(SIDE_INPUT_DELAY);
            "side-value".to_string()
        })
        .as_singleton();
    let out = p
        .apply(
            "CreateMainKV",
            Create::new(vec![("key".to_string(), "main-elem".to_string())]),
        )
        .apply(
            "SideInputInTimer",
            ParDo::new(SideInputInTimerDoFn { side }),
        );
    passert::that("AssertOut", &out).contains_in_any_order(["side-value"; 3].map(String::from));
}

/// Builds a pipeline that reads a singleton over discarding panes with three elements;
/// see [`MULTI_ELEMENT_SINGLETON_SIDE_INPUT_FAILS`].
///
/// Java: `ViewTest.testDiscardingNonSingletonSideInput`.
pub fn build_discarding_singleton_side_input_fails(p: &TestPipeline) {
    let one_two_three = p.apply("Create", Create::new(vec![1i64, 2, 3]));
    let view = one_two_three
        .apply(
            "Discarding",
            WindowInto::new(GlobalWindows).with_accumulation_mode(AccumulationMode::Discarding),
        )
        .as_singleton();
    let out = one_two_three.map_with_side_inputs("OutputSideInputs", view, |_, s| Ok(s));
    passert::that("Unreachable", &out).empty();
}

/// The words of [`build_bundle_finalization_with_side_input`].
const FINALIZED_WORDS: [&str; 3] = ["red", "green", "blue"];

/// Reads a singleton side input and registers, for each word, a callback that writes
/// `side-<word>-<side input>`.
#[derive(Clone)]
pub struct SideInputFinalizingDoFn {
    side: SingletonView<String>,
}

impl DoFn for SideInputFinalizingDoFn {
    type In = (String, String);
    type Out = WithFinalizer<String>;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        vec![&self.side]
    }

    fn process_element(
        &mut self,
        (dir, word): (String, String),
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> Result {
        let side = ctx.side_input(&self.side)?;
        let marker = format!("side-{word}-{side}");
        ctx.finalizer(move || write_marker(&dir, &marker))
            .register()?;
        ctx.emit(word.into())
    }
}

/// Builds a DoFn that reads a side input and registers bundle finalizers. See
/// [`check_bundle_finalization_with_side_input`] for the markers.
///
/// Java: `ParDoTest$BundleFinalizationTests.testBundleFinalizationWithSideInputs`.
pub fn build_bundle_finalization_with_side_input(p: &TestPipeline) {
    let dir = marker_dir("side-input");
    let side = p
        .apply("SideInput", Create::new(vec!["value".to_string()]))
        .as_singleton();
    let words = words_in(p, &dir, &FINALIZED_WORDS)
        .apply("Finalizing", ParDo::new(SideInputFinalizingDoFn { side }));
    passert::that("AssertWords", &words).contains_in_any_order(FINALIZED_WORDS.map(String::from));
}

/// Checks the markers of [`build_bundle_finalization_with_side_input`] after a successful
/// run. Dataflow can skip a finalization, so there it expects one marker or more.
pub fn check_bundle_finalization_with_side_input(
    runner: RunnerKind,
    result: std::result::Result<PipelineResult, TestPipelineError>,
) {
    let dir = marker_dir("side-input");
    let _cleanup = LocalMarkerCleanup(&dir);
    result.expect("the pipeline should succeed");
    let markers: BTreeSet<String> = get_filesystem(&dir)
        .and_then(|fs| fs.match_files(&format!("{dir}/side-*")))
        .expect("list the markers")
        .iter()
        .filter_map(|path| path.rsplit('/').next().map(str::to_string))
        .collect();
    let expected: BTreeSet<String> = FINALIZED_WORDS
        .iter()
        .map(|word| format!("side-{word}-value"))
        .collect();
    match runner {
        RunnerKind::Dataflow => assert!(
            !markers.is_empty() && markers.is_subset(&expected),
            "side input finalization markers {markers:?}"
        ),
        RunnerKind::Prism => assert_eq!(markers, expected, "side input finalization markers"),
    }
}

/// Builds a TestStream pipeline whose main window has no side input data: the iterable view
/// reads as empty in that window. Prism only.
///
/// Java: `ViewTest.testWindowedSideInputNotPresent`. A singleton view has no default value,
/// so the view here is an iterable and the main input emits its sum.
pub fn build_windowed_side_input_not_present(p: &TestPipeline) {
    let input = p.apply(
        "TestStream",
        TestStream::new()
            .advance_watermark_to(Instant::EPOCH)
            .add_timestamped_elements([((1_000i64, 1_000i64), Instant::from_millis(1_000))])
            .advance_watermark_to(Instant::from_millis(20_000))
            .advance_watermark_to_infinity(),
    );
    // The sum lands in the 10 s window that holds the end of its 100 s window.
    let view = input
        .map("Values", |(_, v): (i64, i64)| v)
        .apply(
            "SideWindowInto",
            WindowInto::new(FixedWindows::of(Duration::from_secs(100))),
        )
        .apply(
            "ViewCombine",
            CombineGlobally::new(Sum::new()).without_defaults(),
        )
        .apply("Rewindow", fixed_10s())
        .as_iter();
    let out = input
        .apply("MainWindowInto", fixed_10s())
        .group_by_key("GroupByKey")
        .map_with_side_inputs("OutputSideInputs", view, |_, side| {
            side.iter()?.sum::<Result<i64>>()
        });
    passert::that("AssertNoSideData", &out)
        .in_window(IntervalWindow {
            start: Instant::EPOCH,
            end: Instant::from_millis(10_000),
        })
        .contains_in_any_order([0]);
}

/// Side input events of [`build_triggered_side_input`]: key, value, timestamp in ms.
const TRIGGERED_SIDE: [(&str, i64, i64); 4] = [
    ("a", 10, 1_000),
    ("a", 20, 2_000),
    ("b", 5, 3_000),
    ("a", 40, 6_000),
];

/// Validates a triggered side input in fixed windows (`AfterWatermark` with early `AfterCount`,
/// `Discarding`) read as a multimap and an iterable of the same collection in one `ParDo`.
///
/// A runner can read the side window after any of its panes, so the checks hold for every
/// set of fired panes. [`build_test_stream_triggered_side_input`] checks exact pane values.
///
/// Java: `ViewTest.testTriggeredLatestSingleton`.
pub fn build_triggered_side_input(p: &TestPipeline) {
    let w5 = Duration::from_secs(5);
    let side = p
        .apply(
            "SideEvents",
            Create::new(
                TRIGGERED_SIDE
                    .iter()
                    .map(|&(k, v, ts)| (k.to_string(), (v, ts)))
                    .collect::<Vec<_>>(),
            ),
        )
        .par_do("TimestampSide", AssignTimestampDoFn)
        .apply(
            "WindowSide",
            WindowInto::new(FixedWindows::of(w5))
                .with_trigger(
                    Trigger::after_end_of_window().with_early_firings(Trigger::after_count(1)),
                )
                .with_accumulation_mode(AccumulationMode::Discarding),
        )
        .combine_per_key("SumPerPane", Sum::new());

    let main = p
        .apply(
            "MainEvents",
            Create::new(vec![
                ("a".to_string(), (0i64, 2_000i64)),
                ("b".to_string(), (0, 4_000)),
                ("c".to_string(), (0, 4_000)),
                ("a".to_string(), (0, 7_000)),
            ]),
        )
        .par_do("TimestampMain", AssignTimestampDoFn)
        .apply("WindowMain", WindowInto::new(FixedWindows::of(w5)))
        .map("MainKey", |(k, _): (String, i64)| k);

    let reads = main.map_with_side_inputs(
        "ReadTriggeredViews",
        (side.as_multimap(), side.as_iter()),
        |key, (by_key, all)| {
            let mut key_panes = by_key.get_all(&key)?.collect::<Result<Vec<i64>>>()?;
            key_panes.sort_unstable();
            let has_first = by_key.get(&key)?.is_some();
            let window_sum: i64 = all.iter()?.map(|kv| Ok(kv?.1)).sum::<Result<i64>>()?;
            Ok((key, key_panes, has_first, window_sum))
        },
    );

    passert::that_windowed("AssertTriggeredSide", &reads).satisfies(check_triggered_reads);
}

/// One read of [`build_triggered_side_input`]: key, pane sums of the key, whether
/// `SideMap::get` found a value, and the sum of the iterable view.
type TriggeredRead = (String, Vec<i64>, bool, i64);

/// Checks the reads of [`build_triggered_side_input`] for any set of fired side panes.
fn check_triggered_reads(reads: &[(TriggeredRead, IntervalWindow)]) -> Result {
    let mut seen: Vec<(&str, Instant)> = reads
        .iter()
        .map(|((key, ..), w)| (key.as_str(), w.start))
        .collect();
    seen.sort_unstable();
    let five_s = Instant::from_millis(5_000);
    let expected = [
        ("a", Instant::EPOCH),
        ("a", five_s),
        ("b", Instant::EPOCH),
        ("c", Instant::EPOCH),
    ];
    if seen != expected {
        return Err(format!("main elements per window: {seen:?}, expected {expected:?}").into());
    }
    reads
        .iter()
        .try_for_each(|((key, panes, has_first, window_sum), w)| {
            let in_window =
                |ts: i64| w.start <= Instant::from_millis(ts) && Instant::from_millis(ts) < w.end;
            let key_inputs: Vec<i64> = TRIGGERED_SIDE
                .iter()
                .filter(|&&(k, _, ts)| k == key.as_str() && in_window(ts))
                .map(|&(_, v, _)| v)
                .collect();
            let window_total: i64 = TRIGGERED_SIDE
                .iter()
                .filter(|&&(_, _, ts)| in_window(ts))
                .map(|&(_, v, _)| v)
                .sum();
            // A discarding pane holds a subset of the inputs; the on-time pane can be empty (0).
            let pane_sums = subset_sums(&key_inputs);
            let context = format!("key {key} in {w:?}: panes {panes:?}, window sum {window_sum}");
            if key_inputs.is_empty() && !panes.is_empty() {
                return Err(format!("{context}: a key with no side data has panes").into());
            }
            if panes.iter().any(|v| !pane_sums.contains(v)) {
                return Err(format!("{context}: a pane is not a sum of the key inputs").into());
            }
            if panes.iter().sum::<i64>() > key_inputs.iter().sum::<i64>() {
                return Err(format!("{context}: panes add up to more than the key inputs").into());
            }
            if *has_first == panes.is_empty() {
                return Err(format!("{context}: get disagrees with get_all").into());
            }
            if !(0..=window_total).contains(window_sum) {
                return Err(
                    format!("{context}: iterable sum is outside 0..={window_total}").into(),
                );
            }
            Ok(())
        })
}

/// All sums of subsets of `values`, the empty subset (0) included.
fn subset_sums(values: &[i64]) -> BTreeSet<i64> {
    values.iter().fold(BTreeSet::from([0]), |sums, v| {
        sums.iter().flat_map(|s| [*s, s + v]).collect()
    })
}

/// Validates a multi-triggered `CombinePerKey` side input driven by `TestStream` across fixed
/// windows: early and on-time panes both materialize in the window view. Prism only.
///
/// Python: `SideInputsTest.test_multi_triggered_gbk_side_input`.
pub fn build_test_stream_triggered_side_input(p: &TestPipeline) {
    let w5 = Duration::from_secs(5);
    let side_ev = |ts_ms: i64, v: i64| ((true, "k".to_string(), v), Instant::from_millis(ts_ms));
    let main_ev = |ts_ms: i64, label: &str| {
        (
            (false, label.to_string(), 0i64),
            Instant::from_millis(ts_ms),
        )
    };

    let events = p.apply(
        "TestStream",
        TestStream::new()
            .add_timestamped_elements([side_ev(1_000, 100)])
            .advance_watermark_to(Instant::from_millis(3_000))
            .add_timestamped_elements([main_ev(3_000, "m1"), side_ev(4_000, 50)])
            .advance_watermark_to(Instant::from_millis(6_000))
            .add_timestamped_elements([side_ev(7_000, 400)])
            .advance_watermark_to(Instant::from_millis(8_000))
            .add_timestamped_elements([main_ev(8_000, "m2")])
            .advance_watermark_to_infinity(),
    );

    let side_view = events
        .filter("KeepSide", |(is_side, _, _): &(bool, String, i64)| *is_side)
        .map("SideKV", |(_, k, v): (bool, String, i64)| (k, v))
        .apply(
            "SideWindow",
            WindowInto::new(FixedWindows::of(w5))
                .with_trigger(
                    Trigger::after_end_of_window().with_early_firings(Trigger::after_count(1)),
                )
                .with_accumulation_mode(AccumulationMode::Discarding),
        )
        .combine_per_key("SumSidePanes", Sum::new())
        .map("PaneValue", |(_, v): (String, i64)| v)
        .as_iter();

    let out = events
        .filter("KeepMain", |(is_side, _, _): &(bool, String, i64)| {
            !*is_side
        })
        .map("MainLabel", |(_, label, _): (bool, String, i64)| label)
        .apply(
            "MainWindow",
            WindowInto::new(FixedWindows::of(w5))
                .with_accumulation_mode(AccumulationMode::Discarding),
        )
        .map_with_side_inputs("ReadPanes", side_view, |label, panes| {
            let mut values = panes.to_vec()?;
            values.sort_unstable();
            Ok((label, values))
        });

    let w0 = IntervalWindow::new(Instant::EPOCH, Instant::from_millis(5_000));
    let w1 = IntervalWindow::new(Instant::from_millis(5_000), Instant::from_millis(10_000));
    passert::that_windowed("AssertTriggeredPanes", &out).contains_in_any_order([
        (("m1".to_string(), vec![50i64, 100]), w0),
        (("m2".to_string(), vec![400]), w1),
    ]);
}
