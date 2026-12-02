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

//! A window-observing SDF over a multi-window element: a checkpoint or a dynamic split in the
//! first window hands the rest of that window and the remaining windows to the runner.

use std::sync::{Arc, Mutex};

use beam_core::coders::{DefaultCoder, PaneInfo, WindowedHeader};
use beam_core::internals::{
    BundleHandler, DynamicSplitRegistrar, DynamicSplitResult, ElementSink, HandlerContext,
    ResidualCollector, SdfProcessSizedElementsHandler, SdfTruncateSizedRestrictionsHandler,
};
use beam_core::prelude::*;
use beam_core::transforms::sdf::{
    OffsetRange, OffsetRangeTracker, ProcessContinuation, RestrictionTracker, SplittableDoFn,
    WatermarkedTracker,
};
use beam_core::windowing::ManualWatermarkEstimator;

const TIMESTAMP_MILLIS: i64 = 5_000;

fn window(i: i64) -> IntervalWindow {
    IntervalWindow::new(
        Instant::from_millis(i * 10_000),
        Instant::from_millis((i + 1) * 10_000),
    )
}

fn encoded_window(i: i64) -> Vec<u8> {
    let mut bytes = Vec::new();
    BoundedWindow::Interval(window(i))
        .encode(&mut bytes)
        .expect("encoding into a Vec cannot fail");
    bytes
}

/// The header of the input under windows `windows`.
fn header(windows: &[i64]) -> WindowedHeader {
    let windows: Vec<_> = windows.iter().map(|&i| encoded_window(i)).collect();
    WindowedHeader::new(TIMESTAMP_MILLIS, &windows, PaneInfo::NO_FIRING)
}

/// The sized input element: `(("e", [0, 10)), 10.0)`.
fn sized_element() -> Vec<u8> {
    (
        ("e".to_string(), (OffsetRange::new(0, 10), Vec::<u8>::new())),
        10.0,
    )
        .encode()
        .expect("encode the input")
}

/// Records the window of each output.
#[derive(Default)]
struct WindowRecorder(Vec<(BoundedWindow, i64)>);

impl ElementSink for WindowRecorder {
    fn push(&mut self, _element: Vec<u8>) -> std::result::Result<(), String> {
        Err("a window-observing SDF pushes under a single-window header".to_string())
    }

    fn push_windowed(
        &mut self,
        header: &WindowedHeader,
        element: Vec<u8>,
    ) -> std::result::Result<(), String> {
        let window = header.single_window().map_err(|e| e.to_string())?;
        let value = i64::decode(&element).map_err(|e| e.to_string())?;
        self.0.push((window, value));
        Ok(())
    }
}

/// Splits `residual` into its windowed-value header bytes and its sized restriction.
fn split_residual(residual: &[u8], expected_header: &WindowedHeader) -> (String, OffsetRange) {
    let header = expected_header.as_bytes();
    assert!(
        residual.starts_with(header),
        "the residual starts with the header of its windows"
    );
    let ((value, (restriction, _)), _size) =
        <((String, (OffsetRange, Vec<u8>)), f64)>::decode(&residual[header.len()..])
            .expect("decode");
    (value, restriction)
}

/// Claims one offset per window, then checkpoints.
#[derive(Clone)]
struct CheckpointingSdf;

impl SplittableDoFn for CheckpointingSdf {
    type In = Windowed<String>;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn initial_restriction(&self, _element: &Windowed<String>) -> Result<OffsetRange> {
        Ok(OffsetRange::new(0, 10))
    }

    fn create_tracker(&self, restriction: &OffsetRange) -> OffsetRangeTracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        element: Windowed<String>,
        tracker: &OffsetRangeTracker,
        ctx: &mut ProcessContext<'_, i64>,
    ) -> Result<ProcessContinuation> {
        let start = tracker.current_restriction().start;
        if tracker.try_claim(&start) {
            let window_start = element.window.interval().expect("interval").start;
            ctx.emit(window_start.as_millis() + start)?;
        }
        Ok(ProcessContinuation::Resume)
    }
}

#[test]
fn a_checkpoint_in_the_first_window_defers_the_rest_and_the_remaining_windows() {
    let residuals = Arc::new(ResidualCollector::new());
    let input_header = header(&[0, 1, 2]);
    let mut sink = WindowRecorder::default();
    let mut handler = SdfProcessSizedElementsHandler::new(CheckpointingSdf);
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_transform_id("sdf")
            .with_header(&input_header)
            .with_residual_collector(Some(&residuals));
        handler
            .process(&sized_element(), &mut ctx)
            .expect("process");
    }

    assert_eq!(
        sink.0,
        vec![(BoundedWindow::Interval(window(0)), 0)],
        "only the first window is processed"
    );

    let residuals = residuals.drain();
    assert_eq!(residuals.len(), 2);
    assert!(residuals.iter().all(|r| r.transform_id == "sdf"));
    // The rest of the first window.
    assert_eq!(
        split_residual(&residuals[0].element, &header(&[0])),
        ("e".to_string(), OffsetRange::new(1, 10))
    );
    // The windows not processed yet, with the initial restriction.
    assert_eq!(
        split_residual(&residuals[1].element, &header(&[1, 2])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
}

/// Claims the first offset, then asks the active splitter for a split that keeps nothing more,
/// as a runner would during processing.
#[derive(Clone)]
struct SelfSplittingSdf {
    registrar: DynamicSplitRegistrar,
    splits: Arc<Mutex<Vec<DynamicSplitResult>>>,
}

impl SplittableDoFn for SelfSplittingSdf {
    type In = Windowed<String>;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn initial_restriction(&self, _element: &Windowed<String>) -> Result<OffsetRange> {
        Ok(OffsetRange::new(0, 10))
    }

    fn create_tracker(&self, restriction: &OffsetRange) -> OffsetRangeTracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        element: Windowed<String>,
        tracker: &OffsetRangeTracker,
        ctx: &mut ProcessContext<'_, i64>,
    ) -> Result<ProcessContinuation> {
        let window_start = element.window.interval().expect("interval").start;
        let mut offset = tracker.current_restriction().start;
        while tracker.try_claim(&offset) {
            ctx.emit(window_start.as_millis() + offset)?;
            if offset == 0 {
                let splitter = self.registrar.current_handler().expect("active splitter");
                let split = splitter.try_split(0.0).expect("split");
                self.splits.lock().expect("splits lock").push(split);
            }
            offset += 1;
        }
        Ok(ProcessContinuation::Stop)
    }
}

#[test]
fn a_dynamic_split_in_the_first_window_returns_two_residuals_and_stops_after_it() {
    let registrar = DynamicSplitRegistrar::new();
    let splits = Arc::new(Mutex::new(Vec::new()));
    let sdf = SelfSplittingSdf {
        registrar: registrar.clone(),
        splits: Arc::clone(&splits),
    };
    let registrar = Arc::new(registrar);
    let input_header = header(&[0, 1, 2]);
    let mut sink = WindowRecorder::default();
    let mut handler = SdfProcessSizedElementsHandler::new(sdf);
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_transform_id("sdf")
            .with_header(&input_header)
            .with_dynamic_split_registrar(Some(&registrar));
        handler
            .process(&sized_element(), &mut ctx)
            .expect("process");
    }

    assert_eq!(
        sink.0,
        vec![(BoundedWindow::Interval(window(0)), 0)],
        "processing stops after the first window"
    );
    assert!(
        registrar.current_handler().is_none(),
        "the splitter is unregistered"
    );

    let splits = splits.lock().unwrap();
    let [split] = splits.as_slice() else {
        panic!("expected one split, got {}", splits.len());
    };
    assert_eq!(split.primaries.len(), 1);
    let primary = split.primaries[0].clone();
    assert_eq!(primary.transform_id, "sdf");
    assert_eq!(
        split_residual(&primary.element, &header(&[0])),
        ("e".to_string(), OffsetRange::new(0, 1))
    );

    let roots: Vec<_> = split.residuals.iter().map(|r| r.element.clone()).collect();
    assert_eq!(roots.len(), 2, "the rest of window 1, and windows 2 and 3");
    assert_eq!(
        split_residual(&roots[0], &header(&[0])),
        ("e".to_string(), OffsetRange::new(1, 10))
    );
    assert_eq!(
        split_residual(&roots[1], &header(&[1, 2])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
}

/// Starts at a 42 s watermark, claims one offset, moves the watermark to 55 s, then checkpoints.
#[derive(Clone)]
struct WatermarkingSdf;

impl SplittableDoFn for WatermarkingSdf {
    type In = Windowed<String>;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = WatermarkedTracker<OffsetRangeTracker, ManualWatermarkEstimator>;

    fn initial_restriction(&self, _element: &Windowed<String>) -> Result<OffsetRange> {
        Ok(OffsetRange::new(0, 10))
    }

    fn create_tracker(&self, restriction: &OffsetRange) -> Self::Tracker {
        let estimator = ManualWatermarkEstimator::new(Instant::from_millis(42_000));
        WatermarkedTracker::new(OffsetRangeTracker::new(*restriction), estimator)
    }

    fn process_element(
        &mut self,
        _element: Windowed<String>,
        tracker: &Self::Tracker,
        ctx: &mut ProcessContext<'_, i64>,
    ) -> Result<ProcessContinuation> {
        if tracker.try_claim(&0) {
            ctx.emit(0)?;
        }
        tracker
            .estimator
            .set_watermark(Instant::from_millis(55_000));
        Ok(ProcessContinuation::Resume)
    }
}

#[test]
fn the_remaining_windows_keep_the_watermark_from_before_the_element_ran() {
    let residuals = Arc::new(ResidualCollector::new());
    let input_header = header(&[0, 1]);
    let mut sink = WindowRecorder::default();
    let mut handler = SdfProcessSizedElementsHandler::new(WatermarkingSdf);
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_transform_id("sdf")
            .with_header(&input_header)
            .with_residual_collector(Some(&residuals));
        handler
            .process(&sized_element(), &mut ctx)
            .expect("process");
    }

    let watermarks: Vec<_> = residuals
        .drain()
        .into_iter()
        .map(|r| r.output_watermark)
        .collect();
    // The rest of window 0 resumes at the current watermark. Window 1 has not started, so
    // it can still output at the watermark from before the element ran.
    assert_eq!(
        watermarks,
        vec![
            Some(Instant::from_millis(55_000)),
            Some(Instant::from_millis(42_000))
        ]
    );
}

/// Triggers one dynamic split when processing reaches `(target_window, target_offset)`.
#[derive(Clone)]
struct TruncateSplitSdf {
    truncate_end: i64,
    target_window: i64,
    target_offset: i64,
    fraction: f64,
    registrar: Arc<DynamicSplitRegistrar>,
    splits: Arc<Mutex<Vec<Option<DynamicSplitResult>>>>,
    progress_at_split: Arc<Mutex<Option<(f64, f64)>>>,
}

impl SplittableDoFn for TruncateSplitSdf {
    type In = Windowed<String>;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = WatermarkedTracker<OffsetRangeTracker, ManualWatermarkEstimator>;

    fn initial_restriction(&self, _element: &Windowed<String>) -> Result<OffsetRange> {
        Ok(OffsetRange::new(0, 10))
    }

    fn truncate_restriction(
        &self,
        _element: &Windowed<String>,
        restriction: &OffsetRange,
    ) -> Option<OffsetRange> {
        let end = restriction.end.min(self.truncate_end);
        (restriction.start < end).then_some(OffsetRange::new(restriction.start, end))
    }

    fn create_tracker(&self, restriction: &OffsetRange) -> Self::Tracker {
        let estimator = ManualWatermarkEstimator::new(Instant::from_millis(42_000));
        WatermarkedTracker::new(OffsetRangeTracker::new(*restriction), estimator)
    }

    fn process_element(
        &mut self,
        element: Windowed<String>,
        tracker: &Self::Tracker,
        ctx: &mut ProcessContext<'_, i64>,
    ) -> Result<ProcessContinuation> {
        let window_idx = element
            .window
            .interval()
            .expect("interval")
            .start
            .as_millis()
            / 10_000;
        let mut offset = tracker.current_restriction().start;
        while tracker.try_claim(&offset) {
            ctx.emit(window_idx * 10_000 + offset)?;
            if window_idx == self.target_window && offset == self.target_offset {
                let handler = self.registrar.current_handler().expect("active splitter");
                let progress = handler.current_progress();
                *self.progress_at_split.lock().unwrap() =
                    Some((progress.work_completed, progress.work_remaining));
                let split = handler.try_split(self.fraction);
                self.splits.lock().unwrap().push(split);
            }
            offset += 1;
        }
        Ok(ProcessContinuation::Stop)
    }
}

/// Forwards truncated elements straight into a downstream `SdfProcessSizedElementsHandler`,
/// mirroring fused execution in the harness.
struct ChainedProcessSink<S: SplittableDoFn> {
    process: SdfProcessSizedElementsHandler<S>,
    output: WindowRecorder,
    registrar: Arc<DynamicSplitRegistrar>,
    residuals: Arc<ResidualCollector>,
}

impl<S: SplittableDoFn> ElementSink for ChainedProcessSink<S> {
    fn push(&mut self, _element: Vec<u8>) -> std::result::Result<(), String> {
        Err("window-observing truncate pushes under a single-window header".to_string())
    }

    fn push_windowed(
        &mut self,
        header: &WindowedHeader,
        element: Vec<u8>,
    ) -> std::result::Result<(), String> {
        let mut ctx = HandlerContext::new(&mut self.output)
            .with_transform_id("proc")
            .with_header(header)
            .with_dynamic_split_registrar(Some(&self.registrar))
            .with_residual_collector(Some(&self.residuals));
        self.process.process(&element, &mut ctx)
    }
}

struct FusedTruncateRun {
    emitted: Vec<(BoundedWindow, i64)>,
    splits: Vec<Option<DynamicSplitResult>>,
    progress: Option<(f64, f64)>,
}

fn run_fused_truncate(sdf: TruncateSplitSdf, windows: &[i64]) -> FusedTruncateRun {
    let registrar = Arc::clone(&sdf.registrar);
    let splits = Arc::clone(&sdf.splits);
    let progress = Arc::clone(&sdf.progress_at_split);
    let residuals = Arc::new(ResidualCollector::new());
    let mut sink = ChainedProcessSink {
        process: SdfProcessSizedElementsHandler::new(sdf.clone()),
        output: WindowRecorder::default(),
        registrar: Arc::clone(&registrar),
        residuals: Arc::clone(&residuals),
    };
    let mut truncate = SdfTruncateSizedRestrictionsHandler::new(sdf);
    let input_header = header(windows);
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_transform_id("trunc")
            .with_header(&input_header)
            .with_dynamic_split_registrar(Some(&registrar))
            .with_residual_collector(Some(&residuals));
        truncate
            .process(&sized_element(), &mut ctx)
            .expect("process");
    }
    assert!(
        registrar.current_handler().is_none(),
        "both wrapper and inner splitter are unregistered"
    );
    let splits = splits.lock().unwrap().clone();
    let progress = *progress.lock().unwrap();
    FusedTruncateRun {
        emitted: sink.output.0,
        splits,
        progress,
    }
}

#[test]
fn a_dynamic_split_in_the_second_window_includes_the_completed_window_in_primaries() {
    let registrar = Arc::new(DynamicSplitRegistrar::new());
    let splits = Arc::new(Mutex::new(Vec::new()));
    let progress = Arc::new(Mutex::new(None));
    let sdf = TruncateSplitSdf {
        truncate_end: 10,
        target_window: 1,
        target_offset: 0,
        fraction: 0.0,
        registrar: Arc::clone(&registrar),
        splits: Arc::clone(&splits),
        progress_at_split: Arc::clone(&progress),
    };
    let input_header = header(&[0, 1, 2]);
    let mut sink = WindowRecorder::default();
    let mut handler = SdfProcessSizedElementsHandler::new(sdf);
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_transform_id("sdf")
            .with_header(&input_header)
            .with_dynamic_split_registrar(Some(&registrar));
        handler
            .process(&sized_element(), &mut ctx)
            .expect("process");
    }

    let splits = splits.lock().unwrap();
    let split = splits[0].as_ref().expect("split");
    assert_eq!(
        split.primaries.len(),
        2,
        "window 0 plus primary of window 1"
    );
    assert_eq!(
        split_residual(&split.primaries[0].element, &header(&[0])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
    assert_eq!(
        split_residual(&split.primaries[1].element, &header(&[1])),
        ("e".to_string(), OffsetRange::new(0, 1))
    );
    assert_eq!(
        split.residuals.len(),
        2,
        "residual of window 1 plus window 2"
    );
    assert_eq!(
        split_residual(&split.residuals[0].element, &header(&[1])),
        ("e".to_string(), OffsetRange::new(1, 10))
    );
    assert_eq!(
        split_residual(&split.residuals[1].element, &header(&[2])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
}

#[test]
fn truncate_split_in_middle_window_books_other_windows_at_truncate_and_splits_downstream() {
    let sdf = TruncateSplitSdf {
        truncate_end: 6,
        target_window: 1,
        target_offset: 2,
        fraction: 0.0,
        registrar: Arc::new(DynamicSplitRegistrar::new()),
        splits: Arc::new(Mutex::new(Vec::new())),
        progress_at_split: Arc::new(Mutex::new(None)),
    };
    let FusedTruncateRun {
        emitted,
        splits,
        progress,
    } = run_fused_truncate(sdf, &[0, 1, 2]);

    // Window 0 runs all 6 truncated offsets; window 1 stops after offset 2; window 2 never runs.
    let expected: Vec<_> = (0..6)
        .map(|o| (BoundedWindow::Interval(window(0)), o))
        .chain((0..3).map(|o| (BoundedWindow::Interval(window(1)), 10_000 + o)))
        .collect();
    assert_eq!(emitted, expected);

    // Progress at offset 2 of 6 in window 1 of 3: 1 + 3/6 = 1.5 completed, 1.5 remaining.
    let (completed, remaining) = progress.expect("progress recorded");
    assert!((completed - 1.5).abs() < 1e-6, "completed={completed}");
    assert!((remaining - 1.5).abs() < 1e-6, "remaining={remaining}");

    let split = splits[0].as_ref().expect("split");
    assert_eq!(split.primaries.len(), 2);
    assert_eq!(split.primaries[0].transform_id, "trunc");
    assert_eq!(
        split_residual(&split.primaries[0].element, &header(&[0])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
    assert_eq!(split.primaries[1].transform_id, "proc");
    assert_eq!(
        split_residual(&split.primaries[1].element, &header(&[1])),
        ("e".to_string(), OffsetRange::new(0, 3))
    );

    assert_eq!(split.residuals.len(), 2);
    assert_eq!(split.residuals[0].transform_id, "proc");
    assert_eq!(
        split_residual(&split.residuals[0].element, &header(&[1])),
        ("e".to_string(), OffsetRange::new(3, 6))
    );
    assert_eq!(split.residuals[1].transform_id, "trunc");
    assert_eq!(
        split_residual(&split.residuals[1].element, &header(&[2])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
    assert_eq!(
        split.residuals[1].output_watermark,
        Some(Instant::from_millis(42_000))
    );
}

#[test]
fn truncate_split_at_window_boundary_keeps_current_window_and_defers_later_windows() {
    let sdf = TruncateSplitSdf {
        truncate_end: 6,
        target_window: 0,
        target_offset: 0,
        fraction: 0.6,
        registrar: Arc::new(DynamicSplitRegistrar::new()),
        splits: Arc::new(Mutex::new(Vec::new())),
        progress_at_split: Arc::new(Mutex::new(None)),
    };
    let FusedTruncateRun {
        emitted, splits, ..
    } = run_fused_truncate(sdf, &[0, 1, 2]);

    // Windows 0 and 1 run to completion; window 2 is deferred at truncate.
    let expected: Vec<_> = (0..6)
        .map(|o| (BoundedWindow::Interval(window(0)), o))
        .chain((0..6).map(|o| (BoundedWindow::Interval(window(1)), 10_000 + o)))
        .collect();
    assert_eq!(emitted, expected);

    let split = splits[0].as_ref().expect("split");
    assert_eq!(split.primaries.len(), 1);
    assert_eq!(split.primaries[0].transform_id, "trunc");
    assert_eq!(
        split_residual(&split.primaries[0].element, &header(&[0, 1])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
    assert_eq!(split.residuals.len(), 1);
    assert_eq!(split.residuals[0].transform_id, "trunc");
    assert_eq!(
        split_residual(&split.residuals[0].element, &header(&[2])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
}

#[test]
fn truncate_split_on_last_window_includes_completed_windows_and_splits_downstream() {
    let sdf = TruncateSplitSdf {
        truncate_end: 6,
        target_window: 1,
        target_offset: 1,
        fraction: 0.0,
        registrar: Arc::new(DynamicSplitRegistrar::new()),
        splits: Arc::new(Mutex::new(Vec::new())),
        progress_at_split: Arc::new(Mutex::new(None)),
    };
    let FusedTruncateRun {
        emitted, splits, ..
    } = run_fused_truncate(sdf, &[0, 1]);

    let expected: Vec<_> = (0..6)
        .map(|o| (BoundedWindow::Interval(window(0)), o))
        .chain((0..2).map(|o| (BoundedWindow::Interval(window(1)), 10_000 + o)))
        .collect();
    assert_eq!(emitted, expected);

    let split = splits[0].as_ref().expect("split");
    assert_eq!(split.primaries.len(), 2);
    assert_eq!(split.primaries[0].transform_id, "trunc");
    assert_eq!(
        split_residual(&split.primaries[0].element, &header(&[0])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
    assert_eq!(split.primaries[1].transform_id, "proc");
    assert_eq!(
        split_residual(&split.primaries[1].element, &header(&[1])),
        ("e".to_string(), OffsetRange::new(0, 2))
    );
    assert_eq!(split.residuals.len(), 1);
    assert_eq!(split.residuals[0].transform_id, "proc");
    assert_eq!(
        split_residual(&split.residuals[0].element, &header(&[1])),
        ("e".to_string(), OffsetRange::new(2, 6))
    );
}

#[test]
fn truncate_split_falls_back_to_window_boundary_when_downstream_cannot_split() {
    // Truncate to [0, 1): after claiming offset 0, downstream has no remaining work to split.
    let sdf = TruncateSplitSdf {
        truncate_end: 1,
        target_window: 0,
        target_offset: 0,
        fraction: 0.0,
        registrar: Arc::new(DynamicSplitRegistrar::new()),
        splits: Arc::new(Mutex::new(Vec::new())),
        progress_at_split: Arc::new(Mutex::new(None)),
    };
    let FusedTruncateRun {
        emitted, splits, ..
    } = run_fused_truncate(sdf, &[0, 1, 2]);

    assert_eq!(emitted, vec![(BoundedWindow::Interval(window(0)), 0)]);
    let split = splits[0].as_ref().expect("window-boundary fallback split");
    assert_eq!(split.primaries.len(), 1);
    assert_eq!(split.primaries[0].transform_id, "trunc");
    assert_eq!(
        split_residual(&split.primaries[0].element, &header(&[0])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
    assert_eq!(split.residuals.len(), 1);
    assert_eq!(split.residuals[0].transform_id, "trunc");
    assert_eq!(
        split_residual(&split.residuals[0].element, &header(&[1, 2])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
}

#[test]
fn truncate_defers_remaining_windows_when_downstream_self_checkpoints() {
    let registrar = Arc::new(DynamicSplitRegistrar::new());
    let residuals = Arc::new(ResidualCollector::new());
    let mut sink = ChainedProcessSink {
        process: SdfProcessSizedElementsHandler::new(CheckpointingSdf),
        output: WindowRecorder::default(),
        registrar: Arc::clone(&registrar),
        residuals: Arc::clone(&residuals),
    };
    let mut truncate = SdfTruncateSizedRestrictionsHandler::new(CheckpointingSdf);
    let input_header = header(&[0, 1, 2]);
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_transform_id("trunc")
            .with_header(&input_header)
            .with_dynamic_split_registrar(Some(&registrar))
            .with_residual_collector(Some(&residuals));
        truncate
            .process(&sized_element(), &mut ctx)
            .expect("process");
    }

    assert_eq!(sink.output.0, vec![(BoundedWindow::Interval(window(0)), 0)]);
    let drained = residuals.drain();
    assert_eq!(drained.len(), 2);
    assert_eq!(drained[0].transform_id, "proc");
    assert_eq!(
        split_residual(&drained[0].element, &header(&[0])),
        ("e".to_string(), OffsetRange::new(1, 10))
    );
    assert_eq!(drained[1].transform_id, "trunc");
    assert_eq!(
        split_residual(&drained[1].element, &header(&[1, 2])),
        ("e".to_string(), OffsetRange::new(0, 10))
    );
}

#[derive(Clone)]
struct NonWindowObservingTruncateSdf {
    registrar: Arc<DynamicSplitRegistrar>,
    splits: Arc<Mutex<Vec<Option<DynamicSplitResult>>>>,
}

impl SplittableDoFn for NonWindowObservingTruncateSdf {
    type In = String;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn initial_restriction(&self, _element: &String) -> Result<OffsetRange> {
        Ok(OffsetRange::new(0, 10))
    }

    fn truncate_restriction(
        &self,
        _element: &String,
        restriction: &OffsetRange,
    ) -> Option<OffsetRange> {
        Some(OffsetRange::new(restriction.start, restriction.end.min(6)))
    }

    fn create_tracker(&self, restriction: &OffsetRange) -> OffsetRangeTracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        _element: String,
        tracker: &OffsetRangeTracker,
        ctx: &mut ProcessContext<'_, i64>,
    ) -> Result<ProcessContinuation> {
        let mut offset = tracker.current_restriction().start;
        while tracker.try_claim(&offset) {
            ctx.emit(offset)?;
            if offset == 1 {
                let handler = self
                    .registrar
                    .current_handler()
                    .expect("downstream splitter");
                self.splits.lock().unwrap().push(handler.try_split(0.0));
            }
            offset += 1;
        }
        Ok(ProcessContinuation::Stop)
    }
}

struct PlainChainedProcessSink<S: SplittableDoFn> {
    process: SdfProcessSizedElementsHandler<S>,
    emitted: Vec<i64>,
    header: WindowedHeader,
    registrar: Arc<DynamicSplitRegistrar>,
}

impl<S: SplittableDoFn> ElementSink for PlainChainedProcessSink<S> {
    fn push(&mut self, element: Vec<u8>) -> std::result::Result<(), String> {
        let mut raw = Vec::<Vec<u8>>::new();
        let mut ctx = HandlerContext::new(&mut raw)
            .with_transform_id("proc")
            .with_header(&self.header)
            .with_dynamic_split_registrar(Some(&self.registrar));
        self.process.process(&element, &mut ctx)?;
        for bytes in raw {
            self.emitted.push(i64::decode(&bytes).expect("i64"));
        }
        Ok(())
    }
}

#[test]
fn non_window_observing_truncate_passes_split_directly_to_downstream() {
    let registrar = Arc::new(DynamicSplitRegistrar::new());
    let splits = Arc::new(Mutex::new(Vec::new()));
    let sdf = NonWindowObservingTruncateSdf {
        registrar: Arc::clone(&registrar),
        splits: Arc::clone(&splits),
    };
    let input_header = WindowedHeader::global(TIMESTAMP_MILLIS, PaneInfo::NO_FIRING);
    let mut sink = PlainChainedProcessSink {
        process: SdfProcessSizedElementsHandler::new(sdf.clone()),
        emitted: Vec::new(),
        header: input_header.clone(),
        registrar: Arc::clone(&registrar),
    };
    let mut truncate = SdfTruncateSizedRestrictionsHandler::new(sdf);
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_transform_id("trunc")
            .with_header(&input_header)
            .with_dynamic_split_registrar(Some(&registrar));
        truncate
            .process(&sized_element(), &mut ctx)
            .expect("process");
    }

    assert_eq!(sink.emitted, vec![0, 1]);
    let splits = splits.lock().unwrap();
    let split = splits[0].as_ref().expect("split");
    assert_eq!(split.primaries.len(), 1);
    assert_eq!(split.primaries[0].transform_id, "proc");
    assert_eq!(
        split_residual(&split.primaries[0].element, &input_header),
        ("e".to_string(), OffsetRange::new(0, 2))
    );
    assert_eq!(split.residuals.len(), 1);
    assert_eq!(split.residuals[0].transform_id, "proc");
    assert_eq!(
        split_residual(&split.residuals[0].element, &input_header),
        ("e".to_string(), OffsetRange::new(2, 6))
    );
}
