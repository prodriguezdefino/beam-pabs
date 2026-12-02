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

//! Splittable DoFn handler tests: the bundle lifecycle, unclaimed work, checkpoint state
//! and the default restriction size.

use beam_core::coders::DefaultCoder;
use beam_core::internals::*;
use beam_core::prelude::*;
use beam_core::transforms::ProcessContext;
use beam_core::transforms::sdf::{
    OffsetRange, OffsetRangeTracker, ProcessContinuation, RestrictionTracker, SplittableDoFn,
    WatermarkedTracker,
};
use beam_core::values::IsBounded;
use beam_core::windowing::{GlobalWindow, ManualWatermarkEstimator, WatermarkEstimator};

/// Counts the elements of a bundle in a field and emits the count at the end of the bundle.
/// Each element yields once with `resume()` before it finishes, so the handler checkpoints
/// and processes the residual. Copies share `calls`, the lifecycle record.
#[derive(Clone)]
struct CountingSdf {
    seen: i64,
    calls: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>,
}

impl CountingSdf {
    fn record(&self, call: &'static str) {
        if let Ok(mut calls) = self.calls.lock() {
            calls.push(call);
        }
    }
}

impl SplittableDoFn for CountingSdf {
    type In = String;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn setup(&mut self) -> Result {
        self.record("setup");
        Ok(())
    }

    fn start_bundle(&mut self) -> Result {
        self.record("start_bundle");
        self.seen = 0;
        Ok(())
    }

    fn initial_restriction(&self, _element: &String) -> Result<OffsetRange> {
        Ok(OffsetRange::new(0, 2))
    }

    fn create_tracker(&self, restriction: &OffsetRange) -> OffsetRangeTracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        _element: String,
        tracker: &OffsetRangeTracker,
        _ctx: &mut ProcessContext<'_, i64>,
    ) -> Result<ProcessContinuation> {
        // Claims one position per call, so the first call leaves work and resumes.
        let position = tracker.current_restriction().start;
        if !tracker.try_claim(&position) {
            return Ok(ProcessContinuation::Stop);
        }
        if position == 0 {
            return Ok(ProcessContinuation::Resume);
        }
        self.seen += 1;
        Ok(ProcessContinuation::Stop)
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, i64>) -> Result {
        self.record("finish_bundle");
        ctx.emit(
            self.seen,
            BoundedWindow::Global(GlobalWindow),
            Instant::END_OF_GLOBAL_WINDOW,
        )
    }

    fn teardown(&mut self) -> Result {
        self.record("teardown");
        Ok(())
    }
}

#[test]
fn the_unexpanded_sdf_handler_runs_the_lifecycle_on_its_own_copy_and_resumes_residuals() {
    use beam_core::internals::{BundleHandler, SplittableDoFnHandler};

    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let handler = SplittableDoFnHandler::new(CountingSdf {
        seen: 0,
        calls: std::sync::Arc::clone(&calls),
    });
    let mut instance = handler.instantiate();
    let mut sink = Vec::<Vec<u8>>::new();

    instance.setup().expect("setup");
    instance.start_bundle().expect("start_bundle");
    {
        let mut ctx = HandlerContext::new(&mut sink);
        for element in ["a", "b", "c"] {
            let encoded = element.to_string().encode().expect("encode");
            instance.process(&encoded, &mut ctx).expect("process");
        }
        instance.finish_bundle(&mut ctx).expect("finish_bundle");
    }
    instance.teardown().expect("teardown");

    // Each element resumed once and finished on its residual; the count lives in the
    // instance across the bundle.
    let emitted: Vec<i64> = sink
        .iter()
        .map(|b| i64::decode(b).expect("decode"))
        .collect();
    assert_eq!(emitted, [3]);
    assert_eq!(
        *calls.lock().expect("calls"),
        ["setup", "start_bundle", "finish_bundle", "teardown"]
    );
}

/// Claims the first offset of `[0, 10)` and stops, so nine offsets stay unclaimed.
#[derive(Clone)]
struct StopsEarlySdf;

impl SplittableDoFn for StopsEarlySdf {
    type In = String;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn initial_restriction(&self, _element: &String) -> Result<OffsetRange> {
        Ok(OffsetRange::new(0, 10))
    }

    fn create_tracker(&self, restriction: &OffsetRange) -> OffsetRangeTracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        _element: String,
        tracker: &OffsetRangeTracker,
        _ctx: &mut ProcessContext<'_, i64>,
    ) -> Result<ProcessContinuation> {
        tracker.try_claim(&0);
        Ok(ProcessContinuation::Stop)
    }
}

/// A bounded restriction must be fully claimed when the `DoFn` stops; otherwise work is lost.
#[test]
fn a_bounded_sdf_that_stops_with_unclaimed_work_fails() {
    use beam_core::internals::{BundleHandler, SplittableDoFnHandler};

    let mut instance = SplittableDoFnHandler::new(StopsEarlySdf).instantiate();
    let mut sink = Vec::<Vec<u8>>::new();
    instance.setup().expect("setup");
    instance.start_bundle().expect("start_bundle");
    let encoded = "a".to_string().encode().expect("encode");
    let error = instance
        .process(&encoded, &mut HandlerContext::new(&mut sink))
        .expect_err("unclaimed work must fail");
    assert!(
        error.contains("SDF restriction validation error"),
        "{error}"
    );
}

/// Emits the watermark that its estimator starts from, claims one offset, then moves the
/// watermark to 10 s after that offset and checkpoints.
#[derive(Clone)]
struct ResumedWatermarkSdf;

impl SplittableDoFn for ResumedWatermarkSdf {
    type In = String;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = WatermarkedTracker<OffsetRangeTracker, ManualWatermarkEstimator>;

    fn boundedness(&self) -> IsBounded {
        IsBounded::Unbounded
    }

    fn initial_restriction(&self, _element: &Self::In) -> Result<Self::Restriction> {
        Ok(OffsetRange::new(0, 100))
    }

    fn create_tracker(&self, restriction: &Self::Restriction) -> Self::Tracker {
        let estimator = ManualWatermarkEstimator::new(Instant::from_millis(1_000));
        WatermarkedTracker::new(OffsetRangeTracker::new(*restriction), estimator)
            .with_boundedness(IsBounded::Unbounded)
    }

    fn process_element(
        &mut self,
        _element: Self::In,
        tracker: &Self::Tracker,
        out: &mut ProcessContext<Self::Out>,
    ) -> Result<ProcessContinuation> {
        out.emit(tracker.estimator.current_watermark().as_millis())?;
        let start = tracker.current_restriction().start;
        tracker.try_claim(&start);
        tracker
            .estimator
            .set_watermark(Instant::from_millis(10_000 + start * 1_000));
        Ok(ProcessContinuation::Resume)
    }
}

#[test]
fn test_sdf_checkpoint_keeps_the_watermark_estimator_state() {
    use beam_core::internals::BundleHandler;
    use beam_core::internals::{ResidualCollector, SdfProcessSizedElementsHandler};
    use std::sync::Arc;

    type Sized = ((String, (OffsetRange, Vec<u8>)), f64);

    // Processes `element` and returns the emitted watermark and the one residual.
    let run = |element: &[u8]| -> (i64, Sized) {
        let residuals = Arc::new(ResidualCollector::new());
        let mut sink = Vec::<Vec<u8>>::new();
        let mut ctx = HandlerContext::new(&mut sink).with_residual_collector(Some(&residuals));
        SdfProcessSizedElementsHandler::new(ResumedWatermarkSdf)
            .process(element, &mut ctx)
            .expect("process should succeed");
        let residuals = residuals.drain();
        assert_eq!(residuals.len(), 1);
        let residual = Sized::decode(&residuals[0].element).unwrap();
        (i64::decode(&sink[0]).unwrap(), residual)
    };

    // A new restriction has no state, so the estimator starts from its own initial value.
    let first = (
        (
            "e".to_string(),
            (OffsetRange::new(0, 100), Vec::<u8>::new()),
        ),
        100.0,
    )
        .encode()
        .unwrap();
    let (watermark, residual) = run(&first);
    assert_eq!(watermark, 1_000);
    let ((_, (rest, state)), _) = &residual;
    assert_eq!(*rest, OffsetRange::new(1, 100));
    assert_eq!(
        Instant::decode(state).unwrap(),
        Instant::from_millis(10_000)
    );

    // The resumed restriction continues from the state that the checkpoint kept.
    let (watermark, residual) = run(&residual.encode().unwrap());
    assert_eq!(watermark, 10_000);
    let ((_, (_, state)), _) = residual;
    assert_eq!(
        Instant::decode(&state).unwrap(),
        Instant::from_millis(11_000)
    );
}

/// An SDF that keeps the default size reports the remaining work of its tracker.
#[test]
fn the_default_restriction_size_is_the_remaining_work_of_a_new_tracker() {
    #[derive(Clone)]
    struct DefaultSized;

    impl SplittableDoFn for DefaultSized {
        type In = String;
        type Out = i64;
        type Restriction = OffsetRange;
        type Tracker = OffsetRangeTracker;

        fn initial_restriction(&self, _element: &String) -> Result<OffsetRange> {
            Ok(OffsetRange::new(0, 10))
        }

        fn create_tracker(&self, restriction: &OffsetRange) -> OffsetRangeTracker {
            OffsetRangeTracker::new(*restriction)
        }

        fn process_element(
            &mut self,
            _element: String,
            _tracker: &OffsetRangeTracker,
            _ctx: &mut ProcessContext<'_, i64>,
        ) -> Result<ProcessContinuation> {
            Ok(ProcessContinuation::Stop)
        }
    }

    let element = "e".to_string();
    assert_eq!(
        DefaultSized.restriction_size(&element, &OffsetRange::new(5, 25)),
        20.0
    );
    assert_eq!(
        DefaultSized.restriction_size(&element, &OffsetRange::new(7, 7)),
        0.0
    );
}
