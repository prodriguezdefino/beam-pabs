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

use beam_core::coders::DefaultCoder;
use beam_core::internals::*;
use beam_core::prelude::*;
use beam_core::transforms::display_data::{DisplayDataItem, DisplayDataValue};
use beam_core::transforms::sdf::{
    OffsetRange, OffsetRangeTracker, ProcessContinuation, RestrictionTracker, SplittableDoFn,
    SplittableParDo, WatermarkedTracker,
};
use beam_core::transforms::{ProcessContext, Windowed};
use beam_core::values::{AnySideInput, IsBounded};
use beam_core::windowing::ManualWatermarkEstimator;

#[derive(Clone)]
struct StreamingTestSdf;

impl SplittableDoFn for StreamingTestSdf {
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
        let tracker = OffsetRangeTracker::new(*restriction);
        let estimator = ManualWatermarkEstimator::new(Instant::from_millis(42_000));
        WatermarkedTracker::new(tracker, estimator).with_boundedness(IsBounded::Unbounded)
    }

    fn process_element(
        &mut self,
        _element: Self::In,
        tracker: &Self::Tracker,
        out: &mut ProcessContext<Self::Out>,
    ) -> Result<ProcessContinuation> {
        tracker.try_claim(&0);
        out.emit(100)?;
        tracker
            .estimator
            .set_watermark(Instant::from_millis(55_000));
        Ok(ProcessContinuation::Resume)
    }
}

#[test]
fn test_sdf_watermark_propagation_to_residual() {
    use beam_core::internals::BundleHandler;
    use beam_core::internals::{ResidualCollector, SdfProcessSizedElementsHandler};
    use std::sync::Arc;

    let mut handler = SdfProcessSizedElementsHandler::new(StreamingTestSdf);

    let residual_collector = Arc::new(ResidualCollector::new());
    let mut sink = Vec::<Vec<u8>>::new();
    let mut ctx = HandlerContext::new(&mut sink)
        .with_transform_id("transform-sdf-1")
        .with_residual_collector(Some(&residual_collector));

    let sized_element = (
        (
            "stream_elem".to_string(),
            (OffsetRange::new(0, 100), Vec::<u8>::new()),
        ),
        100.0,
    )
        .encode()
        .unwrap();

    handler
        .process(&sized_element, &mut ctx)
        .expect("process should succeed");

    let residuals = residual_collector.drain();
    assert_eq!(residuals.len(), 1);
    let r = &residuals[0];
    assert_eq!(r.transform_id, "transform-sdf-1");
    assert_eq!(r.output_watermark, Some(Instant::from_millis(55_000)));
    // The residual resumes right after the one claimed offset.
    let ((elem, (rest, _)), _) =
        <((String, (OffsetRange, Vec<u8>)), f64)>::decode(&r.element).unwrap();
    assert_eq!(elem, "stream_elem");
    assert_eq!(rest, OffsetRange::new(1, 100));
    assert_eq!(r.delay, None);
    let emitted: Vec<i64> = sink.iter().map(|b| i64::decode(b).unwrap()).collect();
    assert_eq!(emitted, [100]);
}

#[derive(Clone)]
struct BoundedRangeSdf;

impl SplittableDoFn for BoundedRangeSdf {
    type In = String;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn boundedness(&self) -> IsBounded {
        IsBounded::Bounded
    }

    fn initial_restriction(&self, _element: &Self::In) -> Result<Self::Restriction> {
        Ok(OffsetRange::new(0, 10))
    }

    fn create_tracker(&self, restriction: &Self::Restriction) -> Self::Tracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        _element: Self::In,
        tracker: &Self::Tracker,
        out: &mut ProcessContext<Self::Out>,
    ) -> Result<ProcessContinuation> {
        let mut i = tracker.current_restriction().start;
        while tracker.try_claim(&i) {
            out.emit(i)?;
            i += 1;
        }
        Ok(ProcessContinuation::Stop)
    }
}

/// An SDF with a side input: the side input values depend on the window, so each window of
/// an element is processed on its own.
#[derive(Clone)]
struct SideInputBoundedRangeSdf {
    view: SingletonView<i64>,
}

impl SplittableDoFn for SideInputBoundedRangeSdf {
    type In = String;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn boundedness(&self) -> IsBounded {
        IsBounded::Bounded
    }

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        vec![&self.view]
    }

    fn initial_restriction(&self, _element: &Self::In) -> Result<Self::Restriction> {
        Ok(OffsetRange::new(0, 10))
    }

    fn create_tracker(&self, restriction: &Self::Restriction) -> Self::Tracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        _element: Self::In,
        tracker: &Self::Tracker,
        out: &mut ProcessContext<Self::Out>,
    ) -> Result<ProcessContinuation> {
        let mut i = tracker.current_restriction().start;
        while tracker.try_claim(&i) {
            out.emit(i)?;
            i += 1;
        }
        Ok(ProcessContinuation::Stop)
    }
}

#[test]
fn sdf_processes_a_multi_window_element_compressed_by_default_and_per_window_with_side_inputs() {
    use beam_core::coders::{PaneInfo, WindowedHeader};
    use beam_core::internals::{BundleHandler, ElementSink, SdfProcessSizedElementsHandler};
    use beam_core::windowing::{SlidingWindows, WindowFn};
    use std::time::Duration;

    #[derive(Default)]
    struct WindowedSink(Vec<(Vec<u8>, i64)>);

    impl ElementSink for WindowedSink {
        fn push(&mut self, _element: Vec<u8>) -> std::result::Result<(), String> {
            Err("expected a windowed element".to_string())
        }

        fn push_windowed(
            &mut self,
            header: &WindowedHeader,
            element: Vec<u8>,
        ) -> std::result::Result<(), String> {
            let value = i64::decode(&element).map_err(|e| e.to_string())?;
            self.0.push((header.window_bytes().to_vec(), value));
            Ok(())
        }
    }

    let sliding = SlidingWindows::of(Duration::from_secs(10)).every(Duration::from_secs(5));
    let windows = sliding.assign_windows(Instant::from_millis(7_000));
    let header = WindowedHeader::global(7_000, PaneInfo::NO_FIRING)
        .with_windows(&windows)
        .unwrap();
    let sized = (
        ("e".to_string(), (OffsetRange::new(0, 2), Vec::<u8>::new())),
        2.0,
    )
        .encode()
        .unwrap();

    // Window-oblivious SDF (default) processes the element once with the multi-window header intact.
    let mut oblivious_handler = SdfProcessSizedElementsHandler::new(BoundedRangeSdf);
    let mut oblivious_sink = WindowedSink::default();
    let mut ctx = HandlerContext::new(&mut oblivious_sink).with_header(&header);
    oblivious_handler
        .process(&sized, &mut ctx)
        .expect("process");
    drop(ctx);
    assert_eq!(
        oblivious_sink.0,
        vec![
            (header.window_bytes().to_vec(), 0),
            (header.window_bytes().to_vec(), 1),
        ]
    );

    // An SDF with side inputs splits the multi-window header and runs once per window.
    let view = Pipeline::new()
        .apply("Side", Create::new(vec![1_i64]))
        .as_singleton();
    let mut observing_handler =
        SdfProcessSizedElementsHandler::new(SideInputBoundedRangeSdf { view });
    let mut observing_sink = WindowedSink::default();
    let mut ctx = HandlerContext::new(&mut observing_sink).with_header(&header);
    observing_handler
        .process(&sized, &mut ctx)
        .expect("process");
    drop(ctx);

    let expected: Vec<_> = windows
        .iter()
        .flat_map(|w| {
            let mut bytes = Vec::new();
            w.encode(&mut bytes).unwrap();
            [(bytes.clone(), 0), (bytes, 1)]
        })
        .collect();
    assert_eq!(observing_sink.0, expected);
}

/// Takes `Windowed<String>`: the restriction depends on the window (one offset in the window
/// that starts at 0, two otherwise), and each output is the window start plus the offset.
#[derive(Clone)]
struct WindowAwareSdf;

impl SplittableDoFn for WindowAwareSdf {
    type In = Windowed<String>;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn initial_restriction(&self, input: &Self::In) -> Result<Self::Restriction> {
        let start = input.window.interval().map_or(0, |w| w.start.as_millis());
        Ok(OffsetRange::new(0, if start == 0 { 1 } else { 2 }))
    }

    fn create_tracker(&self, restriction: &Self::Restriction) -> Self::Tracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        input: Self::In,
        tracker: &Self::Tracker,
        out: &mut ProcessContext<Self::Out>,
    ) -> Result<ProcessContinuation> {
        let start = input.window.interval().map_or(0, |w| w.start.as_millis());
        let mut i = tracker.current_restriction().start;
        while tracker.try_claim(&i) {
            out.emit(start + i)?;
            i += 1;
        }
        Ok(ProcessContinuation::Stop)
    }
}

#[test]
fn a_window_observing_sdf_runs_every_stage_once_per_window() {
    use beam_core::coders::{PaneInfo, WindowedHeader};
    use beam_core::internals::{
        BundleHandler, ElementSink, SdfPairWithRestrictionHandler, SdfProcessSizedElementsHandler,
    };
    use beam_core::windowing::{SlidingWindows, WindowFn};
    use std::time::Duration;

    #[derive(Default)]
    struct Recorder(Vec<(WindowedHeader, Vec<u8>)>);

    impl ElementSink for Recorder {
        fn push(&mut self, _element: Vec<u8>) -> std::result::Result<(), String> {
            Err("a window-observing stage pushes under a single-window header".to_string())
        }

        fn push_windowed(
            &mut self,
            header: &WindowedHeader,
            element: Vec<u8>,
        ) -> std::result::Result<(), String> {
            self.0.push((header.clone(), element));
            Ok(())
        }
    }

    let sliding = SlidingWindows::of(Duration::from_secs(10)).every(Duration::from_secs(5));
    let header = WindowedHeader::global(7_000, PaneInfo::NO_FIRING)
        .with_windows(&sliding.assign_windows(Instant::from_millis(7_000)))
        .unwrap();
    let window_start = |h: &WindowedHeader| {
        h.single_window()
            .unwrap()
            .interval()
            .unwrap()
            .start
            .as_millis()
    };

    // Pair stage: one (element, restriction) per window, sized from that window.
    let mut pair = SdfPairWithRestrictionHandler {
        func: WindowAwareSdf,
    };
    let mut sink = Recorder::default();
    let mut ctx = HandlerContext::new(&mut sink).with_header(&header);
    pair.process(&"e".to_string().encode().unwrap(), &mut ctx)
        .expect("pair");
    drop(ctx);
    let mut paired: Vec<_> = sink
        .0
        .iter()
        .map(|(h, bytes)| {
            let (_, (r, _)) = <(String, (OffsetRange, Vec<u8>))>::decode(bytes).unwrap();
            (window_start(h), r.end)
        })
        .collect();
    paired.sort();
    assert_eq!(paired, vec![(0, 1), (5_000, 2)]);

    // Process stage: each window runs on its own and sees its window.
    let sized = (
        ("e".to_string(), (OffsetRange::new(0, 1), Vec::<u8>::new())),
        1.0,
    )
        .encode()
        .unwrap();
    let mut process = SdfProcessSizedElementsHandler::new(WindowAwareSdf);
    let mut sink = Recorder::default();
    let mut ctx = HandlerContext::new(&mut sink).with_header(&header);
    process.process(&sized, &mut ctx).expect("process");
    drop(ctx);
    let mut outputs: Vec<_> = sink
        .0
        .iter()
        .map(|(h, bytes)| (window_start(h), i64::decode(bytes).unwrap()))
        .collect();
    outputs.sort();
    assert_eq!(outputs, vec![(0, 0), (5_000, 5_000)]);
}

#[derive(Clone)]
struct BoundedRangeSdfWithSide {
    factor_view: SingletonView<i32>,
}

impl SplittableDoFn for BoundedRangeSdfWithSide {
    type In = String;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn boundedness(&self) -> IsBounded {
        IsBounded::Bounded
    }

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        vec![&self.factor_view]
    }

    fn initial_restriction(&self, _element: &Self::In) -> Result<Self::Restriction> {
        Ok(OffsetRange::new(0, 10))
    }

    fn create_tracker(&self, restriction: &Self::Restriction) -> Self::Tracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        _element: Self::In,
        tracker: &Self::Tracker,
        out: &mut ProcessContext<Self::Out>,
    ) -> Result<ProcessContinuation> {
        let factor = i64::from(out.side_input(&self.factor_view)?);
        let mut i = tracker.current_restriction().start;
        while tracker.try_claim(&i) {
            out.emit(i * factor)?;
            i += 1;
        }
        Ok(ProcessContinuation::Stop)
    }
}

#[test]
fn test_splittable_pardo_with_side_inputs_graph_and_proto() {
    let p = Pipeline::new();
    let main_col = p.apply("Main", Create::new(vec!["test".to_string()]));
    let factor_view = p.apply("Factor", Create::new(vec![5_i32])).as_singleton();

    let out = main_col.apply(
        "BoundedSdfWithSide",
        SplittableParDo::new(BoundedRangeSdfWithSide {
            factor_view: factor_view.clone(),
        }),
    );
    assert!(!out.id().is_empty());

    let proto = p.to_proto();
    let components = proto.components.as_ref().unwrap();
    let transform = components
        .transforms
        .values()
        .find(|t| t.unique_name == "BoundedSdfWithSide")
        .expect("BoundedSdfWithSide transform must exist");

    assert_eq!(transform.inputs.len(), 2);
    assert!(transform.inputs.contains_key("in"));
    assert_eq!(
        transform.inputs.get(factor_view.tag()).map(String::as_str),
        Some(factor_view.pcollection_id())
    );

    let side_tags = extract_side_input_tags(transform);
    assert!(side_tags.contains(factor_view.tag()));

    let display: std::collections::HashMap<_, _> = transform
        .display_data
        .iter()
        .map(|item| DisplayDataItem::from_proto(item).unwrap())
        .map(|item| (item.key, item.value))
        .collect();
    assert!(
        matches!(&display["fn"], DisplayDataValue::Text(name) if name.ends_with("BoundedRangeSdfWithSide")),
        "{display:?}"
    );
    assert_eq!(display["num_side_inputs"], DisplayDataValue::Integer(1));
}

#[test]
fn test_sdf_truncate_restriction_bounded_and_unbounded() {
    use beam_core::internals::BundleHandler;
    use beam_core::internals::SplittableDoFnHandler;
    use beam_core::pipeline::URN_SDF_TRUNCATE_SIZED_RESTRICTIONS;

    // Bounded SDF defaults to retaining the restriction during drain.
    let bounded_handler = SplittableDoFnHandler::new(BoundedRangeSdf);
    let truncate_bounded = bounded_handler
        .stage_handler(URN_SDF_TRUNCATE_SIZED_RESTRICTIONS)
        .expect("truncate handler must be available for bounded SDF");

    let mut sink_bounded = Vec::<Vec<u8>>::new();
    let mut ctx_bounded = HandlerContext::new(&mut sink_bounded);
    let sized_bounded = (
        (
            "element".to_string(),
            (OffsetRange::new(0, 10), Vec::<u8>::new()),
        ),
        10.0,
    )
        .encode()
        .unwrap();

    truncate_bounded
        .instantiate()
        .process(&sized_bounded, &mut ctx_bounded)
        .expect("truncate process should succeed");

    assert_eq!(sink_bounded.len(), 1);
    let decoded_bounded: ((String, (OffsetRange, Vec<u8>)), f64) =
        <((String, (OffsetRange, Vec<u8>)), f64)>::decode(&sink_bounded[0]).unwrap();
    assert_eq!(decoded_bounded.0.1.0, OffsetRange::new(0, 10));

    // Unbounded SDF defaults to dropping the restriction (returning `None`) during drain.
    let streaming_handler = SplittableDoFnHandler::new(StreamingTestSdf);
    let truncate_streaming = streaming_handler
        .stage_handler(URN_SDF_TRUNCATE_SIZED_RESTRICTIONS)
        .expect("truncate handler must be available for streaming SDF");

    let mut sink_streaming = Vec::<Vec<u8>>::new();
    let mut ctx_streaming = HandlerContext::new(&mut sink_streaming);
    let sized_streaming = (
        (
            "stream".to_string(),
            (OffsetRange::new(0, 100), Vec::<u8>::new()),
        ),
        100.0,
    )
        .encode()
        .unwrap();

    truncate_streaming
        .instantiate()
        .process(&sized_streaming, &mut ctx_streaming)
        .expect("truncate process should succeed");

    assert_eq!(
        sink_streaming.len(),
        0,
        "Unbounded SDF must drop restriction during drain"
    );
}
