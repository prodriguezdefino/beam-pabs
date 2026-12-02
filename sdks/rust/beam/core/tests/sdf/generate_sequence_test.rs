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

//! Integration tests for the `GenerateSequence` splittable `DoFn` transform.

use beam_core::prelude::*;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use beam_core::coders::DefaultCoder;
use beam_core::internals::TransformFn;
use beam_core::internals::{
    DynamicSplitRegistrar, ElementSink, HandlerContext, PipelineInternals, ResidualApplication,
    ResidualCollector,
};
use beam_core::pipeline::Pipeline;
use beam_core::pipeline::{
    URN_REQUIREMENT_SPLITTABLE_DOFN, URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS,
    URN_SDF_SPLIT_AND_SIZE_RESTRICTIONS,
};
use beam_core::transforms::display_data::{DisplayDataBuilder, DisplayDataValue, HasDisplayData};

#[test]
fn test_generate_sequence_bounded_config() {
    let seq = GenerateSequence::new(10).with_end(100).with_split_size(500);
    assert_eq!(seq.start(), 10);
    assert_eq!(seq.end(), Some(100));
    assert!(!seq.is_unbounded());
    assert!(seq.rate().is_none());
    assert!(seq.max_read_time().is_none());

    let mut builder = DisplayDataBuilder::new();
    seq.populate_display_data(&mut builder);
    let items = builder.build();
    assert!(
        items
            .iter()
            .any(|i| i.key == "start" && i.value == DisplayDataValue::Integer(10))
    );
    assert!(
        items
            .iter()
            .any(|i| i.key == "end" && i.value == DisplayDataValue::Integer(100))
    );
    assert!(
        items
            .iter()
            .any(|i| i.key == "split_size" && i.value == DisplayDataValue::Integer(500))
    );
}

#[test]
fn test_generate_sequence_unbounded_config_with_rate() {
    let seq = GenerateSequence::new(0)
        .with_rate(100, Duration::from_secs(1))
        .with_max_read_time(Duration::from_secs(60));

    assert_eq!(seq.start(), 0);
    assert_eq!(seq.end(), None);
    assert!(seq.is_unbounded());
    assert_eq!(seq.rate(), Some((100, Duration::from_secs(1))));
    assert_eq!(seq.max_read_time(), Some(Duration::from_secs(60)));

    let mut builder = DisplayDataBuilder::new();
    seq.populate_display_data(&mut builder);
    let items = builder.build();
    assert!(
        items
            .iter()
            .any(|i| i.key == "start" && i.value == DisplayDataValue::Integer(0))
    );
    assert!(
        items
            .iter()
            .any(|i| i.key == "end" && i.value == "unbounded")
    );
    assert!(
        items
            .iter()
            .any(|i| i.key == "rate_elements" && i.value == DisplayDataValue::Integer(100))
    );
    assert!(
        items
            .iter()
            .any(|i| i.key == "rate_period_ms" && i.value == DisplayDataValue::Integer(1000))
    );
    assert!(
        items
            .iter()
            .any(|i| i.key == "max_read_time_ms" && i.value == DisplayDataValue::Integer(60000))
    );
}

/// The wire form of the restriction of `GenerateSequence`:
/// `((next, end), (stride, start_millis))`.
type Restriction = ((i64, i64), (i64, Option<i64>));

/// An element of the process stage: `((impulse, (restriction, watermark state)), size)`.
type SizedElement = ((Vec<u8>, (Restriction, Vec<u8>)), f64);

/// All values in `[next, end)`, with no rate clock yet.
fn contiguous(next: i64, end: i64) -> Restriction {
    ((next, end), (1, None))
}

fn sized_element(restriction: Restriction) -> Vec<u8> {
    ((Vec::<u8>::new(), (restriction, Vec::<u8>::new())), 1.0)
        .encode()
        .unwrap()
}

/// Returns the restriction of an encoded residual.
fn restriction_of(element: &[u8]) -> Restriction {
    let ((_, (restriction, _)), _) = SizedElement::decode(element).unwrap();
    restriction
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Returns the `Generate` SDF handler of the single `GenerateSequence` in `p`.
fn generate_handler(p: &Pipeline) -> (String, TransformFn) {
    p.transform_handlers()
        .into_iter()
        .find(|(k, _)| k.contains("Generate"))
        .expect("Generate handler must be registered")
}

/// Runs `SplitAndSizeRestrictions` on `restriction`. Returns the splits with their sizes.
fn split(p: &Pipeline, restriction: Restriction) -> Vec<(Restriction, f64)> {
    let (_, handler) = generate_handler(p);
    let stage = handler
        .stage_handler(URN_SDF_SPLIT_AND_SIZE_RESTRICTIONS)
        .expect("SplitAndSize stage handler must exist");
    let mut sink = Vec::<Vec<u8>>::new();
    let mut ctx = HandlerContext::new(&mut sink);
    let element = (Vec::<u8>::new(), (restriction, Vec::<u8>::new()))
        .encode()
        .unwrap();
    stage.instantiate().process(&element, &mut ctx).unwrap();
    sink.iter()
        .map(|b| {
            let ((_, (r, _)), size) = SizedElement::decode(b).unwrap();
            (r, size)
        })
        .collect()
}

/// Runs `ProcessSizedElementsAndRestrictions` on `restriction`.
///
/// Returns emitted values and residual applications.
fn process_sized(p: &Pipeline, restriction: Restriction) -> (Vec<i64>, Vec<ResidualApplication>) {
    let (handler_id, handler) = generate_handler(p);
    let stage = handler
        .stage_handler(URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS)
        .expect("ProcessSizedElements stage handler must exist");
    let residuals = Arc::new(ResidualCollector::new());
    let mut sink = Vec::<Vec<u8>>::new();
    let mut ctx = HandlerContext::new(&mut sink)
        .with_transform_id(&handler_id)
        .with_residual_collector(Some(&residuals));
    stage
        .instantiate()
        .process(&sized_element(restriction), &mut ctx)
        .expect("Process must succeed");
    let values = sink.iter().map(|b| i64::decode(b).unwrap()).collect();
    (values, residuals.drain())
}

#[test]
fn bounded_sequence_splits_into_chunks_of_split_size() {
    // A bounded sequence splits into initial chunks configured by `with_split_size`.
    let p = Pipeline::new();
    let pcoll = p.apply(
        "GenerateSequence",
        GenerateSequence::new(5).with_end(25).with_split_size(8),
    );
    assert_eq!(
        p.lock().components.pcollections[pcoll.id()].is_bounded,
        beam_model::pipeline::is_bounded::Enum::Bounded as i32
    );

    assert_eq!(
        split(&p, contiguous(5, 25)),
        [
            (contiguous(5, 13), 8.0),
            (contiguous(13, 21), 8.0),
            (contiguous(21, 25), 4.0)
        ]
    );
}

#[test]
fn test_generate_sequence_period_shorthand() {
    // `with_period(d)` emits one element per `d`. The SDF defers the second element by about `d`.
    let p = Pipeline::new();
    let _ = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0)
            .with_end(10)
            .with_period(Duration::from_secs(4)),
    );
    let (values, residuals) = process_sized(&p, contiguous(0, 10));
    assert_eq!(values, [0]);
    assert_eq!(residuals.len(), 1);
    let delay = residuals[0].delay.expect("resume delay");
    assert!(
        delay > Duration::from_secs(1) && delay <= Duration::from_secs(5),
        "{delay:?}"
    );
}

#[test]
fn test_generate_sequence_bounded_pipeline_expansion() {
    let p = Pipeline::new();
    let pcoll = p.apply("GenerateSequence", GenerateSequence::new(1).with_end(100));

    let is_bounded = p.lock().components.pcollections[pcoll.id()].is_bounded;
    assert_eq!(
        is_bounded,
        beam_model::pipeline::is_bounded::Enum::Bounded as i32
    );

    let proto = p.to_proto();
    assert!(
        proto
            .requirements
            .contains(&URN_REQUIREMENT_SPLITTABLE_DOFN.to_string()),
        "Pipeline must require splittable DoFn"
    );
}

#[test]
fn test_generate_sequence_unbounded_pipeline_expansion() {
    let p = Pipeline::new();
    let pcoll = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0).with_rate(10, Duration::from_secs(1)),
    );

    let is_bounded = p.lock().components.pcollections[pcoll.id()].is_bounded;
    assert_eq!(
        is_bounded,
        beam_model::pipeline::is_bounded::Enum::Unbounded as i32
    );

    let proto = p.to_proto();
    assert!(
        proto
            .requirements
            .contains(&URN_REQUIREMENT_SPLITTABLE_DOFN.to_string()),
        "Pipeline must require splittable DoFn"
    );
}

#[test]
fn test_generate_sequence_bounded_execution_via_handler() {
    let p = Pipeline::new();
    let _pcoll = p.apply("GenerateSequence", GenerateSequence::new(10).with_end(20));
    let (_, handler) = generate_handler(&p);

    let mut sink = Vec::<Vec<u8>>::new();
    let mut ctx = HandlerContext::new(&mut sink);

    let impulse_element = Vec::<u8>::new().encode().unwrap();
    handler
        .instantiate()
        .process(&impulse_element, &mut ctx)
        .expect("Handler process must succeed");

    let values: Vec<i64> = sink
        .iter()
        .map(|bytes| i64::decode(bytes).expect("Output must decode as i64"))
        .collect();

    assert_eq!(values, (10..20).collect::<Vec<i64>>());
}

#[test]
fn test_generate_sequence_rate_limiting_yields_residual_with_delay() {
    // One element per 10 seconds: the first element emits at once, and the second element
    // gives a resume delay near 10 seconds.
    let p = Pipeline::new();
    let _pcoll = p.apply(
        "GenerateSequence",
        GenerateSequence::new(100)
            .with_end(110)
            .with_rate(1, Duration::from_secs(10)),
    );

    let (values, residuals) = process_sized(&p, contiguous(100, 110));
    assert_eq!(values, [100]);
    let [r] = residuals.as_slice() else {
        panic!("expected one residual, got {}", residuals.len());
    };
    let delay = r
        .delay
        .expect("Residual must contain a requested resume delay");
    // The bounds leave room for a loaded host.
    assert!(
        delay >= Duration::from_secs(5) && delay <= Duration::from_secs(15),
        "Expected delay near 10s, got: {delay:?}"
    );
    assert!(r.output_watermark.is_some());

    // The residual starts at the next value and keeps the clock.
    let ((next, end), (stride, start_millis)) = restriction_of(&r.element);
    assert_eq!((next, end, stride), (101, 110, 1));
    assert!(start_millis.is_some());
}

#[test]
fn test_generate_sequence_max_read_time_stops() {
    let p = Pipeline::new();
    let _pcoll = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0)
            .with_rate(1, Duration::from_secs(5))
            .with_max_read_time(Duration::from_millis(0)),
    );

    // With zero max read time, execution stops at once with no output and no residual.
    let (values, residuals) = process_sized(&p, contiguous(0, i64::MAX));
    assert!(residuals.is_empty(), "{residuals:?}");
    assert!(
        values.is_empty(),
        "no element may be emitted after the deadline"
    );
}

#[test]
fn generate_sequence_before_max_read_time_keeps_going() {
    // Before the deadline, the call emits the current element and reschedules the rest.
    let p = Pipeline::new();
    let _ = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0)
            .with_rate(1, Duration::from_secs(5))
            .with_max_read_time(Duration::from_secs(3600)),
    );
    let (values, residuals) = process_sized(&p, contiguous(0, i64::MAX));
    assert_eq!(values, [0]);
    assert_eq!(residuals.len(), 1);
    assert_eq!(restriction_of(&residuals[0].element).0, (1, i64::MAX));
}

#[test]
fn generate_sequence_clock_starts_when_the_pipeline_executes() {
    // Pipeline construction takes longer than max_read_time.
    let p = Pipeline::new();
    let _ = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0)
            .with_rate(1000, Duration::from_secs(1))
            .with_max_read_time(Duration::from_millis(50)),
    );
    std::thread::sleep(Duration::from_millis(80));

    // The clock starts with the first processed element, so elements emit.
    let (values, _) = process_sized(&p, contiguous(0, i64::MAX));
    assert!(
        !values.is_empty() && values[0] == 0,
        "max_read_time already expired before the first element: {values:?}"
    );
}

#[test]
fn a_checkpoint_keeps_the_clock_of_the_split() {
    let p = Pipeline::new();
    let _ = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0).with_rate(1, Duration::from_secs(3600)),
    );

    // The first call starts the clock, and the residual carries it.
    let before = now_millis();
    let (values, residuals) = process_sized(&p, contiguous(0, i64::MAX));
    let after = now_millis();
    assert_eq!(values, [0]);
    let [residual] = residuals.as_slice() else {
        panic!("expected one residual, got {}", residuals.len());
    };
    let ((next, _), (_, started)) = restriction_of(&residual.element);
    assert_eq!(next, 1);
    let started = started.expect("the residual carries the clock");
    assert!(
        before <= started && started <= after,
        "{before} <= {started} <= {after}"
    );

    // A resumed call keeps the clock of its restriction. The next value is due in an hour.
    let earlier = started - 1_000;
    let (values, residuals) = process_sized(&p, ((1, i64::MAX), (1, Some(earlier))));
    assert!(values.is_empty(), "{values:?}");
    let [residual] = residuals.as_slice() else {
        panic!("expected one residual, got {}", residuals.len());
    };
    assert_eq!(
        restriction_of(&residual.element),
        ((1, i64::MAX), (1, Some(earlier)))
    );
}

/// Records each output value with the timestamp of its header.
#[derive(Default)]
struct TimestampRecorder(Vec<(i64, Instant)>);

impl ElementSink for TimestampRecorder {
    fn push(&mut self, _element: Vec<u8>) -> std::result::Result<(), String> {
        Err("an unbounded sequence emits each element with its own timestamp".to_string())
    }

    fn push_windowed(
        &mut self,
        header: &beam_core::coders::WindowedHeader,
        element: Vec<u8>,
    ) -> std::result::Result<(), String> {
        let value = i64::decode(&element).map_err(|e| e.to_string())?;
        self.0.push((value, header.timestamp()));
        Ok(())
    }
}

/// Runs `ProcessSizedElementsAndRestrictions` on the encoded sized `element`. Returns the
/// outputs with their timestamps, and the residuals.
fn process_timestamped(
    p: &Pipeline,
    element: &[u8],
) -> (Vec<(i64, Instant)>, Vec<ResidualApplication>) {
    let (handler_id, handler) = generate_handler(p);
    let stage = handler
        .stage_handler(URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS)
        .expect("ProcessSizedElements stage handler must exist");
    let residuals = Arc::new(ResidualCollector::new());
    let mut sink = TimestampRecorder::default();
    let mut ctx = HandlerContext::new(&mut sink)
        .with_transform_id(&handler_id)
        .with_residual_collector(Some(&residuals));
    stage
        .instantiate()
        .process(element, &mut ctx)
        .expect("Process must succeed");
    (sink.0, residuals.drain())
}

/// Runs two calls of an unbounded sequence: the second call resumes from the residual of
/// the first. Checks that no output is behind the watermark that the first call reported,
/// and that the watermark follows the output timestamps.
fn assert_outputs_follow_the_watermark(sequence: GenerateSequence) {
    let p = Pipeline::new();
    let _ = p.apply("GenerateSequence", sequence);
    let (first, residuals) = process_timestamped(&p, &sized_element(contiguous(0, i64::MAX)));
    assert_eq!(first.len(), 3, "{first:?}");
    let [residual] = residuals.as_slice() else {
        panic!("expected one residual, got {}", residuals.len());
    };
    let watermark = residual.output_watermark.expect("an output watermark");
    let latest = first.iter().map(|(_, ts)| *ts).max().unwrap();
    assert!(
        watermark >= latest,
        "the watermark {watermark:?} follows the outputs up to {latest:?}"
    );

    let (second, _) = process_timestamped(&p, &residual.element);
    assert_eq!(
        second.iter().map(|(v, _)| *v).collect::<Vec<_>>(),
        [3, 4, 5]
    );
    for (value, timestamp) in second {
        assert!(
            timestamp >= watermark,
            "element {value} at {timestamp:?} is behind the watermark {watermark:?}"
        );
    }
}

#[test]
fn rate_limited_outputs_are_not_behind_the_watermark() {
    assert_outputs_follow_the_watermark(
        GenerateSequence::new(0)
            .with_rate(1_000, Duration::from_secs(1))
            .with_split_size(3),
    );
}

#[test]
fn rate_limited_bundle_yields_after_sleep_budget_and_catches_up_overdue_elements() {
    let p = Pipeline::new();
    let _ = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0).with_rate(200, Duration::from_secs(1)),
    );
    let started = std::time::Instant::now();
    let (first, residuals) = process_sized(&p, contiguous(0, i64::MAX));
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "bundle must yield after its sleep budget instead of sleeping for split_size elements"
    );
    assert!(!first.is_empty() && first.len() < 100, "{first:?}");
    let [residual] = residuals.as_slice() else {
        panic!("expected one residual, got {}", residuals.len());
    };
    assert!(residual.output_watermark.is_some());

    // A runner scheduling delay makes more elements overdue before the resume.
    std::thread::sleep(Duration::from_millis(80));
    let (second, _) = process_timestamped(&p, &residual.element);
    assert!(
        second.len() >= 10,
        "overdue elements should emit in one catch-up bundle, got {}",
        second.len()
    );
}

/// Splits `sequence`, which starts at 0 and emits 3 values in each call, into 20 strided
/// restrictions. Checks that split `k` emits `k`, `k + 20` and `k + 40`, then resumes at
/// `k + 60` with no output behind its watermark.
fn assert_strided_splits(sequence: GenerateSequence) {
    let p = Pipeline::new();
    let _ = p.apply("GenerateSequence", sequence);

    let splits = split(&p, contiguous(0, i64::MAX));
    let expected: Vec<(Restriction, f64)> = (0..20)
        .map(|k| (((k, i64::MAX), (20, None)), 1.0))
        .collect();
    assert_eq!(splits, expected);

    for (k, (restriction, _)) in (0i64..).zip(splits) {
        let (values, residuals) = process_sized(&p, restriction);
        assert_eq!(values, [k, k + 20, k + 40], "split {k}");
        let [residual] = residuals.as_slice() else {
            panic!("expected one residual, got {}", residuals.len());
        };
        let watermark = residual.output_watermark.expect("an output watermark");
        let ((next, end), (stride, _)) = restriction_of(&residual.element);
        assert_eq!((next, end, stride), (k + 60, i64::MAX, 20));

        let (resumed, _) = process_timestamped(&p, &residual.element);
        assert_eq!(
            resumed.iter().map(|(v, _)| *v).collect::<Vec<_>>(),
            [k + 60, k + 80, k + 100]
        );
        for (value, timestamp) in resumed {
            assert!(
                timestamp >= watermark,
                "{value} at {timestamp:?} < {watermark:?}"
            );
        }
    }
}

#[test]
fn rate_limited_sequence_splits_into_strided_restrictions() {
    // At this rate every value is due when its split starts, so no call waits.
    assert_strided_splits(
        GenerateSequence::new(0)
            .with_rate(1_000_000, Duration::from_secs(1))
            .with_split_size(3),
    );
}

#[test]
fn unrated_unbounded_sequence_splits_into_strided_restrictions() {
    assert_strided_splits(GenerateSequence::new(0).with_split_size(3));
}

#[test]
fn an_unsplit_restriction_emits_contiguous_values() {
    let p = Pipeline::new();
    let _ = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0).with_split_size(5),
    );
    let (values, residuals) = process_sized(&p, contiguous(7, i64::MAX));
    assert_eq!(values, [7, 8, 9, 10, 11]);
    let [residual] = residuals.as_slice() else {
        panic!("expected one residual, got {}", residuals.len());
    };
    assert_eq!(restriction_of(&residual.element).0, (12, i64::MAX));
}

#[test]
fn strided_splits_near_the_end_of_i64_emit_every_value() {
    let start = i64::MAX - 50;
    let p = Pipeline::new();
    let _ = p.apply(
        "GenerateSequence",
        GenerateSequence::new(start).with_split_size(1_000),
    );
    let splits = split(&p, contiguous(start, i64::MAX));
    assert_eq!(splits.len(), 20);

    let mut values = Vec::new();
    for (restriction, _) in splits {
        let (emitted, residuals) = process_sized(&p, restriction);
        assert!(residuals.is_empty(), "{restriction:?}: {residuals:?}");
        values.extend(emitted);
    }
    values.sort_unstable();
    assert_eq!(values, (start..i64::MAX).collect::<Vec<_>>());
}

/// Records the output values. On the first value, it asks the active SDF element to keep
/// half of the rest.
struct HalfSplitter {
    registrar: Arc<DynamicSplitRegistrar>,
    split: Option<bool>,
    values: Vec<i64>,
}

impl ElementSink for HalfSplitter {
    fn push(&mut self, element: Vec<u8>) -> std::result::Result<(), String> {
        if self.split.is_none() {
            let handler = self
                .registrar
                .current_handler()
                .ok_or("no active SDF element")?;
            self.split = Some(handler.try_split(0.5).is_some());
        }
        self.values
            .push(i64::decode(&element).map_err(|e| e.to_string())?);
        Ok(())
    }
}

/// Runs `restriction` and splits it at half of the rest on the first value. Returns whether
/// the split succeeded, and the values of the primary.
fn split_at_half(sequence: GenerateSequence, restriction: Restriction) -> (bool, Vec<i64>) {
    let p = Pipeline::new();
    let _ = p.apply("GenerateSequence", sequence);
    let (handler_id, handler) = generate_handler(&p);
    let stage = handler
        .stage_handler(URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS)
        .expect("ProcessSizedElements stage handler must exist");
    let registrar = Arc::new(DynamicSplitRegistrar::new());
    let residuals = Arc::new(ResidualCollector::new());
    let mut sink = HalfSplitter {
        registrar: Arc::clone(&registrar),
        split: None,
        values: Vec::new(),
    };
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_transform_id(&handler_id)
            .with_residual_collector(Some(&residuals))
            .with_dynamic_split_registrar(Some(&registrar));
        stage
            .instantiate()
            .process(&sized_element(restriction), &mut ctx)
            .expect("Process must succeed");
    }
    (sink.split.expect("the sequence emits a value"), sink.values)
}

#[test]
fn a_bounded_sequence_splits_at_a_fraction() {
    let (split, values) = split_at_half(GenerateSequence::new(0).with_end(100), contiguous(0, 100));
    assert!(split);
    assert_eq!(values, (0..50).collect::<Vec<i64>>());
}

#[test]
fn an_unbounded_sequence_refuses_a_fraction_split() {
    let (split, values) = split_at_half(
        GenerateSequence::new(0).with_split_size(5),
        contiguous(0, i64::MAX),
    );
    assert!(!split);
    assert_eq!(values, [0, 1, 2, 3, 4]);
}

#[test]
fn unrated_unbounded_outputs_carry_the_current_time() {
    let before = Instant::now();
    assert_outputs_follow_the_watermark(GenerateSequence::new(0).with_split_size(3));
    let p = Pipeline::new();
    let _ = p.apply(
        "GenerateSequence",
        GenerateSequence::new(0).with_split_size(3),
    );
    let (outputs, _) = process_timestamped(&p, &sized_element(contiguous(0, i64::MAX)));
    let after = Instant::now();
    for (value, timestamp) in outputs {
        assert!(
            before <= timestamp && timestamp <= after,
            "element {value} at {timestamp:?} carries the current time"
        );
    }
}
