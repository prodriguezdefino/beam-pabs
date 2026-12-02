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

//! Root transform that generates a bounded (`[start, end)`) or unbounded (`[start, ∞)`) integer
//! sequence with a splittable DoFn.
//!
//! A rate-limited sequence emits each element at or after its target time. A rate-limited or
//! unbounded sequence stamps each element with the time that it emits the element.
//!
//! An unbounded sequence moves its watermark to those timestamps, and never ahead of the
//! clock. A runner can take the watermark of one split as the watermark of the stage, so no
//! split then emits behind the watermark of another split. A bounded sequence does not move
//! its watermark: a concurrent bundle can emit its outputs after another bundle reports a
//! later watermark. A bounded sequence without a rate keeps the timestamp of the impulse.

use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::coders::{Coder, CoderError, CoderRegistry, Context, DefaultCoder};
use crate::transforms::PTransform;
use crate::transforms::display_data::{DisplayDataBuilder, HasDisplayData};
use crate::transforms::dofn::context::ProcessContext;
use crate::transforms::sdf::{
    OffsetRange, OffsetRangeTracker, ProcessContinuation, RestrictionError, RestrictionProgress,
    RestrictionTracker, SplittableDoFn, SplittableParDo, WatermarkedTracker,
};
use crate::values::IsBounded;
use crate::values::{PBegin, PCollection};
use crate::windowing::{ManualWatermarkEstimator, WatermarkEstimator};

/// Default size of the initial splits of a bounded range.
pub const DEFAULT_SEQUENCE_SPLIT_SIZE: i64 = 10_000;

/// Maximum initial splits of a rate-limited or unbounded sequence.
const MAX_STRIDED_SPLITS: i64 = 20;

/// Generates a [`PCollection<i64>`] sequence with a [`SplittableDoFn`].
///
/// The numbers are produced at execution time, not stored in the pipeline graph as with
/// [`Create`](crate::transforms::Create), so the graph stays small and the runner can rebalance
/// the work. Without [`with_end`](Self::with_end) the sequence is unbounded. Limit it with
/// [`with_rate`](Self::with_rate), [`with_period`](Self::with_period) and
/// [`with_max_read_time`](Self::with_max_read_time).
#[derive(Clone, Debug)]
pub struct GenerateSequence {
    start: i64,
    end: Option<i64>,
    split_size: i64,
    rate: Option<(i64, Duration)>,
    max_read_time: Option<Duration>,
}

impl GenerateSequence {
    /// Creates a sequence that produces `[start, ∞)` until
    /// [`with_end`](Self::with_end) sets an upper bound.
    pub fn new(start: i64) -> Self {
        Self {
            start,
            end: None,
            split_size: DEFAULT_SEQUENCE_SPLIT_SIZE,
            rate: None,
            max_read_time: None,
        }
    }

    /// Sets the exclusive upper bound `end`. The sequence becomes bounded.
    pub fn with_end(mut self, end: i64) -> Self {
        self.end = Some(end);
        self
    }

    /// Sets the maximum size of the initial splits of a bounded range without a rate, and of
    /// the elements in one call of an unbounded or rate-limited sequence. Values below 1
    /// become 1.
    pub fn with_split_size(mut self, split_size: i64) -> Self {
        self.split_size = split_size.max(1);
        self
    }

    /// Limits the rate to `elements` per `period`. Values of `elements` below 1 become 1.
    pub fn with_rate(mut self, elements: i64, period: Duration) -> Self {
        self.rate = Some((elements.max(1), period));
        self
    }

    /// Emits 1 element per `period`. This is the same as `.with_rate(1, period)`.
    pub fn with_period(self, period: Duration) -> Self {
        self.with_rate(1, period)
    }

    /// Stops each split of the sequence when `max_read_time` has passed since the split
    /// processed its first element.
    pub fn with_max_read_time(mut self, max_read_time: Duration) -> Self {
        self.max_read_time = Some(max_read_time);
        self
    }

    /// Returns the start of the sequence.
    pub fn start(&self) -> i64 {
        self.start
    }

    /// Returns the exclusive end of the sequence, or `None` if unbounded.
    pub fn end(&self) -> Option<i64> {
        self.end
    }

    /// Returns `true` if this sequence is unbounded.
    pub fn is_unbounded(&self) -> bool {
        self.end.is_none()
    }

    /// Returns the configured rate limit, if any.
    pub fn rate(&self) -> Option<(i64, Duration)> {
        self.rate
    }

    /// Returns the maximum read time, if configured.
    pub fn max_read_time(&self) -> Option<Duration> {
        self.max_read_time
    }
}

impl HasDisplayData for GenerateSequence {
    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text("transform", "GenerateSequence");
        builder.add_integer("start", self.start);
        if let Some(end) = self.end {
            builder.add_integer("end", end);
        } else {
            builder.add_text("end", "unbounded");
        }
        builder.add_integer("split_size", self.split_size);
        if let Some((elements, period)) = self.rate {
            builder.add_integer("rate_elements", elements);
            builder.add_integer("rate_period_ms", period.as_millis() as i64);
        }
        if let Some(max_time) = self.max_read_time {
            builder.add_integer("max_read_time_ms", max_time.as_millis() as i64);
        }
    }
}

impl PTransform<PBegin> for GenerateSequence {
    type Output = PCollection<i64>;

    fn expand(self, input: &PBegin) -> PCollection<i64> {
        let pipeline = input.pipeline();
        let name = pipeline.scope_name().unwrap_or_default();

        let sdf = GenerateSequenceFn {
            start: self.start,
            end: self.end,
            split_size: self.split_size,
            rate: self.rate,
            max_read_time: self.max_read_time,
        };

        let pcoll = {
            let impulse = pipeline.apply("Impulse", crate::transforms::Impulse::new());
            impulse.apply("Generate", SplittableParDo::new(sdf))
        };

        let mut builder = DisplayDataBuilder::with_namespace(name);
        self.populate_display_data(&mut builder);
        pipeline.set_scope_display_data(builder.into_proto());

        pcoll
    }
}

/// The values `next`, `next + stride`, ... below `end`, and the start of the rate clock of
/// the split. Checkpoints and residuals keep `start_millis`, so a moved split keeps its clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SequenceRestriction {
    next: i64,
    end: i64,
    /// At least 1.
    stride: i64,
    /// Milliseconds since the epoch. `None` until the split processes its first element.
    start_millis: Option<i64>,
}

impl SequenceRestriction {
    /// All values in `[next, end)`, with no clock yet.
    fn contiguous(next: i64, end: i64) -> Self {
        Self {
            next,
            end,
            stride: 1,
            start_millis: None,
        }
    }

    /// The number of values.
    fn size(&self) -> f64 {
        let span = i128::from(self.end) - i128::from(self.next);
        if span <= 0 {
            0.0
        } else {
            ((span - 1) / i128::from(self.stride) + 1) as f64
        }
    }
}

/// Wire format: a KV of `(next, end)` and `(stride, start_millis)`.
#[derive(Clone, Copy, Debug, Default)]
struct SequenceRestrictionCoder;

impl Coder<SequenceRestriction> for SequenceRestrictionCoder {
    fn urn(&self) -> &'static str {
        crate::coders::URN_KV
    }

    fn encode(
        &self,
        value: &SequenceRestriction,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        value.encode_element(writer)
    }

    fn decode(
        &self,
        reader: &mut &[u8],
        _context: Context,
    ) -> Result<SequenceRestriction, CoderError> {
        SequenceRestriction::decode_element(reader)
    }
}

impl DefaultCoder for SequenceRestriction {
    type Coder = SequenceRestrictionCoder;

    fn coder() -> Self::Coder {
        SequenceRestrictionCoder
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        ((self.next, self.end), (self.stride, self.start_millis)).encode_element(writer)
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        let ((next, end), (stride, start_millis)) =
            <((i64, i64), (i64, Option<i64>))>::decode_element(reader)?;
        if stride < 1 {
            return Err(CoderError::Format(format!(
                "Sequence restriction stride {stride} is below 1"
            )));
        }
        Ok(Self {
            next,
            end,
            stride,
            start_millis,
        })
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        <((i64, i64), (i64, Option<i64>))>::register_coder(registry)
    }
}

fn current_time_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Claims the values of a [`SequenceRestriction`] and keeps the start of its rate clock.
struct SequenceRestrictionTracker {
    /// Claims values in `[next, end)`. Each claim skips the values between two strides.
    values: OffsetRangeTracker,
    stride: i64,
    start_millis: OnceLock<i64>,
    unbounded: bool,
}

impl SequenceRestrictionTracker {
    fn new(restriction: SequenceRestriction, unbounded: bool) -> Self {
        let SequenceRestriction {
            next,
            end,
            stride,
            start_millis,
        } = restriction;
        Self {
            values: OffsetRangeTracker::new(OffsetRange::new(next, end)),
            stride,
            start_millis: start_millis.map_or_else(OnceLock::new, OnceLock::from),
            unbounded,
        }
    }

    /// Returns the start of the rate clock. The first call sets it to the current time.
    fn clock_start(&self) -> i64 {
        *self.start_millis.get_or_init(current_time_millis)
    }

    fn restriction(&self, range: OffsetRange) -> SequenceRestriction {
        SequenceRestriction {
            next: range.start,
            end: range.end,
            stride: self.stride,
            start_millis: self.start_millis.get().copied(),
        }
    }

    /// Returns the first value of the stride from `first` that is at or after `from` and
    /// before `end`.
    fn value_from(&self, first: i64, from: i64, end: i64) -> Option<i64> {
        let ahead = (i128::from(first) - i128::from(from)).rem_euclid(i128::from(self.stride));
        i64::try_from(i128::from(from) + ahead)
            .ok()
            .filter(|&value| value < end)
    }
}

impl RestrictionTracker for SequenceRestrictionTracker {
    type Position = i64;
    type Restriction = SequenceRestriction;

    fn try_claim(&self, position: &Self::Position) -> bool {
        self.values.try_claim(position)
    }

    fn try_split(
        &self,
        fraction_of_remainder: f64,
    ) -> Option<(Self::Restriction, Self::Restriction)> {
        // An unbounded remainder has no size, so a fraction of it names no split point. Only
        // checkpoints split it; the initial strided splits give the parallel work.
        if self.unbounded && fraction_of_remainder > 0.0 {
            return None;
        }
        let (primary, residual) = self.values.try_split(fraction_of_remainder)?;
        let next = self.value_from(primary.start, residual.start, residual.end)?;
        Some((
            self.restriction(primary),
            SequenceRestriction {
                next,
                ..self.restriction(residual)
            },
        ))
    }

    fn current_restriction(&self) -> Self::Restriction {
        self.restriction(self.values.current_restriction())
    }

    fn current_progress(&self) -> RestrictionProgress {
        let progress = self.values.current_progress();
        if self.unbounded {
            RestrictionProgress::new(progress.work_completed, 1.0)
        } else {
            progress
        }
    }

    fn check_done(&self) -> Result<(), RestrictionError> {
        // The last value of a stride can be up to `stride - 1` below `end`.
        let end = i128::from(self.values.current_restriction().end);
        match self.values.last_attempted() {
            Some(last) if i128::from(last) + i128::from(self.stride) >= end => {
                self.values.error().map_or(Ok(()), Err)
            }
            Some(_) | None => self.values.check_done(),
        }
    }
}

/// The tracker of [`GenerateSequenceFn`]. A checkpoint keeps the watermark with the residual.
type SequenceTracker = WatermarkedTracker<SequenceRestrictionTracker, ManualWatermarkEstimator>;

/// Moves the watermark of `tracker` forward to `millis`. The watermark never moves back.
fn advance_watermark(tracker: &SequenceTracker, millis: i64) {
    if millis > tracker.estimator.current_watermark().as_millis() {
        tracker
            .estimator
            .set_watermark(crate::Instant::from_millis(millis));
    }
}

/// Splittable DoFn that generates the values of a [`SequenceRestriction`].
#[derive(Clone, Debug)]
struct GenerateSequenceFn {
    start: i64,
    end: Option<i64>,
    split_size: i64,
    rate: Option<(i64, Duration)>,
    max_read_time: Option<Duration>,
}

impl GenerateSequenceFn {
    /// The number of strided initial splits of a rate-limited or unbounded sequence: about one
    /// for each element per second, at most [`MAX_STRIDED_SPLITS`].
    fn strided_splits(&self) -> i64 {
        let Some((elements, period)) = self.rate else {
            return MAX_STRIDED_SPLITS;
        };
        let secs = period.as_secs_f64();
        if secs <= 0.0 {
            return MAX_STRIDED_SPLITS;
        }
        let rate_per_sec = ((elements.max(1) as f64) / secs).ceil() as i64;
        rate_per_sec.clamp(1, MAX_STRIDED_SPLITS)
    }

    /// Returns the time when `rate × (now − start_millis)` reaches `value − start`. All splits
    /// pace on the offset in the whole sequence, so together they keep the rate.
    fn target_time_millis(&self, start_millis: i64, value: i64, interval_millis: f64) -> i64 {
        let offset = value.saturating_sub(self.start).max(0);
        start_millis + (offset as f64 * interval_millis) as i64
    }

    fn check_expiration(&self, start_millis: i64, now_millis: i64) -> Option<ProcessContinuation> {
        self.max_read_time
            .map(|max_time| start_millis + max_time.as_millis() as i64)
            .filter(|&deadline| now_millis >= deadline)
            .map(|_| ProcessContinuation::Stop)
    }

    /// Moves the watermark of an unbounded sequence forward to `millis`.
    fn advance_watermark(&self, tracker: &SequenceTracker, millis: i64) {
        if self.end.is_none() {
            advance_watermark(tracker, millis);
        }
    }

    fn check_delay(
        target_time_millis: i64,
        now_millis: i64,
        slept_millis: &mut i64,
        emitted: bool,
    ) -> Option<ProcessContinuation> {
        // A call waits up to 2 s for its first element, so a slow rate gives no empty bundles.
        // Later waits stop at 50 ms in total, so the bundle commits its outputs soon.
        const MAX_FIRST_ELEMENT_SLEEP_MILLIS: i64 = 2_000;
        const MAX_BUNDLE_SLEEP_MILLIS: i64 = 50;
        if target_time_millis <= now_millis {
            return None;
        }
        let delay_millis = target_time_millis - now_millis;
        let can_sleep = if emitted {
            *slept_millis + delay_millis <= MAX_BUNDLE_SLEEP_MILLIS
        } else {
            delay_millis <= MAX_FIRST_ELEMENT_SLEEP_MILLIS
        };
        let delay = Duration::from_millis(u64::try_from(delay_millis).unwrap_or(0));
        if can_sleep {
            std::thread::sleep(delay);
            *slept_millis += delay_millis;
            None
        } else {
            Some(ProcessContinuation::ResumeAfter(delay))
        }
    }

    fn process_rate_limited(
        &self,
        values: impl Iterator<Item = i64>,
        (elements, period): (i64, Duration),
        tracker: &SequenceTracker,
        ctx: &mut ProcessContext<'_, i64>,
    ) -> crate::Result<ProcessContinuation> {
        let interval_millis = period.as_millis() as f64 / (elements as f64);
        let batch_size = self.split_size.max(1) as usize;
        // Start the clock first, so `now` is never earlier than the start time.
        let start_millis = tracker.tracker.clock_start();
        let mut count = 0usize;
        let mut slept_millis = 0i64;

        for value in values {
            let now_millis = current_time_millis();
            if let Some(cont) = self.check_expiration(start_millis, now_millis) {
                return Ok(cont);
            }

            let target_time = self.target_time_millis(start_millis, value, interval_millis);
            if let Some(cont) =
                Self::check_delay(target_time, now_millis, &mut slept_millis, count > 0)
            {
                // The next element emits later, so the clock is a lower bound for it.
                self.advance_watermark(tracker, now_millis);
                return Ok(cont);
            }

            if !tracker.try_claim(&value) {
                return Ok(ProcessContinuation::Stop);
            }

            // The emit time is never before the target time or the restored watermark.
            let timestamp = current_time_millis()
                .max(target_time)
                .max(tracker.estimator.current_watermark().as_millis());
            ctx.output(value)
                .at(crate::Instant::from_millis(timestamp))
                .emit()?;
            self.advance_watermark(tracker, timestamp);
            count += 1;

            if count >= batch_size {
                return Ok(ProcessContinuation::Resume);
            }
        }

        Ok(ProcessContinuation::Stop)
    }

    fn process_unrated(
        &self,
        values: impl Iterator<Item = i64>,
        batch_limit: Option<usize>,
        tracker: &SequenceTracker,
        ctx: &mut ProcessContext<'_, i64>,
    ) -> crate::Result<ProcessContinuation> {
        let limit = batch_limit.unwrap_or(usize::MAX);
        // Only an unbounded sequence has a batch limit.
        let unbounded = batch_limit.is_some();
        // Start the clock first, so `now` is never earlier than the start time.
        let start_millis = tracker.tracker.clock_start();
        let mut emitted = 0usize;
        for value in values.take(limit) {
            let now_millis = current_time_millis();
            if let Some(cont) = self.check_expiration(start_millis, now_millis) {
                return Ok(cont);
            }
            if !tracker.try_claim(&value) {
                return Ok(ProcessContinuation::Stop);
            }
            if unbounded {
                // The clock can move back, so the timestamp is at least the watermark.
                let timestamp = now_millis.max(tracker.estimator.current_watermark().as_millis());
                ctx.output(value)
                    .at(crate::Instant::from_millis(timestamp))
                    .emit()?;
                tracker
                    .estimator
                    .set_watermark(crate::Instant::from_millis(timestamp));
            } else {
                ctx.emit(value)?;
            }
            emitted += 1;
        }
        if batch_limit == Some(emitted) {
            Ok(ProcessContinuation::Resume)
        } else {
            Ok(ProcessContinuation::Stop)
        }
    }
}

impl SplittableDoFn for GenerateSequenceFn {
    type In = Vec<u8>;
    type Out = i64;
    type Restriction = SequenceRestriction;
    type Tracker = SequenceTracker;

    fn boundedness(&self) -> IsBounded {
        match self.end {
            Some(_) => IsBounded::Bounded,
            None => IsBounded::Unbounded,
        }
    }

    fn initial_restriction(&self, _element: &Self::In) -> crate::Result<Self::Restriction> {
        Ok(SequenceRestriction::contiguous(
            self.start,
            self.end.unwrap_or(i64::MAX),
        ))
    }

    fn split_restriction(
        &self,
        _element: &Self::In,
        restriction: &Self::Restriction,
    ) -> Vec<Self::Restriction> {
        let SequenceRestriction {
            next,
            end,
            stride,
            start_millis,
        } = *restriction;
        if stride > 1 {
            return vec![*restriction];
        }
        if self.end.is_some() && self.rate.is_none() {
            return OffsetRange::new(next, end)
                .sized_splits(self.split_size)
                .into_iter()
                .map(|range| SequenceRestriction {
                    next: range.start,
                    end: range.end,
                    ..*restriction
                })
                .collect();
        }
        // Each split starts its own clock. Contiguous splits that start late would wait for
        // their whole offset, so a rate-limited or unbounded sequence splits by stride.
        let splits = self.strided_splits();
        (0..splits)
            .filter_map(|k| next.checked_add(k))
            .filter(|&first| first < end)
            .map(|first| SequenceRestriction {
                next: first,
                end,
                stride: splits,
                start_millis,
            })
            .collect()
    }

    fn restriction_size(&self, _element: &Self::In, restriction: &Self::Restriction) -> f64 {
        match self.end {
            Some(_) => restriction.size(),
            None => 1.0,
        }
    }

    fn create_tracker(&self, restriction: &Self::Restriction) -> Self::Tracker {
        let tracker = SequenceRestrictionTracker::new(*restriction, self.end.is_none());
        let estimator = ManualWatermarkEstimator::default();
        WatermarkedTracker::new(tracker, estimator).with_boundedness(self.boundedness())
    }

    fn process_element(
        &mut self,
        _element: Self::In,
        tracker: &Self::Tracker,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> crate::Result<ProcessContinuation> {
        let SequenceRestriction {
            next, end, stride, ..
        } = tracker.current_restriction();
        // The last value of a stride can be close to `i64::MAX`, so the walk stops on overflow.
        let values = std::iter::successors(Some(next), move |&value| value.checked_add(stride))
            .take_while(move |&value| value < end);

        match self.rate {
            Some(rate) => self.process_rate_limited(values, rate, tracker, ctx),
            None => {
                let batch_limit = self
                    .end
                    .is_none()
                    .then_some(self.split_size.max(1) as usize);
                self.process_unrated(values, batch_limit, tracker, ctx)
            }
        }
    }
}
