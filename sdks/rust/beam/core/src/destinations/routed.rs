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

//! The routed-write state machine and the shared write step.

use std::hash::{BuildHasher, Hasher};
use std::marker::PhantomData;
use std::sync::Arc;

use foldhash::fast::RandomState;
use sync_wrapper::SyncWrapper;

use crate::coders::{DefaultCoder, WindowedHeader};
use crate::internals::FastHashMap;
use crate::schema::{FieldValue, Row, Schema};
use crate::transforms::{DoFn, FinishBundleContext, Outputs, ProcessContext, Windowed};

use super::errors::{DestinationErrors, is_destination_error};
use super::failure::{routed_failure_row, with_destination};
use super::resolve::ResolveCache;
use super::routing::{ResolveBytesFn, RouteKeyFn, RoutingMode};
use super::sink::{DestinationSink, DestinationWriter, WriterLimits};

type Record<S> = <<S as DestinationSink>::Writer as DestinationWriter>::Record;
type Output<S> = <<S as DestinationSink>::Writer as DestinationWriter>::Output;

/// Converts a rejected record into the `failed_row` value of its failure row.
pub type FailedValueFn<R> = Arc<dyn Fn(R) -> crate::Result<FieldValue> + Send + Sync>;

/// A value and the header to emit it under.
pub struct HeldOutput<T> {
    /// The value to emit.
    pub value: T,
    /// The window, timestamp and pane of the value.
    pub header: WindowedHeader,
}

/// Builds a [`ResolveBytesFn`] that gives `name` for every key, for a static write.
pub fn resolve_static<N: Clone + Send + Sync + 'static>(name: N) -> ResolveBytesFn<N> {
    Arc::new(move |_| Ok(name.clone()))
}

/// The header of an output emitted at bundle end: the end of the window of `header`.
fn window_end_header(header: &WindowedHeader) -> crate::Result<WindowedHeader> {
    Ok(match header.single_window()?.interval() {
        Some(window) => header.rebuilt(
            window.max_timestamp().as_millis(),
            header.pane(),
            &header.metadata(),
        ),
        None => header.clone(),
    })
}

struct ActiveWriter<S: DestinationSink> {
    hash: u64,
    key: Vec<u8>,
    window: Vec<u8>,
    name: Arc<S::Name>,
    writer: SyncWrapper<S::Writer>,
    buffered: usize,
    header: WindowedHeader,
    tick: u64,
}

/// A destination that failed for good in this bundle, under [`DestinationErrors::ToFailures`].
struct FailedDestination {
    label: String,
    message: String,
}

/// The open writers of one bundle, with LRU close, lineage and failure rows for sink `S`.
pub struct RoutedState<S: DestinationSink> {
    sink: Arc<S>,
    limits: WriterLimits,
    names: ResolveCache<S::Name>,
    routed_errors: Option<Arc<Schema>>,
    destination_errors: DestinationErrors,
    slots: Vec<Option<ActiveWriter<S>>>,
    free_slots: Vec<usize>,
    hasher: RandomState,
    by_hash: FastHashMap<u64, Vec<usize>>,
    last: Option<usize>,
    open: usize,
    total_bytes: usize,
    tick: u64,
    failed: FastHashMap<Vec<u8>, FailedDestination>,
}

impl<S: DestinationSink> Clone for RoutedState<S> {
    fn clone(&self) -> Self {
        Self::with_parts(
            Arc::clone(&self.sink),
            self.limits,
            self.names.clone(),
            self.routed_errors.clone(),
            self.destination_errors,
        )
    }
}

impl<S: DestinationSink> RoutedState<S> {
    /// Creates the state of `sink`. With `routed_errors`, failures become rows of that
    /// schema with a `destination` field; without it, a failure fails the bundle.
    pub fn new(
        sink: Arc<S>,
        resolve: ResolveBytesFn<S::Name>,
        routed_errors: Option<Arc<Schema>>,
    ) -> Self {
        let limits = sink.limits();
        let names = ResolveCache::new(resolve);
        Self::with_parts(sink, limits, names, routed_errors, DestinationErrors::Fail)
    }

    /// Sets what a permanent error of one destination does. [`DestinationErrors::ToFailures`]
    /// needs a failure schema.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.destination_errors = destination_errors;
        self
    }

    fn with_parts(
        sink: Arc<S>,
        limits: WriterLimits,
        names: ResolveCache<S::Name>,
        routed_errors: Option<Arc<Schema>>,
        destination_errors: DestinationErrors,
    ) -> Self {
        Self {
            sink,
            limits,
            names,
            routed_errors,
            destination_errors,
            slots: Vec::new(),
            free_slots: Vec::new(),
            hasher: RandomState::default(),
            by_hash: FastHashMap::default(),
            last: None,
            open: 0,
            total_bytes: 0,
            tick: 0,
            failed: FastHashMap::default(),
        }
    }

    /// Starts a bundle with no open writer.
    pub fn start_bundle(&mut self) {
        self.slots.clear();
        self.free_slots.clear();
        self.by_hash.clear();
        self.failed.clear();
        self.last = None;
        self.open = 0;
        self.total_bytes = 0;
        self.tick = 0;
        self.names.start_bundle();
    }

    /// Writes `record` with route key `key` under `header`. Outputs of closed writers go to
    /// `outputs`, and failure rows to `failures`.
    pub fn process_record(
        &mut self,
        key: &[u8],
        record: Record<S>,
        header: &WindowedHeader,
        failed_value: impl FnOnce(Record<S>) -> crate::Result<FieldValue>,
        outputs: &mut Vec<HeldOutput<Output<S>>>,
        failures: &mut Vec<HeldOutput<Row>>,
    ) -> crate::Result {
        let window = header.window_bytes();
        // An equal key and window write to the last writer with no hash.
        if let Some(idx) = self.last
            && let Some(Some(active)) = self.slots.get(idx)
            && active.key == key
            && active.window == window
        {
            return self.write_at(idx, record, header, outputs, failures);
        }
        let hash = self.hash(key, window);
        if let Some(idx) = self.find_open(hash, key, window) {
            self.last = Some(idx);
            return self.write_at(idx, record, header, outputs, failures);
        }
        if let Some(failed) = self.failed.get(key) {
            let FailedDestination { label, message } = failed;
            return self.fail_record(record, message, label, header, failed_value, failures);
        }
        let name = match self.names.get(key) {
            Ok(resolved) => {
                if resolved.first_in_bundle {
                    self.sink.lineage(&resolved.name);
                }
                resolved.name
            }
            // An error of `resolve` is about the element, so it never fails the destination.
            Err(err) => {
                return self.fail_record(
                    record,
                    &err.to_string(),
                    "",
                    header,
                    failed_value,
                    failures,
                );
            }
        };
        if let Some(max_writers) = self.limits.max_writers() {
            while self.open >= max_writers && self.close_lru(outputs, failures)? {}
        }
        let writer = match self.sink.open(&name, window) {
            Ok(writer) => writer,
            Err(err) if self.drops_destination(&err) => {
                let failed = FailedDestination {
                    label: S::label(&name).into_owned(),
                    message: err.to_string(),
                };
                let FailedDestination { label, message } = &failed;
                self.fail_record(record, message, label, header, failed_value, failures)?;
                self.failed.insert(key.to_vec(), failed);
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        self.tick = self.tick.wrapping_add(1);
        let active = ActiveWriter {
            hash,
            key: key.to_vec(),
            window: window.to_vec(),
            name,
            writer: SyncWrapper::new(writer),
            buffered: 0,
            header: window_end_header(header)?,
            tick: self.tick,
        };
        let idx = match self.free_slots.pop() {
            Some(free) => {
                self.slots[free] = Some(active);
                free
            }
            None => {
                self.slots.push(Some(active));
                self.slots.len() - 1
            }
        };
        self.by_hash.entry(hash).or_default().push(idx);
        self.open += 1;
        self.last = Some(idx);
        self.write_at(idx, record, header, outputs, failures)
    }

    /// Sends `record` to the failures with `message` and `destination`, or fails the bundle
    /// when the write has no failure schema.
    pub fn fail_record(
        &self,
        record: Record<S>,
        message: &str,
        destination: &str,
        header: &WindowedHeader,
        failed_value: impl FnOnce(Record<S>) -> crate::Result<FieldValue>,
        failures: &mut Vec<HeldOutput<Row>>,
    ) -> crate::Result {
        let Some(schema) = &self.routed_errors else {
            return Err(crate::Error::msg(message));
        };
        failures.push(HeldOutput {
            value: routed_failure_row(schema, failed_value(record)?, message, destination)?,
            header: header.clone(),
        });
        Ok(())
    }

    /// Closes the open writers at bundle end, in the order of their last write.
    pub fn finish_bundle(
        &mut self,
        outputs: &mut Vec<HeldOutput<Output<S>>>,
        failures: &mut Vec<HeldOutput<Row>>,
    ) -> crate::Result {
        let mut closing: Vec<ActiveWriter<S>> = self.slots.drain(..).flatten().collect();
        self.free_slots.clear();
        self.by_hash.clear();
        self.last = None;
        self.open = 0;
        self.total_bytes = 0;
        closing.sort_unstable_by_key(|active| active.tick);
        closing
            .into_iter()
            .try_for_each(|active| self.close(active, outputs, failures))
    }

    fn drops_destination(&self, err: &crate::Error) -> bool {
        self.routed_errors.is_some()
            && self.destination_errors == DestinationErrors::ToFailures
            && is_destination_error(err)
    }

    fn hash(&self, key: &[u8], window: &[u8]) -> u64 {
        let mut hasher = self.hasher.build_hasher();
        hasher.write_usize(key.len());
        hasher.write(key);
        hasher.write(window);
        hasher.finish()
    }

    /// Finds the open writer of `key` and `window`. A hash can stand for more than one
    /// writer, so the index keeps every slot of a hash and the bytes decide.
    fn find_open(&self, hash: u64, key: &[u8], window: &[u8]) -> Option<usize> {
        self.by_hash.get(&hash)?.iter().copied().find(|&idx| {
            matches!(self.slots.get(idx), Some(Some(active))
                if active.key == key && active.window == window)
        })
    }

    fn write_at(
        &mut self,
        idx: usize,
        record: Record<S>,
        header: &WindowedHeader,
        outputs: &mut Vec<HeldOutput<Output<S>>>,
        failures: &mut Vec<HeldOutput<Row>>,
    ) -> crate::Result {
        self.tick = self.tick.wrapping_add(1);
        let mut rejected = Vec::new();
        let name = {
            let Some(Some(active)) = self.slots.get_mut(idx) else {
                return Err(crate::Error::msg("internal: routed write lost its writer"));
            };
            active.tick = self.tick;
            let writer = active.writer.get_mut();
            writer.write(record, &mut rejected)?;
            let buffered = writer.buffered_bytes();
            self.total_bytes = self.total_bytes - active.buffered + buffered;
            active.buffered = buffered;
            // The name is needed only to label a rejected record.
            (!rejected.is_empty()).then(|| Arc::clone(&active.name))
        };
        if let Some(name) = name {
            self.label_failures(&name, rejected, header, failures)?;
        }
        if let Some(max_bytes) = self.limits.max_bytes() {
            while self.total_bytes > max_bytes {
                match self.byte_limit_victim(idx) {
                    Some(victim) => self.remove(victim, outputs, failures)?,
                    // Only `idx` is open, so close it: the next record opens a new writer.
                    None => {
                        self.remove(idx, outputs, failures)?;
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// The writer to close above the byte limit, other than `keep`: the least recently used
    /// one that holds at least `min_close_bytes`, else the largest one.
    fn byte_limit_victim(&self, keep: usize) -> Option<usize> {
        let min_close_bytes = self.limits.min_close_bytes();
        let others = || {
            self.slots
                .iter()
                .enumerate()
                .filter(move |&(idx, _)| idx != keep)
                .filter_map(|(idx, slot)| slot.as_ref().map(|active| (idx, active)))
        };
        others()
            .filter(|(_, active)| active.buffered >= min_close_bytes)
            .min_by_key(|(_, active)| active.tick)
            .or_else(|| others().max_by_key(|(_, active)| active.buffered))
            .map(|(idx, _)| idx)
    }

    fn close_lru(
        &mut self,
        outputs: &mut Vec<HeldOutput<Output<S>>>,
        failures: &mut Vec<HeldOutput<Row>>,
    ) -> crate::Result<bool> {
        let oldest = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(idx, slot)| slot.as_ref().map(|active| (idx, active.tick)))
            .min_by_key(|&(_, tick)| tick)
            .map(|(idx, _)| idx);
        let Some(idx) = oldest else {
            return Ok(false);
        };
        self.remove(idx, outputs, failures)?;
        Ok(true)
    }

    fn remove(
        &mut self,
        idx: usize,
        outputs: &mut Vec<HeldOutput<Output<S>>>,
        failures: &mut Vec<HeldOutput<Row>>,
    ) -> crate::Result {
        let Some(active) = self.slots.get_mut(idx).and_then(Option::take) else {
            return Ok(());
        };
        if let Some(slots) = self.by_hash.get_mut(&active.hash) {
            slots.retain(|&slot| slot != idx);
            if slots.is_empty() {
                self.by_hash.remove(&active.hash);
            }
        }
        self.free_slots.push(idx);
        self.open -= 1;
        self.total_bytes -= active.buffered;
        if self.last == Some(idx) {
            self.last = None;
        }
        self.close(active, outputs, failures)
    }

    fn close(
        &self,
        active: ActiveWriter<S>,
        outputs: &mut Vec<HeldOutput<Output<S>>>,
        failures: &mut Vec<HeldOutput<Row>>,
    ) -> crate::Result {
        let ActiveWriter {
            name,
            writer,
            header,
            ..
        } = active;
        let mut rejected = Vec::new();
        let output = writer.into_inner().close(&mut rejected)?;
        self.label_failures(&name, rejected, &header, failures)?;
        if let Some(value) = output {
            outputs.push(HeldOutput { value, header });
        }
        Ok(())
    }

    fn label_failures(
        &self,
        name: &S::Name,
        rejected: Vec<Row>,
        header: &WindowedHeader,
        failures: &mut Vec<HeldOutput<Row>>,
    ) -> crate::Result {
        let label = S::label(name);
        rejected.into_iter().try_for_each(|row| {
            let value = match &self.routed_errors {
                Some(schema) => with_destination(schema, row, &label)?,
                None => row,
            };
            failures.push(HeldOutput {
                value,
                header: header.clone(),
            });
            Ok(())
        })
    }
}

/// How the write step emits a failure row.
pub trait FailureMode: 'static {
    /// The output element of the step for writer output `O`.
    type Out<O: DefaultCoder>: Outputs;

    /// Wraps a writer output.
    fn output<O: DefaultCoder>(value: O) -> Self::Out<O>;

    /// Wraps a failure row, or fails the bundle with it.
    fn failure<O: DefaultCoder>(row: Row) -> crate::Result<Self::Out<O>>;
}

/// The write step has a failures output: it emits `Result<Output, Row>`.
#[derive(Clone, Copy, Debug)]
pub enum Failures {}

impl FailureMode for Failures {
    type Out<O: DefaultCoder> = Result<O, Row>;

    fn output<O: DefaultCoder>(value: O) -> Self::Out<O> {
        Ok(value)
    }

    fn failure<O: DefaultCoder>(row: Row) -> crate::Result<Self::Out<O>> {
        Ok(Err(row))
    }
}

/// The write step has no failures output: a failure row fails the bundle.
#[derive(Clone, Copy, Debug)]
pub enum NoFailures {}

impl FailureMode for NoFailures {
    type Out<O: DefaultCoder> = O;

    fn output<O: DefaultCoder>(value: O) -> Self::Out<O> {
        value
    }

    fn failure<O: DefaultCoder>(row: Row) -> crate::Result<Self::Out<O>> {
        let message = row.get_string("error_message").ok().flatten().unwrap_or("");
        Err(crate::Error::msg(format!(
            "A record failed to write: {message}"
        )))
    }
}

/// The shared write step of a routed sink.
///
/// `M` is the input mode ([`Direct`](super::Direct) or [`Keyed`](super::Keyed)), and `F`
/// says if the step has a failures output.
pub struct WriteRouted<S: DestinationSink, M, F> {
    state: RoutedState<S>,
    route: Option<RouteKeyFn<Record<S>>>,
    failed_value: Option<FailedValueFn<Record<S>>>,
    key: Vec<u8>,
    _mode: PhantomData<fn(M, F)>,
}

impl<S: DestinationSink, M, F> Clone for WriteRouted<S, M, F> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            route: self.route.clone(),
            failed_value: self.failed_value.clone(),
            key: Vec::new(),
            _mode: PhantomData,
        }
    }
}

impl<S: DestinationSink, M> WriteRouted<S, M, NoFailures> {
    /// A step with no failures output. A failure fails the bundle.
    pub fn new(sink: Arc<S>, resolve: ResolveBytesFn<S::Name>) -> Self {
        Self {
            state: RoutedState::new(sink, resolve, None),
            route: None,
            failed_value: None,
            key: Vec::new(),
            _mode: PhantomData,
        }
    }
}

impl<S: DestinationSink, M> WriteRouted<S, M, Failures> {
    /// A step that emits failure rows of `routed_errors`, with `failed_value` as the
    /// `failed_row` of a rejected record.
    pub fn with_failures(
        sink: Arc<S>,
        resolve: ResolveBytesFn<S::Name>,
        routed_errors: Arc<Schema>,
        failed_value: FailedValueFn<Record<S>>,
    ) -> Self {
        Self {
            state: RoutedState::new(sink, resolve, Some(routed_errors)),
            route: None,
            failed_value: Some(failed_value),
            key: Vec::new(),
            _mode: PhantomData,
        }
    }

    /// Sets what a permanent error of one destination does.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.state = self.state.with_destination_errors(destination_errors);
        self
    }
}

impl<S: DestinationSink, F> WriteRouted<S, super::Direct, F> {
    /// Takes the route key of each element from `route`. Without it, every element has the
    /// empty key of a static write.
    pub fn with_route(mut self, route: RouteKeyFn<Record<S>>) -> Self {
        self.route = Some(route);
        self
    }
}

impl<S: DestinationSink, M: RoutingMode, F> WriteRouted<S, M, F> {
    /// Sets `route` when present. [`Keyed`](super::Keyed) steps ignore it and read the key of
    /// each pair.
    pub fn with_optional_route(mut self, route: Option<RouteKeyFn<Record<S>>>) -> Self {
        self.route = route;
        self
    }
}

impl<S, M, F> DoFn for WriteRouted<S, M, F>
where
    S: DestinationSink,
    Record<S>: DefaultCoder,
    M: RoutingMode,
    F: FailureMode,
{
    type In = Windowed<M::Input<Record<S>>>;
    type Out = F::Out<Output<S>>;

    fn start_bundle(&mut self) -> crate::Result {
        self.state.start_bundle();
        Ok(())
    }

    fn process_element(
        &mut self,
        Windowed { value: input, .. }: Self::In,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> crate::Result {
        let header = ctx.header();
        let (record, routed) = M::split(input, self.route.as_ref(), header, &mut self.key);
        let failed_value = |record| match &self.failed_value {
            Some(failed_value) => failed_value(record),
            None => Err(crate::Error::msg("the write has no failures output")),
        };
        let mut outputs = Vec::new();
        let mut failures = Vec::new();
        match routed {
            Ok(()) => self.state.process_record(
                &self.key,
                record,
                header,
                failed_value,
                &mut outputs,
                &mut failures,
            )?,
            // An error of the route key is about the element: it has no destination.
            Err(err) => self.state.fail_record(
                record,
                &err.to_string(),
                "",
                header,
                failed_value,
                &mut failures,
            )?,
        }
        outputs
            .into_iter()
            .try_for_each(|HeldOutput { value, header }| {
                ctx.output(F::output(value)).with_header(&header).emit()
            })?;
        failures
            .into_iter()
            .try_for_each(|HeldOutput { value, header }| {
                ctx.output(F::failure(value)?).with_header(&header).emit()
            })
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, Self::Out>) -> crate::Result {
        let mut outputs = Vec::new();
        let mut failures = Vec::new();
        self.state.finish_bundle(&mut outputs, &mut failures)?;
        outputs
            .into_iter()
            .try_for_each(|HeldOutput { value, header }| {
                ctx.output_with_header(F::output(value), &header).emit()
            })?;
        failures
            .into_iter()
            .try_for_each(|HeldOutput { value, header }| {
                ctx.output_with_header(F::failure(value)?, &header).emit()
            })
    }
}
