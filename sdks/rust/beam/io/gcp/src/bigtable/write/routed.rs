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

//! The routed write `DoFn`: one batch buffer for each target, and one in-flight window.

use std::borrow::Cow;
use std::marker::PhantomData;
use std::sync::Arc;

use beam::Instant;
use beam::coders::DefaultCoder;
use beam::destinations::{
    DestinationErrors, DestinationSink, DestinationWriter, HeldOutput, ResolveBytesFn, RouteKeyFn,
    RoutedState, RoutingMode, WriterLimits, failure_schema,
};
use beam::metrics::Lineage;
use beam::schema::{FieldType, FieldValue, Row, RowElement, Schema};
use beam::transforms::{DoFn, FinishBundleContext, ProcessContext, Windowed};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use super::batch::{BatchBuffer, BatchRequest};
use super::decode::{MutationInputKind, decode_mutation_row};
use super::options::WriteOptions;
use super::writer::{BatchDispatcher, FailureRows, GLOBAL};
use crate::bigtable::METRICS;
use crate::bigtable::client::BigtableClient;
use crate::bigtable::target::WriteTarget;

/// Converts a record of a routed write into the mutation row that the decoders read.
pub(super) type ToElementFn<R> = fn(R) -> beam::Result<RowElement>;

/// The settings of a routed write that all `DoFn` copies share.
pub(super) struct RoutedWrite<R> {
    pub(super) options: Arc<WriteOptions>,
    pub(super) kind: MutationInputKind,
    pub(super) input_schema: Arc<Schema>,
    pub(super) routed_errors: Arc<Schema>,
    pub(super) destination_errors: DestinationErrors,
    pub(super) client: Option<Arc<BigtableClient>>,
    pub(super) resolve: ResolveBytesFn<WriteTarget>,
    /// The key function of a `Direct` write, or `None` for a keyed input.
    pub(super) route: Option<RouteKeyFn<R>>,
    pub(super) to_element: ToElementFn<R>,
}

/// A full batch of one target of a routed write.
type ReadyBatch = (Arc<WriteTarget>, BatchRequest);

/// The sink of a routed write: it opens one [`TargetWriter`] for each target.
///
/// The in-flight window stays in the `DoFn`: a writer cannot reach the sink, and a shared
/// window needs a lock across the blocking drain. So a writer sends its full batches to
/// the `DoFn`.
struct BigtableSink<R> {
    options: Arc<WriteOptions>,
    kind: MutationInputKind,
    input_schema: Arc<Schema>,
    decode_errors: Arc<Schema>,
    to_element: ToElementFn<R>,
    batches: UnboundedSender<ReadyBatch>,
}

impl<R: 'static> DestinationSink for BigtableSink<R> {
    type Name = WriteTarget;
    type Writer = TargetWriter<R>;

    fn open(&self, name: &WriteTarget, _window: &[u8]) -> beam::Result<TargetWriter<R>> {
        let Self {
            options,
            kind,
            input_schema,
            decode_errors,
            to_element,
            batches,
        } = self;
        Ok(TargetWriter {
            target: Arc::new(name.clone()),
            buffer: BatchBuffer::new(options.max_elements_per_batch, options.max_bytes_per_batch),
            kind: *kind,
            input_schema: Arc::clone(input_schema),
            decode_errors: Arc::clone(decode_errors),
            to_element: *to_element,
            batches: batches.clone(),
        })
    }

    fn label(name: &WriteTarget) -> Cow<'_, str> {
        Cow::Owned(name.resource_name())
    }

    /// All targets together buffer at most one batch of bytes, as the static write does.
    fn limits(&self) -> WriterLimits {
        WriterLimits::new().with_max_bytes(self.options.max_bytes_per_batch)
    }

    fn lineage(&self, name: &WriteTarget) {
        Lineage::sinks().add(METRICS, name.lineage_segments());
    }
}

/// The batch buffer of one target of a routed write.
struct TargetWriter<R> {
    target: Arc<WriteTarget>,
    buffer: BatchBuffer,
    kind: MutationInputKind,
    input_schema: Arc<Schema>,
    /// The schema of a row that does not decode, before the routed write adds `destination`.
    decode_errors: Arc<Schema>,
    to_element: ToElementFn<R>,
    batches: UnboundedSender<ReadyBatch>,
}

impl<R> TargetWriter<R> {
    fn send(&self, batch: BatchRequest) -> beam::Result {
        self.batches
            .send((Arc::clone(&self.target), batch))
            .map_err(|_| beam::Error::msg("the Bigtable write step stopped"))
    }
}

impl<R: 'static> DestinationWriter for TargetWriter<R> {
    type Record = R;
    type Output = ();

    fn write(&mut self, record: R, failures: &mut Vec<Row>) -> beam::Result {
        let element = (self.to_element)(record)?;
        let decoded =
            decode_mutation_row(element, self.kind, &self.input_schema, &self.decode_errors)?;
        let pending = match decoded {
            Ok(pending) => pending,
            Err(failure) => {
                failures.push(failure);
                return Ok(());
            }
        };
        let mut flushed = self.buffer.push(pending);
        if flushed.is_none() && self.buffer.is_ready() {
            flushed = self.buffer.flush();
        }
        flushed.map_or(Ok(()), |batch| self.send(batch))
    }

    fn buffered_bytes(&self) -> usize {
        self.buffer.buffered_bytes()
    }

    fn close(mut self, _failures: &mut Vec<Row>) -> beam::Result<Option<()>> {
        self.buffer
            .flush()
            .map_or(Ok(()), |batch| self.send(batch))?;
        Ok(None)
    }
}

/// `DoFn` of a routed write. [`RoutedState`] keeps one [`TargetWriter`] for each target, and
/// the in-flight window of this copy sends the batches of all targets.
pub(super) struct WriteRoutedMutationsFn<R: 'static, M> {
    write: Arc<RoutedWrite<R>>,
    dispatcher: BatchDispatcher,
    state: RoutedState<BigtableSink<R>>,
    /// A tokio receiver, because a `DoFn` is `Sync` and a `std` receiver is not.
    batches: UnboundedReceiver<ReadyBatch>,
    key: Vec<u8>,
    _mode: PhantomData<fn(M)>,
}

impl<R: 'static, M> Clone for WriteRoutedMutationsFn<R, M> {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(&self.write))
    }
}

impl<R: 'static, M> WriteRoutedMutationsFn<R, M> {
    pub(super) fn new(write: Arc<RoutedWrite<R>>) -> Self {
        let RoutedWrite {
            options,
            kind,
            input_schema,
            routed_errors,
            destination_errors,
            client,
            resolve,
            to_element,
            ..
        } = &*write;
        let (sender, batches) = unbounded_channel();
        let sink = BigtableSink {
            options: Arc::clone(options),
            kind: *kind,
            input_schema: Arc::clone(input_schema),
            decode_errors: Arc::new(failure_schema(FieldType::row(Arc::clone(input_schema)))),
            to_element: *to_element,
            batches: sender,
        };
        let state = RoutedState::new(
            Arc::new(sink),
            Arc::clone(resolve),
            Some(Arc::clone(routed_errors)),
        )
        .with_destination_errors(*destination_errors);
        let failures = FailureRows::Routed {
            schema: Arc::clone(routed_errors),
            destination_errors: *destination_errors,
        };
        let dispatcher = BatchDispatcher::new(
            Arc::clone(options),
            *kind,
            Arc::clone(input_schema),
            failures,
            client.clone(),
        );
        Self {
            write,
            dispatcher,
            state,
            batches,
            key: Vec::new(),
            _mode: PhantomData,
        }
    }

    /// Starts the batches that the writers filled.
    fn spawn_ready(&mut self, rejected: &mut Vec<Row>) -> beam::Result {
        while let Ok((target, batch)) = self.batches.try_recv() {
            self.dispatcher.spawn_batch(target, batch, rejected)?;
        }
        Ok(())
    }
}

impl<R: DefaultCoder, M: RoutingMode> DoFn for WriteRoutedMutationsFn<R, M> {
    type In = Windowed<M::Input<R>>;
    type Out = Row;

    fn start_bundle(&mut self) -> beam::Result {
        // A failed bundle can leave full batches in the channel. They belong to that bundle.
        while self.batches.try_recv().is_ok() {}
        self.state.start_bundle();
        Ok(())
    }

    fn process_element(
        &mut self,
        Windowed { value: input, .. }: Self::In,
        ctx: &mut ProcessContext<'_, Row>,
    ) -> beam::Result {
        self.dispatcher.windows.add(GLOBAL, ctx.timestamp());
        let header = ctx.header();
        let RoutedWrite {
            input_schema,
            route,
            to_element,
            ..
        } = &*self.write;
        let (record, routed) = M::split(input, route.as_ref(), header, &mut self.key);
        let failed_value = |record: R| -> beam::Result<FieldValue> {
            Ok(FieldValue::Row(to_element(record)?.into_row(input_schema)?))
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
        let mut rejected = Vec::new();
        self.spawn_ready(&mut rejected)?;
        failures
            .into_iter()
            .try_for_each(|HeldOutput { value, header }| {
                ctx.output(value).with_header(&header).emit()
            })?;
        rejected.into_iter().try_for_each(|row| ctx.emit(row))
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, Row>) -> beam::Result {
        let mut outputs = Vec::new();
        let mut failures = Vec::new();
        self.state.finish_bundle(&mut outputs, &mut failures)?;
        let mut rejected = Vec::new();
        self.spawn_ready(&mut rejected)?;
        self.dispatcher.drain_all(&mut rejected)?;
        failures
            .into_iter()
            .try_for_each(|HeldOutput { value, header }| {
                ctx.output_with_header(value, &header).emit()
            })?;
        let timestamp = self
            .dispatcher
            .windows
            .take(&GLOBAL)
            .unwrap_or(Instant::END_OF_GLOBAL_WINDOW);
        rejected
            .into_iter()
            .try_for_each(|err_row| ctx.emit(err_row, GLOBAL, timestamp))
    }

    fn teardown(&mut self) -> beam::Result {
        self.dispatcher.in_flight.clear();
        Ok(())
    }
}
