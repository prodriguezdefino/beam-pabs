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

//! [`WriteMutationsFn`] and [`BatchDispatcher`], managing concurrent in-flight `MutateRows`
//! tasks and error-output routing.

use std::sync::Arc;

use beam::Instant;
use beam::destinations::{DestinationErrors, routed_failure_row};
use beam::metrics::Lineage;
use beam::retry::RetryWaits;
use beam::runtime::InFlightWindow;
use beam::schema::{FieldValue, Row, RowElement, Schema};
use beam::transforms::{BundleWindows, DoFn, FinishBundleContext, ProcessContext};
use beam::windowing::{BoundedWindow, GlobalWindow};
use tokio::task::JoinError;

use super::batch::{BatchBuffer, BatchRequest};
use super::decode::{MutationInputKind, decode_mutation_row, entry_to_row};
use super::mutate::{FlowGate, MutateCall, MutateOutcome, mutate_batch_with_retry};
use super::options::WriteOptions;
use crate::bigtable::METRICS;
use crate::bigtable::client::BigtableClient;
use crate::bigtable::target::WriteTarget;
use crate::runtime::{block_on_async, client_runtime};

/// The window of every element of the write: it rewindows its input into the global window.
const GLOBAL: BoundedWindow = BoundedWindow::Global(GlobalWindow);

/// How a write builds the failure row of an entry that Bigtable rejects.
#[derive(Clone)]
pub(super) enum FailureRows {
    /// Rows of [`write_failure_schema`](super::write_failure_schema).
    Static(Arc<Schema>),
    /// Rows of the routed failure schema, with `destination` set to the target.
    Routed {
        schema: Arc<Schema>,
        destination_errors: DestinationErrors,
    },
}

impl FailureRows {
    const fn destination_errors(&self) -> DestinationErrors {
        match self {
            Self::Static(_) => DestinationErrors::Fail,
            Self::Routed {
                destination_errors, ..
            } => *destination_errors,
        }
    }
}

pub(super) struct BatchDispatcher {
    options: Arc<WriteOptions>,
    kind: MutationInputKind,
    input_schema: Arc<Schema>,
    failures: FailureRows,
    client: Option<Arc<BigtableClient>>,
    pub(super) in_flight: InFlightWindow<Arc<WriteTarget>, MutateOutcome>,
    /// The retry and throttling waits of all batches of this instance. Waits that overlap
    /// count once.
    waits: Arc<RetryWaits>,
    gate: Arc<FlowGate>,
    windows: BundleWindows,
}

impl BatchDispatcher {
    pub(super) fn new(
        options: Arc<WriteOptions>,
        kind: MutationInputKind,
        input_schema: Arc<Schema>,
        failures: FailureRows,
        client: Option<Arc<BigtableClient>>,
    ) -> Self {
        let in_flight =
            InFlightWindow::new(options.max_in_flight_requests, options.max_in_flight_bytes);
        Self {
            options,
            kind,
            input_schema,
            failures,
            client,
            in_flight,
            waits: Arc::new(RetryWaits::default()),
            gate: Arc::new(FlowGate::new()),
            windows: BundleWindows::new(),
        }
    }

    fn cloned(&self) -> Self {
        Self::new(
            Arc::clone(&self.options),
            self.kind,
            Arc::clone(&self.input_schema),
            self.failures.clone(),
            self.client.clone(),
        )
    }

    pub(super) fn record_timestamp(&mut self, timestamp: Instant) {
        self.windows.add(GLOBAL, timestamp);
    }

    pub(super) fn emit_rejected(
        &mut self,
        ctx: &mut FinishBundleContext<'_, Row>,
        rejected: Vec<Row>,
    ) -> beam::Result {
        let timestamp = self
            .windows
            .take(&GLOBAL)
            .unwrap_or(Instant::END_OF_GLOBAL_WINDOW);
        rejected
            .into_iter()
            .try_for_each(|err_row| ctx.emit(err_row, GLOBAL, timestamp))
    }

    fn connect_client(&mut self) -> beam::Result<Arc<BigtableClient>> {
        if let Some(client) = &self.client {
            return Ok(Arc::clone(client));
        }
        let created = block_on_async(BigtableClient::connect(self.options.endpoint.as_deref()))?;
        let arc = Arc::new(created);
        self.client = Some(Arc::clone(&arc));
        Ok(arc)
    }

    pub(super) fn spawn_batch(
        &mut self,
        target: Arc<WriteTarget>,
        batch: BatchRequest,
        rejected: &mut Vec<Row>,
    ) -> beam::Result {
        let call = MutateCall {
            client: self.connect_client()?,
            options: Arc::clone(&self.options),
            mutates: target.api_request("MutateRows"),
            target: Arc::clone(&target),
            destination_errors: self.failures.destination_errors(),
        };
        let bytes = batch.total_bytes;
        let entries = batch.entries;

        let handle = client_runtime()?.handle();
        let (gate, waits) = (Arc::clone(&self.gate), Arc::clone(&self.waits));
        self.in_flight.spawn(handle, target, bytes, async move {
            gate.pass(&waits).await;
            mutate_batch_with_retry(&call, entries, &gate, &waits).await
        });

        self.drain(false, rejected)
    }

    pub(super) fn drain_all(&mut self, rejected: &mut Vec<Row>) -> beam::Result {
        self.drain(true, rejected)
    }

    fn drain(&mut self, all: bool, rejected: &mut Vec<Row>) -> beam::Result {
        let Self {
            kind,
            input_schema,
            failures,
            in_flight,
            waits,
            ..
        } = self;
        let handle = |batch_target: Arc<WriteTarget>, result: Result<MutateOutcome, JoinError>| {
            waits.record(METRICS);
            Self::handle_completed(
                *kind,
                input_schema,
                failures,
                &batch_target,
                result,
                rejected,
            )
        };
        let drained = if all {
            in_flight.drain_all(handle)
        } else {
            in_flight.drain_while_full(handle)
        };
        if drained.is_err() {
            in_flight.clear();
        }
        drained
    }

    fn handle_completed(
        kind: MutationInputKind,
        input_schema: &Arc<Schema>,
        failures: &FailureRows,
        target: &WriteTarget,
        result: Result<MutateOutcome, JoinError>,
        rejected: &mut Vec<Row>,
    ) -> beam::Result {
        let rejected_entries = MutateOutcome::settle(result)?;
        if rejected_entries.is_empty() {
            return Ok(());
        }
        let destination = match failures {
            FailureRows::Static(_) => String::new(),
            FailureRows::Routed { .. } => target.resource_name(),
        };
        rejected_entries
            .into_iter()
            .try_for_each(|(entry, status)| {
                let msg = format!(
                    "Bigtable rejected mutation with code {}: {}",
                    status.code, status.message
                );
                let err_row = match failures {
                    FailureRows::Static(schema) => {
                        entry.into_error_row(kind, input_schema, schema, msg)?
                    }
                    FailureRows::Routed { schema, .. } => {
                        let failed_row =
                            FieldValue::Row(entry_to_row(entry.entry, kind, input_schema)?);
                        routed_failure_row(schema, failed_row, msg, destination.as_str())?
                    }
                };
                rejected.push(err_row);
                Ok(())
            })
    }
}

/// `DoFn` that batches incoming [`RowElement`]s per bundle, sends concurrent `MutateRows`
/// RPCs on [`client_runtime`], retries transient partial row failures, and emits permanently
/// rejected rows with [`write_failure_schema`](super::write_failure_schema).
pub struct WriteMutationsFn {
    target: Arc<WriteTarget>,
    err_schema: Arc<Schema>,
    buffer: BatchBuffer,
    dispatcher: BatchDispatcher,
    wrote_in_bundle: bool,
}

impl Clone for WriteMutationsFn {
    fn clone(&self) -> Self {
        Self {
            target: Arc::clone(&self.target),
            err_schema: Arc::clone(&self.err_schema),
            buffer: BatchBuffer::new(
                self.dispatcher.options.max_elements_per_batch,
                self.dispatcher.options.max_bytes_per_batch,
            ),
            dispatcher: self.dispatcher.cloned(),
            wrote_in_bundle: false,
        }
    }
}

impl WriteMutationsFn {
    pub fn new(
        options: Arc<WriteOptions>,
        kind: MutationInputKind,
        input_schema: Arc<Schema>,
        err_schema: Arc<Schema>,
        client: Option<Arc<BigtableClient>>,
    ) -> Self {
        let target = Arc::new(options.target.clone());
        let buffer = BatchBuffer::new(options.max_elements_per_batch, options.max_bytes_per_batch);
        let failures = FailureRows::Static(Arc::clone(&err_schema));
        let dispatcher = BatchDispatcher::new(options, kind, input_schema, failures, client);
        Self {
            target,
            err_schema,
            buffer,
            dispatcher,
            wrote_in_bundle: false,
        }
    }
}

impl DoFn for WriteMutationsFn {
    type In = RowElement;
    type Out = Row;

    fn process_element(
        &mut self,
        element: RowElement,
        ctx: &mut ProcessContext<'_, Row>,
    ) -> beam::Result {
        self.wrote_in_bundle = true;
        self.dispatcher.record_timestamp(ctx.timestamp());
        let decoded = decode_mutation_row(
            element,
            self.dispatcher.kind,
            &self.dispatcher.input_schema,
            &self.err_schema,
        )?;
        let pending = match decoded {
            Ok(entry) => entry,
            Err(err_row) => {
                return ctx.emit(err_row);
            }
        };

        let mut flushed = self.buffer.push(pending);
        if flushed.is_none() && self.buffer.is_ready() {
            flushed = self.buffer.flush();
        }

        if let Some(batch) = flushed {
            let mut rejected = Vec::new();
            self.dispatcher
                .spawn_batch(Arc::clone(&self.target), batch, &mut rejected)?;
            for err_row in rejected {
                ctx.emit(err_row)?;
            }
        }
        Ok(())
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, Row>) -> beam::Result {
        let wrote = std::mem::take(&mut self.wrote_in_bundle);
        let mut rejected = Vec::new();
        if let Some(batch) = self.buffer.flush() {
            self.dispatcher
                .spawn_batch(Arc::clone(&self.target), batch, &mut rejected)?;
        }
        self.dispatcher.drain_all(&mut rejected)?;
        if wrote {
            Lineage::sinks().add(METRICS, self.target.lineage_segments());
        }
        self.dispatcher.emit_rejected(ctx, rejected)
    }

    fn teardown(&mut self) -> beam::Result {
        self.dispatcher.in_flight.clear();
        Ok(())
    }
}
