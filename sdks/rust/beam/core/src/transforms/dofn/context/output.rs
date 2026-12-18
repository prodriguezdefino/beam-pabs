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

//! Output emission from a `DoFn`. [`OutputBuilder`] overrides fields for one element.

use std::time::Duration;

use super::ProcessContext;
use crate::Instant;
use crate::coders::{CausedByDrain, ElementMetadata, PaneInfo, ValueKind, WindowedHeader};
use crate::schema::RowElement;
use crate::transforms::dofn::outputs::{Emitter, Outputs};

impl<'a, T: Outputs> ProcessContext<'a, T> {
    /// Emits `value` with the timestamp, window and pane of the current element.
    pub fn emit(&mut self, value: T) -> crate::Result {
        check_default_timestamp(self.header, self.allowed_timestamp_skew)?;
        let header = (!self.header.is_empty()).then_some(self.header);
        value
            .emit_to(Emitter::new(self.sink, header))
            .map_err(crate::Error::msg)
    }

    pub fn emit_all<I: IntoIterator<Item = T>>(&mut self, values: I) -> crate::Result {
        values.into_iter().try_for_each(|v| self.emit(v))
    }

    /// Starts an output element whose timestamp, pane or metadata can change.
    /// `ctx.output(v).emit()` is the same as `ctx.emit(v)`.
    pub fn output(&mut self, value: T) -> OutputBuilder<'_, 'a, T> {
        OutputBuilder::new(self, value)
    }
}

impl ProcessContext<'_, RowElement> {
    /// Emits `count` `beam:coder:row:v1`-encoded rows by appending each row into the buffer
    /// provided to `write_row`.
    #[doc(hidden)]
    pub fn emit_encoded_batch(
        &mut self,
        count: usize,
        mut write_row: impl FnMut(usize, &mut Vec<u8>) -> Result<(), String>,
    ) -> crate::Result {
        if count == 0 {
            return Ok(());
        }
        check_default_timestamp(self.header, self.allowed_timestamp_skew)?;
        let header = (!self.header.is_empty()).then_some(self.header);
        self.sink
            .push_encoded_batch(header, count, &mut write_row)
            .map_err(crate::Error::msg)
    }
}

/// An output element under construction. Unset fields come from the current element.
///
/// Only [`emit`](Self::emit) sends the element. A builder that is dropped sends nothing, so
/// the compiler warns about it:
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// # use beam_core as beam;
/// fn lost(ctx: &mut beam::transforms::ProcessContext<'_, i64>) {
///     ctx.output(1);
/// }
/// ```
///
/// With `emit`, the function compiles:
///
/// ```
/// #![deny(unused_must_use)]
/// # use beam_core as beam;
/// fn sent(ctx: &mut beam::transforms::ProcessContext<'_, i64>) -> beam::Result {
///     ctx.output(1).emit()
/// }
/// ```
#[must_use = "call `emit` to send the element"]
pub struct OutputBuilder<'ctx, 'a, T> {
    ctx: &'ctx mut ProcessContext<'a, T>,
    value: T,
    header: Option<&'ctx WindowedHeader>,
    timestamp: Option<Instant>,
    pane: Option<PaneInfo>,
    metadata: Option<ElementMetadata>,
    drain: Option<CausedByDrain>,
    value_kind: Option<ValueKind>,
    trace: Option<(String, Option<String>)>,
}

impl<'ctx, 'a, T> OutputBuilder<'ctx, 'a, T> {
    fn new(ctx: &'ctx mut ProcessContext<'a, T>, value: T) -> Self {
        Self {
            ctx,
            value,
            header: None,
            timestamp: None,
            pane: None,
            metadata: None,
            drain: None,
            value_kind: None,
            trace: None,
        }
    }

    /// Overrides the event timestamp.
    ///
    /// `emit` fails if `timestamp` is outside [`Instant::MIN`]..=[`Instant::MAX`]. Without
    /// [`with_header`](Self::with_header), `emit` also rejects timestamps earlier than the
    /// current element or timer minus [`DoFn::allowed_timestamp_skew`](crate::transforms::DoFn::allowed_timestamp_skew).
    pub fn at(mut self, timestamp: Instant) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// Uses `header` as the base instead of the header of the current element.
    pub fn with_header(mut self, header: &'ctx WindowedHeader) -> Self {
        self.header = Some(header);
        self
    }

    /// Overrides the trigger firing that the element belongs to.
    pub fn with_pane(mut self, pane: PaneInfo) -> Self {
        self.pane = Some(pane);
        self
    }

    /// Marks the element as produced by a drain, or not.
    pub fn with_drain(mut self, drain: CausedByDrain) -> Self {
        self.drain = Some(drain);
        self
    }

    /// Sets the change-data-capture operation the element represents.
    pub fn with_value_kind(mut self, value_kind: ValueKind) -> Self {
        self.value_kind = Some(value_kind);
        self
    }

    /// Attaches a W3C trace context to the element.
    pub fn with_trace(
        mut self,
        traceparent: impl Into<String>,
        tracestate: Option<String>,
    ) -> Self {
        self.trace = Some((traceparent.into(), tracestate));
        self
    }

    /// Replaces all element metadata, clearing earlier field-level metadata overrides.
    pub fn with_metadata(mut self, metadata: ElementMetadata) -> Self {
        self.metadata = Some(metadata);
        self.drain = None;
        self.value_kind = None;
        self.trace = None;
        self
    }
}

impl<T: Outputs> OutputBuilder<'_, '_, T> {
    pub fn emit(self) -> crate::Result {
        let has_metadata_override = self.metadata.is_some()
            || self.drain.is_some()
            || self.value_kind.is_some()
            || self.trace.is_some();
        let overridden = self.timestamp.is_some() || self.pane.is_some() || has_metadata_override;
        if !overridden {
            return match self.header {
                Some(header) => {
                    check_default_timestamp(header, Duration::ZERO)?;
                    Ok(self
                        .value
                        .emit_to(Emitter::new(self.ctx.sink, Some(header)))?)
                }
                None => self.ctx.emit(self.value),
            };
        }
        let Self {
            ctx,
            value,
            header,
            timestamp,
            pane,
            metadata,
            drain,
            value_kind,
            trace,
        } = self;
        match (timestamp, header) {
            (Some(timestamp), None) => {
                check_timestamp(timestamp, ctx.header, ctx.allowed_timestamp_skew)?;
            }
            (None, None) => {
                check_default_timestamp(ctx.header, ctx.allowed_timestamp_skew)?;
            }
            // A stored header has no current element for skew, so check only Instant bounds.
            (Some(timestamp), Some(_)) => {
                check_timestamp(timestamp, WindowedHeader::EMPTY, Duration::ZERO)?;
            }
            (None, Some(header)) => {
                check_default_timestamp(header, Duration::ZERO)?;
            }
        }
        let base = header.unwrap_or(ctx.header);
        let mut resolved_metadata = metadata.unwrap_or_else(|| base.metadata());
        if let Some(drain) = drain {
            resolved_metadata.drain = drain;
        }
        if let Some(value_kind) = value_kind {
            resolved_metadata.value_kind = value_kind;
        }
        if let Some((traceparent, tracestate)) = trace {
            resolved_metadata.traceparent = Some(traceparent);
            resolved_metadata.tracestate = tracestate;
        }
        let rebuilt = base.rebuilt(
            timestamp.map_or_else(|| base.timestamp_millis(), Instant::as_millis),
            pane.unwrap_or_else(|| base.pane()),
            &resolved_metadata,
        );
        Ok(value.emit_to(Emitter::new(ctx.sink, Some(&rebuilt)))?)
    }
}

/// Rejects a default timestamp outside [`Instant::MIN`]..=[`Instant::MAX`], such as the
/// sentinel hold of a [`Timer::without_hold`](super::Timer::without_hold) timer.
fn check_default_timestamp(current: &WindowedHeader, skew: Duration) -> crate::Result {
    if !current.is_empty() {
        let timestamp = Instant::from_millis(current.timestamp_millis());
        if !(Instant::MIN..=Instant::MAX).contains(&timestamp) {
            return check_timestamp(timestamp, current, skew);
        }
    }
    Ok(())
}

/// Fails if `output` is before the timestamp of `current` minus `skew`, before
/// [`Instant::MIN`], or after [`Instant::MAX`]. An empty `current` checks only the
/// [`Instant`] bounds.
fn check_timestamp(output: Instant, current: &WindowedHeader, skew: Duration) -> crate::Result {
    let input = (!current.is_empty()).then(|| Instant::from_millis(current.timestamp_millis()));
    let min = input.map_or(Instant::MIN, |input| (input - skew).max(Instant::MIN));
    if (min..=Instant::MAX).contains(&output) {
        return Ok(());
    }
    let input = input.map_or_else(|| "none".to_string(), |input| input.to_string());
    Err(crate::Error::msg(format!(
        "Cannot output with timestamp {output}. An output timestamp must not be earlier than \
         the timestamp of the current input or timer ({input}) minus the allowed timestamp \
         skew ({skew:?}), not earlier than {}, and not later than {}. To raise the skew, \
         implement `allowed_timestamp_skew` on the function.",
        Instant::MIN,
        Instant::MAX
    )))
}
