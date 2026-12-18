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

//! Byte-level execution interfaces. Public through [`crate::internals`].

use std::sync::Arc;

use crate::coders::{DefaultCoder, WindowedHeader};
use crate::transforms::dofn::HandlerContext;

/// Appends one encoded element at `index` into `buf` during [`ElementSink::push_encoded_batch`].
#[doc(hidden)]
pub type EncodedElementWriter<'a> = &'a mut dyn FnMut(usize, &mut Vec<u8>) -> Result<(), String>;

/// Receives encoded output elements as a handler produces them, so a runner can stream outputs
/// to the next operator without buffering the stage. `Vec<Vec<u8>>` collects all outputs.
pub trait ElementSink {
    /// Accepts one encoded element for the main output.
    fn push(&mut self, element: Vec<u8>) -> Result<(), String>;

    /// Accepts one encoded element slice for the main output.
    fn push_bytes(&mut self, element: &[u8]) -> Result<(), String> {
        self.push(element.to_vec())
    }

    /// Accepts one encoded element for output `tag`.
    fn push_tagged(&mut self, tag: &str, element: Vec<u8>) -> Result<(), String> {
        let _ = tag;
        self.push(element)
    }

    /// Accepts one encoded element with an explicit windowed-value header.
    fn push_windowed(&mut self, header: &WindowedHeader, element: Vec<u8>) -> Result<(), String> {
        let _ = header;
        self.push(element)
    }

    /// Accepts one encoded element slice with an explicit header.
    fn push_windowed_bytes(
        &mut self,
        header: &WindowedHeader,
        element: &[u8],
    ) -> Result<(), String> {
        self.push_windowed(header, element.to_vec())
    }

    /// Accepts one encoded element for output `tag` with an explicit header.
    fn push_tagged_windowed(
        &mut self,
        tag: &str,
        header: &WindowedHeader,
        element: Vec<u8>,
    ) -> Result<(), String> {
        let _ = header;
        self.push_tagged(tag, element)
    }

    /// Accepts one element by value; `tag` and `header` are as in the `push_*` methods. A sink
    /// that feeds a fused operator of the same type can [`TypedElement::take`] the value and skip
    /// the encode and decode. The default implementation encodes the value.
    fn push_value(
        &mut self,
        tag: Option<&str>,
        header: Option<&WindowedHeader>,
        element: TypedElement<'_>,
    ) -> Result<(), String> {
        let encoded = element.encode()?;
        match (tag, header) {
            (None, None) => self.push(encoded),
            (Some(tag), None) => self.push_tagged(tag, encoded),
            (None, Some(header)) => self.push_windowed(header, encoded),
            (Some(tag), Some(header)) => self.push_tagged_windowed(tag, header, encoded),
        }
    }

    /// Accepts one element by value for output `tag`, with its position `index` in the
    /// transform's sorted output tags. The default calls [`push_value`](Self::push_value).
    fn push_indexed_value(
        &mut self,
        index: usize,
        tag: &str,
        header: Option<&WindowedHeader>,
        element: TypedElement<'_>,
    ) -> Result<(), String> {
        let _ = index;
        self.push_value(Some(tag), header, element)
    }

    /// Accepts `count` encoded elements for the main output, calling `write_element` to append
    /// each element directly into a destination buffer.
    ///
    /// The default implementation reuses one scratch buffer and forwards each element through
    /// [`push_bytes`](Self::push_bytes) or [`push_windowed_bytes`](Self::push_windowed_bytes).
    #[doc(hidden)]
    fn push_encoded_batch(
        &mut self,
        header: Option<&WindowedHeader>,
        count: usize,
        write_element: EncodedElementWriter<'_>,
    ) -> Result<(), String> {
        if count == 0 {
            return Ok(());
        }
        let mut scratch = Vec::new();
        for index in 0..count {
            scratch.clear();
            write_element(index, &mut scratch)?;
            match header {
                Some(header) => self.push_windowed_bytes(header, &scratch)?,
                None => self.push_bytes(&scratch)?,
            }
        }
        Ok(())
    }

    /// Flushes buffered outbound elements to the runner before a blocking wait. The default
    /// does nothing.
    fn flush(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// A type-erased output element passed by value through [`ElementSink::push_value`]. A consumer
/// that expects exactly `T` can [`take`](Self::take) it; others [`encode`](Self::encode) it.
pub struct TypedElement<'v> {
    slot: &'v mut dyn std::any::Any,
    encode: fn(&dyn std::any::Any, &mut Vec<u8>) -> Result<(), String>,
}

impl<'v> TypedElement<'v> {
    /// Wraps a filled slot.
    pub fn new<T: DefaultCoder>(slot: &'v mut Option<T>) -> Self {
        Self {
            slot,
            encode: encode_slot::<T>,
        }
    }

    /// Takes the value if it is a `T`; `None` if the type differs or the value was already taken.
    pub fn take<T: 'static>(&mut self) -> Option<T> {
        self.slot.downcast_mut::<Option<T>>()?.take()
    }

    /// Takes the value as a `T`: a value of type `T`, or a value of another type that converts
    /// into `T` with no encode (see `take_converted`). `None` leaves the value for
    /// [`encode`](Self::encode).
    pub fn take_fused<T: 'static>(&mut self) -> Option<T> {
        self.take::<T>()
            .or_else(|| take_converted::<T>(&mut *self.slot))
    }

    /// Encodes the value with its default coder. Returns an error if the value was already taken.
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        let mut buf = Vec::new();
        self.encode_into(&mut buf)?;
        Ok(buf)
    }

    /// Clears `buf` and encodes the value into it. Returns an error if the value was already taken.
    pub fn encode_into(&self, buf: &mut Vec<u8>) -> Result<(), String> {
        buf.clear();
        self.encode_append(buf)
    }

    /// Appends the encoded value to `buf` without clearing it. Returns an error if the value was
    /// already taken.
    pub fn encode_append(&self, buf: &mut Vec<u8>) -> Result<(), String> {
        (self.encode)(&*self.slot, buf)
    }
}

impl std::fmt::Debug for TypedElement<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedElement").finish_non_exhaustive()
    }
}

/// Takes the value of `slot`, an `Option` of the type of the step before, as a `T` of another
/// type, for the pairs that convert with no encode:
///
/// - A [`Row`] into a [`RowElement::Row`], so a step that reads row coder bytes, such as a
///   writer that converts rows into Arrow, also takes the rows of a fused Rust step.
/// - A [`RowElement::Row`] into its [`Row`]. A [`RowElement::Encoded`] stays in the slot,
///   because only the schema decodes it: the consumer takes the byte path.
///
/// Other pairs return `None`, and the consumer decodes the encoded value.
///
/// A generic form can cover more types: a conversion trait for each pair, for example
/// `FusedFrom<U>` with `fn fused_from(value: U) -> Self`, which a type implements for each
/// type that it takes with no encode, and a table of these conversions that the harness looks
/// up by the two type ids. `#[derive(BeamRow)]` types could then take a fused `Row` and give
/// one, and a consumer of Arrow batches could take rows. This function holds only the two row
/// pairs until more types need it.
fn take_converted<T: 'static>(slot: &mut dyn std::any::Any) -> Option<T> {
    use crate::schema::{Row, RowElement};
    use std::any::TypeId;

    let target = TypeId::of::<T>();
    if target == TypeId::of::<RowElement>() {
        let row = slot.downcast_mut::<Option<Row>>()?.take()?;
        return as_target(RowElement::Row(row));
    }
    if target == TypeId::of::<Row>() {
        let element = slot.downcast_mut::<Option<RowElement>>()?;
        return match element.take() {
            Some(RowElement::Row(row)) => as_target(row),
            other => {
                *element = other;
                None
            }
        };
    }
    None
}

/// Returns `value` as a `T`, which is the same type as `V`. Moves the value with no box.
fn as_target<T: 'static, V: 'static>(value: V) -> Option<T> {
    let mut target: Option<T> = None;
    if let Some(slot) = (&mut target as &mut dyn std::any::Any).downcast_mut::<Option<V>>() {
        *slot = Some(value);
    }
    target
}

fn encode_slot<T: DefaultCoder>(slot: &dyn std::any::Any, buf: &mut Vec<u8>) -> Result<(), String> {
    slot.downcast_ref::<Option<T>>()
        .and_then(Option::as_ref)
        .ok_or_else(|| "Emitted element was already consumed".to_string())?
        .encode_element(buf)
        .map_err(|e| format!("Failed to encode emitted element: {e}"))
}

impl ElementSink for Vec<Vec<u8>> {
    fn push(&mut self, element: Vec<u8>) -> Result<(), String> {
        Vec::push(self, element);
        Ok(())
    }
}

/// Executes a transform over the encoded elements of one bundle.
///
/// The registered handler is a prototype; each bundle processor gets its own copy from
/// [`instantiate`](Self::instantiate). A copy calls `setup` once; per bundle `start_bundle`,
/// then `process` and `on_timer`, then `finish_bundle`; and `teardown` at the end. A copy runs
/// one bundle at a time and no two bundles share a copy, so the lifecycle methods take
/// `&mut self` and need no locks. Pipeline code implements [`DoFn`](crate::transforms::DoFn);
/// [`ParDo`](crate::transforms::ParDo) adapts it to this trait.
pub trait BundleHandler: Send + Sync {
    /// Called once when the owning bundle processor is created.
    fn setup(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Called before the first element of a bundle.
    fn start_bundle(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Processes one encoded element and pushes the outputs to `ctx`.
    fn process(&mut self, element: &[u8], ctx: &mut HandlerContext<'_>) -> Result<(), String>;

    /// Processes one element that a fused upstream operator gives by value. The default
    /// implementation encodes it and calls [`process`](Self::process).
    fn process_value(
        &mut self,
        element: TypedElement<'_>,
        ctx: &mut HandlerContext<'_>,
    ) -> Result<(), String> {
        let encoded = element.encode()?;
        self.process(&encoded, ctx)
    }

    /// Called when a timer in `timer_family` fires.
    fn on_timer(
        &mut self,
        timer_family: &str,
        record: &crate::coders::TimerRecord,
        ctx: &mut HandlerContext<'_>,
    ) -> Result<(), String> {
        let _ = (timer_family, record, ctx);
        Ok(())
    }

    /// Called after the last element of a bundle. Outputs pushed to `ctx` are emitted.
    fn finish_bundle(&mut self, ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        let _ = ctx;
        Ok(())
    }

    /// Called once when the bundle processor is discarded: after a failed bundle or at shutdown.
    fn teardown(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Returns the handler for an expanded stage (for example an SDF stage) by its Beam URN.
    fn stage_handler(&self, stage_urn: &str) -> Option<Arc<dyn BundleHandler>> {
        let _ = stage_urn;
        None
    }

    /// Returns a new copy for one bundle processor. It must not share mutable state with `self`.
    fn instantiate(&self) -> HandlerInstance;
}

/// A cloneable closure over encoded elements is a stateless [`BundleHandler`].
impl<F> BundleHandler for F
where
    F: Fn(&[u8], &mut dyn ElementSink) -> Result<(), String> + Clone + Send + Sync + 'static,
{
    fn process(&mut self, element: &[u8], ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        self(element, ctx.sink)
    }

    fn instantiate(&self) -> HandlerInstance {
        Box::new(self.clone())
    }
}

/// The registered prototype handler of a transform.
pub type TransformFn = Arc<dyn BundleHandler>;

/// One bundle processor's own copy of a [`BundleHandler`].
pub type HandlerInstance = Box<dyn BundleHandler>;
