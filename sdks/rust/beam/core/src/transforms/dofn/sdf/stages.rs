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

//! Handlers of the expanded splittable DoFn stages that a runner schedules.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use super::dynamic_split::{
    RemainingWindows, SdfDynamicSplitter, TruncateWindowSplitter, TruncateWindowState,
    prepend_header, windowed_element,
};
use super::handler::{check_done, resumed_tracker, with_state_of};
use super::splittable_dofn::{
    Element, SplittableDoFn, WithWatermarkState, explodes_windows, observes_window,
};
use super::tracker::RestrictionTracker;
use crate::coders::{DefaultCoder, FieldMapCache, WindowedHeader};
use crate::transforms::dofn::context::{FinishBundleContext, HandlerContext, ResidualApplication};
use crate::transforms::dofn::input::DoFnInput;
use crate::transforms::{BundleHandler, HandlerInstance};

/// `SPLIT_AND_SIZE` step: the initial splits of `restriction`, each with its size.
fn split_and_size<S: SplittableDoFn>(
    func: &S,
    element: &S::In,
    restriction: &S::Restriction,
) -> Vec<(S::Restriction, f64)> {
    func.split_restriction(element, restriction)
        .into_iter()
        .map(|split| {
            let size = func.restriction_size(element, &split);
            (split, size)
        })
        .collect()
}

/// `TRUNCATE` step: the truncated restriction and its size, or `None` to drop it.
fn truncate_and_size<S: SplittableDoFn>(
    func: &S,
    element: &S::In,
    restriction: &S::Restriction,
) -> Option<(S::Restriction, f64)> {
    func.truncate_restriction(element, restriction)
        .map(|truncated| {
            let size = func.restriction_size(element, &truncated);
            (truncated, size)
        })
}

/// Checkpoints `tracker` and returns the sized residual, if any work is left.
fn checkpoint_and_size<S: SplittableDoFn>(
    func: &S,
    tracker: &S::Tracker,
    element: &S::In,
) -> Option<(S::Restriction, f64)> {
    tracker.try_checkpoint().map(|residual| {
        let size = func.restriction_size(element, &residual);
        (residual, size)
    })
}

/// Pushes the output of a restriction stage. A window-observing SDF processes each window on
/// its own, so its outputs carry the single-window header.
fn push_stage_output<S: SplittableDoFn>(
    ctx: &mut HandlerContext<'_>,
    header: &WindowedHeader,
    encoded: Vec<u8>,
) -> Result<(), String> {
    if observes_window::<S>() {
        ctx.sink.push_windowed(header, encoded)
    } else {
        ctx.sink.push(encoded)
    }
}

type SizedRestriction<S> = ((Element<S>, WithWatermarkState<S>), f64);

/// Expanded `PAIR_WITH_RESTRICTION` step: `element` -> `KV(element, restriction)`.
pub struct SdfPairWithRestrictionHandler<S: SplittableDoFn> {
    pub func: S,
    field_map: FieldMapCache<Element<S>>,
}

impl<S: SplittableDoFn> Clone for SdfPairWithRestrictionHandler<S> {
    fn clone(&self) -> Self {
        Self {
            func: self.func.clone(),
            field_map: self.field_map.clone(),
        }
    }
}

impl<S: SplittableDoFn> SdfPairWithRestrictionHandler<S> {
    /// The handler of the stage that pairs each element of `func` with its initial restriction.
    pub fn new(func: S) -> Self {
        Self {
            func,
            field_map: FieldMapCache::default(),
        }
    }
}

impl<S: SplittableDoFn> BundleHandler for SdfPairWithRestrictionHandler<S> {
    fn instantiate(&self) -> HandlerInstance {
        Box::new(self.clone())
    }

    fn process(&mut self, element: &[u8], ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        let header = ctx.header;
        header
            .explode_if(observes_window::<S>())
            .map_err(|e| e.to_string())?
            .try_for_each(|header| {
                // Decodes per window header because from_element consumes the value and Element<S>
                // does not require Clone.
                let value = self
                    .field_map
                    .decode(element, ctx.input_schema, ctx.state_stream_reader)
                    .map_err(|e| format!("Failed to decode PairWithRestriction element: {e}"))?;
                let input = S::In::from_element(value, &header)?;
                let restriction = self.func.initial_restriction(&input)?;
                let encoded = (input.into_element(), (restriction, Vec::<u8>::new()))
                    .encode()
                    .map_err(|e| format!("Failed to encode (element, restriction): {e}"))?;
                push_stage_output::<S>(ctx, &header, encoded)
            })
    }
}

/// Expanded `SPLIT_AND_SIZE_RESTRICTIONS` step: `KV(element, restriction)` ->
/// `KV(KV(element, restriction), size: f64)`.
pub(crate) struct SdfSplitAndSizeHandler<S: SplittableDoFn> {
    pub func: S,
    field_map: FieldMapCache<(Element<S>, WithWatermarkState<S>)>,
}

impl<S: SplittableDoFn> Clone for SdfSplitAndSizeHandler<S> {
    fn clone(&self) -> Self {
        Self {
            func: self.func.clone(),
            field_map: self.field_map.clone(),
        }
    }
}

impl<S: SplittableDoFn> SdfSplitAndSizeHandler<S> {
    pub(crate) fn new(func: S) -> Self {
        Self {
            func,
            field_map: FieldMapCache::default(),
        }
    }
}

impl<S: SplittableDoFn> BundleHandler for SdfSplitAndSizeHandler<S> {
    fn instantiate(&self) -> HandlerInstance {
        Box::new(self.clone())
    }

    fn process(&mut self, element: &[u8], ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        let header = ctx.header;
        header
            .explode_if(observes_window::<S>())
            .map_err(|e| e.to_string())?
            .try_for_each(|header| {
                let (value, (restriction, state)) = self
                    .field_map
                    .decode(element, ctx.input_schema, ctx.state_stream_reader)
                    .map_err(|e| format!("Failed to decode (element, restriction): {e}"))?;
                let input = S::In::from_element(value, &header)?;
                // Each split starts from the estimator state of the restriction it came from.
                split_and_size(&self.func, &input, &restriction)
                    .into_iter()
                    .try_for_each(|(split, size)| {
                        let encoded =
                            ((input.clone().into_element(), (split, state.clone())), size)
                                .encode()
                                .map_err(|e| {
                                    format!("Failed to encode ((element, restriction), size): {e}")
                                })?;
                        push_stage_output::<S>(ctx, &header, encoded)
                    })
            })
    }
}

/// Expanded `PROCESS_SIZED_ELEMENTS_AND_RESTRICTIONS` step:
/// `KV(KV(element, restriction), size: f64)` -> `S::Out`.
///
/// The dynamic splitter sizes restrictions from another thread while `process_element` runs.
/// It uses `sizer`, a second copy of the function, so the copy that processes needs no lock.
pub struct SdfProcessSizedElementsHandler<S: SplittableDoFn> {
    pub func: S,
    sizer: Arc<S>,
    explode: bool,
    field_map: FieldMapCache<SizedRestriction<S>>,
}

impl<S: SplittableDoFn> SdfProcessSizedElementsHandler<S> {
    pub fn new(func: S) -> Self {
        let sizer = Arc::new(func.clone());
        let explode = explodes_windows(&func);
        Self {
            func,
            sizer,
            explode,
            field_map: FieldMapCache::default(),
        }
    }
}

impl<S: SplittableDoFn> BundleHandler for SdfProcessSizedElementsHandler<S> {
    fn instantiate(&self) -> HandlerInstance {
        Box::new(Self::new(self.func.clone()))
    }

    fn setup(&mut self) -> Result<(), String> {
        Ok(self.func.setup()?)
    }

    fn start_bundle(&mut self) -> Result<(), String> {
        Ok(self.func.start_bundle()?)
    }

    fn process(&mut self, element: &[u8], ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        let schema = ctx.input_schema;
        let state_reader = ctx.state_stream_reader;
        let input_header = ctx.header;
        let headers: Vec<WindowedHeader> = input_header
            .explode_if(self.explode)
            .map_err(|e| e.to_string())?
            .map(|h| h.into_owned())
            .collect();
        for (i, header) in headers.iter().enumerate() {
            let ((value, restriction), _size) = self
                .field_map
                .decode(element, schema, state_reader)
                .map_err(|e| format!("Failed to decode ((element, restriction), size): {e}"))?;
            let completed = windowed_element(&headers[..i], element);
            let rest = remaining_windows(&headers[i + 1..], element);
            let value = S::In::from_element(value, header)?;
            let tracker = Arc::new(resumed_tracker(&self.func, &restriction)?);
            // The windows after this one restart from the initial restriction.
            let initial_watermark = tracker.current_watermark();
            let splitter = SdfDynamicSplitter::new(
                ctx.transform_id().to_string(),
                Arc::clone(&self.sizer),
                Arc::clone(&tracker),
                value.clone(),
                header.clone(),
            )
            .with_completed_windows(completed)
            .with_remaining_windows(rest.clone());
            let split_guard = ctx.register_dynamic_split(Arc::new(splitter));

            let mut pctx = ctx
                .as_process_context::<S::Out>()
                .with_header(header)
                .with_allowed_timestamp_skew(self.func.allowed_timestamp_skew());
            let continuation = self
                .func
                .process_element(value.clone(), &tracker, &mut pctx)?;
            drop(split_guard);

            let checkpoint = continuation
                .is_resume()
                .then(|| checkpoint_and_size(&self.func, &*tracker, &value))
                .flatten();
            if let Some((residual, size)) = checkpoint {
                let residual = with_state_of(&*tracker, residual)?;
                let residual_bytes = ((value.into_element(), residual), size)
                    .encode()
                    .map_err(|e| format!("Failed to encode SDF residual: {e}"))?;
                let residual = |element, output_watermark| ResidualApplication {
                    transform_id: ctx.transform_id().to_string(),
                    input_id: "in".to_string(),
                    element,
                    output_watermark,
                    delay: continuation.delay(),
                };
                // Runners decode the input's windowed value header to reschedule it.
                ctx.add_residual(residual(
                    prepend_header(header, residual_bytes),
                    tracker.current_watermark(),
                ));
                // The windows after this one wait for the runner too.
                if let Some(rest) = rest.filter(|r| !r.taken.swap(true, Ordering::AcqRel)) {
                    ctx.add_residual(residual(rest.element, initial_watermark));
                }
                return Ok(());
            }
            if !continuation.is_resume() {
                check_done(&*tracker)?;
            }
            // A dynamic split handed the windows after this one to the runner.
            if rest.is_some_and(|r| r.taken.load(Ordering::Acquire)) {
                return Ok(());
            }
        }
        Ok(())
    }

    fn finish_bundle(&mut self, ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        let mut fctx = FinishBundleContext::new(ctx.as_process_context::<S::Out>());
        Ok(self.func.finish_bundle(&mut fctx)?)
    }

    fn teardown(&mut self) -> Result<(), String> {
        Ok(self.func.teardown()?)
    }
}

/// Expanded `TRUNCATE_SIZED_RESTRICTIONS` step: `KV(KV(element, restriction), size: f64)` in
/// and out. Emits nothing if the restriction is dropped.
pub struct SdfTruncateSizedRestrictionsHandler<S: SplittableDoFn> {
    pub func: S,
    field_map: FieldMapCache<SizedRestriction<S>>,
}

impl<S: SplittableDoFn> Clone for SdfTruncateSizedRestrictionsHandler<S> {
    fn clone(&self) -> Self {
        Self {
            func: self.func.clone(),
            field_map: self.field_map.clone(),
        }
    }
}

impl<S: SplittableDoFn> SdfTruncateSizedRestrictionsHandler<S> {
    pub fn new(func: S) -> Self {
        Self {
            func,
            field_map: FieldMapCache::default(),
        }
    }

    fn decode_input(
        &mut self,
        element: &[u8],
        ctx: &HandlerContext<'_>,
    ) -> Result<(Element<S>, WithWatermarkState<S>), String> {
        let ((value, restriction), _size) = self
            .field_map
            .decode(element, ctx.input_schema, ctx.state_stream_reader)
            .map_err(|e| {
                format!("Failed to decode ((element, restriction), size) in truncate: {e}")
            })?;
        Ok((value, restriction))
    }

    fn truncate_and_push(
        &self,
        value: Element<S>,
        (restriction, state): WithWatermarkState<S>,
        header: &WindowedHeader,
        ctx: &mut HandlerContext<'_>,
    ) -> Result<(), String> {
        let input = S::In::from_element(value, header)?;
        if let Some((truncated, size)) = truncate_and_size(&self.func, &input, &restriction) {
            let encoded = ((input.into_element(), (truncated, state)), size)
                .encode()
                .map_err(|e| {
                    format!("Failed to encode truncated ((element, restriction), size): {e}")
                })?;
            push_stage_output::<S>(ctx, header, encoded)?;
        }
        Ok(())
    }

    fn truncate_one(
        &mut self,
        element: &[u8],
        header: &WindowedHeader,
        ctx: &mut HandlerContext<'_>,
    ) -> Result<(), String> {
        let (value, restriction) = self.decode_input(element, ctx)?;
        self.truncate_and_push(value, restriction, header, ctx)
    }
}

impl<S: SplittableDoFn> BundleHandler for SdfTruncateSizedRestrictionsHandler<S> {
    fn instantiate(&self) -> HandlerInstance {
        Box::new(self.clone())
    }

    fn process(&mut self, element: &[u8], ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        if !observes_window::<S>() {
            let header = ctx.header;
            return self.truncate_one(element, header, ctx);
        }
        let headers: Vec<WindowedHeader> = ctx
            .header
            .explode_if(true)
            .map_err(|e| e.to_string())?
            .map(|h| h.into_owned())
            .collect();
        if headers.len() <= 1 {
            if let Some(header) = headers.first() {
                return self.truncate_one(element, header, ctx);
            }
            return Ok(());
        }

        let state = Arc::new(Mutex::new(TruncateWindowState {
            current_index: None,
            stop_index: headers.len(),
            initial_watermark: None,
        }));
        let _wrapper_guard = ctx.dynamic_split_registrar().map(|registrar| {
            let splitter = TruncateWindowSplitter::new(
                ctx.transform_id().to_string(),
                headers.clone(),
                element.to_vec(),
                Arc::clone(&state),
                Arc::clone(registrar),
            );
            registrar.register_wrapper(Arc::new(splitter))
        });

        let mut index = 0;
        while let Some(header) = headers.get(index) {
            let (value, restriction) = self.decode_input(element, ctx)?;
            let initial_watermark = resumed_tracker(&self.func, &restriction)?.current_watermark();
            {
                let mut st = state.lock().unwrap_or_else(PoisonError::into_inner);
                if index >= st.stop_index {
                    st.current_index = None;
                    break;
                }
                st.current_index = Some(index);
                st.initial_watermark = initial_watermark;
            }
            let residuals_before = ctx.residual_count();
            self.truncate_and_push(value, restriction, header, ctx)?;
            if ctx.residual_count() > residuals_before {
                let remaining = {
                    let mut st = state.lock().unwrap_or_else(PoisonError::into_inner);
                    let old_stop = st.stop_index;
                    let next = index + 1;
                    st.stop_index = st.stop_index.min(next);
                    st.current_index = None;
                    (next < old_stop).then_some((next, old_stop))
                };
                if let Some((from, to)) = remaining
                    && let Some(bytes) = windowed_element(&headers[from..to], element)
                {
                    ctx.add_residual(ResidualApplication {
                        transform_id: ctx.transform_id().to_string(),
                        input_id: "in".to_string(),
                        element: bytes,
                        output_watermark: initial_watermark,
                        delay: None,
                    });
                }
                return Ok(());
            }
            index += 1;
        }
        state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .current_index = None;
        Ok(())
    }
}

/// The input element restricted to `rest`, the windows not processed yet, as a residual with
/// its initial restriction. `None` if no window is left.
fn remaining_windows(rest: &[WindowedHeader], element: &[u8]) -> Option<RemainingWindows> {
    Some(RemainingWindows {
        element: windowed_element(rest, element)?,
        taken: Arc::new(AtomicBool::new(false)),
    })
}
