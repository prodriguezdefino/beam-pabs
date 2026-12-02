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

//! Runner-initiated splitting of the restriction of an active SDF element during a bundle.
//! The split returns a primary root and residual applications; the `DoFn` does not need to
//! self-checkpoint.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use beam_model::fn_execution::BundleApplication;

use crate::Instant;
use crate::coders::{DefaultCoder, WindowedHeader};
use crate::transforms::dofn::context::ResidualApplication;
use crate::transforms::dofn::input::DoFnInput;
use crate::transforms::dofn::sdf::splittable_dofn::SplittableDoFn;
use crate::transforms::dofn::sdf::tracker::{RestrictionProgress, RestrictionTracker};

pub(super) fn prepend_header(header: &WindowedHeader, encoded: Vec<u8>) -> Vec<u8> {
    if header.is_empty() {
        encoded
    } else {
        [header.as_bytes(), &encoded].concat()
    }
}

/// Encodes `element` under the windows of `headers`. Returns `None` if `headers` is empty.
pub(super) fn windowed_element(headers: &[WindowedHeader], element: &[u8]) -> Option<Vec<u8>> {
    let first = headers.first()?;
    let windows: Vec<Vec<u8>> = headers.iter().map(|h| h.window_bytes().to_vec()).collect();
    let header = WindowedHeader::with_metadata(
        first.timestamp_millis(),
        &windows,
        first.pane(),
        &first.metadata(),
    );
    Some(prepend_header(&header, element.to_vec()))
}

/// A dynamic split: this worker keeps `primaries` in the current bundle; the runner
/// reschedules `residuals`: the rest of the current restriction, and the windows of the
/// element that are not processed yet.
#[derive(Clone, Debug, PartialEq)]
pub struct DynamicSplitResult {
    pub primaries: Vec<BundleApplication>,
    pub residuals: Vec<ResidualApplication>,
}

/// Implemented by the executor of an active splittable DoFn element.
pub trait DynamicSplitHandler: Send + Sync + 'static {
    fn transform_id(&self) -> &str;

    /// Returns true if a direct split request naming `transform_id` goes to this handler.
    fn handles_transform(&self, transform_id: &str) -> bool {
        self.transform_id() == transform_id
    }

    /// Transform ID for `WORK_COMPLETED` and `WORK_REMAINING` progress metrics. Synthetic
    /// runner stages such as `TRUNCATE_SIZED_RESTRICTIONS` attribute progress to the fused
    /// downstream SDF transform that the runner knows.
    fn progress_transform_id(&self) -> Option<String> {
        Some(self.transform_id().to_string())
    }

    /// Returns the completed and remaining work of the current element, in the units of the
    /// tracker.
    fn current_progress(&self) -> RestrictionProgress;

    /// Splits the current restriction. `fraction_of_remainder`, in `[0.0, 1.0]`, is the part of
    /// the remaining work that the SDK keeps. Returns `None` if no split is possible.
    fn try_split(&self, fraction_of_remainder: f64) -> Option<DynamicSplitResult>;
}

/// Dynamic split handler for an active [`SplittableDoFn`] element. The split applications use
/// the input id `in`, which the harness renames to the input of the runner. The residual has
/// no requested time delay.
pub struct SdfDynamicSplitter<S: SplittableDoFn> {
    transform_id: String,
    func: Arc<S>,
    tracker: Arc<S::Tracker>,
    /// The watermark of the tracker before the element ran, for the windows after this one.
    initial_watermark: Option<Instant>,
    value: S::In,
    header: WindowedHeader,
    /// The windows already processed before the current one, if any.
    completed: Option<Vec<u8>>,
    rest: Option<RemainingWindows>,
}

/// The windows of a multi-window element after the one being processed, with the element
/// and its initial restriction, encoded as a residual.
#[derive(Clone)]
pub(crate) struct RemainingWindows {
    /// The input with the windows not processed yet, and the initial restriction.
    pub(crate) element: Vec<u8>,
    /// Set when a split hands these windows to the runner, so processing stops after the
    /// current window.
    pub(crate) taken: Arc<AtomicBool>,
}

impl<S: SplittableDoFn> SdfDynamicSplitter<S> {
    pub fn new(
        transform_id: impl Into<String>,
        func: Arc<S>,
        tracker: Arc<S::Tracker>,
        value: S::In,
        header: WindowedHeader,
    ) -> Self {
        let initial_watermark = tracker.current_watermark();
        Self {
            transform_id: transform_id.into(),
            func,
            tracker,
            initial_watermark,
            value,
            header,
            completed: None,
            rest: None,
        }
    }

    /// Adds the windows already processed before the current one to the primaries of a split.
    pub(crate) fn with_completed_windows(mut self, completed: Option<Vec<u8>>) -> Self {
        self.completed = completed;
        self
    }

    /// Adds the windows after the current one to the residual of a split.
    pub(crate) fn with_remaining_windows(mut self, rest: Option<RemainingWindows>) -> Self {
        self.rest = rest;
        self
    }
}

impl<S: SplittableDoFn> DynamicSplitHandler for SdfDynamicSplitter<S> {
    fn transform_id(&self) -> &str {
        &self.transform_id
    }

    fn current_progress(&self) -> RestrictionProgress {
        self.tracker.current_progress()
    }

    fn try_split(&self, fraction_of_remainder: f64) -> Option<DynamicSplitResult> {
        // The tracker narrows its restriction when it splits, and it cannot undo that. So check
        // that the element and the restriction encode first: a later failure would lose work.
        // Both parts keep the estimator state at the split, so each continues from it.
        let state = self
            .tracker
            .watermark_state()
            .inspect_err(|e| {
                tracing::error!(
                    "{}: cannot encode the watermark estimator state: {e}",
                    self.transform_id
                );
            })
            .ok()?;
        let encode = |restriction| {
            let size = self.func.restriction_size(&self.value, &restriction);
            (
                (
                    self.value.clone().into_element(),
                    (restriction, state.clone()),
                ),
                size,
            )
                .encode()
                .inspect_err(|e| {
                    tracing::error!(
                        "{}: cannot encode a split restriction: {e}",
                        self.transform_id
                    );
                })
                .ok()
        };
        encode(self.tracker.current_restriction())?;

        let (primary_restriction, residual_restriction) =
            self.tracker.try_split(fraction_of_remainder)?;
        let primary_encoded = encode(primary_restriction)?;
        let residual_encoded = encode(residual_restriction)?;

        let full_primary = prepend_header(&self.header, primary_encoded);
        let full_residual = prepend_header(&self.header, residual_encoded);

        // The primary stays in this bundle, so only the residuals carry a watermark. Roots
        // leave `is_bounded` unspecified: the proto permits BOUNDED only for a finite
        // residual, and the harness does not know if the residual is finite.
        let primary = |element| BundleApplication {
            transform_id: self.transform_id.clone(),
            input_id: "in".to_string(),
            element,
            ..BundleApplication::default()
        };
        let mut primaries = Vec::with_capacity(1 + usize::from(self.completed.is_some()));
        if let Some(completed) = &self.completed {
            primaries.push(primary(completed.clone()));
        }
        primaries.push(primary(full_primary));

        let residual = |element, output_watermark| ResidualApplication {
            transform_id: self.transform_id.clone(),
            input_id: "in".to_string(),
            element,
            output_watermark,
            delay: None,
        };
        let mut residuals = vec![residual(full_residual, self.tracker.current_watermark())];
        if let Some(rest) = &self.rest
            && !rest.taken.swap(true, Ordering::AcqRel)
        {
            residuals.push(residual(rest.element.clone(), self.initial_watermark));
        }

        Some(DynamicSplitResult {
            primaries,
            residuals,
        })
    }
}

/// Mutable window-iteration bounds shared by `SdfTruncateSizedRestrictionsHandler` and
/// [`TruncateWindowSplitter`].
pub(super) struct TruncateWindowState {
    pub(super) current_index: Option<usize>,
    pub(super) stop_index: usize,
    pub(super) initial_watermark: Option<Instant>,
}

/// Splits a multi-window, window-observing `TRUNCATE_SIZED_RESTRICTIONS` element across its
/// windows and delegates in-window splits to a fused downstream SDF splitter.
pub(super) struct TruncateWindowSplitter {
    transform_id: String,
    headers: Vec<WindowedHeader>,
    element: Vec<u8>,
    state: Arc<Mutex<TruncateWindowState>>,
    registrar: Arc<DynamicSplitRegistrar>,
}

impl TruncateWindowSplitter {
    pub(super) fn new(
        transform_id: String,
        headers: Vec<WindowedHeader>,
        element: Vec<u8>,
        state: Arc<Mutex<TruncateWindowState>>,
        registrar: Arc<DynamicSplitRegistrar>,
    ) -> Self {
        Self {
            transform_id,
            headers,
            element,
            state,
            registrar,
        }
    }

    fn window_application(&self, from: usize, to: usize) -> Option<BundleApplication> {
        let element = windowed_element(self.headers.get(from..to)?, &self.element)?;
        Some(BundleApplication {
            transform_id: self.transform_id.clone(),
            input_id: "in".to_string(),
            element,
            ..BundleApplication::default()
        })
    }

    fn window_residual(
        &self,
        from: usize,
        to: usize,
        output_watermark: Option<Instant>,
    ) -> Option<ResidualApplication> {
        let element = windowed_element(self.headers.get(from..to)?, &self.element)?;
        Some(ResidualApplication {
            transform_id: self.transform_id.clone(),
            input_id: "in".to_string(),
            element,
            output_watermark,
            delay: None,
        })
    }

    fn with_completed_primaries(
        &self,
        current: usize,
        downstream_primaries: Vec<BundleApplication>,
    ) -> Vec<BundleApplication> {
        let mut primaries = Vec::with_capacity(downstream_primaries.len() + 1);
        if let Some(done) = self.window_application(0, current) {
            primaries.push(done);
        }
        primaries.extend(downstream_primaries);
        primaries
    }
}

impl DynamicSplitHandler for TruncateWindowSplitter {
    fn transform_id(&self) -> &str {
        &self.transform_id
    }

    fn handles_transform(&self, transform_id: &str) -> bool {
        self.transform_id == transform_id
            || self
                .registrar
                .downstream_handler()
                .is_some_and(|d| d.handles_transform(transform_id))
    }

    fn progress_transform_id(&self) -> Option<String> {
        self.registrar
            .downstream_handler()
            .and_then(|d| d.progress_transform_id())
    }

    fn current_progress(&self) -> RestrictionProgress {
        let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(current) = st.current_index else {
            return RestrictionProgress::new(st.stop_index as f64, 0.0);
        };
        let stop = st.stop_index;
        drop(st);
        let element_completed = self
            .registrar
            .downstream_handler()
            .map_or(0.5, |d| d.current_progress().fraction_completed())
            .clamp(0.0, 1.0);
        RestrictionProgress::new(
            current as f64 + element_completed,
            ((stop.saturating_sub(current)) as f64 - element_completed).max(0.0),
        )
    }

    fn try_split(&self, fraction_of_remainder: f64) -> Option<DynamicSplitResult> {
        if !(0.0..1.0).contains(&fraction_of_remainder) {
            return None;
        }
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let current = st.current_index?;
        let old_stop = st.stop_index;
        if current >= old_stop {
            return None;
        }
        let initial_watermark = st.initial_watermark;
        let downstream = self.registrar.downstream_handler();

        if current < old_stop - 1 {
            let element_completed = downstream
                .as_ref()
                .map_or(0.5, |d| d.current_progress().fraction_completed())
                .clamp(0.0, 1.0);
            let element_remaining = (1.0 - element_completed).max(0.0);
            let total_remaining = (old_stop - current) as f64 - element_completed;
            let scaled_keep = total_remaining * fraction_of_remainder;

            if scaled_keep >= element_remaining {
                let advance = (element_completed + scaled_keep).round().max(1.0) as usize;
                let new_stop = (current + advance).min(old_stop - 1);
                st.stop_index = new_stop;
                let primary = self.window_application(0, new_stop)?;
                let residual = self.window_residual(new_stop, old_stop, initial_watermark)?;
                return Some(DynamicSplitResult {
                    primaries: vec![primary],
                    residuals: vec![residual],
                });
            }

            let inner_fraction = if element_remaining > 0.0 {
                (scaled_keep / element_remaining).clamp(0.0, 1.0)
            } else {
                0.0
            };
            let downstream_split = downstream
                .as_ref()
                .and_then(|d| d.try_split(inner_fraction));
            let new_stop = current + 1;
            st.stop_index = new_stop;
            let remaining_residual = self.window_residual(new_stop, old_stop, initial_watermark)?;
            if let Some(ds) = downstream_split {
                let mut residuals = ds.residuals;
                residuals.push(remaining_residual);
                return Some(DynamicSplitResult {
                    primaries: self.with_completed_primaries(current, ds.primaries),
                    residuals,
                });
            }
            let primary = self.window_application(0, new_stop)?;
            return Some(DynamicSplitResult {
                primaries: vec![primary],
                residuals: vec![remaining_residual],
            });
        }

        // Last window: split inside the downstream SDF.
        let ds = downstream?.try_split(fraction_of_remainder)?;
        Some(DynamicSplitResult {
            primaries: self.with_completed_primaries(current, ds.primaries),
            residuals: ds.residuals,
        })
    }
}

/// Registry for the active dynamic split handler of an in-flight bundle.
///
/// The Mutex coordinates the active handler across worker threads. The critical section
/// swaps an Arc pointer at restriction boundaries and split requests.
#[derive(Clone, Default)]
pub struct DynamicSplitRegistrar {
    active: Arc<Mutex<Option<Arc<dyn DynamicSplitHandler>>>>,
    wrapper: Arc<Mutex<Option<Arc<dyn DynamicSplitHandler>>>>,
}

impl DynamicSplitRegistrar {
    pub fn new() -> Self {
        Self::default()
    }

    fn register_in(
        slot: &Arc<Mutex<Option<Arc<dyn DynamicSplitHandler>>>>,
        handler: Arc<dyn DynamicSplitHandler>,
    ) -> DynamicSplitGuard {
        let mut lock = slot.lock().unwrap_or_else(PoisonError::into_inner);
        *lock = Some(Arc::clone(&handler));
        DynamicSplitGuard {
            slot: Arc::clone(slot),
            handler,
        }
    }

    /// Registers `handler`, replacing any earlier one. The returned guard unregisters it on drop.
    pub fn register(&self, handler: Arc<dyn DynamicSplitHandler>) -> DynamicSplitGuard {
        Self::register_in(&self.active, handler)
    }

    /// Registers an upstream split wrapper (such as multi-window truncate) ahead of the active
    /// downstream SDF handler. The returned guard unregisters it on drop.
    pub(crate) fn register_wrapper(
        &self,
        handler: Arc<dyn DynamicSplitHandler>,
    ) -> DynamicSplitGuard {
        Self::register_in(&self.wrapper, handler)
    }

    pub fn unregister(&self) {
        *self.wrapper.lock().unwrap_or_else(PoisonError::into_inner) = None;
        *self.active.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Returns the active downstream SDF handler, ignoring any upstream wrapper.
    pub(crate) fn downstream_handler(&self) -> Option<Arc<dyn DynamicSplitHandler>> {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn current_handler(&self) -> Option<Arc<dyn DynamicSplitHandler>> {
        self.wrapper
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .or_else(|| self.downstream_handler())
    }
}

/// Unregisters a [`DynamicSplitHandler`] on drop. If a later handler replaced it, that handler
/// stays active.
pub struct DynamicSplitGuard {
    slot: Arc<Mutex<Option<Arc<dyn DynamicSplitHandler>>>>,
    handler: Arc<dyn DynamicSplitHandler>,
}

impl Drop for DynamicSplitGuard {
    fn drop(&mut self) {
        let mut lock = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        if lock.as_ref().is_some_and(|active| {
            std::ptr::addr_eq(Arc::as_ptr(active), Arc::as_ptr(&self.handler))
        }) {
            *lock = None;
        }
    }
}
