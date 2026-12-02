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

//! Active bundle tracking, split coordination and bundle metrics.

mod report;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use beam::internals::{DynamicSplitRegistrar, DynamicSplitResult, MetricsContainer};
use beam_model::fn_execution::ProcessBundleSplitResponse;
use beam_model::fn_execution::process_bundle_split_response::ChannelSplit;
use beam_model::pipeline::MonitoringInfo;
use tracing::warn;

use super::chain::PCollectionStatsReader;
use super::plan_metrics::PlanMetrics;
use super::roots::RootEncoder;
use super::sampler::ExecutionSampler;
use super::split::SplitState;

pub use report::{ActiveBundleReport, BundlePhase};
pub(super) use report::{Joined, RequestedSplit, SplitRecord};

/// Marks `claimed` when splits or finish require the mutex path.
const SLOW_PATH: u64 = 1 << 63;

/// Progress and split state of an active bundle, behind one shared `Arc`.
#[derive(Clone)]
pub(super) struct ActiveBundleTracker(Arc<ActiveBundleTrackerInner>);

struct ActiveBundleTrackerInner {
    plan_metrics: Arc<PlanMetrics>,
    /// Writes split roots in the names and the encoding of the runner.
    roots: Arc<RootEncoder>,
    /// Why a granted split could not be sent. The SDF already narrowed its restriction then,
    /// so the bundle must fail and the runner retries it.
    split_failure: OnceLock<String>,
    split: Mutex<SplitState>,
    dynamic_split_registrar: Arc<DynamicSplitRegistrar>,
    /// The PCollection stats that the bundle thread writes, read for progress.
    stats: PCollectionStatsReader,
    metrics_container: Arc<MetricsContainer>,
    /// True while the bundle processes received data, false while it waits for more.
    consuming: AtomicBool,
    phase: AtomicU8,
    /// Encodes `(elements claimed) | SLOW_PATH` for lock-free claims on the hot path.
    claimed: AtomicU64,
    sampler: Option<ExecutionSampler>,
    runner_requests: Mutex<RunnerRequests>,
}

/// The runner's latest progress and split requests for one bundle, for stall reports.
#[derive(Default)]
struct RunnerRequests {
    progress_requests: u64,
    last_progress: Option<Instant>,
    split_requests: u64,
    last_split: Option<SplitRecord>,
}

impl ActiveBundleTracker {
    pub(super) fn new(
        plan_metrics: Arc<PlanMetrics>,
        roots: Arc<RootEncoder>,
        metrics_container: Arc<MetricsContainer>,
        stats: PCollectionStatsReader,
        sampler: Option<ExecutionSampler>,
    ) -> Self {
        Self(Arc::new(ActiveBundleTrackerInner {
            plan_metrics,
            roots,
            split_failure: OnceLock::new(),
            split: Mutex::new(SplitState::default()),
            dynamic_split_registrar: Arc::new(DynamicSplitRegistrar::new()),
            stats,
            metrics_container,
            consuming: AtomicBool::new(false),
            phase: AtomicU8::new(u8::from(BundlePhase::ReadingInput)),
            claimed: AtomicU64::new(0),
            sampler,
            runner_requests: Mutex::new(RunnerRequests::default()),
        }))
    }

    pub(super) fn descriptor_id(&self) -> &str {
        &self.0.plan_metrics.descriptor_id
    }

    pub(super) fn source_id(&self) -> &str {
        &self.0.plan_metrics.source_id
    }

    pub(super) fn plan_metrics(&self) -> &PlanMetrics {
        &self.0.plan_metrics
    }

    pub(super) fn stats(&self) -> &PCollectionStatsReader {
        &self.0.stats
    }

    pub(super) fn metrics_container(&self) -> &MetricsContainer {
        &self.0.metrics_container
    }

    pub(super) fn sampler(&self) -> Option<&ExecutionSampler> {
        self.0.sampler.as_ref()
    }

    pub(super) fn is_consuming(&self) -> bool {
        self.0.consuming.load(Ordering::Relaxed)
    }

    /// The roots of an SDF split for the runner. On failure, records the reason for
    /// [`split_failure`](Self::split_failure) and returns `None`, so the runner gets no split.
    pub(super) fn split_roots(
        &self,
        split: DynamicSplitResult,
    ) -> Option<ProcessBundleSplitResponse> {
        self.0
            .roots
            .split(split)
            .inspect_err(|e| {
                warn!("Refusing an SDF split that cannot be encoded for the runner: {e}");
                let _first = self.0.split_failure.set(e.to_string());
            })
            .ok()
    }

    /// Why a granted split could not be sent, if one could not.
    pub(super) fn split_failure(&self) -> Option<&str> {
        self.0.split_failure.get().map(String::as_str)
    }

    pub(super) fn record_progress_request(&self) {
        if let Ok(mut requests) = self.0.runner_requests.lock() {
            requests.progress_requests += 1;
            requests.last_progress = Some(Instant::now());
        }
    }

    pub(super) fn record_split_request(&self, record: SplitRecord) {
        if let Ok(mut requests) = self.0.runner_requests.lock() {
            requests.split_requests += 1;
            requests.last_split = Some(record);
        }
    }

    /// Describes the runner's requests for this bundle and its read state, for stall reports.
    pub(super) fn describe_runner_requests(&self) -> String {
        let index = self.current_index();
        let stop = self
            .0
            .split
            .lock()
            .map(|s| s.stop_index)
            .unwrap_or(i64::MAX);
        let consuming = self.0.consuming.load(Ordering::Relaxed);
        self.0.runner_requests.lock().map_or_else(
            |_| "runner requests: unavailable".to_string(),
            |r| {
                let age = |at: Option<Instant>| {
                    at.map_or_else(
                        || "never".to_string(),
                        |t| format!("{}s ago", t.elapsed().as_secs()),
                    )
                };
                let split = r.last_split.as_ref().map_or_else(
                    || "never".to_string(),
                    |record| format!("{}s ago: {record}", record.at.elapsed().as_secs()),
                );
                format!(
                    "read index: {index}, stop index: {stop}, consuming: {consuming}; \
                     progress requests: {} (last {}); split requests: {} (last {split})",
                    r.progress_requests,
                    age(r.last_progress),
                    r.split_requests
                )
            },
        )
    }

    pub(super) fn channel_split_response(
        &self,
        last_primary_element: i64,
        first_residual_element: i64,
        mut response: ProcessBundleSplitResponse,
    ) -> ProcessBundleSplitResponse {
        response.channel_splits.push(ChannelSplit {
            transform_id: self.source_id().to_string(),
            last_primary_element,
            first_residual_element,
        });
        response
    }

    /// Sets the current execution phase of the bundle.
    pub(super) fn set_phase(&self, phase: BundlePhase) {
        self.0.phase.store(u8::from(phase), Ordering::Relaxed);
    }

    /// Returns the current execution phase of the bundle.
    pub(super) fn phase(&self) -> BundlePhase {
        BundlePhase::try_from(self.0.phase.load(Ordering::Relaxed))
            .unwrap_or(BundlePhase::ReadingInput)
    }

    /// Returns the 0-based index of the current element, or -1 before the first element.
    pub(super) fn current_index(&self) -> i64 {
        (self.0.claimed.load(Ordering::Relaxed) & !SLOW_PATH) as i64 - 1
    }

    /// Returns the number of elements read by this bundle so far.
    pub(super) fn elements_read(&self) -> i64 {
        (self.0.claimed.load(Ordering::Relaxed) & !SLOW_PATH) as i64
    }

    /// Records whether the bundle processes received data (`true`) or waits for more (`false`).
    pub(super) fn set_consuming(&self, consuming: bool) {
        self.0.consuming.store(consuming, Ordering::Relaxed);
    }

    pub(super) fn dynamic_split_registrar(&self) -> &Arc<DynamicSplitRegistrar> {
        &self.0.dynamic_split_registrar
    }

    pub(super) fn begin_element(&self) -> bool {
        let cur = self.0.claimed.load(Ordering::Relaxed);
        if cur & SLOW_PATH == 0
            && self
                .0
                .claimed
                .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            return true;
        }
        self.begin_element_slow()
    }

    #[cold]
    fn begin_element_slow(&self) -> bool {
        let Ok(mut state) = self.0.split.lock() else {
            return true;
        };
        let raw = self.0.claimed.load(Ordering::Acquire);
        if raw & SLOW_PATH == 0 {
            state.index = (raw & !SLOW_PATH) as i64 - 1;
        }
        if !state.begin_element() {
            return false;
        }
        self.0.claimed.store(
            ((state.index + 1) as u64) | (raw & SLOW_PATH),
            Ordering::Release,
        );
        true
    }

    /// Runs `f` on the split state synchronized with [`Self::begin_element`].
    ///
    /// Sets [`SLOW_PATH`] before reading `claimed` so fast-path claims cannot race with `f`.
    /// Clears [`SLOW_PATH`] on exit only when it was clear on entry and `stop_index` is still
    /// `i64::MAX`, so a granted split or finish never allows an ABA fast-path claim.
    pub(super) fn with_split_state<R>(&self, f: impl FnOnce(&mut SplitState) -> R) -> Option<R> {
        let mut state = self.0.split.lock().ok()?;
        let prev = self.0.claimed.fetch_or(SLOW_PATH, Ordering::AcqRel);
        let had_slow = prev & SLOW_PATH != 0;
        if !had_slow {
            state.index = (prev & !SLOW_PATH) as i64 - 1;
        }
        let out = f(&mut state);
        if !had_slow && state.stop_index == i64::MAX {
            self.0.claimed.fetch_and(!SLOW_PATH, Ordering::Release);
        }
        Some(out)
    }

    pub(super) fn finish(&self, fallback_elements: i64) -> i64 {
        self.with_split_state(SplitState::finish)
            .unwrap_or(fallback_elements)
    }
}

/// The metrics of a bundle in the form that the runner reads.
pub(super) enum BundleMetrics {
    /// Complete monitoring infos, for a runner without short ids.
    Infos(Vec<MonitoringInfo>),
    /// Payloads by short id. The runner asks for the infos of the ids that it does not know.
    ShortIds(HashMap<String, Vec<u8>>),
}

impl BundleMetrics {
    /// The `monitoring_infos` and `monitoring_data` fields of a response.
    pub(super) fn into_fields(self) -> (Vec<MonitoringInfo>, HashMap<String, Vec<u8>>) {
        match self {
            Self::Infos(infos) => (infos, HashMap::new()),
            Self::ShortIds(data) => (Vec::new(), data),
        }
    }
}
