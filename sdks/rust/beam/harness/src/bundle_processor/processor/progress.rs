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

//! Bundle progress reporting, active bundle status and metric collection.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::time::Duration;

use beam::coders::VarIntCoder;
use beam::internals::{work_completed, work_remaining};
use beam::metrics::DistributionValue;
use beam_model::fn_execution::ProcessBundleProgressResponse;
use beam_model::pipeline::MonitoringInfo;

use super::BundleProcessor;
use crate::bundle_processor::plan_metrics::{MetricValue, PlanMetric, PlanMetrics};
use crate::bundle_processor::sampler::TransformExecutionTimes;
use crate::bundle_processor::tracker::{ActiveBundleReport, ActiveBundleTracker, BundleMetrics};

impl BundleProcessor {
    /// Returns live progress metrics for an active bundle, or `None` if it is not active.
    pub fn get_bundle_progress(
        &self,
        instruction_id: &str,
    ) -> Option<ProcessBundleProgressResponse> {
        let tracker = self.active_bundle(instruction_id)?;
        tracker.record_progress_request();

        // In the Fn API, a progress read_index is the 0-based index of the current
        // element, or -1 before the first element. The executor advances it per element,
        // so the runner can estimate the remaining work.
        let read_index = tracker.current_index();
        let counts = tracker.stats().counts();
        let sizes = tracker.stats().sizes();
        let times: Vec<TransformExecutionTimes> = tracker
            .sampler()
            .map(|sampler| sampler.slot_times().collect())
            .unwrap_or_default();
        let mut user_metrics = tracker.metrics_container().to_monitoring_infos();
        // The work left in the current SDF element. Without it, a runner sees one element in
        // progress and cannot tell how much of the bundle is left.
        if let Some(sdf) = tracker.dynamic_split_registrar().current_handler()
            && let Some(transform_id) = sdf.progress_transform_id()
        {
            let work = sdf.current_progress();
            user_metrics.push(work_completed(&transform_id, work.work_completed));
            user_metrics.push(work_remaining(&transform_id, work.work_remaining));
        }

        let (monitoring_infos, monitoring_data) = self
            .collect_plan_metrics(
                tracker.plan_metrics(),
                read_index,
                &counts,
                &sizes,
                times,
                user_metrics,
            )
            .into_fields();

        Some(ProcessBundleProgressResponse {
            monitoring_infos,
            monitoring_data,
            consuming_received_data: Some(tracker.is_consuming()),
        })
    }

    /// Returns status reports for all active bundles, ordered by longest lull first.
    pub fn active_bundle_reports(&self) -> Vec<ActiveBundleReport> {
        let trackers: Vec<(String, ActiveBundleTracker)> =
            if let Ok(active) = self.active_bundles.read() {
                active
                    .iter()
                    .map(|(inst_id, tracker)| (inst_id.clone(), tracker.clone()))
                    .collect()
            } else {
                Vec::new()
            };

        let mut reports: Vec<ActiveBundleReport> = trackers
            .into_iter()
            .map(|(inst_id, tracker)| {
                let running = tracker.sampler().and_then(|s| s.running());
                let (current_transform, lull) = match running {
                    Some((transform, lull)) => (Some(transform.to_string()), lull),
                    None => (None, Duration::ZERO),
                };
                ActiveBundleReport {
                    instruction_id: inst_id,
                    descriptor_id: tracker.descriptor_id().to_string(),
                    current_transform,
                    lull,
                    elements_read: tracker.elements_read(),
                    phase: tracker.phase(),
                }
            })
            .collect();
        reports.sort_by_key(|a| Reverse(a.lull));
        reports
    }

    /// Returns open named data stream IDs from the data manager.
    pub fn open_named_streams(&self) -> Vec<String> {
        self.data_manager.open_named_streams()
    }

    /// Collects the bundle metrics in one pass in the form that the runner reads.
    ///
    /// The metrics are the data channel read index, element counts, byte sizes, execution
    /// time and user metrics.
    pub(super) fn collect_plan_metrics(
        &self,
        plan: &PlanMetrics,
        read_index: i64,
        counts: &[i64],
        sizes: &[Option<DistributionValue>],
        times: impl IntoIterator<Item = TransformExecutionTimes>,
        user_metrics: Vec<MonitoringInfo>,
    ) -> BundleMetrics {
        let capacity = 1 + counts.len() * 2 + user_metrics.len();
        let int64 = MetricValue::Int64;
        let mut metrics = Vec::with_capacity(capacity);
        metrics.push((PlanMetric::ReadIndex, int64(read_index)));
        metrics.extend(
            counts
                .iter()
                .enumerate()
                .filter(|&(_, &count)| count > 0)
                .map(|(idx, &count)| (PlanMetric::ElementCount(idx), int64(count))),
        );
        metrics.extend(sizes.iter().enumerate().filter_map(|(idx, size)| {
            size.as_ref().map(|dist| {
                (
                    PlanMetric::SampledByteSize(idx),
                    MetricValue::Distribution(dist),
                )
            })
        }));
        for (idx, t) in times.into_iter().enumerate() {
            if t.total_msecs <= 0 {
                continue;
            }
            let phases = [
                (PlanMetric::StartMsecs(idx), t.start_msecs),
                (PlanMetric::ProcessMsecs(idx), t.process_msecs),
                (PlanMetric::FinishMsecs(idx), t.finish_msecs),
            ];
            metrics.extend(
                phases
                    .into_iter()
                    .filter(|&(_, msecs)| msecs > 0)
                    .map(|(metric, msecs)| (metric, int64(msecs))),
            );
            metrics.push((PlanMetric::TotalMsecs(idx), int64(t.total_msecs)));
        }
        if self.accepts_short_ids() {
            let short_id_cache = self.short_id_cache();
            let mut data: HashMap<String, Vec<u8>> = metrics
                .into_iter()
                .filter_map(|(metric, value)| {
                    let payload = match value {
                        MetricValue::Int64(v) => encode_varint_payload(v),
                        MetricValue::Distribution(dist) => dist.encode_payload(),
                    };
                    Some((plan.short_id(metric, short_id_cache)?, payload))
                })
                .collect();
            for info in user_metrics {
                data.insert(short_id_cache.get_or_create_short_id(&info), info.payload);
            }
            BundleMetrics::ShortIds(data)
        } else {
            let infos = metrics
                .into_iter()
                .filter_map(|(metric, value)| plan.info(metric, value))
                .chain(user_metrics)
                .collect();
            BundleMetrics::Infos(infos)
        }
    }
}

fn encode_varint_payload(value: i64) -> Vec<u8> {
    let mut payload = Vec::new();
    VarIntCoder::encode_varint_to_vec(value, &mut payload);
    payload
}
