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

//! Static metric metadata and lazily registered short IDs for a bundle plan.

use std::sync::{Arc, OnceLock};

use beam::internals::{
    ShortIdCache, data_channel_read_index, element_count, finish_bundle_msecs,
    process_bundle_msecs, sampled_byte_size, start_bundle_msecs, total_msecs,
};
use beam::metrics::DistributionValue;
use beam_model::pipeline::MonitoringInfo;

use super::chain::OperatorGraph;

/// Lazily registered short IDs for the system metrics of one `BundlePlan`.
pub(super) struct PlanShortIds {
    read_index: OnceLock<String>,
    element_count: Box<[OnceLock<String>]>,
    sampled_byte_size: Box<[OnceLock<String>]>,
    start_msecs: Box<[OnceLock<String>]>,
    process_msecs: Box<[OnceLock<String>]>,
    finish_msecs: Box<[OnceLock<String>]>,
    total_msecs: Box<[OnceLock<String>]>,
}

/// Static metric metadata and cached short IDs built once per `PreparedProcessor`.
pub(super) struct PlanMetrics {
    pub(super) descriptor_id: Arc<str>,
    pub(super) source_id: Arc<str>,
    pub(super) pcollection_ids: Box<[String]>,
    pub(super) operator_ids: Arc<[String]>,
    short_ids: PlanShortIds,
}

fn once_locks(len: usize) -> Box<[OnceLock<String>]> {
    (0..len).map(|_| OnceLock::new()).collect()
}

/// A system metric of a bundle plan, with the index of its PCollection or operator.
#[derive(Clone, Copy, Debug)]
pub(super) enum PlanMetric {
    ReadIndex,
    ElementCount(usize),
    SampledByteSize(usize),
    StartMsecs(usize),
    ProcessMsecs(usize),
    FinishMsecs(usize),
    TotalMsecs(usize),
}

/// The value of a [`PlanMetric`].
#[derive(Clone, Copy, Debug)]
pub(super) enum MetricValue<'a> {
    Int64(i64),
    Distribution(&'a DistributionValue),
}

/// The distribution of the template that registers a sampled byte size short id.
const EMPTY_DISTRIBUTION: DistributionValue = DistributionValue {
    count: 0,
    sum: 0,
    min: 0,
    max: 0,
};

impl PlanMetrics {
    pub(super) fn new(descriptor_id: &str, source_id: &str, graph: &OperatorGraph) -> Self {
        let pcollection_ids: Box<[String]> = graph.pcollection_ids().map(str::to_string).collect();
        let pcoll_len = pcollection_ids.len();
        let op_len = graph.operator_ids.len();
        Self {
            descriptor_id: Arc::from(descriptor_id),
            source_id: Arc::from(source_id),
            pcollection_ids,
            operator_ids: Arc::clone(&graph.operator_ids),
            short_ids: PlanShortIds {
                read_index: OnceLock::new(),
                element_count: once_locks(pcoll_len),
                sampled_byte_size: once_locks(pcoll_len),
                start_msecs: once_locks(op_len),
                process_msecs: once_locks(op_len),
                finish_msecs: once_locks(op_len),
                total_msecs: once_locks(op_len),
            },
        }
    }

    /// The PCollection or operator that `metric` labels.
    fn label(&self, metric: PlanMetric) -> Option<&str> {
        match metric {
            PlanMetric::ReadIndex => Some(&self.source_id),
            PlanMetric::ElementCount(idx) | PlanMetric::SampledByteSize(idx) => {
                self.pcollection_ids.get(idx).map(String::as_str)
            }
            PlanMetric::StartMsecs(idx)
            | PlanMetric::ProcessMsecs(idx)
            | PlanMetric::FinishMsecs(idx)
            | PlanMetric::TotalMsecs(idx) => self.operator_ids.get(idx).map(String::as_str),
        }
    }

    /// Builds the `MonitoringInfo` of `metric` with `value`. Returns `None` for an index
    /// outside the plan or a value of the wrong kind. Encoding into a `Vec` cannot fail.
    pub(super) fn info(
        &self,
        metric: PlanMetric,
        value: MetricValue<'_>,
    ) -> Option<MonitoringInfo> {
        let label = self.label(metric)?;
        let info = match (metric, value) {
            (PlanMetric::ReadIndex, MetricValue::Int64(v)) => data_channel_read_index(label, v),
            (PlanMetric::ElementCount(_), MetricValue::Int64(v)) => element_count(label, v),
            (PlanMetric::StartMsecs(_), MetricValue::Int64(v)) => start_bundle_msecs(label, v),
            (PlanMetric::ProcessMsecs(_), MetricValue::Int64(v)) => process_bundle_msecs(label, v),
            (PlanMetric::FinishMsecs(_), MetricValue::Int64(v)) => finish_bundle_msecs(label, v),
            (PlanMetric::TotalMsecs(_), MetricValue::Int64(v)) => total_msecs(label, v),
            (PlanMetric::SampledByteSize(_), MetricValue::Distribution(d)) => {
                sampled_byte_size(label, d)
            }
            (PlanMetric::SampledByteSize(_), MetricValue::Int64(_))
            | (
                PlanMetric::ReadIndex
                | PlanMetric::ElementCount(_)
                | PlanMetric::StartMsecs(_)
                | PlanMetric::ProcessMsecs(_)
                | PlanMetric::FinishMsecs(_)
                | PlanMetric::TotalMsecs(_),
                MetricValue::Distribution(_),
            ) => return None,
        };
        info.ok()
    }

    /// Returns the short id of `metric`, and registers it in `cache` on the first call.
    pub(super) fn short_id(&self, metric: PlanMetric, cache: &ShortIdCache) -> Option<String> {
        let ids = &self.short_ids;
        let slot = match metric {
            PlanMetric::ReadIndex => Some(&ids.read_index),
            PlanMetric::ElementCount(idx) => ids.element_count.get(idx),
            PlanMetric::SampledByteSize(idx) => ids.sampled_byte_size.get(idx),
            PlanMetric::StartMsecs(idx) => ids.start_msecs.get(idx),
            PlanMetric::ProcessMsecs(idx) => ids.process_msecs.get(idx),
            PlanMetric::FinishMsecs(idx) => ids.finish_msecs.get(idx),
            PlanMetric::TotalMsecs(idx) => ids.total_msecs.get(idx),
        }?;
        if let Some(id) = slot.get() {
            return Some(id.clone());
        }
        let value = match metric {
            PlanMetric::SampledByteSize(_) => MetricValue::Distribution(&EMPTY_DISTRIBUTION),
            PlanMetric::ReadIndex
            | PlanMetric::ElementCount(_)
            | PlanMetric::StartMsecs(_)
            | PlanMetric::ProcessMsecs(_)
            | PlanMetric::FinishMsecs(_)
            | PlanMetric::TotalMsecs(_) => MetricValue::Int64(0),
        };
        let template = self.info(metric, value)?;
        Some(
            slot.get_or_init(|| cache.get_or_create_short_id(&template))
                .clone(),
        )
    }
}
