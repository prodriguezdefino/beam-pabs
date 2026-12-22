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

//! Runner and harness plumbing: byte-level handlers, readers, collectors, and metrics.
//!
//! The only public path for these items. Pipeline code does not need them.

use std::collections::HashMap;
use std::sync::MutexGuard;

use crate::pipeline::Pipeline;
use crate::values::{IsBounded, PCollection};

/// A foldhash `HashMap` for tables hashed per element. Crate-private, so public APIs
/// keep the standard `HashMap` and foldhash stays out of the SDK's semver surface.
pub(crate) type FastHashMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;

pub use crate::coders::display::ElementFormatter;
#[doc(hidden)]
pub use crate::coders::row::{encoding_order, skip_field_value};
pub use crate::metrics::context::MetricsContainer;
pub use crate::metrics::scope::{
    MetricsScope, TransformMetrics, TransformSelection, process_wide_container,
};
pub use crate::metrics::short_ids::ShortIdCache;
pub use crate::metrics::system::{
    data_channel_read_index, element_count, finish_bundle_msecs, process_bundle_msecs,
    sampled_byte_size, start_bundle_msecs, total_msecs, work_completed, work_remaining,
};
pub use crate::pipeline::graph::PipelineInner;
#[doc(hidden)]
pub use crate::pipeline::graph::collect_input_components;
#[doc(hidden)]
pub use crate::schema::logical::minimal_twos_complement;
pub use crate::transforms::dofn::side_input::{
    ScopedSideInputReader, SideInputElements, SideInputError, SideInputReader, SingletonBytes,
    extract_side_input_tags, extract_side_inputs,
};
pub use crate::transforms::dofn::state::{
    AnyStateSpec, StateBag, StateBagBytesIter, StateBagIter, StateBytesIter, UserStateBackend,
    UserStateError,
};
pub use crate::transforms::dofn::timer::{
    TimeDomain, TimerChange, TimerCollector, TimerFamilySpec,
};
pub use crate::values::SideInputKind;

mod sealed {
    pub trait Sealed {}
    impl Sealed for crate::pipeline::Pipeline {}
}

/// Runner and harness plumbing for pipeline graph inspection and low-level primitive
/// registration; not part of the pipeline-author API.
pub trait PipelineInternals: sealed::Sealed {
    /// Acquires a lock on the pipeline's internal graph representation.
    fn lock(&self) -> MutexGuard<'_, PipelineInner>;

    /// Returns `name` in the innermost name scope (`Outer/Inner`) and reserves it.
    fn unique_transform_name(&self, name: &str) -> String;

    /// Adds a PCollection to the pipeline graph.
    fn add_pcollection<T: 'static>(
        &self,
        name: &str,
        coder_id: &str,
        is_bounded: IsBounded,
    ) -> PCollection<T>;

    /// Adds a PCollection with a specified windowing strategy to the pipeline graph.
    fn add_pcollection_with_windowing<T: 'static>(
        &self,
        name: &str,
        coder_id: &str,
        is_bounded: IsBounded,
        windowing_strategy_id: &str,
    ) -> PCollection<T>;

    /// Adds a primitive transform. `resolved_name` comes from
    /// [`unique_transform_name`](Self::unique_transform_name).
    fn add_transform(
        &self,
        resolved_name: &str,
        urn: &str,
        payload: Vec<u8>,
        inputs: HashMap<String, String>,
        outputs: HashMap<String, String>,
    ) -> String;

    /// Adds a composite transform with `subtransforms` as its children.
    fn add_composite_transform(
        &self,
        resolved_name: &str,
        urn: Option<&str>,
        payload: Vec<u8>,
        inputs: HashMap<String, String>,
        outputs: HashMap<String, String>,
        subtransforms: Vec<String>,
    ) -> String;

    /// Finds the ID of the primitive transform that produces `pcollection_id`.
    fn producer_transform_id(&self, pcollection_id: &str) -> Option<String>;
}

impl PipelineInternals for Pipeline {
    fn lock(&self) -> MutexGuard<'_, PipelineInner> {
        self.lock()
    }

    fn unique_transform_name(&self, name: &str) -> String {
        self.unique_transform_name(name)
    }

    fn add_pcollection<T: 'static>(
        &self,
        name: &str,
        coder_id: &str,
        is_bounded: IsBounded,
    ) -> PCollection<T> {
        self.add_pcollection(name, coder_id, is_bounded)
    }

    fn add_pcollection_with_windowing<T: 'static>(
        &self,
        name: &str,
        coder_id: &str,
        is_bounded: IsBounded,
        windowing_strategy_id: &str,
    ) -> PCollection<T> {
        self.add_pcollection_with_windowing(name, coder_id, is_bounded, windowing_strategy_id)
    }

    fn add_transform(
        &self,
        resolved_name: &str,
        urn: &str,
        payload: Vec<u8>,
        inputs: HashMap<String, String>,
        outputs: HashMap<String, String>,
    ) -> String {
        self.add_transform(resolved_name, urn, payload, inputs, outputs)
    }

    fn add_composite_transform(
        &self,
        resolved_name: &str,
        urn: Option<&str>,
        payload: Vec<u8>,
        inputs: HashMap<String, String>,
        outputs: HashMap<String, String>,
        subtransforms: Vec<String>,
    ) -> String {
        self.add_composite_transform(resolved_name, urn, payload, inputs, outputs, subtransforms)
    }

    fn producer_transform_id(&self, pcollection_id: &str) -> Option<String> {
        self.producer_transform_id(pcollection_id)
    }
}
