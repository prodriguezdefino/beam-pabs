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

//! `CombinePerKey` and the DoFns of its stages.

use std::hash::Hash;
use std::marker::PhantomData;
use std::sync::Arc;

use beam_model::pipeline as proto;
use prost::Message;

use super::fanout::expand_fanout;
use super::partial::PartialCombineHandler;
use super::registered::{CombinePhase, CombineSpecs, CombineStage};
use super::{CombineFn, CombineFnWithContext, NoSideInputs};
use crate::coders::{BeamIterable, DefaultCoder};
use crate::pipeline::{
    URN_COMBINE_GROUPED_VALUES, URN_COMBINE_PER_KEY, URN_RUST_COMBINE_FN, URN_RUST_DOFN, stage_key,
};
use crate::transforms::dofn::DoFnHandler;
use crate::transforms::{
    DisplayDataBuilder, DoFn, GroupByKey, PTransform, ParDo, ProcessContext, TransformFn,
};
use crate::values::{IntoSideInputs, PCollection};

/// Aggregates the values of each key with a [`CombineFn`].
///
/// ```text
/// (K, V)  --GroupByKey-->  (K, [V])  --CombineGroupedValues-->  (K, Out)
/// ```
///
/// The composite carries a `CombinePayload`, so a runner that lifts it combines the values of
/// each key before the shuffle: about one accumulator per key and bundle goes through the
/// shuffle. The lifted stages run in this SDK, with the same functions as the stages above.
///
/// With [`with_side_inputs`](Self::with_side_inputs), the function is a
/// [`CombineFnWithContext`] that reads side inputs `S`, and the runner does not lift the
/// combine.
pub struct CombinePerKey<K, CF, S = NoSideInputs> {
    pub(super) combine_fn: Arc<CF>,
    fanout: usize,
    pub(super) side_inputs: S,
    _marker: PhantomData<K>,
}

impl<K, CF> CombinePerKey<K, CF> {
    /// Creates a transform that combines the values of each key and window with `combine_fn`.
    pub fn new(combine_fn: CF) -> Self {
        Self::shared(Arc::new(combine_fn))
    }

    /// Creates a per-key transform that shares its combine function with the caller.
    pub(super) fn shared(combine_fn: Arc<CF>) -> Self {
        Self::with_context(combine_fn, NoSideInputs)
    }

    /// Gives the side inputs `views` to the [`CombineFnWithContext`] of this transform.
    pub fn with_side_inputs<V>(self, views: V) -> CombinePerKey<K, CF, V::Owned>
    where
        V: IntoSideInputs,
        CF: CombineFnWithContext<V::Owned>,
    {
        CombinePerKey::with_context(self.combine_fn, views.into_side_inputs())
    }
}

impl<K, CF, S> CombinePerKey<K, CF, S> {
    /// A per-key transform of `combine_fn` with side inputs `side_inputs`.
    pub(super) fn with_context(combine_fn: Arc<CF>, side_inputs: S) -> Self {
        Self {
            combine_fn,
            fanout: 1,
            side_inputs,
            _marker: PhantomData,
        }
    }
}

impl<K, CF: CombineFn> CombinePerKey<K, CF> {
    /// Splits each key across `fanout` intermediate shards before the final merge.
    ///
    /// Each bundle picks one shard in `0..fanout`, so the spread grows with the number of
    /// bundles. Values `0` and `1` turn fanout off.
    pub fn with_hot_key_fanout(mut self, fanout: usize) -> Self {
        self.fanout = fanout;
        self
    }
}

impl<K, CF> PTransform<PCollection<(K, CF::Input)>> for CombinePerKey<K, CF>
where
    K: DefaultCoder + Eq + Hash,
    CF: CombineFn,
{
    type Output = PCollection<(K, CF::Output)>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text("transform", "CombinePerKey");
        builder.add_text("combine_fn", std::any::type_name::<CF>());
        if self.fanout > 1 {
            builder.add_integer("fanout", i64::try_from(self.fanout).unwrap_or(i64::MAX));
        }
    }

    fn expand(self, input: &PCollection<(K, CF::Input)>) -> PCollection<(K, CF::Output)> {
        if self.fanout > 1 {
            expand_fanout(input, &self.combine_fn, self.fanout)
        } else {
            combine_single_stage::<K, CF, K, CF>(
                input,
                self.combine_fn.as_ref(),
                CombinePhase::Full,
                |stage| typed_stage::<K, CF>(stage, Arc::clone(&self.combine_fn)),
            )
        }
    }
}

/// Expands one `CombinePerKey` stage (`GroupByKey` + `CombineGroupedValues`) and sets its
/// composite `URN_COMBINE_PER_KEY` spec.
pub(super) fn combine_single_stage<StageK, StageCF, RegK, RegCF>(
    input: &PCollection<(StageK, StageCF::Input)>,
    reg_fn: &RegCF,
    phase: CombinePhase,
    build_stage: impl Fn(CombineStage) -> TransformFn,
) -> PCollection<(StageK, StageCF::Output)>
where
    StageK: DefaultCoder + Eq + Hash,
    StageCF: CombineFn,
    RegK: DefaultCoder + 'static,
    RegCF: 'static,
{
    let pipeline = input.pipeline();
    let name = pipeline.scope_name().unwrap_or_default();
    let accum_coder_id = StageCF::Accum::register_coder(pipeline);
    let key_coder_id = pipeline
        .kv_coder_parts(&input.coder_id())
        .map(|(key, _)| key);

    // A registered `CombineFn` goes into the payload, so the worker needs no rebuilt
    // pipeline for any stage. If the key coder cannot be determined (e.g. custom KV coder
    // without registered components) or is not registered, fall back to the rebuild path,
    // where the payload holds the composite name as the handler key.
    let specs = CombineSpecs::new::<RegK, RegCF>(pipeline, reg_fn, key_coder_id.as_deref(), phase);
    let combine_fn = specs.as_ref().map_or_else(
        || proto::FunctionSpec {
            urn: URN_RUST_COMBINE_FN.to_string(),
            payload: name.clone().into_bytes(),
        },
        CombineSpecs::combine_fn,
    );
    let payload = proto::CombinePayload {
        combine_fn: Some(combine_fn),
        accumulator_coder_id: accum_coder_id,
    }
    .encode_to_vec();

    let grouped = input.apply("GroupByKey", GroupByKey::new());
    let grouped_do_fn = match &specs {
        Some(specs) => specs.combine_fn(),
        None => proto::FunctionSpec {
            urn: URN_RUST_DOFN.to_string(),
            payload: stage_key(&name, CombineStage::CombineGroupedValues).into_bytes(),
        },
    };
    let output = grouped.apply(
        "CombineGroupedValues",
        CombineGroupedValues::<StageK, StageCF> {
            key_coder_id,
            combine_payload: payload.clone(),
            do_fn: grouped_do_fn,
            _marker: PhantomData,
        },
    );
    pipeline.record_composite_spec(URN_COMBINE_PER_KEY, payload);

    if specs.is_some() {
        return output;
    }

    // A runner asks for the function of each stage by the composite name and the stage
    // name, both from the stage payload and URN. Do not use the transform id: runners make
    // their own ids (Prism uses `e{composite}_lift`).
    for stage in [
        CombineStage::Precombine,
        CombineStage::Merge,
        CombineStage::Extract,
        CombineStage::ConvertToAccumulators,
        CombineStage::CombineGroupedValues,
    ] {
        pipeline.register_transform_handler(stage_key(&name, stage), build_stage(stage));
    }

    output
}

/// Builds the handler of `stage` for a concrete key type `K`.
pub(super) fn typed_stage<K, CF>(stage: CombineStage, combine_fn: Arc<CF>) -> TransformFn
where
    K: DefaultCoder + Eq + Hash,
    CF: CombineFn,
{
    match stage {
        CombineStage::Precombine => typed_precombine::<K, CF>(combine_fn),
        CombineStage::Merge => Arc::new(DoFnHandler::new(MergeOnlyFn::<K, CF>::new(combine_fn))),
        CombineStage::Extract => {
            Arc::new(DoFnHandler::new(ExtractOnlyFn::<K, CF>::new(combine_fn)))
        }
        CombineStage::ConvertToAccumulators => Arc::new(DoFnHandler::new(
            ConvertToAccumulatorsFn::<K, CF>::new(combine_fn),
        )),
        CombineStage::CombineGroupedValues => Arc::new(DoFnHandler::new(CombineGroupedValuesFn::<
            K,
            CF,
        >::new(combine_fn))),
    }
}

/// Builds the precombine handler on key `K`.
pub(super) fn typed_precombine<K, CF>(combine_fn: Arc<CF>) -> TransformFn
where
    K: DefaultCoder + Eq + Hash,
    CF: CombineFn,
{
    Arc::new(PartialCombineHandler::<K, CF>::new(combine_fn))
}

/// Composite after `GroupByKey` carrying `URN_COMBINE_GROUPED_VALUES` and wrapping one leaf
/// `ParDo` primitive so runners that fuse without combine lifting run the `ParDo`. The output
/// keeps the key coder of the input so a row key keeps its schema.
struct CombineGroupedValues<K, CF> {
    key_coder_id: Option<String>,
    combine_payload: Vec<u8>,
    do_fn: proto::FunctionSpec,
    _marker: PhantomData<(K, CF)>,
}

impl<K: DefaultCoder, CF: CombineFn> PTransform<PCollection<(K, BeamIterable<CF::Input>)>>
    for CombineGroupedValues<K, CF>
{
    type Output = PCollection<(K, CF::Output)>;

    fn expand(self, grouped: &PCollection<(K, BeamIterable<CF::Input>)>) -> Self::Output {
        let pipeline = grouped.pipeline();
        let coder_id = match self.key_coder_id {
            Some(key) => {
                let value = CF::Output::register_coder(pipeline);
                pipeline.register_kv_coder(key, value)
            }
            None => <(K, CF::Output)>::register_coder(pipeline),
        };
        let output = grouped.apply("ParDo", ParDo::from_spec(self.do_fn, coder_id));
        pipeline.record_composite_spec(URN_COMBINE_GROUPED_VALUES, self.combine_payload);
        output
    }
}

/// Combines the grouped values of a key into the output value, when no runner lifts the
/// combine.
pub(super) struct CombineGroupedValuesFn<K, CF> {
    combine_fn: Arc<CF>,
    _marker: PhantomData<K>,
}

impl<K, CF> CombineGroupedValuesFn<K, CF> {
    pub(super) fn new(combine_fn: Arc<CF>) -> Self {
        Self {
            combine_fn,
            _marker: PhantomData,
        }
    }
}

impl<K, CF> Clone for CombineGroupedValuesFn<K, CF> {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(&self.combine_fn))
    }
}

impl<K, CF> DoFn for CombineGroupedValuesFn<K, CF>
where
    K: DefaultCoder,
    CF: CombineFn,
{
    type In = (K, BeamIterable<CF::Input>);
    type Out = (K, CF::Output);

    fn process_element(
        &mut self,
        (key, values): Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> crate::Result {
        let accumulator = values.try_into_iter().try_fold(
            self.combine_fn.create_accumulator()?,
            |accumulator, value| {
                let value = value.map_err(|e| format!("Failed to read a grouped value: {e}"))?;
                self.combine_fn.add_input(accumulator, value)
            },
        )?;
        out.emit((key, self.combine_fn.extract_output(accumulator)?))
    }
}

/// Lifted stage that turns each value into an accumulator of its own.
pub(super) struct ConvertToAccumulatorsFn<K, CF> {
    combine_fn: Arc<CF>,
    _marker: PhantomData<K>,
}

impl<K, CF> ConvertToAccumulatorsFn<K, CF> {
    pub(super) fn new(combine_fn: Arc<CF>) -> Self {
        Self {
            combine_fn,
            _marker: PhantomData,
        }
    }
}

impl<K, CF> Clone for ConvertToAccumulatorsFn<K, CF> {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(&self.combine_fn))
    }
}

impl<K, CF> DoFn for ConvertToAccumulatorsFn<K, CF>
where
    K: DefaultCoder,
    CF: CombineFn,
{
    type In = (K, CF::Input);
    type Out = (K, CF::Accum);

    fn process_element(
        &mut self,
        (key, value): Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> crate::Result {
        let accumulator = self
            .combine_fn
            .add_input(self.combine_fn.create_accumulator()?, value)?;
        out.emit((key, accumulator))
    }
}

/// Maximum accumulators read per chunk when merging a state-backed [`BeamIterable`].
const MERGE_CHUNK_SIZE: usize = 1024;

/// Merges an in-memory vector of accumulators, using `merge_two` for pairs.
pub(super) fn merge_vec<CF: CombineFn>(
    combine_fn: &CF,
    accumulators: Vec<CF::Accum>,
) -> crate::Result<CF::Accum> {
    match accumulators.len() {
        0 => combine_fn.create_accumulator(),
        2 => match <[_; 2]>::try_from(accumulators) {
            Ok([left, right]) => combine_fn.merge_two(left, right),
            Err(accs) => combine_fn.merge_accumulators(accs),
        },
        _ => combine_fn.merge_accumulators(accumulators),
    }
}

/// Merges all accumulators from `accumulators`, streaming in chunks when state-backed.
pub(super) fn merge_iterable<CF: CombineFn>(
    combine_fn: &CF,
    accumulators: BeamIterable<CF::Accum>,
) -> crate::Result<CF::Accum> {
    if accumulators.is_in_memory() {
        let accs = accumulators
            .into_vec()
            .map_err(|e| format!("Failed to fetch accumulators: {e}"))?;
        return merge_vec(combine_fn, accs);
    }
    let mut iter = accumulators.try_into_iter();
    let mut running: Option<CF::Accum> = None;
    while let Some(first) = iter.next() {
        let first = first.map_err(|e| format!("Failed to fetch accumulators: {e}"))?;
        let Some(second) = iter.next() else {
            return match running {
                Some(acc) => combine_fn.merge_two(acc, first),
                None => combine_fn.merge_accumulators(vec![first]),
            };
        };
        let second = second.map_err(|e| format!("Failed to fetch accumulators: {e}"))?;
        let mut chunk = Vec::new();
        if let Some(acc) = running.take() {
            chunk.push(acc);
        }
        chunk.push(first);
        chunk.push(second);
        for _ in 2..MERGE_CHUNK_SIZE {
            let Some(item) = iter.next() else {
                break;
            };
            chunk.push(item.map_err(|e| format!("Failed to fetch accumulators: {e}"))?);
        }
        running = Some(merge_vec(combine_fn, chunk)?);
    }
    match running {
        Some(acc) => Ok(acc),
        None => combine_fn.create_accumulator(),
    }
}

/// Merge stage of a lifted combine.
pub(super) struct MergeOnlyFn<K, CF> {
    combine_fn: Arc<CF>,
    _marker: PhantomData<K>,
}

impl<K, CF> MergeOnlyFn<K, CF> {
    pub(super) fn new(combine_fn: Arc<CF>) -> Self {
        Self {
            combine_fn,
            _marker: PhantomData,
        }
    }
}

impl<K, CF> Clone for MergeOnlyFn<K, CF> {
    fn clone(&self) -> Self {
        Self {
            combine_fn: Arc::clone(&self.combine_fn),
            _marker: PhantomData,
        }
    }
}

impl<K, CF> DoFn for MergeOnlyFn<K, CF>
where
    K: DefaultCoder,
    CF: CombineFn,
{
    type In = (K, BeamIterable<CF::Accum>);
    type Out = (K, CF::Accum);

    fn process_element(
        &mut self,
        (key, accumulators): (K, BeamIterable<CF::Accum>),
        out: &mut ProcessContext<(K, CF::Accum)>,
    ) -> crate::Result {
        let merged = merge_iterable(self.combine_fn.as_ref(), accumulators)?;
        out.emit((key, merged))
    }
}

/// Extract stage of a lifted combine.
pub(super) struct ExtractOnlyFn<K, CF> {
    combine_fn: Arc<CF>,
    _marker: PhantomData<K>,
}

impl<K, CF> ExtractOnlyFn<K, CF> {
    pub(super) fn new(combine_fn: Arc<CF>) -> Self {
        Self {
            combine_fn,
            _marker: PhantomData,
        }
    }
}

impl<K, CF> Clone for ExtractOnlyFn<K, CF> {
    fn clone(&self) -> Self {
        Self {
            combine_fn: Arc::clone(&self.combine_fn),
            _marker: PhantomData,
        }
    }
}

impl<K, CF> DoFn for ExtractOnlyFn<K, CF>
where
    K: DefaultCoder,
    CF: CombineFn,
{
    type In = (K, CF::Accum);
    type Out = (K, CF::Output);

    fn process_element(
        &mut self,
        (key, accumulator): (K, CF::Accum),
        out: &mut ProcessContext<(K, CF::Output)>,
    ) -> crate::Result {
        out.emit((key, self.combine_fn.extract_output(accumulator)?))
    }
}
