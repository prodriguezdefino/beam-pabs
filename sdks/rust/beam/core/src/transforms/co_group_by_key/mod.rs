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

//! [`CoGroupByKey`] groups two or more [`PCollection`]s that share a key type `K`.

mod result;
mod union;

pub use result::*;
pub use union::*;

use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::sync::Arc;

use super::{
    ClosureFn, DisplayDataBuilder, Flatten, GroupByKey, HasDisplayData, PTransform, ParDo,
    TryPTransform,
};
use crate::coders::{
    BeamIterable, CoderError, DefaultCoder, StreamingSuffix, URN_KV, coder_urn, extract_row_schema,
};
use crate::pipeline::{Pipeline, PipelineError};
use crate::schema::Schema;
use crate::values::{IsBounded, PCollection, PInput};

/// Maximum elements buffered before a state-backed group switches to streaming.
pub(crate) const MAX_BUFFERED_ITEMS: usize = 10_000;

/// Maximum encoded bytes buffered before a state-backed group switches to streaming.
pub(crate) const MAX_BUFFERED_BYTES: usize = 8 * 1024 * 1024;

/// Reopens a state-backed stream of [`RawUnionValue`] items from the start of the group.
pub(crate) type RawUnionOpener =
    Arc<dyn Fn() -> Result<StreamingSuffix<RawUnionValue>, CoderError> + Send + Sync>;

/// A typed tag for one input of a [`KeyedPCollectionTuple`] and its values in a [`CoGbkResult`].
pub struct TupleTag<V> {
    name: String,
    _marker: PhantomData<fn() -> V>,
}

impl<V> TupleTag<V> {
    /// Creates a tag with the given name.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            _marker: PhantomData,
        }
    }

    /// The tag name.
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl<V> Clone for TupleTag<V> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            _marker: PhantomData,
        }
    }
}

impl<V> fmt::Debug for TupleTag<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TupleTag").field(&self.name).finish()
    }
}

impl<V> PartialEq for TupleTag<V> {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl<V> Eq for TupleTag<V> {}

impl<V> Hash for TupleTag<V> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl<V> fmt::Display for TupleTag<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

/// Keyed [`PCollection`]s with the same key type `K`, each under a unique tag name.
pub struct KeyedPCollectionTuple<K> {
    pipeline: Pipeline,
    tag_names: Vec<String>,
    /// The row schema of the values of each input, in tag order.
    schemas: Vec<Option<Arc<Schema>>>,
    inputs: Vec<TaggedInput<K>>,
}

/// One input of a [`KeyedPCollectionTuple`]. The transform that consumes the tuple calls
/// `tag` in its own name scope, so the tagging step is one of its children.
struct TaggedInput<K> {
    pcollection_id: String,
    /// Adds the step that encodes each value as a [`RawUnionValue`] with the input index.
    tag: Box<dyn Fn() -> PCollection<(K, RawUnionValue)>>,
}

impl<K: DefaultCoder + Eq + Hash> KeyedPCollectionTuple<K> {
    /// Creates an empty `KeyedPCollectionTuple` attached to `pipeline`.
    pub fn empty(pipeline: Pipeline) -> Self {
        Self {
            pipeline,
            tag_names: Vec::new(),
            schemas: Vec::new(),
            inputs: Vec::new(),
        }
    }

    /// Creates a `KeyedPCollectionTuple` that contains one keyed collection.
    pub fn of<V: DefaultCoder>(tag: &TupleTag<V>, pcoll: &PCollection<(K, V)>) -> Self {
        Self::empty(pcoll.pipeline().clone()).and(tag, pcoll)
    }

    /// Adds a keyed collection under `tag`. A `tag` whose name is already in this tuple is a
    /// construction error, and the collection is not added. A value that does not encode fails
    /// its bundle at run time.
    pub fn and<V: DefaultCoder>(mut self, tag: &TupleTag<V>, pcoll: &PCollection<(K, V)>) -> Self {
        let tag_name = tag.name().to_string();
        if self.tag_names.contains(&tag_name) {
            self.pipeline
                .record_construction_error(PipelineError::InvalidConstruction {
                    transform_id: format!("Tag[{tag_name}]"),
                    reason: format!("duplicate tag '{tag_name}' in KeyedPCollectionTuple"),
                });
            return self;
        }
        let Ok(union_tag) = i32::try_from(self.tag_names.len()) else {
            self.pipeline
                .record_construction_error(PipelineError::InvalidConstruction {
                    transform_id: format!("Tag[{tag_name}]"),
                    reason: "a KeyedPCollectionTuple has at most i32::MAX inputs".to_string(),
                });
            return self;
        };
        let step_name = format!("Tag[{tag_name}]");
        self.tag_names.push(tag_name);
        self.schemas.push(value_row_schema(pcoll));

        // The closure owns a handle to the input, because the step is added later.
        let input = pcoll.clone();
        let tag = move || {
            // A value that does not encode fails the bundle, so the runner retries it.
            input.apply(
                step_name.as_str(),
                ParDo::new(ClosureFn::new("Map", move |(k, v): (K, V), out| {
                    let value = v.encode()?;
                    out.emit((
                        k,
                        RawUnionValue {
                            tag: union_tag,
                            value,
                        },
                    ))
                })),
            )
        };
        self.inputs.push(TaggedInput {
            pcollection_id: pcoll.id().to_string(),
            tag: Box::new(tag),
        });
        self
    }

    /// Applies `transform` to this tuple under the name `name`.
    pub fn apply<Tform>(&self, name: impl Into<String>, transform: Tform) -> Tform::Output
    where
        Tform: PTransform<Self>,
    {
        self.pipeline
            .apply_scoped(&name.into(), PInput::pcollection_ids(self), || {
                transform.expand(self)
            })
    }

    /// Applies a fallible transform to this tuple under the name `name`.
    pub fn try_apply<Tform>(
        &self,
        name: impl Into<String>,
        transform: Tform,
    ) -> Result<Tform::Output, Tform::Error>
    where
        Tform: TryPTransform<Self>,
    {
        self.pipeline
            .try_apply_scoped(&name.into(), PInput::pcollection_ids(self), || {
                transform.try_expand(self)
            })
    }

    /// Adds the tagging step of each input in the innermost name scope, in tag order.
    fn tagged_collections(&self) -> Vec<PCollection<(K, RawUnionValue)>> {
        self.inputs.iter().map(|input| (input.tag)()).collect()
    }
}

impl<K> PInput for KeyedPCollectionTuple<K> {
    fn pipeline(&self) -> &Pipeline {
        &self.pipeline
    }

    /// The input PCollection of each tag.
    fn pcollection_ids(&self) -> HashMap<String, String> {
        self.tag_names
            .iter()
            .zip(&self.inputs)
            .map(|(tag, input)| (tag.clone(), input.pcollection_id.clone()))
            .collect()
    }
}

/// Groups elements of multiple keyed [`PCollection`]s by key.
#[derive(Default)]
pub struct CoGroupByKey;

impl CoGroupByKey {
    /// Creates a `CoGroupByKey` transform.
    pub fn new() -> Self {
        Self
    }
}

impl HasDisplayData for CoGroupByKey {
    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text("transform", "CoGroupByKey");
    }
}

impl<K: DefaultCoder + Eq + Hash> PTransform<KeyedPCollectionTuple<K>> for CoGroupByKey {
    type Output = PCollection<(K, CoGbkResult)>;

    fn expand(self, input: &KeyedPCollectionTuple<K>) -> Self::Output {
        input.pipeline.record_display_data(&self);
        if input.inputs.is_empty() {
            let pipeline = &input.pipeline;
            let name = pipeline.scope_name().unwrap_or_default();
            pipeline.record_construction_error(PipelineError::InvalidConstruction {
                transform_id: name.clone(),
                reason: "the KeyedPCollectionTuple is empty".to_string(),
            });
            let coder_id = <(K, CoGbkResult)>::register_coder(pipeline);
            return pipeline.add_pcollection(&format!("{name}.out"), &coder_id, IsBounded::Bounded);
        }

        let tagged = input.tagged_collections();
        let flattened = Flatten::pcollections("Flatten", &tagged.iter().collect::<Vec<_>>());
        let grouped = flattened.apply("GroupByKey", GroupByKey::new());
        let tag_names: Arc<[String]> = input.tag_names.clone().into();
        let schemas: Arc<[Option<Arc<Schema>>]> = input.schemas.clone().into();
        grouped.apply(
            "ConstructCoGbkResult",
            ParDo::new(ClosureFn::new(
                "ConstructCoGbkResult",
                move |(k, raw_values): (K, BeamIterable<RawUnionValue>), ctx| {
                    ctx.emit((k, construct_result(&tag_names, &schemas, raw_values)?))
                },
            )),
        )
    }
}

/// Builds the `CoGbkResult` of one key. In-memory groups and small state-backed groups stay
/// in `Vec<Vec<Vec<u8>>>` by tag position; oversized state-backed groups switch to lazy
/// streaming from the reopenable state source.
fn construct_result(
    tag_names: &Arc<[String]>,
    schemas: &Arc<[Option<Arc<Schema>>]>,
    raw_values: BeamIterable<RawUnionValue>,
) -> crate::Result<CoGbkResult> {
    let tag_count = tag_names.len();
    match raw_values.try_into_in_memory() {
        Ok(elements) => {
            let mut by_tag: Vec<Vec<Vec<u8>>> = vec![Vec::new(); tag_count];
            for RawUnionValue { tag, value } in elements {
                let Some(values) = usize::try_from(tag)
                    .ok()
                    .and_then(|index| by_tag.get_mut(index))
                else {
                    return Err(format!(
                        "CoGroupByKey read a value with tag {tag} but has {tag_count} inputs"
                    )
                    .into());
                };
                values.push(value);
            }
            Ok(CoGbkResult::new(
                Arc::clone(tag_names),
                by_tag,
                Arc::clone(schemas),
            ))
        }
        Err(raw_values) => construct_state_backed_result(tag_names, schemas, raw_values),
    }
}

fn construct_state_backed_result(
    tag_names: &Arc<[String]>,
    schemas: &Arc<[Option<Arc<Schema>>]>,
    raw_values: BeamIterable<RawUnionValue>,
) -> crate::Result<CoGbkResult> {
    let tag_count = tag_names.len();
    let reopen = raw_values.reopen_fn();
    let mut by_tag: Vec<Vec<Vec<u8>>> = vec![Vec::new(); tag_count];
    let mut total_items: usize = 0;
    let mut total_bytes: usize = 0;

    for rv in raw_values.try_into_iter() {
        let RawUnionValue { tag, value } =
            rv.map_err(|e| format!("CoGroupByKey failed to read a grouped value: {e}"))?;
        let Some(values) = usize::try_from(tag)
            .ok()
            .and_then(|index| by_tag.get_mut(index))
        else {
            return Err(format!(
                "CoGroupByKey read a value with tag {tag} but has {tag_count} inputs"
            )
            .into());
        };
        let next_items = total_items + 1;
        let next_bytes = total_bytes.saturating_add(value.len());
        if let Some(reopen) = reopen.as_ref()
            && (next_items > MAX_BUFFERED_ITEMS || next_bytes > MAX_BUFFERED_BYTES)
        {
            return Ok(CoGbkResult::streaming(
                Arc::clone(tag_names),
                Arc::clone(reopen),
                Arc::clone(schemas),
            ));
        }
        values.push(value);
        total_items = next_items;
        total_bytes = next_bytes;
    }
    Ok(CoGbkResult::new(
        Arc::clone(tag_names),
        by_tag,
        Arc::clone(schemas),
    ))
}

/// The row schema of the values of `pcoll`, from the value component of its `KV` coder.
pub(crate) fn value_row_schema<K: 'static, V: 'static>(
    pcoll: &PCollection<(K, V)>,
) -> Option<Arc<Schema>> {
    let coder_id = pcoll.coder_id();
    let pipeline = pcoll.pipeline().lock();
    let coders = &pipeline.components.coders;
    let value_coder_id = coders
        .get(&coder_id)
        .filter(|coder| coder_urn(coder) == URN_KV)?
        .component_coder_ids
        .get(1)?;
    extract_row_schema(value_coder_id, coders)
}
