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

//! Output routing tables and per-operator metadata for the operator chain.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use beam::coders::SkipPlan;
use beam::schema::Schema;
use beam::transforms::display_data::DisplayDataItem;
use beam_model::pipeline::PTransform;

use super::framing::SinkTarget;
use crate::state::tables::FastHashMap;

/// The position of a PCollection in `OperatorGraph::pcollections`.
pub(super) type PCollIdx = usize;

/// The targets of the outputs of a transform, as indices into `OperatorGraph::pcollections`.
#[derive(Clone, Debug, Default)]
pub(in crate::bundle_processor) struct OutputRouting {
    pub(super) by_tag: FastHashMap<String, PCollIdx>,
    /// Output tags and targets in slot order, for indexed lookup without hashing.
    by_index: Vec<(Box<str>, PCollIdx)>,
    pub(super) default_pcoll: Option<PCollIdx>,
}

impl OutputRouting {
    pub(in crate::bundle_processor) fn implicit_main_output<V>(
        outputs: &FastHashMap<String, V>,
    ) -> Option<&V> {
        if outputs.len() == 1 {
            outputs.values().next()
        } else {
            ["out", "main", "", "0"]
                .iter()
                .find_map(|&k| outputs.get(k))
        }
    }

    pub(super) fn from_transform(transform: &PTransform, pcolls: &PCollectionIds) -> Self {
        let mut by_tag: FastHashMap<String, PCollIdx> = transform
            .outputs
            .iter()
            .filter_map(|(tag, pcoll)| Some((tag.clone(), pcolls.get(pcoll)?)))
            .collect();
        let default_pcoll = Self::implicit_main_output(&by_tag).copied();
        let display_tags: HashMap<usize, (Box<str>, PCollIdx)> = transform
            .display_data
            .iter()
            .filter_map(|dd| DisplayDataItem::from_proto(dd).ok())
            .filter_map(|item| {
                let idx = item
                    .key
                    .strip_prefix("output_tag_")?
                    .parse::<usize>()
                    .ok()?;
                let tag = item.value.as_str()?;
                let &pcoll = by_tag.get(tag)?;
                Some((idx, (Box::<str>::from(tag), pcoll)))
            })
            .collect();

        let mut sorted_tags: Vec<String> = by_tag.keys().cloned().collect();
        sorted_tags.sort_unstable();

        // Populate slot order from exact numeric tags, contiguous display-data tags, or sorted
        // output tags before inserting numeric fallback aliases into `by_tag`.
        let by_index = (!by_tag.is_empty())
            .then(|| {
                (0..by_tag.len())
                    .map(|idx| {
                        let key = idx.to_string();
                        let &pcoll = by_tag.get(&key)?;
                        Some((key.into_boxed_str(), pcoll))
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .flatten()
            .or_else(|| {
                (!display_tags.is_empty())
                    .then(|| {
                        (0..display_tags.len())
                            .map(|idx| display_tags.get(&idx).cloned())
                            .collect::<Option<Vec<_>>>()
                    })
                    .flatten()
            })
            .unwrap_or_else(|| {
                sorted_tags
                    .iter()
                    .filter_map(|tag| Some((Box::<str>::from(tag.as_str()), *by_tag.get(tag)?)))
                    .collect()
            });

        let fallbacks: Vec<(String, PCollIdx)> = (0..sorted_tags.len())
            .filter_map(|idx| {
                let pcoll = display_tags
                    .get(&idx)
                    .map(|(_, pcoll)| *pcoll)
                    .or_else(|| by_tag.get(&format!("part_{idx}")).copied())
                    .or_else(|| by_tag.get(&format!("out_{idx}")).copied())
                    .or_else(|| by_tag.get(&sorted_tags[idx]).copied())?;
                Some((idx.to_string(), pcoll))
            })
            .chain(
                display_tags
                    .iter()
                    .map(|(idx, (_, pcoll))| (idx.to_string(), *pcoll)),
            )
            .collect();
        fallbacks.into_iter().for_each(|(key, pcoll)| {
            by_tag.entry(key).or_insert(pcoll);
        });

        Self {
            by_tag,
            by_index,
            default_pcoll,
        }
    }

    #[inline]
    pub(super) fn resolve(&self, tag: &str) -> Option<PCollIdx> {
        if tag.is_empty() {
            return self.default_pcoll;
        }
        self.by_tag.get(tag).copied()
    }

    /// Resolves output `tag` at slot `index` without hashing, falling back to [`Self::resolve`].
    #[inline]
    pub(super) fn resolve_indexed(&self, index: usize, tag: &str) -> Option<PCollIdx> {
        if let Some((slot_tag, pcoll)) = self.by_index.get(index)
            && slot_tag.as_ref() == tag
        {
            return Some(*pcoll);
        }
        self.resolve(tag)
    }
}

/// One transform of the bundle, in the form that the per-element path uses.
pub(super) struct Operator {
    /// The transform id, used for failures and for user metrics recorded during its calls.
    pub(super) id: Arc<str>,
    pub(super) routing: OutputRouting,
    /// The position in `OperatorGraph::operators`. It is also the slot of the handler in
    /// the `Instances` of the processor and in the execution-time sampler.
    pub(super) index: usize,
    /// True when the operator reads the encoded key of the element, for user state or
    /// timers. Such an operator always gets bytes, because the key is sliced from them.
    pub(super) needs_key_bytes: bool,
    /// True when the transform declared bundle finalization, so the runner finalizes its
    /// bundles. Only such an operator gets the bundle finalizer.
    pub(super) requests_finalization: bool,
    /// The main input PCollection. A fired timer decodes its key with the Row schema of it.
    pub(super) main_input: Option<PCollIdx>,
    /// Allowed lateness of the main input windowing strategy.
    pub(super) allowed_lateness: Duration,
}

/// The data, resolved once, that the per-element path needs to deliver on one PCollection.
pub(super) struct PCollectionRoute {
    pub(super) id: String,
    /// The consumer operators, as indices into `OperatorGraph::operators`.
    pub(super) consumers: Vec<usize>,
    /// The data sinks that read the PCollection.
    pub(super) sinks: Vec<SinkTarget>,
    /// The single operator that receives the elements by value, if any. Set only with exactly
    /// one consumer operator, no data sink, and an operator that does not need key bytes.
    pub(super) typed_consumer: Option<usize>,
    /// The Row schema, for schema-aware transforms.
    pub(super) schema: Option<Arc<Schema>>,
    /// True when the elements must carry encoded window bytes (see
    /// [`super::framing::requires_window_bytes`]).
    pub(super) needs_window_bytes: bool,
    /// Finds the end of the key of each element, if the elements are key-value pairs.
    pub(super) key_skip: Option<SkipPlan>,
}

/// Assigns every PCollection id a [`PCollIdx`], in first-seen order.
#[derive(Default)]
pub(super) struct PCollectionIds {
    pub(super) ids: Vec<String>,
    index: HashMap<String, PCollIdx>,
}

impl PCollectionIds {
    pub(super) fn insert(mut self, id: &str) -> Self {
        if !self.index.contains_key(id) {
            self.index.insert(id.to_string(), self.ids.len());
            self.ids.push(id.to_string());
        }
        self
    }

    pub(super) fn get(&self, id: &str) -> Option<PCollIdx> {
        self.index.get(id).copied()
    }
}
