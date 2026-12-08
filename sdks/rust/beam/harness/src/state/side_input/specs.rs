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

//! The side inputs of a descriptor and the kinds of their cells.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use beam::internals::{SideInputError, extract_side_inputs};
use beam::values::{SideInputWindowing, URN_SIDE_INPUT_MULTIMAP};
use beam_model::fn_execution::{ProcessBundleDescriptor, StateKey};
use beam_model::pipeline::Coder;

use crate::state::framing::RunnerFraming;
use crate::state::tables::{FastHashMap, StateCellKey};

/// Identifies one side input by `(transform_id, side_input_id)`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct TransformTagKey {
    transform_id: String,
    tag: String,
}

/// Borrowed view shared by [`TransformTagKey`] and `(&str, &str)` so map lookups do not
/// allocate.
trait TransformTagParts {
    fn parts(&self) -> (&str, &str);
}

impl TransformTagParts for TransformTagKey {
    #[inline]
    fn parts(&self) -> (&str, &str) {
        (&self.transform_id, &self.tag)
    }
}

impl TransformTagParts for (&str, &str) {
    #[inline]
    fn parts(&self) -> (&str, &str) {
        *self
    }
}

impl<'a> Borrow<dyn TransformTagParts + 'a> for TransformTagKey {
    fn borrow(&self) -> &(dyn TransformTagParts + 'a) {
        self
    }
}

impl Hash for TransformTagKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl Hash for dyn TransformTagParts + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl PartialEq for dyn TransformTagParts + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn TransformTagParts + '_ {}

/// One side input of a descriptor, with its framings and windowing.
pub(super) struct SideInputMeta {
    pub(super) transform_id: String,
    pub(super) side_input_id: String,
    /// The framing of the elements of an iterable read.
    pub(super) elem_framing: RunnerFraming,
    /// The framing of a multimap key. `None` for a side input that is not a multimap.
    pub(super) key_framing: Option<RunnerFraming>,
    /// The framing of the values of a multimap read.
    pub(super) value_framing: RunnerFraming,
    /// The `window_mapping_fn` of the side input, decoded once for the descriptor.
    pub(super) windowing: Result<SideInputWindowing, String>,
}

/// The side inputs that the transforms of a descriptor read, with their framings. A
/// processor builds it once and its bundles share it.
pub struct SideInputSpecs {
    pub(super) metas: Vec<SideInputMeta>,
    /// Maps a `(transform id, tag)` pair to an index in `metas`.
    by_transform_and_tag: FastHashMap<TransformTagKey, usize>,
    /// Maps a tag to an index in `metas`, for a read that does not name its transform.
    by_tag: FastHashMap<String, usize>,
}

impl SideInputSpecs {
    /// The side inputs of `descriptor`, or `None` if no transform reads one.
    pub fn from_descriptor(
        descriptor: &ProcessBundleDescriptor,
        coders: &Arc<HashMap<String, Coder>>,
    ) -> Option<Self> {
        let metas: Vec<SideInputMeta> = descriptor
            .transforms
            .iter()
            .flat_map(|(t_id, transform)| {
                extract_side_inputs(transform)
                    .into_iter()
                    .filter_map(move |(tag, side_input)| {
                        let pcol_id = transform.inputs.get(&tag)?;
                        let elem_coder_id = descriptor
                            .pcollections
                            .get(pcol_id)
                            .map_or("", |p| p.coder_id.as_str());
                        let components = descriptor
                            .coders
                            .get(elem_coder_id)
                            .map_or(&[][..], |c| c.component_coder_ids.as_slice());
                        let value_coder_id =
                            components.get(1).map_or(elem_coder_id, String::as_str);
                        let is_multimap = side_input
                            .access_pattern
                            .as_ref()
                            .is_some_and(|p| p.urn == URN_SIDE_INPUT_MULTIMAP);
                        let key_framing = components
                            .first()
                            .filter(|_| is_multimap)
                            .map(|key_coder_id| RunnerFraming::new(key_coder_id, coders));
                        let windowing = side_input
                            .window_mapping_fn
                            .as_ref()
                            .ok_or_else(|| "the descriptor has no window_mapping_fn".to_string())
                            .and_then(SideInputWindowing::from_proto);
                        Some(SideInputMeta {
                            transform_id: t_id.clone(),
                            side_input_id: tag,
                            elem_framing: RunnerFraming::new(elem_coder_id, coders),
                            key_framing,
                            value_framing: RunnerFraming::new(value_coder_id, coders),
                            windowing,
                        })
                    })
            })
            .collect();

        if metas.is_empty() {
            return None;
        }

        let by_transform_and_tag = metas
            .iter()
            .enumerate()
            .map(|(index, m)| {
                (
                    TransformTagKey {
                        transform_id: m.transform_id.clone(),
                        tag: m.side_input_id.clone(),
                    },
                    index,
                )
            })
            .collect();
        let by_tag = metas
            .iter()
            .enumerate()
            .map(|(index, m)| (m.side_input_id.clone(), index))
            .collect();

        Some(Self {
            metas,
            by_transform_and_tag,
            by_tag,
        })
    }

    /// The side input that `tag` names, with its index in `metas`. A read in a transform
    /// looks first among the side inputs of that transform.
    pub(super) fn resolve(
        &self,
        transform_id: Option<&str>,
        tag: &str,
    ) -> Result<(usize, &SideInputMeta), SideInputError> {
        transform_id
            .and_then(|curr_t| {
                let key = (curr_t, tag);
                self.by_transform_and_tag
                    .get(&key as &dyn TransformTagParts)
            })
            .or_else(|| self.by_tag.get(tag))
            .and_then(|&index| Some((index, self.metas.get(index)?)))
            .ok_or_else(|| SideInputError::MissingReader {
                tag: tag.to_string(),
            })
    }
}

/// The kind of a side input cell. The iterable, multimap and multimap-keys cells of one side
/// input and window are different cells.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum CellKind {
    Iterable,
    Multimap,
    MultimapKeys,
}

impl CellKind {
    pub(super) fn state_key_fn(self) -> fn(&StateCellKey) -> StateKey {
        match self {
            Self::Iterable => StateCellKey::iterable_side_input_key,
            Self::Multimap => StateCellKey::multimap_side_input_key,
            Self::MultimapKeys => StateCellKey::multimap_keys_side_input_key,
        }
    }
}
