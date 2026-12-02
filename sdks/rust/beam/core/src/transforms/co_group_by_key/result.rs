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

//! [`CoGbkResult`], the grouped values of one key, and its coder.

use std::fmt;
use std::io::Write;
use std::sync::Arc;

use super::{RawUnionOpener, RawUnionValue, TupleTag};
use crate::coders::{
    BeamIterable, Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder,
    FieldMapCache, StreamingSuffix, URN_KV,
};
use crate::schema::Schema;

/// Sized wrapper around a reopen closure so `Arc::ptr_eq` compares thin data pointers.
struct StreamingSource {
    open: RawUnionOpener,
}

/// Backing storage of a [`CoGbkResult`].
#[derive(Clone)]
enum CoGbkValues {
    /// Grouped values fit in memory, indexed by tag position.
    InMemory(Vec<Vec<Vec<u8>>>),
    /// The state-backed group exceeded the in-memory cap and streams per tag on demand.
    Streaming(Arc<StreamingSource>),
}

/// Filters a reopened state-backed union stream to one tag and decodes its elements lazily.
struct TagFilterIter<V> {
    iter: StreamingSuffix<RawUnionValue>,
    target_tag: i32,
    tag_count: usize,
    schema: Option<Arc<Schema>>,
    field_map: FieldMapCache<V>,
}

impl<V: DefaultCoder> Iterator for TagFilterIter<V> {
    type Item = Result<V, CoderError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let rv = match self.iter.next()? {
                Ok(rv) => rv,
                Err(e) => return Some(Err(e)),
            };
            if !usize::try_from(rv.tag).is_ok_and(|index| index < self.tag_count) {
                return Some(Err(CoderError::Format(format!(
                    "CoGroupByKey read a value with tag {} but has {} inputs",
                    rv.tag, self.tag_count
                ))));
            }
            if rv.tag != self.target_tag {
                continue;
            }
            let decoded = self
                .field_map
                .decode(&rv.value, self.schema.as_ref(), None)
                .map_err(|e| {
                    CoderError::Format(format!(
                        "Failed to decode CoGbkResult value for tag index {}: {e}",
                        self.target_tag
                    ))
                });
            return Some(decoded);
        }
    }
}

/// Result of a [`CoGroupByKey`](super::CoGroupByKey) for one key: the grouped values of each
/// input, by tag or index.
#[derive(Clone)]
pub struct CoGbkResult {
    tag_names: Arc<[String]>,
    values: CoGbkValues,
    /// The row schema of the values of each input, if they have rows. The coder does not
    /// write it, so a decoded result has none.
    schemas: Arc<[Option<Arc<Schema>>]>,
}

impl fmt::Debug for CoGbkResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("CoGbkResult");
        s.field("tag_names", &self.tag_names);
        match &self.values {
            CoGbkValues::InMemory(values_by_tag) => {
                s.field("values_by_tag", values_by_tag);
            }
            CoGbkValues::Streaming(_) => {
                s.field("streaming", &true);
            }
        }
        s.field("schemas", &self.schemas).finish()
    }
}

/// Compares the tags and the values. The schemas only help to decode the values. Streaming
/// results are equal only when they share the same backing handle, so comparison does no I/O.
impl PartialEq for CoGbkResult {
    fn eq(&self, other: &Self) -> bool {
        if self.tag_names != other.tag_names {
            return false;
        }
        match (&self.values, &other.values) {
            (CoGbkValues::InMemory(a), CoGbkValues::InMemory(b)) => a == b,
            (CoGbkValues::Streaming(a), CoGbkValues::Streaming(b)) => Arc::ptr_eq(a, b),
            (CoGbkValues::InMemory(_), CoGbkValues::Streaming(_))
            | (CoGbkValues::Streaming(_), CoGbkValues::InMemory(_)) => false,
        }
    }
}

impl Eq for CoGbkResult {}

/// Coder for [`CoGbkResult`].
#[derive(Clone, Debug)]
pub struct CoGbkResultCoder;

impl Coder<CoGbkResult> for CoGbkResultCoder {
    fn urn(&self) -> &'static str {
        URN_KV
    }

    fn encode(
        &self,
        value: &CoGbkResult,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        value.encode_element(writer)
    }

    fn decode(&self, reader: &mut &[u8], _context: Context) -> Result<CoGbkResult, CoderError> {
        CoGbkResult::decode_element(reader)
    }
}

fn write_count(len: usize, writer: &mut Vec<u8>) -> Result<(), CoderError> {
    let count = i32::try_from(len)
        .map_err(|_| CoderError::Format(format!("length {len} exceeds the i32 wire limit")))?;
    Ok(writer.write_all(&count.to_be_bytes())?)
}

fn encode_values_by_tag(
    tag_names: &[String],
    values_by_tag: &[Vec<Vec<u8>>],
    writer: &mut Vec<u8>,
) -> Result<(), CoderError> {
    write_count(tag_names.len(), writer)?;
    tag_names
        .iter()
        .try_for_each(|name| name.encode_element(writer))?;
    let non_empty_count = values_by_tag.iter().filter(|v| !v.is_empty()).count();
    write_count(non_empty_count, writer)?;
    values_by_tag
        .iter()
        .enumerate()
        .filter(|(_, values)| !values.is_empty())
        .try_for_each(|(idx, values)| {
            let tag_idx = i32::try_from(idx)
                .map_err(|_| CoderError::Format(format!("tag index {idx} exceeds i32 limit")))?;
            tag_idx.encode_element(writer)?;
            values.encode_element(writer)
        })
}

fn materialize_streaming(
    source: &StreamingSource,
    tag_count: usize,
) -> Result<Vec<Vec<Vec<u8>>>, CoderError> {
    let mut by_tag = vec![Vec::new(); tag_count];
    for rv in (source.open)()? {
        let RawUnionValue { tag, value } = rv?;
        let slot = usize::try_from(tag)
            .ok()
            .and_then(|index| by_tag.get_mut(index))
            .ok_or_else(|| {
                CoderError::Format(format!(
                    "CoGroupByKey read a value with tag {tag} but has {tag_count} inputs"
                ))
            })?;
        slot.push(value);
    }
    Ok(by_tag)
}

impl DefaultCoder for CoGbkResult {
    type Coder = CoGbkResultCoder;

    fn coder() -> Self::Coder {
        CoGbkResultCoder
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        match &self.values {
            CoGbkValues::InMemory(values_by_tag) => {
                encode_values_by_tag(&self.tag_names, values_by_tag, writer)
            }
            CoGbkValues::Streaming(source) => {
                let values_by_tag = materialize_streaming(source, self.tag_names.len())?;
                encode_values_by_tag(&self.tag_names, &values_by_tag, writer)
            }
        }
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        let tag_names: Arc<[String]> = Vec::<String>::decode_element(reader)?.into();
        let entries = Vec::<(i32, Vec<Vec<u8>>)>::decode_element(reader)?;
        let mut values_by_tag = vec![Vec::new(); tag_names.len()];
        entries.into_iter().try_for_each(|(idx, values)| {
            let slot = usize::try_from(idx)
                .ok()
                .and_then(|index| values_by_tag.get_mut(index))
                .ok_or_else(|| {
                    CoderError::Format(format!(
                        "CoGbkResult tag index {idx} is outside its {} tags",
                        tag_names.len()
                    ))
                })?;
            *slot = values;
            Ok::<_, CoderError>(())
        })?;
        Ok(Self {
            tag_names,
            values: CoGbkValues::InMemory(values_by_tag),
            schemas: Arc::new([]),
        })
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        <(Vec<String>, Vec<(i32, Vec<Vec<u8>>)>)>::register_coder(registry)
    }
}

impl CoGbkResult {
    /// Creates a `CoGbkResult` from tag names, grouped values and the row schema of each input.
    pub(crate) fn new(
        tag_names: Arc<[String]>,
        values_by_tag: Vec<Vec<Vec<u8>>>,
        schemas: Arc<[Option<Arc<Schema>>]>,
    ) -> Self {
        Self {
            tag_names,
            values: CoGbkValues::InMemory(values_by_tag),
            schemas,
        }
    }

    /// Creates a lazy streaming `CoGbkResult` backed by a reopenable state stream.
    pub(super) fn streaming(
        tag_names: Arc<[String]>,
        open: RawUnionOpener,
        schemas: Arc<[Option<Arc<Schema>>]>,
    ) -> Self {
        Self {
            tag_names,
            values: CoGbkValues::Streaming(Arc::new(StreamingSource { open })),
            schemas,
        }
    }

    /// Tag names in index order.
    pub fn tag_names(&self) -> &[String] {
        &self.tag_names
    }

    /// Decodes all elements of `tag` for this key; empty if there are none. Returns an error if
    /// `tag` is unknown or a value does not decode.
    pub fn get<V: DefaultCoder>(&self, tag: &TupleTag<V>) -> crate::Result<BeamIterable<V>> {
        let name = tag.name();
        let position = self
            .tag_names
            .iter()
            .position(|t| t == name)
            .ok_or_else(|| {
                format!(
                    "Tag '{name}' not found in CoGbkResult schema: {:?}",
                    self.tag_names
                )
            })?;
        self.get_by_index(position)
    }

    /// Like [`Self::get`], but collects into a `Vec<V>`.
    pub fn get_vec<V: DefaultCoder>(&self, tag: &TupleTag<V>) -> crate::Result<Vec<V>> {
        Ok(self.get(tag)?.into_vec()?)
    }

    /// Decodes all elements of the input at `index`; empty for an unknown index. Returns an
    /// error if a value does not decode.
    pub fn get_by_index<V: DefaultCoder>(&self, index: usize) -> crate::Result<BeamIterable<V>> {
        match &self.values {
            CoGbkValues::InMemory(values_by_tag) => {
                let Some(raw_list) = values_by_tag.get(index) else {
                    return Ok(BeamIterable::default());
                };
                let schema = self.schemas.get(index).and_then(Option::as_ref);
                let values = raw_list
                    .iter()
                    .map(|bytes| {
                        DecodeContext::from_optional_schema(schema)
                            .decode_bytes::<V>(bytes)
                            .map_err(|e| {
                                crate::Error::from(e).context(format!(
                                    "Failed to decode CoGbkResult value for tag index {index}"
                                ))
                            })
                    })
                    .collect::<crate::Result<Vec<V>>>()?;
                Ok(BeamIterable::from_vec(values))
            }
            CoGbkValues::Streaming(source) => {
                if index >= self.tag_names.len() {
                    return Ok(BeamIterable::default());
                }
                let Ok(target_tag) = i32::try_from(index) else {
                    return Ok(BeamIterable::default());
                };
                let iter = (source.open)()?;
                let schema = self
                    .schemas
                    .get(index)
                    .and_then(Option::as_ref)
                    .map(Arc::clone);
                let filtered = TagFilterIter::<V> {
                    iter,
                    target_tag,
                    tag_count: self.tag_names.len(),
                    schema,
                    field_map: FieldMapCache::new(),
                };
                Ok(BeamIterable::with_suffix(Vec::new(), Box::new(filtered)))
            }
        }
    }

    /// Returns true if no input collection has an element for this key.
    pub fn is_empty(&self) -> bool {
        match &self.values {
            CoGbkValues::InMemory(values_by_tag) => values_by_tag.iter().all(|v| v.is_empty()),
            // A streaming result only forms after a state-backed group exceeds the buffer cap.
            CoGbkValues::Streaming(_) => false,
        }
    }
}
