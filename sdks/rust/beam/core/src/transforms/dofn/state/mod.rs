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

//! User state specifications and handles for stateful DoFns.
//!
//! Under the Beam portability model, state is scoped to one key and one window. Writes
//! and clears are buffered during the bundle and committed when the bundle completes.

mod backend;
mod bag;
mod bag_values;
mod map;
mod multimap;
mod ordered_list;
mod row_schemas;
mod set;
mod value;

use std::fmt;
use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::Arc;

use beam_model::pipeline as proto;

use crate::coders::{DecodeContext, DefaultCoder, with_scratch_buffer};
use crate::pipeline::Pipeline;
use crate::schema::Schema;

pub use backend::{StateBytesIter, UserStateBackend, UserStateError};
pub use bag::BagState;
pub(crate) use bag::BagStateSpec;
pub use bag_values::{StateBag, StateBagBytesIter};
pub use map::MapState;
pub(crate) use map::MapStateSpec;
pub use multimap::MultimapState;
pub(crate) use multimap::MultimapStateSpec;
pub use ordered_list::OrderedListState;
pub(crate) use ordered_list::OrderedListStateSpec;
pub use row_schemas::StateRowSchemas;
use row_schemas::check_row_schema;
pub use set::SetState;
pub(crate) use set::SetStateSpec;
pub use value::ValueState;
pub(crate) use value::ValueStateSpec;

/// Identifier of a bound user state cell: a static literal or a shared owned string.
#[derive(Clone, Debug)]
pub(crate) enum StateId {
    Static(&'static str),
    Owned(Arc<str>),
}

impl Deref for StateId {
    type Target = str;

    fn deref(&self) -> &str {
        match self {
            Self::Static(id) => id,
            Self::Owned(id) => id,
        }
    }
}

impl fmt::Display for StateId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self)
    }
}

impl From<&'static str> for StateId {
    fn from(id: &'static str) -> Self {
        Self::Static(id)
    }
}

impl From<Arc<str>> for StateId {
    fn from(id: Arc<str>) -> Self {
        Self::Owned(id)
    }
}

/// Type-erased state specification for pipeline graph construction.
pub trait AnyStateSpec: Send + Sync {
    /// Returns the state ID, which is unique within the transform.
    fn name(&self) -> &str;

    /// Registers the state value coder in the pipeline and encodes the Runner API `StateSpec`.
    fn register_and_encode(&self, pipeline: &Pipeline) -> proto::StateSpec;
}

/// Which coder slot of a runner [`proto::StateSpec`] a coder ID belongs to.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StateCoderRole {
    /// Value or element coder of a bag, value, combining, ordered-list, or map/multimap value.
    Value,
    /// Key coder of a map or multimap, or element coder of a set.
    Key,
}

/// Visits each coder ID stored in `spec`, passing its [`StateCoderRole`] and mutable ID.
#[doc(hidden)]
pub fn visit_state_spec_coders_mut(
    spec: &mut proto::StateSpec,
    mut visit: impl FnMut(StateCoderRole, &mut String),
) {
    use proto::state_spec::Spec;
    match spec.spec.as_mut() {
        Some(Spec::ReadModifyWriteSpec(s)) => visit(StateCoderRole::Value, &mut s.coder_id),
        Some(Spec::BagSpec(s)) => visit(StateCoderRole::Value, &mut s.element_coder_id),
        Some(Spec::CombiningSpec(s)) => visit(StateCoderRole::Value, &mut s.accumulator_coder_id),
        Some(Spec::OrderedListSpec(s)) => visit(StateCoderRole::Value, &mut s.element_coder_id),
        Some(Spec::SetSpec(s)) => visit(StateCoderRole::Key, &mut s.element_coder_id),
        Some(Spec::MapSpec(s)) => {
            visit(StateCoderRole::Key, &mut s.key_coder_id);
            visit(StateCoderRole::Value, &mut s.value_coder_id);
        }
        Some(Spec::MultimapSpec(s)) => {
            visit(StateCoderRole::Key, &mut s.key_coder_id);
            visit(StateCoderRole::Value, &mut s.value_coder_id);
        }
        None => {}
    }
}

/// Number of map/multimap entry GET requests kept in flight ahead when reading all entries.
const ENTRIES_PREFETCH_WINDOW: usize = 16;

/// Decodes a state item with an optional row schema and attaches `label` and `state_id` on error.
fn decode_state_item<T: DefaultCoder>(
    bytes: &[u8],
    schema: Option<&Arc<Schema>>,
    state_id: &str,
    label: &'static str,
) -> crate::Result<T> {
    DecodeContext::from_optional_schema(schema)
        .decode_bytes::<T>(bytes)
        .map_err(|e| {
            crate::Error::from(e).context(format!("Failed to decode {label} for '{state_id}'"))
        })
}

/// Reads and decodes all keys of a map or multimap state cell.
fn read_map_keys<K: DefaultCoder>(
    backend: &dyn UserStateBackend,
    state_id: &StateId,
    window: &[u8],
    key: &[u8],
    label: &'static str,
) -> crate::Result<Vec<K>> {
    let schema = backend.map_key_schema(state_id);
    backend
        .get_map_keys(state_id, window, key)?
        .into_iter()
        .map(|bytes| decode_state_item(&bytes, schema, state_id, label))
        .collect()
}

/// Reads all entries of a map or multimap state cell with a sliding-window prefetch ahead.
/// `decode_values` turns a key's raw values into `Some(value)` or `None` to skip the key.
fn read_map_entries<K: DefaultCoder, Out>(
    backend: &dyn UserStateBackend,
    state_id: &StateId,
    window: &[u8],
    key: &[u8],
    key_label: &'static str,
    mut decode_values: impl FnMut(Vec<Vec<u8>>, Option<&Arc<Schema>>) -> crate::Result<Option<Out>>,
) -> crate::Result<Vec<(K, Out)>> {
    let raw_keys = backend.get_map_keys(state_id, window, key)?;
    for key_bytes in raw_keys.iter().take(ENTRIES_PREFETCH_WINDOW) {
        backend.prefetch_map_state(state_id, window, key, key_bytes)?;
    }
    let key_schema = backend.map_key_schema(state_id);
    let val_schema = backend.state_schema(state_id);
    let mut out = Vec::with_capacity(raw_keys.len());
    for (index, key_bytes) in raw_keys.iter().enumerate() {
        if let Some(ahead) = raw_keys.get(index + ENTRIES_PREFETCH_WINDOW) {
            backend.prefetch_map_state(state_id, window, key, ahead)?;
        }
        let raw_values = backend.get_map_state(state_id, window, key, key_bytes)?;
        let Some(value) = decode_values(raw_values, val_schema)? else {
            continue;
        };
        let k = decode_state_item(key_bytes, key_schema, state_id, key_label)?;
        out.push((k, value));
    }
    Ok(out)
}

/// Encodes `map_key` into a thread-local scratch buffer and passes the slice to `f`.
fn with_encoded_key<K: DefaultCoder, R>(
    map_key: &K,
    state_id: &StateId,
    label: &'static str,
    f: impl FnOnce(&[u8]) -> crate::Result<R>,
) -> crate::Result<R> {
    with_scratch_buffer(|buf| {
        map_key.encode_element(buf).map_err(|e| {
            crate::Error::from(e).context(format!("Failed to encode {label} for '{state_id}'"))
        })?;
        f(buf)
    })
}

fn state_spec(spec: proto::state_spec::Spec, protocol_urn: &str) -> proto::StateSpec {
    proto::StateSpec {
        spec: Some(spec),
        protocol: Some(proto::FunctionSpec {
            urn: protocol_urn.to_string(),
            payload: Vec::new(),
        }),
    }
}

/// Lazy iterator that decodes elements from a paginated user state cell.
pub struct StateIter<'a, T> {
    bytes: StateBytesIter,
    schema: Option<&'a Arc<Schema>>,
    state_id: &'a str,
    label: &'static str,
    _marker: PhantomData<T>,
}

impl<'a, T: DefaultCoder> StateIter<'a, T> {
    pub(crate) fn new(
        bytes: StateBytesIter,
        schema: Option<&'a Arc<Schema>>,
        state_id: &'a str,
        label: &'static str,
    ) -> Self {
        Self {
            bytes,
            schema,
            state_id,
            label,
            _marker: PhantomData,
        }
    }
}

impl<T: DefaultCoder> Iterator for StateIter<'_, T> {
    type Item = crate::Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        let raw = match self.bytes.next()? {
            Ok(bytes) => bytes,
            Err(err) => return Some(Err(err.into())),
        };
        let decoded = decode_state_item(&raw, self.schema, self.state_id, self.label);
        Some(decoded)
    }
}
