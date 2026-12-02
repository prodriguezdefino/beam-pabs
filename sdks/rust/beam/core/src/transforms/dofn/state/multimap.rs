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

//! Multimap user state: a list of values per key.

use std::marker::PhantomData;
use std::sync::Arc;

use beam_model::pipeline as proto;

use super::backend::UserStateBackend;
use super::{AnyStateSpec, StateId, StateIter, check_row_schema, state_spec};
use crate::coders::{DecodeContext, DefaultCoder};
use crate::pipeline::Pipeline;
use crate::pipeline::constants::URN_USER_STATE_MULTIMAP;

/// Number of multimap entry GET requests kept in flight ahead when reading all entries.
const ENTRIES_PREFETCH_WINDOW: usize = 16;

/// Specification for a multimap user state cell: each key holds a list of values.
#[derive(Clone, Debug)]
pub(crate) struct MultimapStateSpec<K, V> {
    name: String,
    _marker: PhantomData<(K, V)>,
}

impl<K: DefaultCoder, V: DefaultCoder> MultimapStateSpec<K, V> {
    /// Creates a multimap state specification with the given unique state ID.
    pub(crate) fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            _marker: PhantomData,
        }
    }
}

impl<K: DefaultCoder, V: DefaultCoder> AnyStateSpec for MultimapStateSpec<K, V> {
    fn name(&self) -> &str {
        &self.name
    }

    fn register_and_encode(&self, pipeline: &Pipeline) -> proto::StateSpec {
        state_spec(
            proto::state_spec::Spec::MultimapSpec(proto::MultimapStateSpec {
                key_coder_id: K::register_coder(pipeline),
                value_coder_id: V::register_coder(pipeline),
            }),
            URN_USER_STATE_MULTIMAP,
        )
    }
}

/// A typed handle to a multimap user state cell for a specific key and window. Each map key
/// holds the values that [`put`](Self::put) added, in order.
///
/// On Dataflow Streaming Engine, `get` in a later bundle returns no values for a key that
/// earlier bundles only `put` to, and [`keys`](Self::keys) still lists it. To read the values
/// back, call `remove` or `clear` before `put` in the same bundle, or use [`MapState`] with a
/// `Vec` value.
///
/// [`MapState`]: super::MapState
pub struct MultimapState<K, V> {
    backend: Arc<dyn UserStateBackend>,
    state_id: StateId,
    window: Arc<[u8]>,
    key: Arc<[u8]>,
    _marker: PhantomData<(K, V)>,
}

impl<K: DefaultCoder, V: DefaultCoder> MultimapState<K, V> {
    /// Creates a handle to the cell `state_id` of `key` in `window`.
    pub fn new(
        backend: Arc<dyn UserStateBackend>,
        state_id: impl Into<Arc<str>>,
        window: impl Into<Arc<[u8]>>,
        key: impl Into<Arc<[u8]>>,
    ) -> Self {
        Self::from_parts(
            backend,
            StateId::from(state_id.into()),
            window.into(),
            key.into(),
        )
    }

    pub(crate) fn from_parts(
        backend: Arc<dyn UserStateBackend>,
        state_id: StateId,
        window: Arc<[u8]>,
        key: Arc<[u8]>,
    ) -> Self {
        Self {
            backend,
            state_id,
            window,
            key,
            _marker: PhantomData,
        }
    }

    /// Reads the values of `map_key`, in the order that they were added. Empty if absent.
    pub fn get(&self, map_key: &K) -> crate::Result<Vec<V>> {
        let schema = self.backend.state_schema(&self.state_id);
        self.get_encoded(&self.encode_key(map_key)?)?
            .into_iter()
            .map(|bytes| {
                DecodeContext::from_optional_schema(schema)
                    .decode_bytes::<V>(&bytes)
                    .map_err(|e| {
                        crate::Error::from(e).context(format!(
                            "Failed to decode multimap state value for '{}'",
                            self.state_id
                        ))
                    })
            })
            .collect()
    }

    /// Streams the values of `map_key` lazily, page by page.
    pub fn get_iter(&self, map_key: &K) -> crate::Result<StateIter<'_, V>> {
        let key_bytes = self.encode_key(map_key)?;
        let bytes =
            self.backend
                .iter_map_state(&self.state_id, &self.window, &self.key, &key_bytes)?;
        let schema = self.backend.state_schema(&self.state_id);
        Ok(StateIter::new(
            bytes,
            schema,
            &self.state_id,
            "multimap state value",
        ))
    }

    /// Starts fetching the values of `map_key` in the background before a later `get`.
    pub fn read_later(&self, map_key: &K) -> crate::Result {
        let key_bytes = self.encode_key(map_key)?;
        Ok(self
            .backend
            .prefetch_map_state(&self.state_id, &self.window, &self.key, &key_bytes)?)
    }

    /// Adds `value` to the values of `map_key`. Earlier values stay.
    pub fn put(&mut self, map_key: &K, value: &V) -> crate::Result {
        check_row_schema(
            map_key,
            || self.backend.map_key_schema(&self.state_id),
            &self.state_id,
        )?;
        check_row_schema(
            value,
            || self.backend.state_schema(&self.state_id),
            &self.state_id,
        )?;
        let key_bytes = self.encode_key(map_key)?;
        let val_bytes = value.encode().map_err(|e| {
            crate::Error::from(e).context(format!(
                "Failed to encode multimap value for '{}'",
                self.state_id
            ))
        })?;
        Ok(self.backend.append_map_state(
            &self.state_id,
            &self.window,
            &self.key,
            key_bytes,
            val_bytes,
        )?)
    }

    /// Removes `map_key` and all its values.
    pub fn remove(&mut self, map_key: &K) -> crate::Result {
        let key_bytes = self.encode_key(map_key)?;
        Ok(self
            .backend
            .remove_map_key(&self.state_id, &self.window, &self.key, &key_bytes)?)
    }

    /// Returns `true` if `map_key` has at least one value. Stops at the first value.
    pub fn contains_key(&self, map_key: &K) -> crate::Result<bool> {
        let key_bytes = self.encode_key(map_key)?;
        let mut iter =
            self.backend
                .iter_map_state(&self.state_id, &self.window, &self.key, &key_bytes)?;
        Ok(iter.next().transpose()?.is_some())
    }

    /// Removes all keys and values.
    pub fn clear(&mut self) -> crate::Result {
        Ok(self
            .backend
            .clear_map_state(&self.state_id, &self.window, &self.key)?)
    }

    /// Returns all keys in the cell.
    pub fn keys(&self) -> crate::Result<Vec<K>> {
        let schema = self.backend.map_key_schema(&self.state_id);
        self.backend
            .get_map_keys(&self.state_id, &self.window, &self.key)?
            .into_iter()
            .map(|bytes| {
                DecodeContext::from_optional_schema(schema)
                    .decode_bytes::<K>(&bytes)
                    .map_err(|e| {
                        crate::Error::from(e).context(format!(
                            "Failed to decode multimap state key for '{}'",
                            self.state_id
                        ))
                    })
            })
            .collect()
    }

    /// Streams all keys in the cell lazily, page by page.
    pub fn keys_iter(&self) -> crate::Result<StateIter<'_, K>> {
        let bytes = self
            .backend
            .iter_map_keys(&self.state_id, &self.window, &self.key)?;
        let schema = self.backend.map_key_schema(&self.state_id);
        Ok(StateIter::new(
            bytes,
            schema,
            &self.state_id,
            "multimap state key",
        ))
    }

    /// Starts fetching the keys of this cell in the background before a later read.
    pub fn keys_read_later(&self) -> crate::Result {
        Ok(self
            .backend
            .prefetch_map_keys(&self.state_id, &self.window, &self.key)?)
    }

    /// Returns each key that has values, with its values. Pipelines entry lookups ahead.
    pub fn entries(&self) -> crate::Result<Vec<(K, Vec<V>)>> {
        let raw_keys = self
            .backend
            .get_map_keys(&self.state_id, &self.window, &self.key)?;
        for key_bytes in raw_keys.iter().take(ENTRIES_PREFETCH_WINDOW) {
            self.backend
                .prefetch_map_state(&self.state_id, &self.window, &self.key, key_bytes)?;
        }
        let key_schema = self.backend.map_key_schema(&self.state_id);
        let val_schema = self.backend.state_schema(&self.state_id);
        let mut out = Vec::with_capacity(raw_keys.len());
        for (index, key_bytes) in raw_keys.iter().enumerate() {
            if let Some(ahead) = raw_keys.get(index + ENTRIES_PREFETCH_WINDOW) {
                self.backend
                    .prefetch_map_state(&self.state_id, &self.window, &self.key, ahead)?;
            }
            let raw_values = self.get_encoded(key_bytes)?;
            if raw_values.is_empty() {
                continue;
            }
            let k = DecodeContext::from_optional_schema(key_schema)
                .decode_bytes::<K>(key_bytes)
                .map_err(|e| {
                    crate::Error::from(e).context(format!(
                        "Failed to decode multimap state key for '{}'",
                        self.state_id
                    ))
                })?;
            let values = raw_values
                .into_iter()
                .map(|bytes| {
                    DecodeContext::from_optional_schema(val_schema)
                        .decode_bytes::<V>(&bytes)
                        .map_err(|e| {
                            crate::Error::from(e).context(format!(
                                "Failed to decode multimap state value for '{}'",
                                self.state_id
                            ))
                        })
                })
                .collect::<crate::Result<Vec<V>>>()?;
            out.push((k, values));
        }
        Ok(out)
    }

    fn encode_key(&self, map_key: &K) -> crate::Result<Vec<u8>> {
        map_key.encode().map_err(|e| {
            crate::Error::from(e).context(format!(
                "Failed to encode multimap key for '{}'",
                self.state_id
            ))
        })
    }

    fn get_encoded(&self, key_bytes: &[u8]) -> crate::Result<Vec<Vec<u8>>> {
        Ok(self
            .backend
            .get_map_state(&self.state_id, &self.window, &self.key, key_bytes)?)
    }
}
