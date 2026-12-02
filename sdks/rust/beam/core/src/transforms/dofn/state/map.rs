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

//! Map user state: one value per key.

use std::marker::PhantomData;
use std::sync::Arc;

use beam_model::pipeline as proto;

use super::backend::UserStateBackend;
use super::{AnyStateSpec, StateId, StateIter, check_row_schema, state_spec};
use crate::coders::{DecodeContext, DefaultCoder};
use crate::pipeline::Pipeline;
use crate::pipeline::constants::URN_USER_STATE_MULTIMAP;

/// Number of map entry GET requests kept in flight ahead when reading all entries.
const ENTRIES_PREFETCH_WINDOW: usize = 16;

/// Specification for a key-value map user state cell.
#[derive(Clone, Debug)]
pub(crate) struct MapStateSpec<K, V> {
    name: String,
    _marker: PhantomData<(K, V)>,
}

impl<K: DefaultCoder, V: DefaultCoder> MapStateSpec<K, V> {
    /// Creates a map state specification with the given unique state ID.
    pub(crate) fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            _marker: PhantomData,
        }
    }
}

impl<K: DefaultCoder, V: DefaultCoder> AnyStateSpec for MapStateSpec<K, V> {
    fn name(&self) -> &str {
        &self.name
    }

    fn register_and_encode(&self, pipeline: &Pipeline) -> proto::StateSpec {
        state_spec(
            proto::state_spec::Spec::MapSpec(proto::MapStateSpec {
                key_coder_id: K::register_coder(pipeline),
                value_coder_id: V::register_coder(pipeline),
            }),
            URN_USER_STATE_MULTIMAP,
        )
    }
}

/// A typed handle to a persistent map user state cell for a specific key and window.
pub struct MapState<K, V> {
    backend: Arc<dyn UserStateBackend>,
    state_id: StateId,
    window: Arc<[u8]>,
    key: Arc<[u8]>,
    _marker: PhantomData<(K, V)>,
}

impl<K: DefaultCoder, V: DefaultCoder> MapState<K, V> {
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

    /// Reads the value for `map_key`, or `None` if absent. If the storage returns more than
    /// one value for the key, the last value is used.
    pub fn get(&self, map_key: &K) -> crate::Result<Option<V>> {
        let key_bytes = map_key.encode().map_err(|e| {
            crate::Error::from(e)
                .context(format!("Failed to encode map key for '{}'", self.state_id))
        })?;
        let values =
            self.backend
                .get_map_state(&self.state_id, &self.window, &self.key, &key_bytes)?;
        let schema = self.backend.state_schema(&self.state_id);
        values
            .into_iter()
            .last()
            .map(|bytes| {
                DecodeContext::from_optional_schema(schema)
                    .decode_bytes::<V>(&bytes)
                    .map_err(|e| {
                        crate::Error::from(e).context(format!(
                            "Failed to decode map state value for '{}'",
                            self.state_id
                        ))
                    })
            })
            .transpose()
    }

    /// Starts fetching the value for `map_key` in the background before a later `get`.
    pub fn read_later(&self, map_key: &K) -> crate::Result {
        let key_bytes = map_key.encode().map_err(|e| {
            crate::Error::from(e)
                .context(format!("Failed to encode map key for '{}'", self.state_id))
        })?;
        Ok(self
            .backend
            .prefetch_map_state(&self.state_id, &self.window, &self.key, &key_bytes)?)
    }

    /// Sets `value` for `map_key` in this map state cell.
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
        let key_bytes = map_key.encode().map_err(|e| {
            crate::Error::from(e)
                .context(format!("Failed to encode map key for '{}'", self.state_id))
        })?;
        let val_bytes = value.encode().map_err(|e| {
            crate::Error::from(e).context(format!(
                "Failed to encode map value for '{}'",
                self.state_id
            ))
        })?;
        Ok(self.backend.put_map_state(
            &self.state_id,
            &self.window,
            &self.key,
            key_bytes,
            val_bytes,
        )?)
    }

    /// Sets `value` for `map_key` if the key is absent. Returns the value that was there
    /// before, or `None` if the call set `value`.
    pub fn put_if_absent(&mut self, map_key: &K, value: &V) -> crate::Result<Option<V>> {
        match self.get(map_key)? {
            Some(existing) => Ok(Some(existing)),
            None => self.put(map_key, value).map(|()| None),
        }
    }

    /// Sets the value from `value_fn` for `map_key` if the key is absent. `value_fn` runs only
    /// when the key is absent. Returns the value that was there before, or `None` if the call
    /// set a value.
    pub fn compute_if_absent(
        &mut self,
        map_key: &K,
        value_fn: impl FnOnce(&K) -> V,
    ) -> crate::Result<Option<V>> {
        match self.get(map_key)? {
            Some(existing) => Ok(Some(existing)),
            None => self.put(map_key, &value_fn(map_key)).map(|()| None),
        }
    }

    /// Removes the entry for `map_key` from this map state cell.
    pub fn remove(&mut self, map_key: &K) -> crate::Result {
        let key_bytes = map_key.encode().map_err(|e| {
            crate::Error::from(e)
                .context(format!("Failed to encode map key for '{}'", self.state_id))
        })?;
        Ok(self
            .backend
            .remove_map_key(&self.state_id, &self.window, &self.key, &key_bytes)?)
    }

    pub fn clear(&mut self) -> crate::Result {
        Ok(self
            .backend
            .clear_map_state(&self.state_id, &self.window, &self.key)?)
    }

    /// Returns all keys in this map state cell.
    pub fn keys(&self) -> crate::Result<Vec<K>> {
        let schema = self.backend.map_key_schema(&self.state_id);
        let raw_keys = self
            .backend
            .get_map_keys(&self.state_id, &self.window, &self.key)?;
        raw_keys
            .into_iter()
            .map(|bytes| {
                DecodeContext::from_optional_schema(schema)
                    .decode_bytes::<K>(&bytes)
                    .map_err(|e| {
                        crate::Error::from(e).context(format!(
                            "Failed to decode map state key for '{}'",
                            self.state_id
                        ))
                    })
            })
            .collect()
    }

    /// Streams all keys in this map state cell lazily, page by page.
    pub fn keys_iter(&self) -> crate::Result<StateIter<'_, K>> {
        let bytes = self
            .backend
            .iter_map_keys(&self.state_id, &self.window, &self.key)?;
        let schema = self.backend.map_key_schema(&self.state_id);
        Ok(StateIter::new(
            bytes,
            schema,
            &self.state_id,
            "map state key",
        ))
    }

    /// Starts fetching the keys of this map state cell in the background before a later read.
    pub fn keys_read_later(&self) -> crate::Result {
        Ok(self
            .backend
            .prefetch_map_keys(&self.state_id, &self.window, &self.key)?)
    }

    /// Returns all key-value entries in this map state cell.
    ///
    /// Fetches all keys from the state reader and pipelines entry lookups ahead.
    pub fn entries(&self) -> crate::Result<Vec<(K, V)>> {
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
            let values =
                self.backend
                    .get_map_state(&self.state_id, &self.window, &self.key, key_bytes)?;
            let Some(last) = values.into_iter().last() else {
                continue;
            };
            let k = DecodeContext::from_optional_schema(key_schema)
                .decode_bytes::<K>(key_bytes)
                .map_err(|e| {
                    crate::Error::from(e).context(format!(
                        "Failed to decode map state key for '{}'",
                        self.state_id
                    ))
                })?;
            let v = DecodeContext::from_optional_schema(val_schema)
                .decode_bytes::<V>(&last)
                .map_err(|e| {
                    crate::Error::from(e).context(format!(
                        "Failed to decode map state value for '{}'",
                        self.state_id
                    ))
                })?;
            out.push((k, v));
        }
        Ok(out)
    }
}
