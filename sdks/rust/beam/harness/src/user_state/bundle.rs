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

//! Deferred commit of user state.
//!
//! [`BundleUserState`] manages the state reads and mutations of one bundle. It keeps
//! mutations in memory and commits them to the runner when the bundle completes. The
//! first read of a cell fetches its value from the runner. The bundle mutations are then
//! merged with that value, so a read always sees the writes before it.
//!
//! # Semantics
//!
//! * **Read-your-writes:** In one bundle, each mutation (`put`, `remove`, `clear`) is
//!   visible to all later reads (`get`, `keys`, `entries`, `contains`, `read`). A read does
//!   not need a round trip to the runner.
//! * **Value replacement:** `MapState::put(&k, &v)` replaces the earlier value of `k`. Values
//!   do not accumulate. `MultimapState::put(&k, &v)` adds `v` after the earlier values of `k`.
//! * **Single-key removal:** `MapState::remove(&k)`, `MultimapState::remove(&k)` and
//!   `SetState::remove(&elem)` remove the entry. A present key disappears from later reads.
//!   Removing an absent key has no effect and does not create a phantom key.
//! * **Whole-cell clear:** `clear()` of a map, multimap or set cell empties the cell.
//!   Later reads return empty collections (`keys()` returns `[]`).
//! * **Cross-bundle persistence:** On a conforming runner, all state that a bundle commits
//!   is available to later bundles.
//!
//! # Runner conformance
//!
//! Behavior across bundles depends on how the runner implements the Fn API state
//! protocol.
//!
//! The ValidatesRunner tests `map_and_set_state_clear`, `map_and_set_state_remove`,
//! `multimap_state_clear_remove` and `multimap_state_empty_after_remove` in `runner-tests`
//! check these mutations across bundles.
//!

use std::sync::{Arc, Mutex, MutexGuard};

use beam::internals::{StateBag, UserStateBackend, UserStateError};
use beam::schema::Schema;
use beam_model::fn_execution::StateKey;

use crate::state::StateChannel;
use crate::state::cache::{CacheKeyParts, CacheKeyRef, CachedPart, CachedValue};
use crate::state::channel::PendingReply;
use crate::state::tables::{FastHashMap, StateCellKey, StateCellKeyParts, StateCellRef, with_cell};
use crate::user_state::bag_cell::StateCell;
use crate::user_state::cache::UserStateCache;
use crate::user_state::map_cell::MapCell;
use crate::user_state::ordered_list::OrderedListCell;
use crate::user_state::paging::DEFAULT_BUNDLE_RETAIN_BYTES;
use crate::user_state::scoped::ScopedUserState;
use crate::user_state::specs::{MapStateCoders, StateCoder, UserStateSpecs};

type CellTable<V> = FastHashMap<StateCellKey, V>;

pub(super) struct BundleUserStateInner {
    pub(super) channel: StateChannel,
    /// Present when the runner sent a user state token.
    pub(super) cache: Option<UserStateCache>,
    pub(super) specs: Arc<UserStateSpecs>,
    cells: Mutex<CellTable<StateCell>>,
    map_cells: Mutex<CellTable<MapCell>>,
    ordered_list_cells: Mutex<CellTable<OrderedListCell>>,
}

fn lock_table<'a, V>(
    table: &'a Mutex<CellTable<V>>,
    label: &str,
) -> Result<MutexGuard<'a, CellTable<V>>, UserStateError> {
    table
        .lock()
        .map_err(|e| UserStateError::Other(format!("Failed to lock bundle {label}: {e}")))
}

fn with_seeded_cell<V, R>(
    table: &Mutex<CellTable<V>>,
    label: &str,
    key: StateCellRef<'_>,
    seed: impl FnOnce() -> V,
    f: impl FnOnce(&mut V) -> R,
) -> Result<R, UserStateError> {
    let mut guard = lock_table(table, label)?;
    if let Some(cell) = guard.get_mut(&key as &dyn StateCellKeyParts) {
        return Ok(f(cell));
    }
    drop(guard);
    let value = seed();
    let (transform_id, state_id, window, user_key) = key;
    let mut guard = lock_table(table, label)?;
    let cell = guard
        .entry(StateCellKey::new(transform_id, state_id, window, user_key))
        .or_insert(value);
    Ok(f(cell))
}

impl BundleUserStateInner {
    pub(super) fn lock_cells(
        &self,
    ) -> Result<MutexGuard<'_, CellTable<StateCell>>, UserStateError> {
        lock_table(&self.cells, "state cells")
    }

    pub(super) fn lock_map_cells(
        &self,
    ) -> Result<MutexGuard<'_, CellTable<MapCell>>, UserStateError> {
        lock_table(&self.map_cells, "map state cells")
    }

    /// A new bag cell, with the cached content when there is one.
    pub(super) fn new_bag_cell(&self, key: StateCellRef<'_>) -> StateCell {
        let cached = self
            .cached(key, &CachedPart::Bag)
            .and_then(|value| match value {
                CachedValue::Bag(elements) => Some(elements),
                CachedValue::Map(_) | CachedValue::Page { .. } => None,
            });
        StateCell::with_initial(cached)
    }

    /// A new map cell, which starts from the cached content if there is one.
    pub(super) fn new_map_cell(&self, key: StateCellRef<'_>) -> MapCell {
        self.cached(key, &CachedPart::Map)
            .and_then(|value| match value {
                CachedValue::Map(snapshot) => Some(MapCell::seeded(snapshot)),
                CachedValue::Bag(_) | CachedValue::Page { .. } => None,
            })
            .unwrap_or_default()
    }

    pub(super) fn cached(&self, key: StateCellRef<'_>, part: &CachedPart) -> Option<CachedValue> {
        let UserStateCache { cache, token } = self.cache.as_ref()?;
        cache.get(&CacheKeyRef {
            token,
            cell: key,
            part,
        } as &dyn CacheKeyParts)
    }

    /// Runs `f` on the bag cell for `key`. Looks up the shared state cache outside the cell
    /// table lock only when the cell is absent from the bundle.
    pub(super) fn with_bag_cell<R>(
        &self,
        key: StateCellRef<'_>,
        f: impl FnOnce(&mut StateCell) -> R,
    ) -> Result<R, UserStateError> {
        with_seeded_cell(
            &self.cells,
            "state cells",
            key,
            || self.new_bag_cell(key),
            f,
        )
    }

    /// Runs `f` on the map cell for `key`. Looks up the shared state cache outside the cell
    /// table lock only when the cell is absent from the bundle.
    pub(super) fn with_map_cell<R>(
        &self,
        key: StateCellRef<'_>,
        f: impl FnOnce(&mut MapCell) -> R,
    ) -> Result<R, UserStateError> {
        with_seeded_cell(
            &self.map_cells,
            "map state cells",
            key,
            || self.new_map_cell(key),
            f,
        )
    }

    /// The coder of the bag, value or combining cell `state_id`.
    pub(super) fn bag_coder(
        &self,
        transform_id: &str,
        state_id: &str,
    ) -> Result<&StateCoder, UserStateError> {
        self.specs.bag(transform_id, state_id).ok_or_else(|| {
            UserStateError::Other(format!(
                "Unknown state '{state_id}' on transform '{transform_id}'"
            ))
        })
    }

    /// The key and value coders of the map, set or multimap cell `state_id`.
    pub(super) fn map_coders(
        &self,
        transform_id: &str,
        state_id: &str,
    ) -> Result<&MapStateCoders, UserStateError> {
        self.specs.map(transform_id, state_id).ok_or_else(|| {
            UserStateError::Other(format!(
                "Unknown map state '{state_id}' on transform '{transform_id}'"
            ))
        })
    }

    /// The coder of the ordered list cell `state_id`.
    pub(super) fn ordered_list_coder(
        &self,
        transform_id: &str,
        state_id: &str,
    ) -> Result<&StateCoder, UserStateError> {
        self.specs
            .ordered_list(transform_id, state_id)
            .ok_or_else(|| {
                UserStateError::Other(format!(
                    "Unknown ordered list state '{state_id}' on transform '{transform_id}'"
                ))
            })
    }

    pub(super) fn lock_ordered_list_cells(
        &self,
    ) -> Result<MutexGuard<'_, CellTable<OrderedListCell>>, UserStateError> {
        lock_table(&self.ordered_list_cells, "ordered list state cells")
    }
}

/// Manages the user state of all transforms in one bundle.
#[derive(Clone)]
pub struct BundleUserState {
    pub(super) inner: Arc<BundleUserStateInner>,
}

impl BundleUserState {
    /// The user state of one bundle on `channel`. A bundle with a user state cache token
    /// passes `cache`, so that it reads and fills the shared cache.
    pub fn new(
        specs: Arc<UserStateSpecs>,
        channel: StateChannel,
        cache: Option<UserStateCache>,
    ) -> Self {
        Self {
            inner: Arc::new(BundleUserStateInner {
                channel,
                cache,
                specs,
                cells: Mutex::default(),
                map_cells: Mutex::default(),
                ordered_list_cells: Mutex::default(),
            }),
        }
    }

    /// Returns a [`UserStateBackend`] scoped to the given transform id.
    pub fn scoped(&self, transform_id: &str) -> Arc<dyn UserStateBackend> {
        Arc::new(ScopedUserState {
            bundle_state: self.clone(),
            transform_id: transform_id.to_string(),
        })
    }

    /// The row schema of the values of cell `state_id`.
    pub(super) fn state_schema(&self, transform_id: &str, state_id: &str) -> Option<&Arc<Schema>> {
        let specs = &self.inner.specs;
        if !specs.has_schemas() {
            return None;
        }
        specs
            .bag(transform_id, state_id)
            .or_else(|| specs.map(transform_id, state_id).map(|m| &m.value))
            .or_else(|| specs.ordered_list(transform_id, state_id))?
            .schema
            .as_ref()
    }

    /// The row schema of the keys of the map, set or multimap cell `state_id`.
    pub(super) fn map_key_schema(
        &self,
        transform_id: &str,
        state_id: &str,
    ) -> Option<&Arc<Schema>> {
        let specs = &self.inner.specs;
        if !specs.has_schemas() {
            return None;
        }
        let coders = specs.map(transform_id, state_id)?;
        coders.key.schema.as_ref()
    }

    /// Fetches the first page and optional continuation token, using `prefetched` if present.
    pub(super) fn fetch_first_page(
        &self,
        prefetched: Option<PendingReply>,
        make_key: impl FnOnce() -> Result<StateKey, UserStateError>,
    ) -> Result<(Vec<u8>, Option<Vec<u8>>), UserStateError> {
        let sent = match prefetched {
            Some(reply) => Ok(reply),
            None => self.inner.channel.start_get(make_key()?, Vec::new()),
        };
        self.inner
            .channel
            .finish_get(None, true, sent)
            .map_err(UserStateError::Runner)
    }

    pub(super) fn retain_limit(&self) -> usize {
        self.inner
            .cache
            .as_ref()
            .map_or(DEFAULT_BUNDLE_RETAIN_BYTES, |c| c.cache.max_bytes())
    }

    pub(super) fn install_bag_initial(
        &self,
        cell_key: &StateCellKey,
        fetched: StateBag,
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_cells()?;
        with_cell(
            &mut guard,
            cell_key.parts(),
            StateCell::default,
            |cell: &mut StateCell| cell.set_initial(fetched),
        );
        Ok(())
    }

    pub(super) fn install_map_entry(
        &self,
        cell_key: &StateCellKey,
        map_key: &[u8],
        fetched: Vec<Vec<u8>>,
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_map_cells()?;
        with_cell(
            &mut guard,
            cell_key.parts(),
            MapCell::default,
            |cell: &mut MapCell| {
                let _ = cell.install_fetched_entry(map_key, fetched);
            },
        );
        Ok(())
    }

    pub(super) fn install_map_keys(
        &self,
        cell_key: &StateCellKey,
        fetched: Vec<Vec<u8>>,
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_map_cells()?;
        with_cell(
            &mut guard,
            cell_key.parts(),
            MapCell::default,
            |cell: &mut MapCell| {
                let _ = cell.install_fetched_keys(fetched);
            },
        );
        Ok(())
    }
}
