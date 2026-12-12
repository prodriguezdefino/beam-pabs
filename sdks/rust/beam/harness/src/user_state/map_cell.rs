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

//! Per-bundle view and commit payload for map, set, and multimap user state cells.

use std::collections::hash_map::Entry;
use std::sync::Arc;

use crate::state::cache::MapSnapshot;
use crate::state::channel::PendingReply;
use crate::state::tables::{FastHashMap, FastHashSet};

/// What a bundle wrote to one key of a map or multimap cell.
#[derive(Debug)]
pub(super) enum KeyWrites {
    /// The values replace all values of the key before the bundle.
    Replace(Vec<Vec<u8>>),
    /// The values follow the values of the key before the bundle.
    Append(Vec<Vec<u8>>),
}

/// The bundle view of a map, set or multimap cell.
#[derive(Default, Debug)]
pub(super) struct MapCell {
    /// The content that an earlier bundle left in the state cache.
    seed: Option<Arc<MapSnapshot>>,
    cleared: bool,
    /// Keys that this bundle removed.
    cleared_keys: FastHashSet<Vec<u8>>,
    /// Values that this bundle wrote.
    entries: FastHashMap<Vec<u8>, KeyWrites>,
    /// Values that this bundle read from the runner. An empty list is an absent key.
    fetched: FastHashMap<Vec<u8>, Vec<Vec<u8>>>,
    /// All keys, after the bundle read them or cleared the cell.
    persisted_keys: Option<FastHashSet<Vec<u8>>>,
    /// In-flight first-page entry GETs started by `read_later`.
    pending_entries: Option<Box<FastHashMap<Vec<u8>, PendingReply>>>,
    /// In-flight first-page keys GET started by `keys_read_later`.
    pending_keys: Option<Box<PendingReply>>,
}

impl MapCell {
    /// A cell that starts from `seed`.
    pub(super) fn seeded(seed: Arc<MapSnapshot>) -> Self {
        Self {
            seed: Some(seed),
            ..Self::default()
        }
    }

    /// The values of `map_key` before this bundle, if the bundle knows them without a read.
    fn known_before(&self, map_key: &[u8]) -> Option<Vec<Vec<u8>>> {
        let seed = self.seed.as_deref();
        if let Some(values) = self
            .fetched
            .get(map_key)
            .or_else(|| seed.and_then(|seed| seed.entries.get(map_key)))
        {
            return Some(values.clone());
        }
        let all_keys = self
            .persisted_keys
            .as_ref()
            .or_else(|| seed.and_then(|seed| seed.keys.as_ref()))?;
        (!all_keys.contains(map_key)).then(Vec::new)
    }

    /// The values of `map_key` with the writes of this bundle, from `before` when the bundle
    /// added to the key. `None` if the bundle needs the values before it and does not know them.
    fn current(
        &self,
        map_key: &[u8],
        before: impl FnOnce(&Self) -> Option<Vec<Vec<u8>>>,
    ) -> Option<Vec<Vec<u8>>> {
        match self.entries.get(map_key) {
            Some(KeyWrites::Replace(values)) => Some(values.clone()),
            Some(KeyWrites::Append(values)) => before(self).map(|mut known| {
                known.extend(values.iter().cloned());
                known
            }),
            None if self.cleared || self.cleared_keys.contains(map_key) => Some(Vec::new()),
            None => before(self),
        }
    }

    /// Returns the values of `map_key` if already known locally without a read.
    pub(super) fn get_if_present(&self, map_key: &[u8]) -> Option<Vec<Vec<u8>>> {
        self.current(map_key, |cell| cell.known_before(map_key))
    }

    /// Returns `true` when `map_key` needs a runner read and has no prefetch in flight.
    pub(super) fn needs_entry_prefetch(&self, map_key: &[u8]) -> bool {
        self.get_if_present(map_key).is_none()
            && !self
                .pending_entries
                .as_deref()
                .is_some_and(|pending| pending.contains_key(map_key))
    }

    /// Stores a prefetched first-page reply for `map_key` if the key still needs one.
    pub(super) fn set_pending_entry(&mut self, map_key: Vec<u8>, reply: PendingReply) {
        if self.needs_entry_prefetch(&map_key) {
            self.pending_entries
                .get_or_insert_with(Box::default)
                .insert(map_key, reply);
        }
    }

    /// Takes any in-flight first-page reply for `map_key`.
    pub(super) fn take_pending_entry(&mut self, map_key: &[u8]) -> Option<PendingReply> {
        self.pending_entries
            .as_deref_mut()
            .and_then(|pending| pending.remove(map_key))
    }

    /// Copies the bundle-appended values for `map_key` when it has pending appends.
    pub(super) fn pending_append_values(&self, map_key: &[u8]) -> Vec<Vec<u8>> {
        match self.entries.get(map_key) {
            Some(KeyWrites::Append(values)) => values.clone(),
            Some(KeyWrites::Replace(_)) | None => Vec::new(),
        }
    }

    /// Stores fetched values for `map_key` and returns the current entry.
    pub(super) fn install_fetched_entry(
        &mut self,
        map_key: &[u8],
        values: Vec<Vec<u8>>,
    ) -> Vec<Vec<u8>> {
        if let Some(pending) = &mut self.pending_entries {
            pending.remove(map_key);
        }
        let needs_fetched = match self.entries.get(map_key) {
            Some(KeyWrites::Replace(_)) => false,
            Some(KeyWrites::Append(_)) => true,
            None => !(self.cleared || self.cleared_keys.contains(map_key)),
        };
        if needs_fetched {
            self.fetched.entry(map_key.to_vec()).or_insert(values);
        }
        self.current(map_key, |cell| cell.fetched.get(map_key).cloned())
            .unwrap_or_default()
    }

    /// Returns all keys if already known without a runner fetch.
    pub(super) fn keys_if_present(&self) -> Option<Vec<Vec<u8>>> {
        if let Some(persisted) = &self.persisted_keys {
            return Some(persisted.iter().cloned().collect());
        }
        if let Some(seeded) = self.seed.as_deref().and_then(|seed| seed.keys.as_ref()) {
            let keys: Vec<Vec<u8>> = seeded
                .iter()
                .filter(|k| !self.cleared_keys.contains(*k) && !self.entries.contains_key(*k))
                .chain(self.entries.keys())
                .cloned()
                .collect();
            return Some(keys);
        }
        None
    }

    /// Returns `true` when the key set needs a runner read and has no prefetch in flight.
    pub(super) fn needs_keys_prefetch(&self) -> bool {
        self.keys_if_present().is_none() && self.pending_keys.is_none()
    }

    /// Stores a prefetched first-page keys reply if the cell still needs one.
    pub(super) fn set_pending_keys(&mut self, reply: PendingReply) {
        if self.needs_keys_prefetch() {
            self.pending_keys = Some(Box::new(reply));
        }
    }

    /// Takes any in-flight first-page keys reply.
    pub(super) fn take_pending_keys(&mut self) -> Option<PendingReply> {
        self.pending_keys.take().map(|reply| *reply)
    }

    /// Copies the bundle's cleared keys and written keys for lazy key streaming.
    pub(super) fn cleared_and_written_keys(&self) -> (FastHashSet<Vec<u8>>, FastHashSet<Vec<u8>>) {
        (
            self.cleared_keys.clone(),
            self.entries.keys().cloned().collect(),
        )
    }

    /// Stores fetched keys from runner and returns all current keys.
    pub(super) fn install_fetched_keys(&mut self, fetched_keys: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
        self.pending_keys = None;
        let keys = self.persisted_keys.get_or_insert_with(|| {
            fetched_keys
                .into_iter()
                .filter(|k| !self.cleared_keys.contains(k))
                .chain(self.entries.keys().cloned())
                .collect()
        });
        keys.iter().cloned().collect()
    }

    /// Replaces the values of `key` with `value`.
    pub(super) fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.cleared_keys.remove(&key);
        if let Some(pending) = &mut self.pending_entries {
            pending.remove(&key);
        }
        self.add_persisted_key(&key);
        self.entries.insert(key, KeyWrites::Replace(vec![value]));
    }

    /// Adds `value` after the values of `key`.
    pub(super) fn append(&mut self, key: Vec<u8>, value: Vec<u8>) {
        // After a remove or a clear, the key has no earlier values, so the write replaces.
        let removed = self.cleared_keys.remove(&key) || self.cleared;
        // A key outside the known key set has no earlier values. Record that before the key
        // joins the key set, so reads and the commit know the values without a runner read.
        if !removed && !self.entries.contains_key(&key) && self.absent_by_keys(&key) {
            self.fetched.insert(key.clone(), Vec::new());
        }
        self.add_persisted_key(&key);
        match self.entries.entry(key) {
            Entry::Occupied(mut entry) => match entry.get_mut() {
                KeyWrites::Replace(values) | KeyWrites::Append(values) => values.push(value),
            },
            Entry::Vacant(entry) => {
                let writes = if removed {
                    KeyWrites::Replace(vec![value])
                } else {
                    KeyWrites::Append(vec![value])
                };
                entry.insert(writes);
            }
        }
    }

    /// True if the key set shows that `map_key` had no values before this bundle, and no
    /// values of the key are known.
    fn absent_by_keys(&self, map_key: &[u8]) -> bool {
        let seed = self.seed.as_deref();
        let has_values = self.fetched.contains_key(map_key)
            || seed.is_some_and(|seed| seed.entries.contains_key(map_key));
        !has_values
            && self
                .persisted_keys
                .as_ref()
                .or_else(|| seed.and_then(|seed| seed.keys.as_ref()))
                .is_some_and(|keys| !keys.contains(map_key))
    }

    fn add_persisted_key(&mut self, key: &[u8]) {
        if let Some(persisted) = &mut self.persisted_keys {
            persisted.insert(key.to_vec());
        }
    }

    pub(super) fn remove(&mut self, key: &[u8]) {
        self.entries.remove(key);
        self.fetched.remove(key);
        if let Some(pending) = &mut self.pending_entries {
            pending.remove(key);
        }
        if !self.cleared {
            self.cleared_keys.insert(key.to_vec());
        }
        if let Some(persisted) = &mut self.persisted_keys {
            persisted.remove(key);
        }
    }

    pub(super) fn clear(&mut self) {
        self.cleared = true;
        self.cleared_keys.clear();
        self.entries.clear();
        self.fetched.clear();
        self.pending_entries = None;
        self.pending_keys = None;
        self.persisted_keys = Some(FastHashSet::default());
    }

    /// The mutations to send to the runner, and the content of the cell after them.
    pub(super) fn into_commit(self) -> (MapCommit, MapSnapshot) {
        // A key that the bundle added to goes in the snapshot only if its earlier values are
        // known.
        let written: Vec<(Vec<u8>, Vec<Vec<u8>>)> = self
            .entries
            .keys()
            .filter_map(|k| Some((k.clone(), self.get_if_present(k)?)))
            .collect();
        let Self {
            seed,
            cleared,
            cleared_keys,
            entries,
            fetched,
            persisted_keys,
            pending_entries: _,
            pending_keys: _,
        } = self;
        let seed = seed.filter(|_| !cleared);
        let keys = persisted_keys.or_else(|| {
            let mut keys = seed.as_deref()?.keys.clone()?;
            keys.retain(|k| !cleared_keys.contains(k));
            keys.extend(entries.keys().cloned());
            Some(keys)
        });
        // The seed entries are copied: other bundles can hold the same snapshot.
        let snapshot_entries = seed
            .iter()
            .flat_map(|seed| seed.entries.iter())
            .chain(&fetched)
            .map(|(k, v)| (k.clone(), v.clone()))
            .chain(cleared_keys.iter().map(|k| (k.clone(), Vec::new())))
            .chain(written)
            .collect();
        (
            MapCommit {
                cleared,
                cleared_keys,
                entries,
            },
            MapSnapshot {
                keys,
                entries: snapshot_entries,
            },
        )
    }
}

pub(super) struct MapCommit {
    pub(super) cleared: bool,
    pub(super) cleared_keys: FastHashSet<Vec<u8>>,
    pub(super) entries: FastHashMap<Vec<u8>, KeyWrites>,
}
