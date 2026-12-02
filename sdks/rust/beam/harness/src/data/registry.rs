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

//! Wait-free registry of managed `BeamFnData` streams keyed by `(endpoint, data_stream_id)`.

use std::collections::HashMap;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arc_swap::ArcSwap;
use tokio::sync::{OnceCell, mpsc, watch};

use beam_model::fn_execution::Elements;

use super::stream_key::{SharedStreamKey, StreamKey, StreamKeyParts, StreamKeyRef};

static NEXT_STREAM_ID: AtomicU64 = AtomicU64::new(1);

/// One managed stream entry: its unique instance ID, shared key, and lazy outbound sender cell.
pub(crate) struct ManagedStream {
    pub(super) id: u64,
    pub(super) key: Arc<StreamKey>,
    pub(super) cell: OnceCell<mpsc::Sender<Elements>>,
}

impl ManagedStream {
    fn new(key: StreamKey) -> Self {
        Self {
            id: NEXT_STREAM_ID.fetch_add(1, Ordering::Relaxed),
            key: Arc::new(key),
            cell: OnceCell::new(),
        }
    }
}

/// Managed stream entries reserved for a bundle's inbound endpoints before dialing.
#[doc(hidden)]
pub struct ReservedStreams(ReservedStreamsInner);

enum ReservedStreamsInner {
    Empty,
    One(Arc<ManagedStream>),
    Many(Vec<Arc<ManagedStream>>),
}

impl ReservedStreams {
    pub(super) fn empty() -> Self {
        Self(ReservedStreamsInner::Empty)
    }

    pub(super) fn push(&mut self, entry: Arc<ManagedStream>) {
        match &mut self.0 {
            ReservedStreamsInner::Empty => self.0 = ReservedStreamsInner::One(entry),
            ReservedStreamsInner::One(first) if first.id == entry.id => {}
            ReservedStreamsInner::One(first) => {
                let first = Arc::clone(first);
                self.0 = ReservedStreamsInner::Many(vec![first, entry]);
            }
            ReservedStreamsInner::Many(entries) => {
                if !entries.iter().any(|existing| existing.id == entry.id) {
                    entries.push(entry);
                }
            }
        }
    }

    pub(super) fn as_slice(&self) -> &[Arc<ManagedStream>] {
        match &self.0 {
            ReservedStreamsInner::Empty => &[],
            ReservedStreamsInner::One(entry) => slice::from_ref(entry),
            ReservedStreamsInner::Many(entries) => entries.as_slice(),
        }
    }

    pub(super) fn with_ids<R>(&self, f: impl FnOnce(&[u64]) -> R) -> R {
        match &self.0 {
            ReservedStreamsInner::Empty => f(&[]),
            ReservedStreamsInner::One(entry) => f(&[entry.id]),
            ReservedStreamsInner::Many(entries) => {
                let ids: Vec<u64> = entries.iter().map(|entry| entry.id).collect();
                f(&ids)
            }
        }
    }
}

#[derive(Clone, Default)]
enum StreamTable {
    #[default]
    Empty,
    One(Arc<ManagedStream>),
    Many(HashMap<SharedStreamKey, Arc<ManagedStream>>),
}

impl StreamTable {
    fn get(&self, probe: StreamKeyRef<'_>) -> Option<&Arc<ManagedStream>> {
        match self {
            Self::Empty => None,
            Self::One(entry) => entry.key.matches(probe).then_some(entry),
            Self::Many(map) => map.get(&probe as &dyn StreamKeyParts),
        }
    }

    fn insert(&mut self, entry: Arc<ManagedStream>) {
        match self {
            Self::Empty => *self = Self::One(entry),
            Self::One(existing) => {
                let first = Arc::clone(existing);
                let mut map = HashMap::new();
                map.insert(SharedStreamKey(Arc::clone(&first.key)), first);
                map.insert(SharedStreamKey(Arc::clone(&entry.key)), entry);
                *self = Self::Many(map);
            }
            Self::Many(map) => {
                map.insert(SharedStreamKey(Arc::clone(&entry.key)), entry);
            }
        }
    }

    fn remove_if_id(&mut self, key: &StreamKey, expected_id: u64) -> bool {
        match self {
            Self::Empty => false,
            Self::One(open) if open.id == expected_id => {
                *self = Self::Empty;
                true
            }
            Self::One(_) => false,
            Self::Many(map) => {
                let probe = key.parts();
                if map
                    .get(&probe as &dyn StreamKeyParts)
                    .is_some_and(|open| open.id == expected_id)
                {
                    map.remove(&probe as &dyn StreamKeyParts);
                    let remaining = if map.len() == 1 {
                        map.drain().next().map(|(_, only)| only)
                    } else {
                        None
                    };
                    if let Some(only) = remaining {
                        *self = Self::One(only);
                    }
                    true
                } else {
                    false
                }
            }
        }
    }

    fn all_ids(&self) -> Vec<u64> {
        match self {
            Self::Empty => Vec::new(),
            Self::One(entry) => vec![entry.id],
            Self::Many(map) => map.values().map(|entry| entry.id).collect(),
        }
    }

    fn open_named_streams(&self) -> Vec<String> {
        let collect_if_named = |entry: &Arc<ManagedStream>| {
            (!entry.key.data_stream_id().is_empty() && entry.cell.initialized())
                .then(|| entry.key.data_stream_id().to_string())
        };
        match self {
            Self::Empty => Vec::new(),
            Self::One(entry) => collect_if_named(entry).into_iter().collect(),
            Self::Many(map) => map.values().filter_map(collect_if_named).collect(),
        }
    }
}

/// Wait-free table of open managed streams. Writers serialize on `write_lock` and publish a
/// new immutable snapshot so lookups never lock; single-stream lookups also avoid hashing.
pub(super) struct StreamRegistry {
    table: ArcSwap<StreamTable>,
    write_lock: Mutex<()>,
    shutdown: watch::Sender<bool>,
}

impl Default for StreamRegistry {
    fn default() -> Self {
        let (shutdown, _) = watch::channel(false);
        Self {
            table: ArcSwap::default(),
            write_lock: Mutex::new(()),
            shutdown,
        }
    }
}

impl StreamRegistry {
    pub(super) fn is_shut_down(&self) -> bool {
        *self.shutdown.borrow()
    }

    pub(super) fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    pub(super) fn with_entry<R>(
        &self,
        probe: StreamKeyRef<'_>,
        f: impl FnOnce(&ManagedStream) -> R,
    ) -> Option<R> {
        let table = self.table.load();
        table.get(probe).map(|entry| f(entry))
    }

    pub(super) fn get_or_insert(
        &self,
        endpoint: &str,
        data_stream_id: &str,
    ) -> Option<Arc<ManagedStream>> {
        let probe: StreamKeyRef<'_> = (endpoint, data_stream_id);
        if let Some(existing) = self.table.load().get(probe).cloned() {
            return (!self.is_shut_down()).then_some(existing);
        }
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.is_shut_down() {
            return None;
        }
        let current = self.table.load();
        if let Some(existing) = current.get(probe) {
            return Some(Arc::clone(existing));
        }
        let entry = Arc::new(ManagedStream::new(StreamKey::new(endpoint, data_stream_id)));
        let mut next = (**current).clone();
        next.insert(Arc::clone(&entry));
        self.table.store(Arc::new(next));
        Some(entry)
    }

    pub(super) fn has_id(&self, key: &StreamKey, expected_id: u64) -> bool {
        self.table
            .load()
            .get(key.parts())
            .is_some_and(|entry| entry.id == expected_id)
    }

    pub(super) fn remove_if_id(&self, key: &StreamKey, expected_id: u64) {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let current = self.table.load();
        let mut next = (**current).clone();
        if next.remove_if_id(key, expected_id) {
            self.table.store(Arc::new(next));
        }
    }

    pub(super) fn clear_and_shutdown(&self) -> Vec<u64> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let ids = self.table.load().all_ids();
        self.shutdown.send_replace(true);
        self.table.store(Arc::new(StreamTable::Empty));
        ids
    }

    pub(super) fn open_named_streams(&self) -> Vec<String> {
        self.table.load().open_named_streams()
    }
}
