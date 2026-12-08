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

//! The memo of the single-page side input cells that one bundle reads.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;

use super::specs::CellKind;
use super::{MEMO_SLOTS, SIDE_INPUT_CACHE_MAX_BYTES};

/// One cached single-page cell that a bundle read for one side input. A `DoFn` reads the
/// side input for each element across a small set of active windows. A hit skips the lock
/// and the LRU update of the [`StateCache`](crate::state::StateCache). A cell of more pages
/// goes through the cache only, so that the cache limit holds for large side inputs.
struct PageMemo {
    kind: CellKind,
    window: Vec<u8>,
    key: Vec<u8>,
    data: Bytes,
}

/// Ring buffer of up to [`MEMO_SLOTS`] single-page side input cells.
#[derive(Default)]
struct MemoRing {
    entries: Vec<PageMemo>,
    /// Next slot index to overwrite once `entries.len() == MEMO_SLOTS`.
    next_evict: usize,
}

/// The memo of one side input. Only the thread of the bundle uses it, so `try_lock` does not
/// fail. If it fails, the read uses the
/// [`StateCache`](crate::state::StateCache) and stays correct.
#[derive(Default)]
pub(super) struct MemoSlot(Mutex<MemoRing>);

impl MemoSlot {
    pub(super) fn recall(&self, kind: CellKind, window: &[u8], key: &[u8]) -> Option<Bytes> {
        let ring = self.0.try_lock().ok()?;
        ring.entries
            .iter()
            .find(|m| m.kind == kind && m.window == window && m.key == key)
            // A clone of `Bytes` only increments a reference count.
            .map(|m| m.data.clone())
    }

    /// Keeps `data` in the slot of the cell, or in place of the oldest cell when the ring is
    /// full. Skips `data` when the memos of the bundle would pass `budget`.
    pub(super) fn remember(
        &self,
        kind: CellKind,
        window: &[u8],
        key: &[u8],
        data: &Bytes,
        budget: &MemoBudget,
    ) {
        let Ok(mut ring) = self.0.try_lock() else {
            return;
        };
        let existing = ring
            .entries
            .iter()
            .position(|m| m.kind == kind && m.window == window && m.key == key);
        let slot = match existing {
            Some(slot) => Some(slot),
            None if ring.entries.len() < MEMO_SLOTS => None,
            None => Some(ring.next_evict),
        };
        let freed = slot
            .and_then(|slot| ring.entries.get(slot))
            .map_or(0, |entry| entry.data.len());
        if !budget.replace(freed, data.len()) {
            return;
        }
        match slot {
            Some(slot) => {
                if existing.is_none() {
                    ring.next_evict = (slot + 1) % MEMO_SLOTS;
                }
                if let Some(entry) = ring.entries.get_mut(slot) {
                    entry.kind = kind;
                    entry.window.clear();
                    entry.window.extend_from_slice(window);
                    entry.key.clear();
                    entry.key.extend_from_slice(key);
                    // A clone of `Bytes` only increments a reference count.
                    entry.data = data.clone();
                }
            }
            None => ring.entries.push(PageMemo {
                kind,
                window: window.to_vec(),
                key: key.to_vec(),
                // A clone of `Bytes` only increments a reference count.
                data: data.clone(),
            }),
        }
    }
}

/// The page bytes that the memos of one bundle hold, at most [`SIDE_INPUT_CACHE_MAX_BYTES`].
#[derive(Debug, Default)]
pub(super) struct MemoBudget(AtomicUsize);

impl MemoBudget {
    /// Replaces `freed` held bytes with `added` bytes. Returns false, and changes nothing,
    /// when the total would pass the limit.
    fn replace(&self, freed: usize, added: usize) -> bool {
        let mut held = self.0.load(Ordering::Relaxed);
        loop {
            let total = held.saturating_sub(freed).saturating_add(added);
            if total > SIDE_INPUT_CACHE_MAX_BYTES {
                return false;
            }
            match self
                .0
                .compare_exchange_weak(held, total, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return true,
                Err(actual) => held = actual,
            }
        }
    }
}
