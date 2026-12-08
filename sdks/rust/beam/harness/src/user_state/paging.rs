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

//! Lazy page-by-page iterators for paginated bag, map, and multimap user state.

use std::collections::hash_set;
use std::mem;
use std::ops::Range;
use std::vec;

use beam::internals::{StateBag, StateBagBytesIter, StateBytesIter, UserStateError};
use beam_model::fn_execution::StateKey;
use bytes::Bytes;

use crate::state::StateChannel;
use crate::state::channel::PendingReply;
use crate::state::framing::{PagedElementBuffer, RunnerFraming};
use crate::state::tables::{FastHashSet, StateCellKey, StateCellKeyParts};
use crate::user_state::bundle::BundleUserState;

/// Cap on bytes retained inside one bundle when no shared `StateCache` is active.
pub(super) const DEFAULT_BUNDLE_RETAIN_BYTES: usize = 16 << 20;

/// Streams unframed elements from paginated state GET responses, keeping one page prefetched
/// ahead.
pub(super) struct PageElementReader {
    channel: StateChannel,
    state_key: StateKey,
    buffer: PagedElementBuffer,
    next_sent: Option<Result<PendingReply, String>>,
}

impl PageElementReader {
    /// Creates a reader from the first page and the optional continuation token for page 2.
    /// Sends the GET for page 2 immediately when `next_token` is `Some`.
    pub(super) fn from_first_page(
        channel: StateChannel,
        state_key: StateKey,
        first_page: Vec<u8>,
        next_token: Option<Vec<u8>>,
    ) -> Self {
        let next_sent = next_token.map(|token| channel.start_get(state_key.clone(), token));
        Self {
            channel,
            state_key,
            buffer: PagedElementBuffer::new(Bytes::from(first_page)),
            next_sent,
        }
    }

    /// Reads the next complete unframed element, fetching pages as needed.
    pub(super) fn next_element(
        &mut self,
        framing: &RunnerFraming,
    ) -> Option<Result<Bytes, UserStateError>> {
        let channel = &self.channel;
        let state_key = &self.state_key;
        let next_sent = &mut self.next_sent;
        self.buffer.next_element(
            framing,
            || {
                let sent = next_sent.take()?;
                match channel.finish_get(Some(state_key), false, sent) {
                    Ok((page, next_token)) => {
                        *next_sent =
                            next_token.map(|token| channel.start_get(state_key.clone(), token));
                        Some(Ok(Bytes::from(page)))
                    }
                    Err(err) => Some(Err(UserStateError::Runner(err))),
                }
            },
            UserStateError::Format,
        )
    }
}

/// Accumulates bag elements up to `limit` bytes so a complete scan can populate the cache.
struct RetainedBag {
    data: Vec<u8>,
    spans: Vec<Range<usize>>,
    limit: usize,
}

impl RetainedBag {
    fn new(limit: usize) -> Self {
        Self {
            data: Vec::new(),
            spans: Vec::new(),
            limit,
        }
    }

    /// Records `element`, returning `false` when adding it would exceed `limit`.
    fn push(&mut self, element: &[u8]) -> bool {
        let next_bytes = self.data.len().saturating_add(element.len());
        let span_bytes = (self.spans.len() + 1).saturating_mul(size_of::<Range<usize>>());
        if next_bytes.saturating_add(span_bytes) > self.limit {
            return false;
        }
        let start = self.data.len();
        self.data.extend_from_slice(element);
        self.spans.push(start..self.data.len());
        true
    }

    fn into_bag(self) -> Result<StateBag, UserStateError> {
        StateBag::from_packed(Bytes::from(self.data), self.spans.into_boxed_slice())
            .map_err(|e| UserStateError::Format(e.to_string()))
    }
}

/// Accumulates map values or keys up to `limit` bytes so a complete scan can populate the cache.
struct RetainedVec {
    items: Vec<Vec<u8>>,
    bytes: usize,
    limit: usize,
}

impl RetainedVec {
    fn new(limit: usize) -> Self {
        Self {
            items: Vec::new(),
            bytes: 0,
            limit,
        }
    }

    fn push(&mut self, element: &[u8]) -> bool {
        let next_bytes = self.bytes.saturating_add(element.len());
        if next_bytes > self.limit {
            return false;
        }
        self.bytes = next_bytes;
        self.items.push(element.to_vec());
        true
    }
}

fn record_retained<R>(slot: &mut Option<R>, push: impl FnOnce(&mut R) -> bool) {
    if let Some(retained) = slot
        && !push(retained)
    {
        *slot = None;
    }
}

enum LazyMode {
    Bag {
        appends: StateBagBytesIter,
        retain: Option<RetainedBag>,
    },
    MapEntry {
        map_key: Vec<u8>,
        appends: vec::IntoIter<Vec<u8>>,
        retain: Option<RetainedVec>,
    },
    MapKeys {
        cleared_keys: FastHashSet<Vec<u8>>,
        written_keys: FastHashSet<Vec<u8>>,
        remaining_written: Option<hash_set::IntoIter<Vec<u8>>>,
        retain: Option<RetainedVec>,
    },
}

impl LazyMode {
    fn framing<'a>(
        &self,
        bundle: &'a BundleUserState,
        cell_key: &StateCellKey,
    ) -> Result<&'a RunnerFraming, UserStateError> {
        let (transform_id, state_id, _, _) = cell_key.parts();
        match self {
            Self::Bag { .. } => Ok(&bundle.inner.bag_coder(transform_id, state_id)?.framing),
            Self::MapEntry { .. } => Ok(&bundle
                .inner
                .map_coders(transform_id, state_id)?
                .value
                .framing),
            Self::MapKeys { .. } => {
                Ok(&bundle.inner.map_coders(transform_id, state_id)?.key.framing)
            }
        }
    }

    fn clear_retained(&mut self) {
        match self {
            Self::Bag { retain, .. } => *retain = None,
            Self::MapEntry { retain, .. } | Self::MapKeys { retain, .. } => *retain = None,
        }
    }

    /// Retains `bytes` if within budget and returns `true` when the item should be yielded.
    fn accept_item(&mut self, bytes: &[u8]) -> bool {
        match self {
            Self::Bag { retain, .. } => {
                record_retained(retain, |r| r.push(bytes));
                true
            }
            Self::MapEntry { retain, .. } => {
                record_retained(retain, |r| r.push(bytes));
                true
            }
            Self::MapKeys {
                cleared_keys,
                written_keys,
                retain,
                ..
            } => {
                record_retained(retain, |r| r.push(bytes));
                if cleared_keys.contains(bytes) {
                    return false;
                }
                written_keys.remove(bytes);
                true
            }
        }
    }

    fn finish_pages(
        &mut self,
        bundle: &BundleUserState,
        cell_key: &StateCellKey,
    ) -> Result<(), UserStateError> {
        match self {
            Self::Bag { retain, .. } => {
                if let Some(retained) = retain.take() {
                    let _ = bundle.install_bag_initial(cell_key, retained.into_bag()?);
                }
            }
            Self::MapEntry {
                map_key, retain, ..
            } => {
                if let Some(retained) = retain.take() {
                    let _ = bundle.install_map_entry(cell_key, map_key, retained.items);
                }
            }
            Self::MapKeys {
                written_keys,
                remaining_written,
                retain,
                ..
            } => {
                if let Some(retained) = retain.take() {
                    let _ = bundle.install_map_keys(cell_key, retained.items);
                }
                *remaining_written = Some(mem::take(written_keys).into_iter());
            }
        }
        Ok(())
    }

    fn next_tail(&mut self) -> Option<Bytes> {
        match self {
            Self::Bag { appends, .. } => appends.next(),
            Self::MapEntry { appends, .. } => appends.next().map(Bytes::from),
            Self::MapKeys {
                remaining_written, ..
            } => remaining_written.as_mut()?.next().map(Bytes::from),
        }
    }
}

struct LazyPagedIter {
    bundle: BundleUserState,
    cell_key: StateCellKey,
    reader: Option<PageElementReader>,
    mode: LazyMode,
}

impl Iterator for LazyPagedIter {
    type Item = Result<Bytes, UserStateError>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(reader) = &mut self.reader {
            let framing = match self.mode.framing(&self.bundle, &self.cell_key) {
                Ok(framing) => framing,
                Err(err) => {
                    self.reader = None;
                    self.mode.clear_retained();
                    return Some(Err(err));
                }
            };
            match reader.next_element(framing) {
                Some(Ok(bytes)) => {
                    if self.mode.accept_item(&bytes) {
                        return Some(Ok(bytes));
                    }
                }
                Some(Err(err)) => {
                    self.reader = None;
                    self.mode.clear_retained();
                    return Some(Err(err));
                }
                None => {
                    self.reader = None;
                    if let Err(err) = self.mode.finish_pages(&self.bundle, &self.cell_key) {
                        return Some(Err(err));
                    }
                }
            }
        }
        self.mode.next_tail().map(Ok)
    }
}

/// Lazy iterator over a multi-page bag cell followed by this bundle's appends.
pub(super) fn lazy_bag_iter(
    bundle: BundleUserState,
    cell_key: StateCellKey,
    reader: PageElementReader,
    retain_limit: usize,
    appends: StateBag,
) -> StateBytesIter {
    Box::new(LazyPagedIter {
        bundle,
        cell_key,
        reader: Some(reader),
        mode: LazyMode::Bag {
            appends: appends.into_bytes_iter(),
            retain: (retain_limit > 0).then(|| RetainedBag::new(retain_limit)),
        },
    })
}

/// Lazy iterator over a multi-page multimap entry followed by this bundle's appends.
pub(super) fn lazy_map_entry_iter(
    bundle: BundleUserState,
    cell_key: StateCellKey,
    map_key: Vec<u8>,
    reader: PageElementReader,
    retain_limit: usize,
    appends: Vec<Vec<u8>>,
) -> StateBytesIter {
    Box::new(LazyPagedIter {
        bundle,
        cell_key,
        reader: Some(reader),
        mode: LazyMode::MapEntry {
            map_key,
            appends: appends.into_iter(),
            retain: (retain_limit > 0).then(|| RetainedVec::new(retain_limit)),
        },
    })
}

/// Lazy iterator over multi-page map keys, filtering bundle removals and appending new keys.
pub(super) fn lazy_map_keys_iter(
    bundle: BundleUserState,
    cell_key: StateCellKey,
    reader: PageElementReader,
    retain_limit: usize,
    cleared_keys: FastHashSet<Vec<u8>>,
    written_keys: FastHashSet<Vec<u8>>,
) -> StateBytesIter {
    Box::new(LazyPagedIter {
        bundle,
        cell_key,
        reader: Some(reader),
        mode: LazyMode::MapKeys {
            cleared_keys,
            written_keys,
            remaining_written: None,
            retain: (retain_limit > 0).then(|| RetainedVec::new(retain_limit)),
        },
    })
}
