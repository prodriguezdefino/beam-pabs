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

use beam::internals::{StateBag, StateBagBytesIter, UserStateError};
use beam_model::fn_execution::StateKey;
use bytes::{Buf, Bytes, BytesMut};

use crate::state::StateChannel;
use crate::state::channel::PendingReply;
use crate::state::framing::RunnerFraming;
use crate::state::tables::{FastHashSet, StateCellKey, StateCellKeyParts};
use crate::user_state::bundle::BundleUserState;

/// Cap on bytes retained inside one bundle when no shared `StateCache` is active.
pub(super) const DEFAULT_BUNDLE_RETAIN_BYTES: usize = 16 << 20;

/// Streams unframed elements from paginated state GET responses, keeping one page prefetched
/// ahead.
pub(super) struct PageElementReader {
    channel: StateChannel,
    state_key: StateKey,
    buffer: Bytes,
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
        let next_sent = next_token.map(|token| channel.start_get(&state_key, token));
        Self {
            channel,
            state_key,
            buffer: Bytes::from(first_page),
            next_sent,
        }
    }

    /// Reads the next complete unframed element, fetching pages as needed.
    pub(super) fn next_element(
        &mut self,
        framing: &RunnerFraming,
    ) -> Option<Result<Bytes, UserStateError>> {
        loop {
            let incomplete = if self.buffer.is_empty() {
                None
            } else {
                match framing.first_value(&self.buffer) {
                    Ok((element, used)) => {
                        let item = self.buffer.slice(element);
                        self.buffer.advance(used);
                        return Some(framing.unframe_rows(item).map_err(UserStateError::Format));
                    }
                    Err(reason) => Some(reason),
                }
            };
            let Some(sent) = self.next_sent.take() else {
                return incomplete.map(|reason| {
                    self.buffer = Bytes::new();
                    Err(UserStateError::Format(reason))
                });
            };
            let (page, next_token) = match self.channel.finish_get(&self.state_key, false, sent) {
                Ok(pair) => pair,
                Err(err) => {
                    self.buffer = Bytes::new();
                    return Some(Err(UserStateError::Runner(err)));
                }
            };
            self.next_sent = next_token.map(|token| self.channel.start_get(&self.state_key, token));
            if page.is_empty() {
                continue;
            }
            if incomplete.is_some() {
                let mut joined = BytesMut::with_capacity(self.buffer.len() + page.len());
                joined.extend_from_slice(&self.buffer);
                joined.extend_from_slice(&page);
                self.buffer = joined.freeze();
            } else {
                self.buffer = Bytes::from(page);
            }
        }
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

/// Lazy iterator over a multi-page bag cell followed by this bundle's appends.
pub(super) struct LazyBagIter {
    bundle: BundleUserState,
    cell_key: StateCellKey,
    reader: Option<PageElementReader>,
    retain: Option<RetainedBag>,
    appends: StateBagBytesIter,
}

impl LazyBagIter {
    pub(super) fn new(
        bundle: BundleUserState,
        cell_key: StateCellKey,
        reader: PageElementReader,
        retain_limit: usize,
        appends: StateBag,
    ) -> Self {
        Self {
            bundle,
            cell_key,
            reader: Some(reader),
            retain: (retain_limit > 0).then(|| RetainedBag::new(retain_limit)),
            appends: appends.into_bytes_iter(),
        }
    }
}

impl Iterator for LazyBagIter {
    type Item = Result<Bytes, UserStateError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(reader) = &mut self.reader {
            let (transform_id, state_id, _, _) = self.cell_key.parts();
            let framing = match self.bundle.inner.bag_coder(transform_id, state_id) {
                Ok(coder) => &coder.framing,
                Err(err) => {
                    self.reader = None;
                    self.retain = None;
                    return Some(Err(err));
                }
            };
            match reader.next_element(framing) {
                Some(Ok(bytes)) => {
                    if let Some(retained) = &mut self.retain
                        && !retained.push(&bytes)
                    {
                        self.retain = None;
                    }
                    return Some(Ok(bytes));
                }
                Some(Err(err)) => {
                    self.reader = None;
                    self.retain = None;
                    return Some(Err(err));
                }
                None => {
                    self.reader = None;
                    if let Some(retained) = self.retain.take() {
                        match retained.into_bag() {
                            Ok(bag) => {
                                let _ = self.bundle.install_bag_initial(&self.cell_key, bag);
                            }
                            Err(err) => return Some(Err(err)),
                        }
                    }
                }
            }
        }
        self.appends.next().map(Ok)
    }
}

/// Lazy iterator over a multi-page multimap entry followed by this bundle's appends.
pub(super) struct LazyMapEntryIter {
    bundle: BundleUserState,
    cell_key: StateCellKey,
    map_key: Vec<u8>,
    reader: Option<PageElementReader>,
    retain: Option<RetainedVec>,
    appends: vec::IntoIter<Vec<u8>>,
}

impl LazyMapEntryIter {
    pub(super) fn new(
        bundle: BundleUserState,
        cell_key: StateCellKey,
        map_key: Vec<u8>,
        reader: PageElementReader,
        retain_limit: usize,
        appends: Vec<Vec<u8>>,
    ) -> Self {
        Self {
            bundle,
            cell_key,
            map_key,
            reader: Some(reader),
            retain: (retain_limit > 0).then(|| RetainedVec::new(retain_limit)),
            appends: appends.into_iter(),
        }
    }
}

impl Iterator for LazyMapEntryIter {
    type Item = Result<Bytes, UserStateError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(reader) = &mut self.reader {
            let (transform_id, state_id, _, _) = self.cell_key.parts();
            let framing = match self.bundle.inner.map_coders(transform_id, state_id) {
                Ok(coders) => &coders.value.framing,
                Err(err) => {
                    self.reader = None;
                    self.retain = None;
                    return Some(Err(err));
                }
            };
            match reader.next_element(framing) {
                Some(Ok(bytes)) => {
                    if let Some(retained) = &mut self.retain
                        && !retained.push(&bytes)
                    {
                        self.retain = None;
                    }
                    return Some(Ok(bytes));
                }
                Some(Err(err)) => {
                    self.reader = None;
                    self.retain = None;
                    return Some(Err(err));
                }
                None => {
                    self.reader = None;
                    if let Some(retained) = self.retain.take() {
                        let _ = self.bundle.install_map_entry(
                            &self.cell_key,
                            &self.map_key,
                            retained.items,
                        );
                    }
                }
            }
        }
        self.appends.next().map(|v| Ok(Bytes::from(v)))
    }
}

/// Lazy iterator over multi-page map keys, filtering bundle removals and appending new keys.
pub(super) struct LazyMapKeysIter {
    bundle: BundleUserState,
    cell_key: StateCellKey,
    reader: Option<PageElementReader>,
    cleared_keys: FastHashSet<Vec<u8>>,
    written_keys: FastHashSet<Vec<u8>>,
    remaining_written: Option<hash_set::IntoIter<Vec<u8>>>,
    retain: Option<RetainedVec>,
}

impl LazyMapKeysIter {
    pub(super) fn new(
        bundle: BundleUserState,
        cell_key: StateCellKey,
        reader: PageElementReader,
        retain_limit: usize,
        cleared_keys: FastHashSet<Vec<u8>>,
        written_keys: FastHashSet<Vec<u8>>,
    ) -> Self {
        Self {
            bundle,
            cell_key,
            reader: Some(reader),
            cleared_keys,
            written_keys,
            remaining_written: None,
            retain: (retain_limit > 0).then(|| RetainedVec::new(retain_limit)),
        }
    }
}

impl Iterator for LazyMapKeysIter {
    type Item = Result<Bytes, UserStateError>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(reader) = &mut self.reader {
            let (transform_id, state_id, _, _) = self.cell_key.parts();
            let framing = match self.bundle.inner.map_coders(transform_id, state_id) {
                Ok(coders) => &coders.key.framing,
                Err(err) => {
                    self.reader = None;
                    self.retain = None;
                    return Some(Err(err));
                }
            };
            match reader.next_element(framing) {
                Some(Ok(bytes)) => {
                    if let Some(retained) = &mut self.retain
                        && !retained.push(&bytes)
                    {
                        self.retain = None;
                    }
                    if self.cleared_keys.contains(bytes.as_ref()) {
                        continue;
                    }
                    self.written_keys.remove(bytes.as_ref());
                    return Some(Ok(bytes));
                }
                Some(Err(err)) => {
                    self.reader = None;
                    self.retain = None;
                    return Some(Err(err));
                }
                None => {
                    self.reader = None;
                    if let Some(retained) = self.retain.take() {
                        let _ = self.bundle.install_map_keys(&self.cell_key, retained.items);
                    }
                    let tail = mem::take(&mut self.written_keys);
                    self.remaining_written = Some(tail.into_iter());
                }
            }
        }
        self.remaining_written
            .as_mut()?
            .next()
            .map(|k| Ok(Bytes::from(k)))
    }
}
