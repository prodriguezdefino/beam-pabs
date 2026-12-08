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

//! Per-bundle view and commit payload for bag and value user state cells.

use std::mem;
use std::ops::Range;

use beam::internals::StateBag;
use bytes::Bytes;

use crate::state::channel::PendingReply;
use crate::state::framing::RunnerFraming;

/// The maximum size of one append request. A larger element goes alone.
const APPEND_BATCH_BYTES: usize = 10 << 20;

/// The bundle view of a bag or value cell.
#[derive(Default, Debug)]
pub(super) struct StateCell {
    /// The runner content of the cell, when it is known.
    initial: Option<StateBag>,
    /// An in-flight first-page GET started by `read_later`.
    pending: Option<Box<PendingReply>>,
    cleared: bool,
    /// Packed SDK-encoded elements appended in this bundle.
    append_data: Vec<u8>,
    /// Byte spans in `append_data`, one per appended element.
    append_spans: Vec<Range<usize>>,
}

/// The mutations of a bag cell at the end of a bundle, and its content after them.
pub(super) struct BagCommit {
    pub(super) cleared: bool,
    /// The SDK-native elements to append.
    pub(super) appends: StateBag,
    /// The content of the cell after the commit, when the bundle knows all of it.
    pub(super) content: Option<StateBag>,
}

impl StateCell {
    /// A cell whose runner content is `initial`, when it is known.
    pub(super) fn with_initial(initial: Option<StateBag>) -> Self {
        Self {
            initial,
            ..Self::default()
        }
    }

    fn combine_with_appends(&self, initial: &StateBag) -> StateBag {
        if self.append_spans.is_empty() {
            // `StateBag` is reference-counted, so cloning shares its buffers in O(1).
            return initial.clone();
        }
        let appends = packed_appends(
            Bytes::copy_from_slice(&self.append_data),
            self.append_spans.clone().into_boxed_slice(),
        );
        if initial.is_empty() {
            appends
        } else {
            initial.append(&appends)
        }
    }

    /// Returns the cell content if its initial runner value is already known.
    pub(super) fn read_if_present(&self) -> Option<StateBag> {
        self.initial
            .as_ref()
            .map(|initial| self.combine_with_appends(initial))
    }

    /// Returns the first element if the initial runner value is already known.
    pub(super) fn read_first_if_present(&self) -> Option<Option<Bytes>> {
        let initial = self.initial.as_ref()?;
        if let Some(first) = initial.first_bytes() {
            return Some(Some(first));
        }
        let first = self
            .append_spans
            .first()
            .map(|span| Bytes::copy_from_slice(&self.append_data[span.clone()]));
        Some(first)
    }

    /// Returns `true` when the runner value is already loaded or a prefetch is in flight.
    pub(super) fn has_initial_or_pending(&self) -> bool {
        self.initial.is_some() || self.pending.is_some()
    }

    /// Stores a prefetched first-page reply if the cell still needs one.
    pub(super) fn set_pending(&mut self, reply: PendingReply) {
        if self.initial.is_none() && self.pending.is_none() {
            self.pending = Some(Box::new(reply));
        }
    }

    /// Takes any in-flight first-page reply started by `read_later`.
    pub(super) fn take_pending(&mut self) -> Option<PendingReply> {
        self.pending.take().map(|reply| *reply)
    }

    /// Snapshots the elements appended during this bundle so far.
    pub(super) fn snapshot_appends(&self) -> StateBag {
        if self.append_spans.is_empty() {
            return StateBag::default();
        }
        packed_appends(
            Bytes::copy_from_slice(&self.append_data),
            self.append_spans.clone().into_boxed_slice(),
        )
    }

    /// Returns the first element appended in this bundle, or `None` when none were appended.
    pub(super) fn first_append(&self) -> Option<Bytes> {
        self.append_spans
            .first()
            .map(|span| Bytes::copy_from_slice(&self.append_data[span.clone()]))
    }

    /// Records the full runner content if not already set.
    pub(super) fn set_initial(&mut self, fetched: StateBag) {
        let _ = self.initial.get_or_insert(fetched);
        self.pending = None;
    }

    /// Sets the initial runner value if not already set, and returns the full content.
    pub(super) fn set_initial_and_read(&mut self, fetched: StateBag) -> StateBag {
        self.set_initial(fetched);
        self.read_if_present().unwrap_or_default()
    }

    /// Sets the initial runner value if not already set, and returns the first element.
    pub(super) fn set_initial_and_read_first(&mut self, fetched: StateBag) -> Option<Bytes> {
        self.set_initial(fetched);
        self.read_first_if_present().flatten()
    }

    pub(super) fn append(&mut self, element: Vec<u8>) {
        let start = self.append_data.len();
        if self.append_data.capacity() == 0 {
            self.append_data = element;
        } else {
            self.append_data.extend_from_slice(&element);
        }
        self.append_spans.push(start..self.append_data.len());
    }

    /// Replaces the cell content with `element`.
    pub(super) fn set(&mut self, element: Vec<u8>) {
        self.cleared = true;
        self.initial = Some(StateBag::default());
        self.pending = None;
        self.append_spans.clear();
        let len = element.len();
        if self.append_data.capacity() == 0 {
            self.append_data = element;
        } else {
            self.append_data.clear();
            self.append_data.extend_from_slice(&element);
        }
        self.append_spans.push(0..len);
    }

    pub(super) fn clear(&mut self) {
        self.cleared = true;
        self.initial = Some(StateBag::default());
        self.pending = None;
        self.append_data.clear();
        self.append_spans.clear();
    }

    pub(super) fn into_commit(self) -> BagCommit {
        let Self {
            initial,
            pending: _,
            cleared,
            append_data,
            append_spans,
        } = self;
        let appends = if append_spans.is_empty() {
            StateBag::default()
        } else {
            packed_appends(Bytes::from(append_data), append_spans.into_boxed_slice())
        };
        let content = initial.map(|initial| {
            if appends.is_empty() {
                initial
            } else if initial.is_empty() {
                // `StateBag` is reference-counted, so cloning shares its buffers in O(1).
                appends.clone()
            } else {
                initial.append(&appends)
            }
        });
        BagCommit {
            cleared,
            appends,
            content,
        }
    }
}

/// Frames the elements of `appends` into requests of at most [`APPEND_BATCH_BYTES`].
pub(super) fn frame_append_batches(
    framing: &RunnerFraming,
    appends: &StateBag,
) -> Result<Vec<Vec<u8>>, String> {
    if appends.is_empty() {
        return Ok(Vec::new());
    }
    let mut batches: Vec<Vec<u8>> = Vec::new();
    let initial_cap = appends
        .byte_len()
        .saturating_add(appends.len())
        .min(APPEND_BATCH_BYTES);
    let mut current = Vec::with_capacity(initial_cap);
    for elem in appends.iter() {
        let before = current.len();
        framing.frame_into(elem, &mut current)?;
        if before > 0 && current.len() > APPEND_BATCH_BYTES {
            let overflow = current.split_off(before);
            batches.push(mem::replace(&mut current, overflow));
        }
    }
    if !current.is_empty() {
        batches.push(current);
    }
    Ok(batches)
}

/// Packs the appended elements of a cell into a bag.
#[expect(
    clippy::expect_used,
    reason = "`StateCell::append` builds each span inside `append_data`"
)]
fn packed_appends(data: Bytes, spans: Box<[Range<usize>]>) -> StateBag {
    StateBag::from_packed(data, spans).expect("append spans fit inside the append data")
}
