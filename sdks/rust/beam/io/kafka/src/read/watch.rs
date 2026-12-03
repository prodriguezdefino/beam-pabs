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

//! Dynamic partition discovery for unbounded Kafka reads.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use beam::Instant;
use beam::coders::{Coder, CoderError, CoderRegistry, Context, DefaultCoder, URN_KV};
use beam::transforms::sdf::{RestrictionError, RestrictionProgress, RestrictionTracker};
use beam::values::IsBounded;

use super::StartOffset;

/// The partitions already emitted by dynamic partition discovery and its output watermark.
///
/// The watermark travels with the restriction so each resumed checkpoint keeps it monotonic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionWatchRestriction {
    pub seen: Vec<i32>,
    pub watermark: Instant,
}

impl PartitionWatchRestriction {
    /// An empty watch state with no seen partitions and no watermark yet.
    pub fn empty() -> Self {
        Self {
            seen: Vec::new(),
            watermark: Instant::MIN,
        }
    }
}

/// Wire format: a KV of the seen partition IDs and the watermark in milliseconds.
#[derive(Clone, Copy, Debug, Default)]
pub struct PartitionWatchRestrictionCoder;

impl Coder<PartitionWatchRestriction> for PartitionWatchRestrictionCoder {
    fn urn(&self) -> &'static str {
        URN_KV
    }

    fn encode(
        &self,
        value: &PartitionWatchRestriction,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        value.encode_element(writer)
    }

    fn decode(
        &self,
        reader: &mut &[u8],
        _context: Context,
    ) -> Result<PartitionWatchRestriction, CoderError> {
        PartitionWatchRestriction::decode_element(reader)
    }
}

impl DefaultCoder for PartitionWatchRestriction {
    type Coder = PartitionWatchRestrictionCoder;

    fn coder() -> Self::Coder {
        PartitionWatchRestrictionCoder
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        self.seen.encode_element(writer)?;
        self.watermark.as_millis().encode_element(writer)
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        let (seen, watermark) = <(Vec<i32>, i64)>::decode_element(reader)?;
        Ok(Self {
            seen,
            watermark: Instant::from_millis(watermark),
        })
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        <(Vec<i32>, i64)>::register_coder(registry)
    }
}

struct WatchState {
    seen: BTreeSet<i32>,
    watermark: Instant,
    claimed_in_call: usize,
    checkpointed: bool,
    done: bool,
}

/// Tracks the partitions seen by [`DiscoverPartitionsFn`](super::discover::DiscoverPartitionsFn)
/// and its output watermark.
///
/// Only checkpoints (`fraction_of_remainder == 0.0`) split the restriction, so one watcher
/// owns the topic at a time and never emits a partition twice.
pub struct PartitionWatchTracker {
    state: Mutex<WatchState>,
    boundedness: IsBounded,
}

impl PartitionWatchTracker {
    pub fn new(restriction: PartitionWatchRestriction, boundedness: IsBounded) -> Self {
        Self {
            state: Mutex::new(WatchState {
                seen: restriction.seen.into_iter().collect(),
                watermark: restriction.watermark,
                claimed_in_call: 0,
                checkpointed: false,
                done: false,
            }),
            boundedness,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, WatchState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns a snapshot of the partition IDs already emitted.
    pub fn seen(&self) -> BTreeSet<i32> {
        self.lock().seen.clone()
    }

    /// Returns the stored watermark, or [`Instant::MIN`] before the first poll completes.
    pub fn watermark(&self) -> Instant {
        self.lock().watermark
    }

    /// Moves the output watermark to `timestamp` if it is later.
    pub fn advance_watermark(&self, timestamp: Instant) {
        let mut state = self.lock();
        if timestamp > state.watermark {
            state.watermark = timestamp;
        }
    }

    /// Returns `true` if the runner or a self-checkpoint already split this tracker.
    pub fn was_checkpointed(&self) -> bool {
        self.lock().checkpointed
    }

    /// Marks a single-shot discovery restriction complete so `check_done` succeeds.
    pub fn finish(&self) {
        self.lock().done = true;
    }
}

impl RestrictionTracker for PartitionWatchTracker {
    type Position = i32;
    type Restriction = PartitionWatchRestriction;

    fn try_claim(&self, partition: &i32) -> bool {
        let mut state = self.lock();
        if state.checkpointed || state.done || !state.seen.insert(*partition) {
            return false;
        }
        state.claimed_in_call += 1;
        true
    }

    fn try_split(
        &self,
        fraction_of_remainder: f64,
    ) -> Option<(PartitionWatchRestriction, PartitionWatchRestriction)> {
        if fraction_of_remainder > 0.0 {
            return None;
        }
        let mut state = self.lock();
        if state.checkpointed || state.done {
            return None;
        }
        state.checkpointed = true;
        let snapshot = PartitionWatchRestriction {
            seen: state.seen.iter().copied().collect(),
            watermark: state.watermark,
        };
        Some((snapshot.clone(), snapshot))
    }

    fn current_restriction(&self) -> PartitionWatchRestriction {
        let state = self.lock();
        PartitionWatchRestriction {
            seen: state.seen.iter().copied().collect(),
            watermark: state.watermark,
        }
    }

    fn current_progress(&self) -> RestrictionProgress {
        let state = self.lock();
        let remaining = if state.checkpointed || state.done {
            0.0
        } else {
            1.0
        };
        RestrictionProgress::new(state.claimed_in_call as f64, remaining)
    }

    fn check_done(&self) -> Result<(), RestrictionError> {
        let state = self.lock();
        if state.checkpointed || state.done {
            Ok(())
        } else {
            Err(RestrictionError::IncompleteWork(
                "Partition watch stopped before checkpointing".to_string(),
            ))
        }
    }

    fn boundedness(&self) -> IsBounded {
        self.boundedness
    }

    fn current_watermark(&self) -> Option<Instant> {
        let watermark = self.lock().watermark;
        (watermark > Instant::MIN).then_some(watermark)
    }
}

/// Returns the sorted, unique partition IDs in `all` that are not in `seen`.
pub fn new_partitions(all: &[i32], seen: &BTreeSet<i32>) -> Vec<i32> {
    all.iter()
        .copied()
        .filter(|partition| !seen.contains(partition))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Returns the start offset for partitions with no committed offset in a discovery poll.
///
/// The initial poll uses `configured`. Later polls start newly added partitions at
/// [`StartOffset::Earliest`] so records written before discovery are not skipped.
pub fn start_offset_for_poll(configured: StartOffset, initial_poll: bool) -> StartOffset {
    if initial_poll {
        configured
    } else {
        StartOffset::Earliest
    }
}
