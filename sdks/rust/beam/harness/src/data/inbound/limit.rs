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

//! The limit on chunks held beyond the per-instruction queues, shared by all queues.

use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::debug;

use super::{
    INBOUND_BASE_BYTES, INBOUND_QUEUE_CHUNKS, INBOUND_STALL_WARNING, INBOUND_STARVED_RAISE,
    INBOUND_STARVED_RAISE_BYTES,
};

/// Default byte cap on shared chunks when raising extra room for a waiting registered
/// receiver, used when the container has no memory limit.
const INBOUND_MAX_EXTRA_BYTES: usize = 512 * 1024 * 1024;

/// Byte cap on held chunks while a registered queue blocks the stream. Its bundle reads it,
/// so the stream waits for that reader instead of buffering more.
const INBOUND_REGISTERED_STARVED_BYTES: usize = 2 * INBOUND_BASE_BYTES;

/// Maximum extra chunks added while a registered receiver waits for data.
const INBOUND_MAX_EXTRA_CHUNKS: usize = 100_000;

/// Open queues and extra room, in one word so that the limit changes atomically.
#[derive(Clone, Copy)]
struct Size {
    queues: u32,
    extra: u32,
}

impl Size {
    fn unpack(word: u64) -> Self {
        Self {
            queues: (word >> 32) as u32,
            extra: word as u32,
        }
    }

    fn pack(self) -> u64 {
        (u64::from(self.queues) << 32) | u64::from(self.extra)
    }

    fn limit(self) -> usize {
        base_room(self.queues) + self.extra as usize
    }
}

/// The room of `queues` open queues.
fn base_room(queues: u32) -> usize {
    queues as usize * INBOUND_QUEUE_CHUNKS
}

/// Chunks held beyond the queues' own room, against a limit of [`INBOUND_QUEUE_CHUNKS`] for
/// each open queue plus extra room added while output or a registered receiver waits.
#[derive(Default)]
pub(in crate::data) struct InboundLimit {
    size: AtomicU64,
    held: AtomicUsize,
    held_bytes: AtomicUsize,
    /// Extra byte room above [`INBOUND_BASE_BYTES`] added while output or a registered
    /// receiver waits.
    extra_bytes: AtomicUsize,
    room: Notify,
    /// Tasks in [`InboundLimit::wait_reporting`]. A resize wakes them only when there are
    /// some.
    waiters: AtomicUsize,
    /// Registered receivers waiting in [`super::InboundReceiver::recv`] on an empty queue.
    waiting_receivers: AtomicUsize,
    /// When the stall hook last ran while raising for a waiting receiver.
    last_stalled_check: Mutex<Option<Instant>>,
}

/// Counts one waiting task until it returns or is cancelled.
pub(super) struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl InboundLimit {
    // The room counters, `waiters` and `waiting_receivers` use `SeqCst`: a waiter counts
    // itself before it reads the room or receiver count, and a resize, release or receiver
    // wait updates its counter before it reads `waiters`, so one of the two sees the other.
    fn size(&self) -> Size {
        Size::unpack(self.size.load(Ordering::SeqCst))
    }

    /// Changes the size with `f`, then wakes the waiters to check the new limit.
    fn resize(&self, f: impl Fn(Size) -> Size) -> (Size, Size) {
        let mut word = self.size.load(Ordering::SeqCst);
        let (old, new) = loop {
            let (old, new) = (Size::unpack(word), f(Size::unpack(word)));
            match self.size.compare_exchange_weak(
                word,
                new.pack(),
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break (old, new),
                Err(current) => word = current,
            }
        };
        if self.waiters.load(Ordering::SeqCst) > 0 {
            self.room.notify_waiters();
        }
        (old, new)
    }

    /// Changes the size with `f` without waking waiters.
    fn shrink(&self, f: impl Fn(Size) -> Size) {
        let mut word = self.size.load(Ordering::SeqCst);
        loop {
            let new = f(Size::unpack(word)).pack();
            if new == word {
                return;
            }
            match self
                .size
                .compare_exchange_weak(word, new, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return,
                Err(current) => word = current,
            }
        }
    }

    pub(super) fn open_queue(&self) {
        self.resize(|Size { queues, extra }| Size {
            queues: queues + 1,
            extra,
        });
    }

    /// Removes a queue's room. Chunks held above the new limit stay until they are read.
    pub(super) fn close_queue(&self) {
        let (_, new) = self.resize(|Size { queues, extra }| {
            let queues = queues.saturating_sub(1);
            let extra = if queues == 0 {
                0
            } else {
                let base = base_room(queues);
                let held = self.held.load(Ordering::SeqCst);
                let keep = base.max(held.saturating_sub(base));
                extra.min(u32::try_from(keep).unwrap_or(u32::MAX))
            };
            Size { queues, extra }
        });
        if new.queues == 0 {
            self.extra_bytes.store(0, Ordering::SeqCst);
        }
    }

    /// Total inbound bytes allowed before backpressure starts.
    fn byte_limit(&self) -> usize {
        INBOUND_BASE_BYTES.saturating_add(self.extra_bytes.load(Ordering::SeqCst))
    }

    /// Adds [`INBOUND_QUEUE_CHUNKS`] and doubles the byte limit while output waits on the
    /// runner, so a runner that sends all input before reading output still makes progress.
    pub(in crate::data) fn raise(&self) {
        let (old, new) = self.resize(|Size { queues, extra }| {
            let target = (extra as usize + INBOUND_QUEUE_CHUNKS).min(base_room(queues));
            let target = u32::try_from(target).unwrap_or(u32::MAX);
            Size {
                queues,
                extra: extra.max(target),
            }
        });
        let raised_bytes = update(&self.extra_bytes, |extra| {
            let target = extra
                .saturating_add(INBOUND_BASE_BYTES)
                .min(INBOUND_BASE_BYTES);
            (target > extra).then_some(target)
        })
        .is_ok();
        if raised_bytes {
            self.wake();
        }
        if new.extra > old.extra || raised_bytes {
            debug!(
                "Output waits on the runner: the inbound limit is now {} chunks ({} MiB)",
                new.limit(),
                self.byte_limit() >> 20,
            );
        }
    }

    /// Byte cap on shared chunks when raising extra room for a waiting registered receiver.
    /// `None` when container memory is near its limit. A registered queue that blocks the
    /// stream gets at most [`INBOUND_REGISTERED_STARVED_BYTES`].
    fn max_extra_bytes(blocked_registered: bool) -> Option<usize> {
        let reading = crate::memory::current();
        if reading.near_limit() {
            return None;
        }
        let cap = match reading.limit_bytes {
            Some(limit) => usize::try_from(limit / 4).unwrap_or(usize::MAX),
            None => INBOUND_MAX_EXTRA_BYTES,
        };
        Some(if blocked_registered {
            cap.min(INBOUND_REGISTERED_STARVED_BYTES)
        } else {
            cap
        })
    }

    /// Whether extra room can grow further for a waiting registered receiver.
    fn can_raise_for_starvation(&self, blocked_registered: bool) -> bool {
        let Some(byte_cap) = Self::max_extra_bytes(blocked_registered) else {
            return false;
        };
        (self.size().extra as usize) < INBOUND_MAX_EXTRA_CHUNKS
            && self.held_bytes.load(Ordering::SeqCst) < byte_cap
    }

    /// Adds [`INBOUND_QUEUE_CHUNKS`] and [`INBOUND_STARVED_RAISE_BYTES`] up to the starvation
    /// caps, so a blocked queue does not starve a waiting registered bundle.
    fn raise_for_starvation(&self, blocked_registered: bool) {
        let Some(byte_cap) = Self::max_extra_bytes(blocked_registered) else {
            return;
        };
        if (self.size().extra as usize) >= INBOUND_MAX_EXTRA_CHUNKS
            || self.held_bytes.load(Ordering::SeqCst) >= byte_cap
        {
            return;
        }
        let (old, new) = self.resize(|Size { queues, extra }| {
            let base = base_room(queues);
            let held = self.held.load(Ordering::SeqCst);
            let needed = held.saturating_sub(base) + INBOUND_QUEUE_CHUNKS;
            let target = needed.max(extra as usize + INBOUND_QUEUE_CHUNKS);
            let extra = u32::try_from(target.min(INBOUND_MAX_EXTRA_CHUNKS)).unwrap_or(u32::MAX);
            Size { queues, extra }
        });
        let max_extra_bytes = byte_cap.saturating_sub(INBOUND_BASE_BYTES);
        let held_bytes = self.held_bytes.load(Ordering::SeqCst);
        let needed_bytes = held_bytes
            .saturating_sub(INBOUND_BASE_BYTES)
            .saturating_add(INBOUND_STARVED_RAISE_BYTES);
        let raised_bytes = update(&self.extra_bytes, |extra| {
            let target = needed_bytes
                .max(extra.saturating_add(INBOUND_STARVED_RAISE_BYTES))
                .min(max_extra_bytes);
            (target > extra).then_some(target)
        })
        .is_ok();
        if raised_bytes {
            self.wake();
        }
        if new.extra > old.extra || raised_bytes {
            debug!(
                "Registered receiver waits for inbound data: the inbound limit is now {} chunks \
                 ({} / {} MiB)",
                new.limit(),
                self.held_bytes.load(Ordering::Relaxed) >> 20,
                self.byte_limit() >> 20,
            );
        }
    }

    /// Marks a registered receiver as waiting on an empty queue until the guard drops, and
    /// wakes stream readers waiting for room so they can raise the limit.
    pub(super) fn receiver_waiting(&self) -> Waiting<'_> {
        self.waiting_receivers.fetch_add(1, Ordering::SeqCst);
        let guard = Waiting(&self.waiting_receivers);
        self.wake();
        guard
    }

    /// Reserves `bytes` against the stream byte budget. Zero-byte markers and a chunk
    /// entering an empty stream always pass so oversized chunks and EOF cannot deadlock.
    pub(super) fn try_hold_bytes(&self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        update(&self.held_bytes, |held| {
            (held == 0 || held.saturating_add(bytes) <= self.byte_limit())
                .then_some(held.saturating_add(bytes))
        })
        .is_ok()
    }

    /// Gives back `bytes` held in a queue's own room and shrinks unused extra byte room.
    pub(super) fn release_bytes(&self, bytes: usize) {
        self.held_bytes.fetch_sub(bytes, Ordering::SeqCst);
        self.shrink_extra();
        self.wake();
    }

    /// Takes room for one chunk of `bytes` payload bytes if chunk and byte room exist now.
    pub(super) fn try_hold(&self, bytes: usize) -> bool {
        let held = update(&self.held, |held| {
            (held < self.size().limit()).then_some(held + 1)
        })
        .is_ok();
        if !held {
            return false;
        }
        if self.try_hold_bytes(bytes) {
            return true;
        }
        self.held.fetch_sub(1, Ordering::SeqCst);
        false
    }

    /// Gives back the room of one chunk of `bytes` payload bytes and shrinks unused extra
    /// room.
    pub(super) fn release(&self, bytes: usize) {
        self.held_bytes.fetch_sub(bytes, Ordering::SeqCst);
        self.held.fetch_sub(1, Ordering::SeqCst);
        self.shrink_extra();
        self.wake();
    }

    /// Shrinks extra chunk and byte room once chunks drain, returning to the base limits when
    /// current usage fits inside them.
    fn shrink_extra(&self) {
        if self.size().extra > 0 {
            self.shrink(|Size { queues, extra }| {
                let base = base_room(queues);
                let held = self.held.load(Ordering::SeqCst);
                let extra = if held < base {
                    0
                } else {
                    let ceiling = held - base + INBOUND_QUEUE_CHUNKS;
                    extra.min(u32::try_from(ceiling).unwrap_or(u32::MAX))
                };
                Size { queues, extra }
            });
        }
        if self.extra_bytes.load(Ordering::SeqCst) > 0 {
            let _ = update(&self.extra_bytes, |extra| {
                let held = self.held_bytes.load(Ordering::SeqCst);
                let new = if held < INBOUND_BASE_BYTES {
                    0
                } else {
                    let ceiling = held - INBOUND_BASE_BYTES + INBOUND_STARVED_RAISE_BYTES;
                    extra.min(ceiling)
                };
                (new != extra).then_some(new)
            });
        }
    }

    /// Wakes the senders that wait for room, to check again. Streams can wait for different
    /// queues, so all wake.
    pub(super) fn wake(&self) {
        if self.waiters.load(Ordering::SeqCst) > 0 {
            self.room.notify_waiters();
        }
    }

    /// Whether [`INBOUND_STALL_WARNING`] has passed since the last stall check while raising.
    fn stalled_check_due(&self, now: Instant) -> bool {
        let mut last = self
            .last_stalled_check
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match *last {
            Some(prev) if now.saturating_duration_since(prev) >= INBOUND_STALL_WARNING => {
                *last = Some(now);
                true
            }
            Some(_) => false,
            None => {
                *last = Some(now);
                false
            }
        }
    }

    /// Records that a stall check just ran at `now`.
    fn record_stalled_check(&self, now: Instant) {
        let mut last = self
            .last_stalled_check
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *last = Some(now);
    }

    /// Waits until `take` finds room. While a registered receiver waits on an empty queue,
    /// raises the limit every [`INBOUND_STARVED_RAISE`] up to the starvation caps so that a
    /// backed-up or unregistered queue does not stall the stream. `blocked_registered` tells
    /// whether the blocked queue is registered, which lowers the byte cap. Every
    /// [`INBOUND_STALL_WARNING`] it warns and calls `stalled`.
    pub(super) async fn wait_reporting<R>(
        &self,
        take: impl Fn() -> Option<R>,
        blocked_registered: impl Fn() -> bool,
        stalled: impl Fn(),
    ) -> R {
        self.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiting = Waiting(&self.waiters);
        let started = Instant::now();
        let mut next_warning = started + INBOUND_STALL_WARNING;
        let mut starved_deadline: Option<Instant> = None;
        loop {
            let room = self.room.notified();
            tokio::pin!(room);
            // Registered before the checks, so a wake or waiting receiver is not lost.
            room.as_mut().enable();
            if let Some(taken) = take() {
                return taken;
            }
            let can_raise = self.waiting_receivers.load(Ordering::SeqCst) > 0
                && self.can_raise_for_starvation(blocked_registered());
            let deadline = if can_raise {
                let raise_at =
                    *starved_deadline.get_or_insert_with(|| Instant::now() + INBOUND_STARVED_RAISE);
                raise_at.min(next_warning)
            } else {
                starved_deadline = None;
                next_warning
            };
            if tokio::time::timeout_at(deadline, room).await.is_err() {
                let now = Instant::now();
                if now >= next_warning {
                    tracing::warn!(
                        "Inbound data has waited {}s for room in the stream's buffer ({self}); \
                         the chunks of all instructions on this stream wait too",
                        started.elapsed().as_secs()
                    );
                    self.record_stalled_check(now);
                    stalled();
                    next_warning = now + INBOUND_STALL_WARNING;
                } else if self.waiting_receivers.load(Ordering::SeqCst) > 0 {
                    starved_deadline = None;
                    if self.stalled_check_due(now) {
                        stalled();
                        if let Some(taken) = take() {
                            return taken;
                        }
                    }
                    self.raise_for_starvation(blocked_registered());
                } else {
                    starved_deadline = None;
                }
            }
        }
    }
}

impl fmt::Display for InboundLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let size @ Size { queues, extra } = self.size();
        write!(
            f,
            "limit: {} held ({} / {} MiB) of {} for {queues} queues, {extra} of them extra, {} \
             waiting",
            self.held.load(Ordering::Acquire),
            self.held_bytes.load(Ordering::Acquire) >> 20,
            self.byte_limit() >> 20,
            size.limit(),
            self.waiting_receivers.load(Ordering::Acquire),
        )
    }
}

/// Stores `f(current)` in `cell` and returns the old value, or `Err(current)` when `f`
/// returns `None`. Uses `SeqCst` for both outcomes, like the counters above.
pub(super) fn update(
    cell: &AtomicUsize,
    mut f: impl FnMut(usize) -> Option<usize>,
) -> Result<usize, usize> {
    let mut current = cell.load(Ordering::SeqCst);
    while let Some(new) = f(current) {
        match cell.compare_exchange_weak(current, new, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(old) => return Ok(old),
            Err(actual) => current = actual,
        }
    }
    Err(current)
}
