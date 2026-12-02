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

//! Outbound data: one bundle's elements, batched per sink.

use std::collections::VecDeque;
use std::io;
use std::mem;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::timeout;
use tracing::warn;

use beam_model::fn_execution::{
    Elements, elements::Data as ElementData, elements::Timers as ElementTimers,
};

use super::DataError;
use super::inbound::InboundLimit;

/// Bytes a bundle buffers before it sends them, unless the worker sets another limit.
pub const OUTBOUND_FLUSH_BYTES: usize = 1_000_000;

/// When a bundle sends its buffered output: at `bytes`, or `time` after the oldest write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlushLimits {
    pub bytes: usize,
    /// `None`: only size and bundle end send output.
    pub time: Option<Duration>,
}

impl Default for FlushLimits {
    fn default() -> Self {
        Self {
            bytes: OUTBOUND_FLUSH_BYTES,
            time: None,
        }
    }
}

/// Messages an outbound stream queues for gRPC. A full queue pushes back on the bundles
/// writing to it, so a slow runner bounds memory instead of growing it.
pub const OUTBOUND_QUEUE_MESSAGES: usize = 16;

/// Messages a bundle holds back for a full queue before it blocks on the element path
/// rather than buffering more (about 64 MB at [`OUTBOUND_FLUSH_BYTES`]).
const OUTBOUND_PENDING_MESSAGES: usize = 64;

/// How long outbound data waits on the runner between warnings that it is stalled.
const OUTBOUND_STALL_WARNING: Duration = Duration::from_secs(60);

/// How long outbound data waits on the runner before each raise of the inbound limit.
const OUTBOUND_STALL_RAISE: Duration = Duration::from_millis(500);

/// Queues `elements` on `sender`. Every [`OUTBOUND_STALL_RAISE`] the send waits, the inbound
/// limit grows, so a runner that does not read output while it sends input can finish
/// sending. Warns every [`OUTBOUND_STALL_WARNING`].
pub(super) async fn send_reporting_stall(
    sender: &mpsc::Sender<Elements>,
    elements: Elements,
    inbound_limit: &InboundLimit,
    instruction_id: &str,
) -> Result<(), DataError> {
    let send = sender.send(elements);
    tokio::pin!(send);
    let started = Instant::now();
    let mut next_warning = OUTBOUND_STALL_WARNING;
    loop {
        match timeout(OUTBOUND_STALL_RAISE, &mut send).await {
            Ok(sent) => return sent.map_err(|_| DataError::ChannelClosed),
            Err(_) => {
                inbound_limit.raise();
                if started.elapsed() >= next_warning {
                    warn!(
                        "Outbound data for instruction '{instruction_id}' has waited {}s for \
                         the runner to read it",
                        started.elapsed().as_secs()
                    );
                    next_warning += OUTBOUND_STALL_WARNING;
                }
            }
        }
    }
}

struct SinkBuffer {
    id: String,
    buf: Vec<u8>,
}

impl SinkBuffer {
    fn take_chunk(&mut self, instruction_id: &str) -> Option<ElementData> {
        if self.buf.is_empty() {
            return None;
        }
        // gRPC takes ownership of the bytes; allocate matching capacity to avoid regrowing.
        let capacity = self.buf.len();
        Some(ElementData {
            instruction_id: instruction_id.to_string(),
            transform_id: self.id.clone(),
            data: mem::replace(&mut self.buf, Vec::with_capacity(capacity)),
            is_last: false,
        })
    }

    fn into_final_chunks(self, instruction_id: &str) -> impl Iterator<Item = ElementData> {
        let rest = (!self.buf.is_empty()).then(|| ElementData {
            instruction_id: instruction_id.to_string(),
            transform_id: self.id.clone(),
            data: self.buf,
            is_last: false,
        });
        let end = ElementData {
            instruction_id: instruction_id.to_string(),
            transform_id: self.id,
            data: Vec::new(),
            is_last: true,
        };
        rest.into_iter().chain([end])
    }
}

struct TimerBuffer {
    transform_id: String,
    family_id: String,
    buf: Vec<u8>,
}

impl TimerBuffer {
    fn take_chunk(&mut self, instruction_id: &str) -> Option<ElementTimers> {
        if self.buf.is_empty() {
            return None;
        }
        // gRPC takes ownership of the bytes; allocate matching capacity to avoid regrowing.
        let capacity = self.buf.len();
        Some(ElementTimers {
            instruction_id: instruction_id.to_string(),
            transform_id: self.transform_id.clone(),
            timer_family_id: self.family_id.clone(),
            timers: mem::replace(&mut self.buf, Vec::with_capacity(capacity)),
            is_last: false,
        })
    }

    fn into_final_chunks(self, instruction_id: &str) -> impl Iterator<Item = ElementTimers> {
        let rest = (!self.buf.is_empty()).then(|| ElementTimers {
            instruction_id: instruction_id.to_string(),
            transform_id: self.transform_id.clone(),
            timer_family_id: self.family_id.clone(),
            timers: self.buf,
            is_last: false,
        });
        let end = ElementTimers {
            instruction_id: instruction_id.to_string(),
            transform_id: self.transform_id,
            timer_family_id: self.family_id,
            timers: Vec::new(),
            is_last: true,
        };
        rest.into_iter().chain([end])
    }
}

fn is_non_empty(elements: &Elements) -> bool {
    !elements.data.is_empty() || !elements.timers.is_empty()
}

/// One bundle's outbound data.
///
/// Elements go to a buffer per sink.
/// At each [`FlushLimits::bytes`] threshold, buffers flush as one `Elements` message.
/// [`Outbound::finish`] sends remainder bytes with each sink's end-of-stream marker.
/// A bundle costs one message per flush, not one per element.
pub struct Outbound {
    sender: mpsc::Sender<Elements>,
    inbound_limit: Arc<InboundLimit>,
    instruction_id: String,
    sinks: Vec<SinkBuffer>,
    timers: Vec<TimerBuffer>,
    buffered: usize,
    oldest_buffered: Option<Instant>,
    flush: FlushLimits,
    has_flushed: bool,
    /// Messages the queue had no room for, in order. Writes happen on the synchronous
    /// element path, so these wait for the next flush or [`Outbound::drain`] and do not block.
    pending: VecDeque<Elements>,
}

impl Outbound {
    pub(super) fn new<'a>(
        sender: mpsc::Sender<Elements>,
        inbound_limit: Arc<InboundLimit>,
        instruction_id: &str,
        sink_ids: impl IntoIterator<Item = &'a str>,
        timer_families: impl IntoIterator<Item = (&'a str, &'a str)>,
        flush: FlushLimits,
    ) -> Self {
        Self {
            sender,
            inbound_limit,
            instruction_id: instruction_id.to_string(),
            sinks: sink_ids
                .into_iter()
                .map(|id| SinkBuffer {
                    id: id.to_string(),
                    buf: Vec::new(),
                })
                .collect(),
            timers: timers_from(timer_families),
            buffered: 0,
            oldest_buffered: None,
            flush,
            has_flushed: false,
            pending: VecDeque::new(),
        }
    }

    /// The time until buffered output must go out. `None` when nothing waits or no limit applies.
    pub fn time_until_flush(&self) -> Option<Duration> {
        let limit = self.flush.time?;
        let oldest = self.oldest_buffered?;
        Some(limit.saturating_sub(oldest.elapsed()))
    }

    /// Appends one timer to the buffer of timer family `family` through `write`. `family` is
    /// the index of the family in the families given to [`DataManager::outbound`]. Fails if
    /// `family` is unknown.
    ///
    /// [`DataManager::outbound`]: super::DataManager::outbound
    pub fn write_timer(
        &mut self,
        family: usize,
        write: impl FnOnce(&mut Vec<u8>) -> io::Result<()>,
    ) -> Result<(), DataError> {
        let Some(TimerBuffer { buf, .. }) = self.timers.get_mut(family) else {
            return Err(DataError::UnknownTimerFamily(family));
        };
        let before = buf.len();
        write(buf)?;
        let added = buf.len() - before;
        self.record_written(added)
    }

    /// The total bytes buffered for all sinks and timers.
    pub fn buffered_bytes(&self) -> usize {
        self.buffered
    }

    /// Appends one element to `sink`'s buffer through `write`, sending the buffers once
    /// they reach the [`FlushLimits`]. Fails if `sink` is unknown.
    pub fn write(
        &mut self,
        sink: usize,
        write: impl FnOnce(&mut Vec<u8>) -> io::Result<()>,
    ) -> Result<(), DataError> {
        let Some(SinkBuffer { buf, .. }) = self.sinks.get_mut(sink) else {
            return Err(DataError::UnknownSink(sink));
        };
        let before = buf.len();
        write(buf)?;
        let added = buf.len() - before;
        self.record_written(added)
    }

    /// Updates buffered byte tracking after `added` bytes and flushes when the byte or time
    /// limit is reached.
    fn record_written(&mut self, added: usize) -> Result<(), DataError> {
        let expired = self.time_until_flush().is_some_and(|left| left.is_zero());
        if added > 0 && self.buffered == 0 {
            self.oldest_buffered = Some(Instant::now());
        }
        self.buffered += added;
        if self.buffered >= self.flush.bytes || expired {
            self.flush()?;
        }
        Ok(())
    }

    /// Whether messages are waiting for room in the queue.
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Waits until every pending message is queued.
    pub async fn drain(&mut self) -> Result<(), DataError> {
        while let Some(elements) = self.pending.pop_front() {
            send_reporting_stall(
                &self.sender,
                elements,
                &self.inbound_limit,
                &self.instruction_id,
            )
            .await?;
        }
        Ok(())
    }

    /// Whether output went on the data stream.
    pub fn has_flushed(&self) -> bool {
        self.has_flushed || !self.pending.is_empty()
    }

    /// The buffered output and end markers, for `ProcessBundleResponse.elements`.
    pub fn take_elements_for_embedding(self) -> Elements {
        let Self {
            instruction_id,
            sinks,
            timers,
            ..
        } = self;
        Elements {
            data: sinks
                .into_iter()
                .flat_map(|sink| sink.into_final_chunks(&instruction_id))
                .collect(),
            timers: timers
                .into_iter()
                .flat_map(|timer| timer.into_final_chunks(&instruction_id))
                .collect(),
        }
    }

    /// Sends buffered elements and end-of-stream markers to the runner.
    pub async fn finish(mut self) -> Result<(), DataError> {
        self.drain().await?;
        let Self {
            sender,
            inbound_limit,
            instruction_id,
            sinks,
            timers,
            ..
        } = self;
        let elements = Elements {
            data: sinks
                .into_iter()
                .flat_map(|sink| sink.into_final_chunks(&instruction_id))
                .collect(),
            timers: timers
                .into_iter()
                .flat_map(|timer| timer.into_final_chunks(&instruction_id))
                .collect(),
        };
        if is_non_empty(&elements) {
            send_reporting_stall(&sender, elements, &inbound_limit, &instruction_id).await
        } else {
            Ok(())
        }
    }

    /// Sends the buffers, or queues them behind earlier messages still pending.
    pub fn flush(&mut self) -> Result<(), DataError> {
        self.buffered = 0;
        self.oldest_buffered = None;
        let instruction_id = &self.instruction_id;
        let elements = Elements {
            data: self
                .sinks
                .iter_mut()
                .filter_map(|sink| sink.take_chunk(instruction_id))
                .collect(),
            timers: self
                .timers
                .iter_mut()
                .filter_map(|timer| timer.take_chunk(instruction_id))
                .collect(),
        };
        if !is_non_empty(&elements) {
            return Ok(());
        }
        self.has_flushed = true;
        self.send_or_hold(elements)?;
        if self.pending.len() > OUTBOUND_PENDING_MESSAGES {
            self.block_on_pending()?;
        }
        Ok(())
    }

    /// Queues pending messages and then `elements` while the queue has room. Holds the rest
    /// in order.
    fn send_or_hold(&mut self, elements: Elements) -> Result<(), DataError> {
        if !self.pending.is_empty() {
            self.drain_pending_nonblocking()?;
        }
        if self.pending.is_empty() {
            match self.sender.try_reserve() {
                Ok(permit) => {
                    permit.send(elements);
                    return Ok(());
                }
                Err(TrySendError::Full(())) => {}
                Err(TrySendError::Closed(())) => return Err(DataError::ChannelClosed),
            }
        }
        self.pending.push_back(elements);
        Ok(())
    }

    /// Drains as many pending messages as the queue accepts without blocking.
    fn drain_pending_nonblocking(&mut self) -> Result<(), DataError> {
        while !self.pending.is_empty() {
            match self.sender.try_reserve() {
                Ok(permit) => {
                    if let Some(held) = self.pending.pop_front() {
                        permit.send(held);
                    }
                }
                Err(TrySendError::Full(())) => break,
                Err(TrySendError::Closed(())) => return Err(DataError::ChannelClosed),
            }
        }
        Ok(())
    }

    /// Blocks the element path until every pending message is queued. The writer runs on a
    /// bundle thread, outside the async tasks, so it can block.
    fn block_on_pending(&mut self) -> Result<(), DataError> {
        let Self {
            sender, pending, ..
        } = self;
        pending
            .drain(..)
            .try_for_each(|elements| sender.blocking_send(elements))
            .map_err(|_| DataError::ChannelClosed)
    }
}

fn timers_from<'a>(
    timer_families: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Vec<TimerBuffer> {
    timer_families
        .into_iter()
        .map(|(t, f)| TimerBuffer {
            transform_id: t.to_string(),
            family_id: f.to_string(),
            buf: Vec::new(),
        })
        .collect()
}
