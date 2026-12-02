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
use tokio::task::JoinSet;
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

/// Outbound stream senders of one bundle, avoiding heap allocation for zero or one stream.
pub(super) enum Senders {
    Empty,
    One(mpsc::Sender<Elements>),
    Many(Vec<mpsc::Sender<Elements>>),
}

impl Senders {
    fn get(&self, index: usize) -> Option<&mpsc::Sender<Elements>> {
        match self {
            Self::Empty => None,
            Self::One(sender) if index == 0 => Some(sender),
            Self::One(_) => None,
            Self::Many(senders) => senders.get(index),
        }
    }
}

struct SinkBuffer {
    id: String,
    sender: usize,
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
    sender: usize,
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

fn group_by_sender(
    count: usize,
    data: impl IntoIterator<Item = (usize, ElementData)>,
    timers: impl IntoIterator<Item = (usize, ElementTimers)>,
) -> Vec<Elements> {
    let mut batches = vec![Elements::default(); count];
    data.into_iter().for_each(|(idx, chunk)| {
        if let Some(target) = batches.get_mut(idx) {
            target.data.push(chunk);
        }
    });
    timers.into_iter().for_each(|(idx, chunk)| {
        if let Some(target) = batches.get_mut(idx) {
            target.timers.push(chunk);
        }
    });
    batches
}

/// Per-sender pending queues so backpressure on one endpoint does not block sibling endpoints.
enum Pending {
    One(VecDeque<Elements>),
    Many(Vec<VecDeque<Elements>>),
}

impl Pending {
    fn for_senders(senders: &Senders) -> Self {
        match senders {
            Senders::Empty | Senders::One(_) => Self::One(VecDeque::new()),
            Senders::Many(list) => Self::Many(vec![VecDeque::new(); list.len()]),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::One(queue) => queue.is_empty(),
            Self::Many(queues) => queues.iter().all(VecDeque::is_empty),
        }
    }

    fn total_len(&self) -> usize {
        match self {
            Self::One(queue) => queue.len(),
            Self::Many(queues) => queues.iter().map(VecDeque::len).sum(),
        }
    }

    fn queue_mut(&mut self, sender_idx: usize) -> Option<&mut VecDeque<Elements>> {
        match self {
            Self::One(queue) if sender_idx == 0 => Some(queue),
            Self::One(_) => None,
            Self::Many(queues) => queues.get_mut(sender_idx),
        }
    }
}

/// One bundle's outbound data.
///
/// Elements go to a buffer per sink.
/// At each [`FlushLimits::bytes`] threshold, buffers flush as one `Elements` message per stream.
/// [`Outbound::finish`] sends remainder bytes with each sink's end-of-stream marker.
/// A bundle costs one message per flush, not one per element.
pub struct Outbound {
    senders: Senders,
    inbound_limit: Arc<InboundLimit>,
    instruction_id: String,
    sinks: Vec<SinkBuffer>,
    timers: Vec<TimerBuffer>,
    buffered: usize,
    oldest_buffered: Option<Instant>,
    flush: FlushLimits,
    has_flushed: bool,
    /// Messages whose target queue had no room, in order per stream. Writes happen on the
    /// synchronous element path, so these wait for the next flush or [`Outbound::drain`].
    pending: Pending,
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
        Self::with_senders(
            Senders::One(sender),
            inbound_limit,
            instruction_id,
            sink_ids.into_iter().map(|id| (id, 0)),
            timer_families.into_iter().map(|(t, f)| (t, f, 0)),
            flush,
        )
    }

    pub(super) fn with_senders<'a>(
        senders: Senders,
        inbound_limit: Arc<InboundLimit>,
        instruction_id: &str,
        sinks: impl IntoIterator<Item = (&'a str, usize)>,
        timers: impl IntoIterator<Item = (&'a str, &'a str, usize)>,
        flush: FlushLimits,
    ) -> Self {
        let pending = Pending::for_senders(&senders);
        Self {
            senders,
            inbound_limit,
            instruction_id: instruction_id.to_string(),
            sinks: sinks
                .into_iter()
                .map(|(id, sender)| SinkBuffer {
                    id: id.to_string(),
                    sender,
                    buf: Vec::new(),
                })
                .collect(),
            timers: timers
                .into_iter()
                .map(|(t, f, sender)| TimerBuffer {
                    transform_id: t.to_string(),
                    family_id: f.to_string(),
                    sender,
                    buf: Vec::new(),
                })
                .collect(),
            buffered: 0,
            oldest_buffered: None,
            flush,
            has_flushed: false,
            pending,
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

    /// Waits until every pending message is queued. Multi-endpoint queues drain concurrently
    /// so backpressure on one endpoint cannot stall another.
    pub async fn drain(&mut self) -> Result<(), DataError> {
        match (&self.senders, &mut self.pending) {
            (Senders::Empty, _) => Ok(()),
            (Senders::One(sender), Pending::One(queue)) => {
                while let Some(elements) = queue.pop_front() {
                    send_reporting_stall(
                        sender,
                        elements,
                        &self.inbound_limit,
                        &self.instruction_id,
                    )
                    .await?;
                }
                Ok(())
            }
            (Senders::Many(senders), Pending::Many(queues)) => {
                drain_many_queues(senders, queues, &self.inbound_limit, &self.instruction_id).await
            }
            _ => Err(DataError::ChannelClosed),
        }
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
        into_final_elements(&instruction_id, sinks, timers)
    }

    /// Sends pending messages, buffered elements, and end-of-stream markers to the runner.
    pub async fn finish(self) -> Result<(), DataError> {
        let Self {
            senders,
            inbound_limit,
            instruction_id,
            sinks,
            timers,
            pending,
            ..
        } = self;
        match (senders, pending) {
            (Senders::Empty, _) => Ok(()),
            (Senders::One(sender), Pending::One(mut queue)) => {
                while let Some(elements) = queue.pop_front() {
                    send_reporting_stall(&sender, elements, &inbound_limit, &instruction_id)
                        .await?;
                }
                let final_elements = into_final_elements(&instruction_id, sinks, timers);
                if is_non_empty(&final_elements) {
                    send_reporting_stall(&sender, final_elements, &inbound_limit, &instruction_id)
                        .await
                } else {
                    Ok(())
                }
            }
            (Senders::Many(senders), Pending::Many(mut queues)) => {
                let data = sinks.into_iter().flat_map(|sink| {
                    let idx = sink.sender;
                    sink.into_final_chunks(&instruction_id)
                        .map(move |chunk| (idx, chunk))
                });
                let timer_chunks = timers.into_iter().flat_map(|timer| {
                    let idx = timer.sender;
                    timer
                        .into_final_chunks(&instruction_id)
                        .map(move |chunk| (idx, chunk))
                });
                for (queue, elements) in
                    queues
                        .iter_mut()
                        .zip(group_by_sender(senders.len(), data, timer_chunks))
                {
                    if is_non_empty(&elements) {
                        queue.push_back(elements);
                    }
                }
                drain_many_queues(&senders, &mut queues, &inbound_limit, &instruction_id).await
            }
            _ => Err(DataError::ChannelClosed),
        }
    }

    /// Sends the buffers, or queues them behind earlier messages still pending.
    pub fn flush(&mut self) -> Result<(), DataError> {
        self.buffered = 0;
        self.oldest_buffered = None;
        let flushed = match &self.senders {
            Senders::Empty => false,
            Senders::One(_) => self.flush_single()?,
            Senders::Many(senders) => self.flush_many(senders.len())?,
        };
        if flushed {
            self.has_flushed = true;
            if self.pending.total_len() > OUTBOUND_PENDING_MESSAGES {
                self.block_on_pending()?;
            }
        }
        Ok(())
    }

    fn flush_single(&mut self) -> Result<bool, DataError> {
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
            return Ok(false);
        }
        self.send_or_hold(0, elements)?;
        Ok(true)
    }

    fn flush_many(&mut self, sender_count: usize) -> Result<bool, DataError> {
        let instruction_id = &self.instruction_id;
        let data = self.sinks.iter_mut().filter_map(|sink| {
            let idx = sink.sender;
            sink.take_chunk(instruction_id).map(|chunk| (idx, chunk))
        });
        let timers = self.timers.iter_mut().filter_map(|timer| {
            let idx = timer.sender;
            timer.take_chunk(instruction_id).map(|chunk| (idx, chunk))
        });
        let batches = group_by_sender(sender_count, data, timers);
        batches
            .into_iter()
            .enumerate()
            .filter(|(_, elements)| is_non_empty(elements))
            .try_fold(false, |_, (idx, elements)| {
                self.send_or_hold(idx, elements)?;
                Ok(true)
            })
    }

    /// Queues pending messages for `sender_idx` and then `elements` while that queue has room.
    /// Holds the rest in order without blocking sibling senders.
    fn send_or_hold(&mut self, sender_idx: usize, elements: Elements) -> Result<(), DataError> {
        let sender = self
            .senders
            .get(sender_idx)
            .ok_or(DataError::ChannelClosed)?;
        let queue = self
            .pending
            .queue_mut(sender_idx)
            .ok_or(DataError::ChannelClosed)?;
        while !queue.is_empty() {
            match sender.try_reserve() {
                Ok(permit) => {
                    if let Some(held) = queue.pop_front() {
                        permit.send(held);
                    }
                }
                Err(TrySendError::Full(())) => {
                    queue.push_back(elements);
                    return Ok(());
                }
                Err(TrySendError::Closed(())) => return Err(DataError::ChannelClosed),
            }
        }
        match sender.try_reserve() {
            Ok(permit) => {
                permit.send(elements);
                Ok(())
            }
            Err(TrySendError::Full(())) => {
                queue.push_back(elements);
                Ok(())
            }
            Err(TrySendError::Closed(())) => Err(DataError::ChannelClosed),
        }
    }

    /// Blocks the element path until every pending message is queued. The writer runs on a
    /// bundle thread, outside the async tasks, so it can block.
    fn block_on_pending(&mut self) -> Result<(), DataError> {
        let Self {
            senders, pending, ..
        } = self;
        match pending {
            Pending::One(queue) if queue.is_empty() => Ok(()),
            Pending::One(queue) => {
                let sender = senders.get(0).ok_or(DataError::ChannelClosed)?;
                queue.drain(..).try_for_each(|elements| {
                    sender
                        .blocking_send(elements)
                        .map_err(|_| DataError::ChannelClosed)
                })
            }
            Pending::Many(queues) => {
                queues
                    .iter_mut()
                    .enumerate()
                    .try_for_each(|(sender_idx, queue)| {
                        if queue.is_empty() {
                            return Ok(());
                        }
                        let sender = senders.get(sender_idx).ok_or(DataError::ChannelClosed)?;
                        queue.drain(..).try_for_each(|elements| {
                            sender
                                .blocking_send(elements)
                                .map_err(|_| DataError::ChannelClosed)
                        })
                    })
            }
        }
    }
}

fn into_final_elements(
    instruction_id: &str,
    sinks: Vec<SinkBuffer>,
    timers: Vec<TimerBuffer>,
) -> Elements {
    Elements {
        data: sinks
            .into_iter()
            .flat_map(|sink| sink.into_final_chunks(instruction_id))
            .collect(),
        timers: timers
            .into_iter()
            .flat_map(|timer| timer.into_final_chunks(instruction_id))
            .collect(),
    }
}

async fn drain_many_queues(
    senders: &[mpsc::Sender<Elements>],
    queues: &mut [VecDeque<Elements>],
    inbound_limit: &Arc<InboundLimit>,
    instruction_id: &str,
) -> Result<(), DataError> {
    let non_empty: Vec<usize> = queues
        .iter()
        .enumerate()
        .filter_map(|(idx, q)| (!q.is_empty()).then_some(idx))
        .collect();
    match non_empty.as_slice() {
        [] => Ok(()),
        &[only] => {
            while let Some(elements) = queues[only].pop_front() {
                send_reporting_stall(&senders[only], elements, inbound_limit, instruction_id)
                    .await?;
            }
            Ok(())
        }
        indices => {
            let mut tasks = JoinSet::new();
            for &idx in indices {
                let sender = senders[idx].clone();
                let queue = mem::take(&mut queues[idx]);
                let limit = Arc::clone(inbound_limit);
                let id = instruction_id.to_string();
                tasks.spawn(async move {
                    for elements in queue {
                        send_reporting_stall(&sender, elements, &limit, &id).await?;
                    }
                    Ok::<(), DataError>(())
                });
            }
            while let Some(joined) = tasks.join_next().await {
                match joined {
                    Ok(res) => res?,
                    Err(_) => return Err(DataError::ChannelClosed),
                }
            }
            Ok(())
        }
    }
}
