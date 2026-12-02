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

//! Inbound routing: the runner's data and timers, queued per instruction.
//!
//! The stream reader never waits on one instruction. Each chunk goes into its bundle's queue
//! and takes room there until the bundle reads it: first in the queue's own room of
//! [`INBOUND_QUEUE_CHUNKS`], then in the stream's limit. A bundle that stops reading, for
//! example because the runner does not read its output, holds up only its own data until
//! the limit is full: [`INBOUND_QUEUE_CHUNKS`] for each open queue, plus extra room added
//! while output waits on the runner (see [`InboundLimit::raise`]) or while a registered
//! receiver waits on an empty queue. Extra room shrinks back as queues drain. Only when no
//! room can be added does the stream wait.
//!
//! - [`routes`]: the per-instruction queues and the reader's side of them.
//! - [`limit`]: the stream's limit.
//! - [`streams`]: the managed streams bound to each active instruction.

mod limit;
mod routes;
mod streams;

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tracing::{debug, warn};

use beam_model::fn_execution::{
    Elements, elements::Data as ElementData, elements::Timers as ElementTimers,
};

pub(super) use limit::InboundLimit;
pub use routes::InboundReceiver;
use routes::{Batch, Routes};
use streams::{FailedStream, StreamBindings};

/// Chunks in an instruction's own room. Each open queue also adds this many chunks to the
/// stream's limit on chunks held beyond the queues' own room.
pub const INBOUND_QUEUE_CHUNKS: usize = 100;

/// Base byte budget shared by all inbound queues on a stream before backpressure starts.
pub const INBOUND_BASE_BYTES: usize = 64 * 1024 * 1024;

/// Extra byte room added per starvation raise while a registered receiver waits for data.
pub(super) const INBOUND_STARVED_RAISE_BYTES: usize = 32 * 1024 * 1024;

/// Ended instructions remembered so later data for them is dropped, not buffered forever.
const ENDED_INSTRUCTIONS: usize = 10_000;

/// How long an instruction may stay unregistered while the stream waits for room. Then the
/// stream drops its data, and a late registration fails.
pub const UNREGISTERED_DATA_TIMEOUT: Duration = Duration::from_secs(3 * 60 * 60);

/// How often a wait for room, in the stream's limit or in one queue, is logged.
pub(super) const INBOUND_STALL_WARNING: Duration = Duration::from_secs(60);

/// How long the stream waits for room while a registered receiver waits on an empty queue
/// before raising the limit.
pub(super) const INBOUND_STARVED_RAISE: Duration = Duration::from_millis(50);

/// Chunks for one instruction with each payload's byte length; `None` marks the end of its
/// stream.
pub(super) type Chunks<T> = Vec<(Option<T>, usize)>;

/// What the stream received, for stall reports. The element path reads no clock: a report
/// gives the messages since the previous report instead of the time of the last message.
#[derive(Default)]
struct InboundStats {
    messages: u64,
    /// `messages` at the previous report.
    reported: u64,
}

/// Inbound routes hold data and timer queues per instruction, keyed by `instruction_id`.
/// Chunks reach the bundle whether the runner labels them with the source
/// transform or with the consumer.
pub struct DataChannelState {
    data: Routes<Vec<u8>>,
    timers: Routes<ElementTimers>,
    limit: Arc<InboundLimit>,
    /// Recently ended instructions, oldest first, and the same as a set.
    ended: VecDeque<String>,
    ended_set: HashSet<String>,
    /// Why the default data stream ended. Once set, no more data can arrive, so new
    /// registrations start out closed.
    closed: Option<String>,
    /// Managed streams bound to each active instruction.
    streams: StreamBindings,
    stats: InboundStats,
}

impl DataChannelState {
    pub(super) fn new(limit: Arc<InboundLimit>, has_default_stream: bool) -> Self {
        Self {
            data: Routes::default(),
            timers: Routes::default(),
            limit,
            ended: VecDeque::new(),
            ended_set: HashSet::new(),
            closed: None,
            streams: StreamBindings::new(has_default_stream),
            stats: InboundStats::default(),
        }
    }

    /// Splits one inbound message into batches per instruction, dropping chunks of ended
    /// instructions and tagging live instructions with `stream_id` when present.
    fn dispatch(
        &mut self,
        elements: Elements,
        stream_id: Option<u64>,
    ) -> (Vec<Batch<Vec<u8>>>, Vec<Batch<ElementTimers>>) {
        let Self {
            data: data_routes,
            timers: timer_routes,
            limit,
            ended_set,
            streams,
            stats,
            ..
        } = self;
        stats.messages += 1;
        let data = elements
            .data
            .into_iter()
            .filter(|data| is_live(ended_set, &data.instruction_id))
            .map(
                |ElementData {
                     instruction_id,
                     data,
                     is_last,
                     ..
                 }| {
                    match stream_id {
                        Some(sid) => streams.tag_instruction(&instruction_id, sid, || {
                            all_active_ids(data_routes, timer_routes)
                        }),
                        None if !data_routes.is_registered(&instruction_id)
                            && !timer_routes.is_registered(&instruction_id) =>
                        {
                            streams.note_unbound(|| all_active_ids(data_routes, timer_routes));
                        }
                        None => {}
                    }
                    let len = data.len();
                    let chunks = [
                        (len > 0).then_some((Some(data), len)),
                        is_last.then_some((None, 0)),
                    ];
                    data_routes.route(
                        &instruction_id,
                        chunks.into_iter().flatten().collect(),
                        limit,
                    )
                },
            )
            .collect();
        // Keep each timer message intact with its transform_id, timer_family_id, and is_last
        // flag so bundles with multiple timer families close each family separately.
        let timers = elements
            .timers
            .into_iter()
            .filter(|timer| {
                is_live(ended_set, &timer.instruction_id)
                    && (!timer.timers.is_empty() || timer.is_last)
            })
            .map(|timer| {
                match stream_id {
                    Some(sid) => streams.tag_instruction(&timer.instruction_id, sid, || {
                        all_active_ids(data_routes, timer_routes)
                    }),
                    None if !data_routes.is_registered(&timer.instruction_id)
                        && !timer_routes.is_registered(&timer.instruction_id) =>
                    {
                        streams.note_unbound(|| all_active_ids(data_routes, timer_routes));
                    }
                    None => {}
                }
                let target = timer_routes.target(&timer.instruction_id, limit);
                let len = timer.timers.len();
                Batch::from_target(target, vec![(Some(timer), len)])
            })
            .collect();
        (data, timers)
    }

    /// Remembers that `id` ended, forgetting the oldest once [`ENDED_INSTRUCTIONS`] are kept.
    fn end(&mut self, id: &str) {
        if self.ended_set.insert(id.to_string()) {
            self.ended.push_back(id.to_string());
        }
        if self.ended.len() > ENDED_INSTRUCTIONS {
            self.ended
                .pop_front()
                .map(|oldest| self.ended_set.remove(&oldest));
        }
    }

    /// Drops the instructions that have not registered within [`UNREGISTERED_DATA_TIMEOUT`]:
    /// their data is dropped and they fail if they register later.
    fn drop_unregistered(&mut self) {
        let (data, timers) = (&self.data, &self.timers);
        let abandoned: HashSet<Arc<str>> = data
            .waiting_for(UNREGISTERED_DATA_TIMEOUT)
            .chain(timers.waiting_for(UNREGISTERED_DATA_TIMEOUT))
            .filter(|id| !data.is_registered(id) && !timers.is_registered(id))
            .cloned()
            .collect();
        abandoned.iter().for_each(|id| {
            warn!(
                "Dropping inbound data for instruction '{id}': it has not registered \
                     within {UNREGISTERED_DATA_TIMEOUT:?}"
            );
            self.data.unregister(id, &self.limit);
            self.timers.unregister(id, &self.limit);
            self.streams.remove(id);
            self.end(id);
        });
    }

    /// Whether the stream is up and `id` has not ended or been dropped.
    fn accepts(&self, id: &str) -> bool {
        self.closed.is_none() && !self.ended_set.contains(id)
    }

    /// Registers `id`'s inbound data and optional timers and binds it to `stream_ids`.
    pub(super) fn register_bundle(
        &mut self,
        id: &str,
        stream_ids: &[u64],
        timers: bool,
    ) -> (
        InboundReceiver<Vec<u8>>,
        Option<InboundReceiver<ElementTimers>>,
    ) {
        let open = self.accepts(id);
        if open {
            let (data_routes, timer_routes) = (&self.data, &self.timers);
            self.streams
                .bind_many(id, stream_ids, || all_active_ids(data_routes, timer_routes));
        }
        let data = self.data.register(id, open, &self.limit);
        let timer_rx = timers.then(|| self.timers.register(id, open, &self.limit));
        (data, timer_rx)
    }

    /// Takes `id`'s data queue, with whatever arrived early.
    pub(super) fn register_data(&mut self, id: &str) -> InboundReceiver<Vec<u8>> {
        let open = self.accepts(id);
        if open {
            let (data_routes, timer_routes) = (&self.data, &self.timers);
            self.streams
                .note_unbound(|| all_active_ids(data_routes, timer_routes));
        }
        self.data.register(id, open, &self.limit)
    }

    /// Takes `id`'s timer queue, with whatever arrived early.
    pub(super) fn register_timers(&mut self, id: &str) -> InboundReceiver<ElementTimers> {
        let open = self.accepts(id);
        if open {
            let (data_routes, timer_routes) = (&self.data, &self.timers);
            self.streams
                .note_unbound(|| all_active_ids(data_routes, timer_routes));
        }
        self.timers.register(id, open, &self.limit)
    }

    pub(super) fn unregister_timers(&mut self, id: &str) {
        self.timers.unregister(id, &self.limit);
    }

    /// Drops `id`'s data queue; anything the runner still sends it is dropped from then on.
    pub(super) fn unregister_data(&mut self, id: &str) {
        self.data.unregister(id, &self.limit);
        self.streams.remove(id);
        self.end(id);
    }

    /// Describes the stream and the queues, for reports about a bundle that waits for input.
    /// Computed on demand: the element path keeps no per-chunk statistics.
    pub fn describe(&mut self, id: &str) -> String {
        let InboundStats { messages, reported } = self.stats;
        self.stats.reported = messages;
        format!(
            "stream: {messages} messages, {} since the previous report; queues: [{}]; {}; \
             closed: {:?}",
            messages - reported,
            self.data.report(id),
            self.limit,
            self.closed
        )
    }

    /// Fails every waiting bundle after a data stream ends. Closing their queues before
    /// `is_last` makes the bundles report
    /// [`DataError::StreamEnded`](super::DataError::StreamEnded).
    fn fail_all(&mut self, reason: &str) {
        let waiting = self.data.clear(&self.limit) + self.timers.clear(&self.limit);
        if waiting > 0 {
            warn!("Failing {waiting} inbound channel(s): {reason}");
        }
    }

    /// Fails the bundles of managed stream instance `stream_id` after it ends. Their queues
    /// close before `is_last`, and a later registration of the same instruction starts out closed.
    pub(super) fn fail_stream(&mut self, stream_id: u64, reason: &str) {
        match self.streams.take_stream(stream_id) {
            FailedStream::AllActive => {
                let data_ids = self.data.take_all_ids(&self.limit);
                let timer_ids = self.timers.take_all_ids(&self.limit);
                let failed = data_ids.len() + timer_ids.len();
                data_ids
                    .iter()
                    .chain(timer_ids.iter())
                    .for_each(|id| self.end(id));
                if failed > 0 {
                    warn!("Failing {failed} inbound channel(s): {reason}");
                }
            }
            FailedStream::Instructions(ids) => {
                ids.iter().for_each(|id| {
                    self.data.unregister(id, &self.limit);
                    self.timers.unregister(id, &self.limit);
                    self.end(id);
                });
                if !ids.is_empty() {
                    warn!("Failing {} instruction(s): {reason}", ids.len());
                }
            }
        }
    }

    /// Fails every waiting bundle and every later one: the default data stream is gone.
    pub fn close(&mut self, reason: String) {
        self.fail_all(&reason);
        self.closed = Some(reason);
    }
}

/// Locks the routing state. A panic of another holder does not stop the data stream.
pub fn lock_state(state: &Mutex<DataChannelState>) -> MutexGuard<'_, DataChannelState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Routes one inbound message to the bundles it is for. The routing lock is released before
/// sending, and the send waits only for room in the stream's limit.
/// `stream_id` identifies the managed stream instance; `None` is the default stream.
pub(super) async fn deliver(
    state: &Arc<Mutex<DataChannelState>>,
    elements: Elements,
    stream_id: Option<u64>,
) {
    let (data, timers) = lock_state(state).dispatch(elements, stream_id);
    // While the stream waits, an instruction that never registers must not hold the room.
    let stalled = || lock_state(state).drop_unregistered();
    send_all(data, stalled).await;
    send_all(timers, stalled).await;
}

fn is_live(ended_set: &HashSet<String>, id: &str) -> bool {
    let live = !ended_set.contains(id);
    if !live {
        debug!("Dropping inbound data for ended instruction '{id}'");
    }
    live
}

fn all_active_ids(data: &Routes<Vec<u8>>, timers: &Routes<ElementTimers>) -> Vec<String> {
    data.ids().chain(timers.ids()).map(str::to_string).collect()
}

/// Sends each batch to its bundle's queue, in order.
async fn send_all<T>(batches: Vec<Batch<T>>, stalled: impl Fn() + Copy) {
    for batch in batches {
        batch.send(stalled).await;
    }
}
