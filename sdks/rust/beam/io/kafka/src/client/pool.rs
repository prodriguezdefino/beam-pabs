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

//! Shared Kafka producer and consumer pools, sizing, and background event polling.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};
use std::thread;
use std::time::Duration;

use beam::Error;
use rdkafka::consumer::BaseConsumer;
use rdkafka::producer::ThreadedProducer;
use tracing::warn;

use super::{Connection, consumer, producer, serve_events};
use crate::context::KafkaContext;

/// Divisor of container memory budgeted across all consumer partition prefetch queues
/// (`1 / 16` = 6.25% of container memory).
const PREFETCH_SHARE_DIVISOR: u128 = 16;

/// Assumed upper bound of partitions per CPU when sizing per-partition prefetch queues.
const PARTITIONS_PER_CPU_BUDGET: u128 = 16;

/// Lower and upper bounds for default `queued.max.messages.kbytes` per partition.
const MIN_QUEUED_KBYTES: u64 = 1_024;
const MAX_QUEUED_KBYTES: u64 = 65_536;

/// librdkafka default `queued.min.messages` at [`MAX_QUEUED_KBYTES`].
const MAX_QUEUED_MIN_MESSAGES: u64 = 100_000;

/// How often the event thread polls the main queue of each shared consumer for token
/// refreshes and offset commit callbacks.
const EVENT_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The most producers of one connection in a process. Each producer has its own librdkafka
/// threads (one main thread and one for each broker), polling thread and broker connections.
const MAX_PRODUCERS: usize = 16;

/// Worker CPUs served by each shared producer, keeping parallel broker threads under load.
const CPUS_PER_PRODUCER: usize = 1;

/// Total default librdkafka send queue budget across all shared producers of a connection,
/// in KiB (32 MiB), and the per-producer floor in KiB (4 MiB).
const PRODUCER_BUFFER_BUDGET_KBYTES: u64 = 32_768;
const MIN_PRODUCER_BUFFER_KBYTES: u64 = 4_096;

/// Consumers per worker CPU in [`ConsumerPool::Auto`](crate::ConsumerPool::Auto).
const CONSUMERS_PER_CPU: usize = 2;

/// Default `queue.buffering.max.kbytes` per producer for `slots` shared producers, keeping
/// total producer queue memory near 32 MiB per worker.
pub fn producer_buffer_kbytes(slots: usize) -> u64 {
    let slots = u64::try_from(slots.max(1)).unwrap_or(u64::MAX);
    (PRODUCER_BUFFER_BUDGET_KBYTES / slots).max(MIN_PRODUCER_BUFFER_KBYTES)
}

/// A producer of the connector.
pub type Producer = ThreadedProducer<KafkaContext>;

/// A consumer of the connector.
pub type KafkaConsumer = BaseConsumer<KafkaContext>;

/// Computes default `(queued.max.messages.kbytes, queued.min.messages)` per partition from
/// container memory and worker CPUs. Falls back to librdkafka defaults when unconstrained.
pub fn consumer_prefetch_limits(memory_limit_bytes: Option<u64>, cpus: usize) -> (u64, u64) {
    let Some(bytes) = memory_limit_bytes else {
        return (MAX_QUEUED_KBYTES, MAX_QUEUED_MIN_MESSAGES);
    };
    let partitions = u128::try_from(cpus.max(1))
        .unwrap_or(u128::MAX)
        .saturating_mul(PARTITIONS_PER_CPU_BUDGET);
    let kbytes_raw = (u128::from(bytes) / 1_024) / (PREFETCH_SHARE_DIVISOR * partitions);
    let max_kbytes = u64::try_from(kbytes_raw)
        .unwrap_or(MAX_QUEUED_KBYTES)
        .clamp(MIN_QUEUED_KBYTES, MAX_QUEUED_KBYTES);
    let min_messages = (u128::from(MAX_QUEUED_MIN_MESSAGES) * u128::from(max_kbytes)
        / u128::from(MAX_QUEUED_KBYTES))
    .max(1);
    let min_messages = u64::try_from(min_messages).unwrap_or(MAX_QUEUED_MIN_MESSAGES);
    (max_kbytes, min_messages)
}

/// The producers of this process: a few for each connection, see [`producer_slots`]. The
/// map holds weak references, so the last DoFn that drops a producer closes it. The lock is
/// held only to find or add a producer; creating one starts its threads and does not wait
/// for the network.
static PRODUCERS: LazyLock<Mutex<HashMap<ClientSlot, Weak<Producer>>>> =
    LazyLock::new(Mutex::default);

/// A connection and the number of one of its producers.
type ClientSlot = (Connection, usize);

/// The slot of the next producer that a DoFn copy gets.
static NEXT_PRODUCER: AtomicUsize = AtomicUsize::new(0);

/// Producer pool size for `cpus` CPUs, clamped to `1..=MAX_PRODUCERS`.
pub fn producer_slots_for_cpus(cpus: usize) -> usize {
    cpus.div_ceil(CPUS_PER_PRODUCER).clamp(1, MAX_PRODUCERS)
}

/// The number of producers of one connection, sized from worker CPUs.
pub fn producer_slots() -> usize {
    producer_slots_for_cpus(cpus())
}

/// Automatic consumer pool size for `cpus` CPUs, clamped to `1..=MAX_CONSUMERS`.
pub fn auto_consumer_pool_size(cpus: usize) -> usize {
    cpus.saturating_mul(CONSUMERS_PER_CPU)
        .clamp(1, MAX_CONSUMERS)
}

/// The number of CPUs of this process, or 1 if it is not known.
pub fn cpus() -> usize {
    thread::available_parallelism().map_or(1, |cpus| cpus.get())
}

/// Identifies one read in this process. The read gets its id when it expands, and every copy
/// of its reader shares it. Each read has its own consumers and parked assignments, so two
/// reads of the same topic never assign a partition to the same consumer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ReadId(u64);

impl ReadId {
    /// An id that no other read of this process has.
    pub fn unique() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// A read and the number of one of its consumers.
type ConsumerKey = (ReadId, usize);

/// The consumers of this process: a pool for each read, held as the producers are.
///
/// A consumer has one fetch request at a time on each broker connection, and the response
/// holds at most `max.partition.fetch.bytes` for each of its partitions. So the partitions of
/// one consumer share its fetch rate. A pool gives each consumer fewer partitions. Each
/// consumer has its own librdkafka threads (one main thread and one for each broker) and its
/// own connections to the brokers.
static CONSUMERS: LazyLock<Mutex<HashMap<ConsumerKey, Weak<KafkaConsumer>>>> =
    LazyLock::new(Mutex::default);

/// Whether the background thread that serves the events of [`CONSUMERS`] runs.
static POLLING_EVENTS: AtomicBool = AtomicBool::new(false);

/// Whether the background thread that serves the events of shared consumers runs.
pub fn is_polling_events() -> bool {
    POLLING_EVENTS.load(Ordering::Acquire)
}

/// The most consumers in the pool of one read. Each consumer has its own librdkafka threads,
/// broker connections and prefetch queues.
pub const MAX_CONSUMERS: usize = 16;

/// The consumer of each partition that this process read, by read and partition.
static CONSUMER_SLOTS: LazyLock<ConsumerSlots> = LazyLock::new(ConsumerSlots::default);

/// The slot of the consumer of `partition` in a pool of `slots` consumers of `read`. See
/// [`ConsumerSlots`].
pub fn consumer_slot(read: ReadId, partition: i32, slots: usize) -> usize {
    CONSUMER_SLOTS.slot(read, partition, slots)
}

/// Gives each partition of a read one consumer of its pool for the life of the process.
///
/// The commits of a partition go through the commit tracker of its consumer, so they reach
/// the broker in order only if the partition keeps its consumer. A partition that is new to
/// the process gets the consumer with the fewest partitions of the read. So the partitions
/// that the runner gives a worker spread over its pool.
#[derive(Debug, Default)]
pub struct ConsumerSlots(Mutex<HashMap<ReadId, HashMap<i32, usize>>>);

impl ConsumerSlots {
    /// The slot of `partition` in a pool of `slots` consumers of `read`. A pool of 0 counts
    /// as 1. A partition keeps its first slot.
    pub fn slot(&self, read: ReadId, partition: i32, slots: usize) -> usize {
        // Each change is one insert, so the map stays consistent when a holder panics.
        let mut assigned = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let partitions = assigned.entry(read).or_default();
        if let Some(&slot) = partitions.get(&partition) {
            return slot;
        }
        let load = partitions
            .values()
            .fold(vec![0_usize; slots.max(1)], |mut load, &slot| {
                if let Some(count) = load.get_mut(slot) {
                    *count += 1;
                }
                load
            });
        let slot = (0..load.len()).min_by_key(|&slot| load[slot]).unwrap_or(0);
        partitions.insert(partition, slot);
        slot
    }
}

/// A producer of `connection`. The DoFn copies get the producers of the connection in turn.
/// Creates the producer if no DoFn holds it.
pub fn shared_producer(connection: &Connection) -> beam::Result<Arc<Producer>> {
    let slot = NEXT_PRODUCER.fetch_add(1, Ordering::Relaxed) % producer_slots();
    shared(&PRODUCERS, &(connection.clone(), slot), || {
        producer(connection)
    })
}

/// The consumer in `slot` of the pool of `read`, which reads from `connection`. Creates it if
/// no DoFn holds it, and starts the thread that serves consumer events while a consumer is
/// held. With Google authentication, the creation waits for the first token.
pub fn shared_consumer(
    connection: &Connection,
    read: ReadId,
    slot: usize,
) -> beam::Result<Arc<KafkaConsumer>> {
    let consumer = shared(&CONSUMERS, &(read, slot), || consumer(connection))?;
    poll_events_in_background();
    Ok(consumer)
}

/// The shared consumers that still have a holder.
fn live_consumers() -> Vec<Arc<KafkaConsumer>> {
    let Ok(mut consumers) = CONSUMERS.lock() else {
        return Vec::new();
    };
    let live: Vec<Arc<KafkaConsumer>> = consumers.values().filter_map(Weak::upgrade).collect();
    consumers.retain(|_, weak| weak.strong_count() > 0);
    live
}

/// Whether any shared consumer still has a holder.
fn has_live_consumers() -> bool {
    CONSUMERS
        .lock()
        .is_ok_and(|consumers| consumers.values().any(|weak| weak.strong_count() > 0))
}

/// Starts a thread that serves the events of the shared consumers every
/// [`EVENT_POLL_INTERVAL`], unless one runs. The thread stops when no shared consumer has a
/// holder.
fn poll_events_in_background() {
    if POLLING_EVENTS.swap(true, Ordering::AcqRel) {
        return;
    }
    let spawned = thread::Builder::new()
        .name("kafka-consumer-events".to_string())
        .spawn(run_event_polls);
    if let Err(e) = spawned {
        POLLING_EVENTS.store(false, Ordering::Release);
        warn!("Cannot start the thread that serves Kafka consumer events: {e}");
    }
}

fn run_event_polls() {
    loop {
        thread::sleep(EVENT_POLL_INTERVAL);
        let live = live_consumers();
        if !live.is_empty() {
            live.iter().for_each(|consumer| {
                let _served = serve_events(consumer);
            });
            release(live);
            continue;
        }
        POLLING_EVENTS.store(false, Ordering::Release);
        let restart = has_live_consumers() && !POLLING_EVENTS.swap(true, Ordering::AcqRel);
        if !restart {
            return;
        }
    }
}

/// Drops `clients`. A client whose last holder is in `clients` drops on a new thread, because
/// a consumer leaves its group on drop and waits for the broker. If the thread cannot start,
/// the client drops on the calling thread.
pub fn release<C: Send + 'static>(clients: impl IntoIterator<Item = Arc<C>>) {
    clients
        .into_iter()
        .filter_map(Arc::into_inner)
        .for_each(|client| {
            let spawned = thread::Builder::new()
                .name("kafka-client-close".to_string())
                .spawn(move || drop(client));
            if let Err(e) = spawned {
                warn!("Cannot start the thread that closes a Kafka client: {e}");
            }
        });
}

/// The client of `key` in `clients`, or a new one from `create`.
///
/// `create` runs without the lock, because a client can wait for a token. Two callers can
/// then create a client of the same key: the first to insert wins, and the other drops its
/// client.
fn shared<K: Clone + Eq + Hash, C>(
    clients: &Mutex<HashMap<K, Weak<C>>>,
    key: &K,
    create: impl FnOnce() -> beam::Result<C>,
) -> beam::Result<Arc<C>> {
    let lock = || {
        clients
            .lock()
            .map_err(|_| Error::msg("The Kafka client cache is poisoned"))
    };
    if let Some(client) = lock()?.get(key).and_then(Weak::upgrade) {
        return Ok(client);
    }
    let created = create().map(Arc::new)?;
    let mut clients = lock()?;
    match clients.get(key).and_then(Weak::upgrade) {
        Some(client) => Ok(client),
        None => {
            clients.retain(|_, weak| weak.strong_count() > 0);
            clients.insert(key.clone(), Arc::downgrade(&created));
            Ok(created)
        }
    }
}
