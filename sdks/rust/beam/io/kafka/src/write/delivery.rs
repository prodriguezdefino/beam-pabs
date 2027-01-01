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

//! The delivery results of the records that one writer sent, with no allocation for each
//! record.
//!
//! In failure-output mode, [`Deliveries`] keeps a fixed ring of per-record entries so the
//! writer can match each failed record back to its element. In strict mode,
//! [`StrictDeliveries`] shares a single `Arc` across all records in flight and counts pending
//! deliveries atomically.

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use rdkafka::error::RDKafkaErrorCode;

/// The entries of one block. A block is allocated at its first use, so a writer with few
/// records in flight uses little memory.
const BLOCK: usize = 1024;

/// The longest wait before a waiting writer reads an entry again. The delivery callback
/// wakes the writer before this time.
const CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// The delivery result of one record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// Kafka did not answer yet.
    Pending,
    Delivered,
    Failed(RDKafkaErrorCode),
}

const PENDING: u8 = 0;
const DELIVERED: u8 = 1;
const FAILED: u8 = 2;

const WAIT_NONE: u8 = 0;
const WAIT_DRAIN: u8 = 1;
const WAIT_ANY: u8 = 2;

/// Wakes the writer when the delivery callback sets a result.
#[derive(Default)]
struct Signal {
    /// Whether the writer waits for a result. Only then does the callback use the lock.
    waiting: AtomicBool,
    lock: Mutex<()>,
    changed: Condvar,
}

/// Where the producer delivery callback records the result of one message.
pub enum DeliveryTarget {
    /// Per-record slot for failure-output mode.
    Record(Entry),
    /// Shared counter and first error for strict mode.
    Strict(Arc<StrictState>),
}

impl DeliveryTarget {
    /// Sets the broker delivery result for one message.
    pub fn set_result(&self, result: Result<(), RDKafkaErrorCode>) {
        match self {
            Self::Record(entry) => entry.set_result(result),
            Self::Strict(strict) => strict.complete(result),
        }
    }
}

/// The delivery state of one record in flight in failure-output mode.
pub struct Entry {
    state: AtomicU8,
    /// The error of a failed record. Failures are rare, so only a failure uses the lock.
    failure: Mutex<Option<RDKafkaErrorCode>>,
    signal: Arc<Signal>,
}

impl Entry {
    /// Sets the result of Kafka, and wakes the writer if it waits.
    fn set_result(&self, result: Result<(), RDKafkaErrorCode>) {
        match result {
            Ok(()) => self.state.store(DELIVERED, Ordering::SeqCst),
            Err(code) => {
                *self.failure.lock().unwrap_or_else(PoisonError::into_inner) = Some(code);
                self.state.store(FAILED, Ordering::SeqCst);
            }
        }
        // The writer writes `waiting` before it reads the state, and this code reads
        // `waiting` after it writes the state. So one of the two sees the other.
        if self.signal.waiting.load(Ordering::SeqCst) {
            let _guard = self
                .signal
                .lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            self.signal.changed.notify_one();
        }
    }

    /// The result. Read a failure only one time.
    fn result(&self) -> Delivery {
        match self.state.load(Ordering::SeqCst) {
            PENDING => Delivery::Pending,
            FAILED => Delivery::Failed(
                self.failure
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                    .unwrap_or(RDKafkaErrorCode::Fail),
            ),
            _ => Delivery::Delivered,
        }
    }
}

/// Shared delivery counter and first broker error for a writer in strict mode.
#[derive(Default)]
pub struct StrictState {
    in_flight: AtomicUsize,
    failed: AtomicBool,
    first_error: Mutex<Option<RDKafkaErrorCode>>,
    wait_mode: AtomicU8,
    lock: Mutex<()>,
    changed: Condvar,
}

impl StrictState {
    fn complete(&self, result: Result<(), RDKafkaErrorCode>) {
        let failed = match result {
            Ok(()) => false,
            Err(code) => {
                let mut first = self
                    .first_error
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                first.get_or_insert(code);
                drop(first);
                self.failed.store(true, Ordering::SeqCst);
                true
            }
        };
        let prev = self.in_flight.fetch_sub(1, Ordering::SeqCst);
        let mode = self.wait_mode.load(Ordering::SeqCst);
        if mode == WAIT_ANY || (mode == WAIT_DRAIN && (prev == 1 || failed)) {
            let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
            self.changed.notify_one();
        }
    }

    fn wait_until(&self, mode: u8, done: impl Fn(&Self) -> bool) {
        if done(self) {
            return;
        }
        self.wait_mode.store(mode, Ordering::SeqCst);
        let mut guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        while !done(self) {
            guard = self
                .changed
                .wait_timeout(guard, CHECK_INTERVAL)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        self.wait_mode.store(WAIT_NONE, Ordering::SeqCst);
    }
}

/// Delivery tracker for strict mode: one shared `Arc` with an atomic in-flight counter and
/// the first broker error, with no per-record ring or retained elements.
pub struct StrictDeliveries {
    state: Arc<StrictState>,
    target: Arc<DeliveryTarget>,
}

impl Default for StrictDeliveries {
    fn default() -> Self {
        let state = Arc::new(StrictState::default());
        let target = Arc::new(DeliveryTarget::Strict(Arc::clone(&state)));
        Self { state, target }
    }
}

impl StrictDeliveries {
    /// Increments the in-flight count and returns the shared delivery target to pass to the
    /// producer. Call [`cancel_send`](Self::cancel_send) if the synchronous send fails.
    pub fn begin_send(&self) -> Arc<DeliveryTarget> {
        self.state.in_flight.fetch_add(1, Ordering::SeqCst);
        Arc::clone(&self.target)
    }

    /// Reverses [`begin_send`](Self::begin_send) when the producer rejects the record
    /// synchronously and will not invoke the delivery callback.
    pub fn cancel_send(&self) {
        self.state.in_flight.fetch_sub(1, Ordering::SeqCst);
    }

    /// Number of sent records whose broker delivery callback has not run yet.
    pub fn in_flight(&self) -> usize {
        self.state.in_flight.load(Ordering::Acquire)
    }

    /// The first broker delivery error seen in this bundle, if any.
    pub fn first_error(&self) -> Option<RDKafkaErrorCode> {
        if !self.state.failed.load(Ordering::Acquire) {
            return None;
        }
        *self
            .state
            .first_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits until at least one in-flight record completes or a broker error arrives.
    pub fn wait_for_progress(&self) {
        let before = self.state.in_flight.load(Ordering::SeqCst);
        if before == 0 || self.state.failed.load(Ordering::SeqCst) {
            return;
        }
        self.state.wait_until(WAIT_ANY, |s| {
            s.in_flight.load(Ordering::SeqCst) < before || s.failed.load(Ordering::SeqCst)
        });
    }

    /// Waits until every in-flight record completes or a broker error arrives.
    pub fn wait_all(&self) {
        self.state.wait_until(WAIT_DRAIN, |s| {
            s.in_flight.load(Ordering::SeqCst) == 0 || s.failed.load(Ordering::SeqCst)
        });
    }

    /// Detaches from any remaining in-flight callbacks after a failed bundle.
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

/// The entries of one block, allocated together at the first use of the block.
type Block = Box<[Arc<DeliveryTarget>]>;

/// The delivery results of the records of one writer, in [`Deliveries::CAPACITY`] entries
/// that the writer uses again in order.
///
/// Only one writer uses a `Deliveries`. It gets an entry for each record, and reads the
/// results in the same order. A record in flight keeps its entry, also after the writer
/// dropped the `Deliveries`.
pub struct Deliveries {
    blocks: Box<[OnceLock<Block>]>,
    signal: Arc<Signal>,
}

impl Default for Deliveries {
    fn default() -> Self {
        Self {
            blocks: (0..Self::CAPACITY / BLOCK)
                .map(|_| OnceLock::new())
                .collect(),
            signal: Arc::default(),
        }
    }
}

impl Deliveries {
    /// The most records in flight for one writer.
    pub const CAPACITY: usize = 32 * BLOCK;

    fn target(&self, index: usize) -> &Arc<DeliveryTarget> {
        let index = index % Self::CAPACITY;
        let block = self.blocks[index / BLOCK].get_or_init(|| {
            (0..BLOCK)
                .map(|_| {
                    Arc::new(DeliveryTarget::Record(Entry {
                        state: AtomicU8::new(DELIVERED),
                        failure: Mutex::new(None),
                        signal: Arc::clone(&self.signal),
                    }))
                })
                .collect()
        });
        &block[index % BLOCK]
    }

    /// Entry `index` for a new record, to send as the opaque value of the record.
    pub fn send_entry(&self, index: usize) -> Arc<DeliveryTarget> {
        let target = self.target(index);
        if let DeliveryTarget::Record(entry) = target.as_ref() {
            entry.state.store(PENDING, Ordering::SeqCst);
        }
        // The producer keeps this reference until the delivery callback. It only adds to
        // the reference count.
        Arc::clone(target)
    }

    /// The result of entry `index`. Read a failure only one time.
    pub fn result(&self, index: usize) -> Delivery {
        match self.target(index).as_ref() {
            DeliveryTarget::Record(entry) => entry.result(),
            DeliveryTarget::Strict(_) => Delivery::Delivered,
        }
    }

    /// Waits for the result of entry `index`. Read a failure only one time.
    pub fn wait_for_result(&self, index: usize) -> Delivery {
        let DeliveryTarget::Record(entry) = self.target(index).as_ref() else {
            return Delivery::Delivered;
        };
        match entry.result() {
            Delivery::Pending => {
                let signal = &self.signal;
                signal.waiting.store(true, Ordering::SeqCst);
                let mut guard = signal.lock.lock().unwrap_or_else(PoisonError::into_inner);
                let result = loop {
                    match entry.result() {
                        Delivery::Pending => {
                            guard = signal
                                .changed
                                .wait_timeout(guard, CHECK_INTERVAL)
                                .unwrap_or_else(PoisonError::into_inner)
                                .0;
                        }
                        result => break result,
                    }
                };
                signal.waiting.store(false, Ordering::SeqCst);
                result
            }
            result => result,
        }
    }
}
