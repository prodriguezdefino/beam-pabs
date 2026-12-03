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

//! The core writer and static DoFn that send bundle elements to Kafka topics.

use std::mem::size_of;
use std::sync::Arc;

use beam::Instant;
use beam::destinations::DestinationErrors;
use beam::schema::{Row, Schema};
use beam::transforms::{BundleWindows, DoFn, FinishBundleContext, ProcessContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

use super::delivery::StrictDeliveries;
use super::pending::{
    DeliveryTracker, InFlight, MAX_IN_FLIGHT_BYTES, Pending, handle_result, reject, rejects,
    send_failed, strict_async_failed, wait_for_oldest, wait_queue_full,
};
use super::produce::RecordProducer;
use super::routed::RecordTopic;
use super::{GLOBAL, emit_global};
use crate::client::{Connection, shared_producer};
use crate::codec::Encoder;

pub use super::pending::Written;

/// How the writer handles elements that fail conversion or broker delivery.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum WriteMode {
    /// Retains in-flight elements and sends rejected records to the failure output.
    #[default]
    Failures,
    /// Drops elements right after librdkafka copies their bytes and fails the bundle on the
    /// first error.
    Strict,
}

/// The configuration of a write. Every copy of the DoFn shares it.
pub(super) struct Target {
    pub(super) connection: Connection,
    /// The topic of a static write. A routed write sends each record to its own topic.
    pub(super) topic: String,
    /// The schema of the failure output.
    pub(super) errors: Arc<Schema>,
    /// What a routed write does when Kafka rejects a topic for good.
    pub(super) destination_errors: DestinationErrors,
    /// Whether rejected elements go to the failure output or fail the bundle.
    pub(super) mode: WriteMode,
}

/// Sends each element of a bundle as the record of the encoder `E`, to the topic `D` of the
/// record. `finish_bundle` waits until Kafka has every record, so a bundle succeeds only when
/// its records are written. In [`WriteMode::Failures`], emits rejected elements with the
/// reason; in [`WriteMode::Strict`], drops each element right after librdkafka copies its
/// bytes and fails the bundle on the first error.
pub(super) struct WriteCore<E: Encoder, D> {
    pub(super) target: Arc<Target>,
    pub(super) encoder: Arc<E>,
    /// The encoder state of this copy.
    state: E::State,
    producer: Option<RecordProducer>,
    /// The buffer of the encoder. The producer copies each record, so each element reuses it.
    buffer: Vec<u8>,
    tracker: DeliveryTracker<E::Element, D>,
    written: Written,
    windows: BundleWindows,
}

/// Each copy gets the shared producer in `setup`, and starts with no record in flight.
impl<E: Encoder, D: RecordTopic> Clone for WriteCore<E, D> {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(&self.target), Arc::clone(&self.encoder))
    }
}

impl<E: Encoder, D: RecordTopic> WriteCore<E, D> {
    pub(super) fn new(target: Arc<Target>, encoder: Arc<E>) -> Self {
        let tracker = match target.mode {
            WriteMode::Failures => DeliveryTracker::Failures(Pending::default()),
            WriteMode::Strict => DeliveryTracker::Strict(StrictDeliveries::default()),
        };
        Self {
            target,
            encoder,
            state: E::State::default(),
            producer: None,
            buffer: Vec::new(),
            tracker,
            written: Written::default(),
            windows: BundleWindows::new(),
        }
    }

    pub(super) fn setup(&mut self) -> beam::Result {
        record_producer(&mut self.producer, &self.target.connection).map(|_| ())
    }

    pub(super) fn start_bundle(&mut self) {
        // A prior bundle that failed in `process_element` skips `finish_bundle`; detach any
        // leftover in-flight state so late callbacks do not poison this bundle.
        match &mut self.tracker {
            DeliveryTracker::Failures(pending) => {
                if !pending.is_empty() {
                    pending.reset();
                }
            }
            DeliveryTracker::Strict(strict) => {
                if strict.in_flight() > 0 || strict.first_error().is_some() {
                    strict.reset();
                }
            }
        }
        self.written = Written::default();
        self.windows = BundleWindows::new();
    }

    /// Keeps the earliest timestamp of the bundle, for the failures of `finish_bundle`.
    pub(super) fn observe(&mut self, timestamp: Instant) {
        if self.target.mode == WriteMode::Failures {
            self.windows.add(GLOBAL, timestamp);
        }
    }

    /// Encodes `element` and sends its record to `topic`. In [`WriteMode::Failures`], an
    /// element that does not convert or that the producer rejects goes to `rejected`. In
    /// [`WriteMode::Strict`], drops `element` right after librdkafka copies its bytes and
    /// fails the bundle on any error.
    pub(super) fn send(
        &mut self,
        topic: D,
        element: E::Element,
        rejected: &mut Vec<Row>,
    ) -> beam::Result {
        let Self {
            target,
            encoder,
            state,
            producer,
            buffer,
            tracker,
            written,
            ..
        } = self;
        let topic_name = topic.routed().unwrap_or(&target.topic);
        let outgoing = match encoder.encode(state, &element, buffer) {
            Ok(outgoing) => outgoing,
            Err(e) => match tracker {
                DeliveryTracker::Failures(_) => {
                    return reject(
                        target,
                        encoder.as_ref(),
                        element,
                        e.to_string(),
                        topic.routed(),
                        rejected,
                    );
                }
                DeliveryTracker::Strict(_) => {
                    return Err(beam::Error::msg(format!(
                        "A Kafka write element does not convert: {e}"
                    )));
                }
            },
        };
        let producer = record_producer(producer, &target.connection)?;
        let record_len = outgoing.key.as_ref().map_or(0, |key| key.len())
            + outgoing.value.map_or(0, <[u8]>::len);
        match tracker {
            DeliveryTracker::Failures(pending) => {
                let sent = loop {
                    if pending.is_full() {
                        wait_for_oldest(pending, target, encoder.as_ref(), written, rejected)?;
                    }
                    let entry = pending.deliveries.send_entry(pending.next_entry());
                    match producer.send(topic_name, &outgoing, entry) {
                        Ok(()) => break Ok(()),
                        Err(RDKafkaErrorCode::QueueFull) => {
                            if pending.is_empty() {
                                wait_queue_full();
                            } else {
                                wait_for_oldest(
                                    pending,
                                    target,
                                    encoder.as_ref(),
                                    written,
                                    rejected,
                                )?;
                            }
                        }
                        Err(code) => break Err(KafkaError::MessageProduction(code)),
                    }
                };
                drop(outgoing);
                match sent {
                    Ok(()) => {}
                    Err(error) if rejects(target, &topic, &error) => {
                        return reject(
                            target,
                            encoder.as_ref(),
                            element,
                            error.to_string(),
                            topic.routed(),
                            rejected,
                        );
                    }
                    Err(error) => return Err(send_failed(topic_name, &error)),
                }
                // The element is close to the size of its record.
                pending.push(InFlight {
                    element,
                    topic,
                    record_len,
                    bytes: 2 * record_len + size_of::<InFlight<E::Element, D>>(),
                });
                while pending.bytes > MAX_IN_FLIGHT_BYTES {
                    wait_for_oldest(pending, target, encoder.as_ref(), written, rejected)?;
                }
                // Frees the records that Kafka confirmed, with no wait.
                let drained = std::iter::from_fn(|| pending.pop_answered(false)).try_for_each(
                    |(in_flight, result)| {
                        handle_result(
                            target,
                            encoder.as_ref(),
                            in_flight,
                            result,
                            written,
                            rejected,
                        )
                    },
                );
                producer.record_throttling();
                drained
            }
            DeliveryTracker::Strict(strict) => {
                let sent = loop {
                    let delivery = strict.begin_send();
                    match producer.send(topic_name, &outgoing, delivery) {
                        Ok(()) => break Ok(()),
                        Err(RDKafkaErrorCode::QueueFull) => {
                            strict.cancel_send();
                            if strict.in_flight() == 0 {
                                wait_queue_full();
                            } else {
                                strict.wait_for_progress();
                            }
                            if let Some(code) = strict.first_error() {
                                break Err(KafkaError::MessageProduction(code));
                            }
                        }
                        Err(code) => {
                            strict.cancel_send();
                            break Err(KafkaError::MessageProduction(code));
                        }
                    }
                };
                drop(outgoing);
                // librdkafka copied the record bytes, so drop the element immediately.
                drop(element);
                if let Err(error) = sent {
                    strict.reset();
                    *written = Written::default();
                    return Err(send_failed(topic_name, &error));
                }
                written.observe(record_len);
                producer.record_throttling();
                if let Some(code) = strict.first_error() {
                    strict.reset();
                    *written = Written::default();
                    return Err(strict_async_failed(target, D::IS_ROUTED, code));
                }
                Ok(())
            }
        }
    }

    /// Waits for the answers of all records. On success, reports lineage for `topics`.
    pub(super) fn finish_bundle<'a>(
        &mut self,
        ctx: &mut FinishBundleContext<'_, Row>,
        topics: impl IntoIterator<Item = &'a str>,
    ) -> beam::Result {
        let Self {
            target,
            encoder,
            producer,
            tracker,
            written,
            windows,
            ..
        } = self;
        match tracker {
            DeliveryTracker::Failures(pending) => {
                let mut rejected = Vec::new();
                let answered = std::iter::from_fn(|| {
                    (!pending.is_empty()).then(|| {
                        wait_for_oldest(pending, target, encoder.as_ref(), written, &mut rejected)
                    })
                })
                .find(Result::is_err)
                .unwrap_or(Ok(()));
                if let Some(producer) = producer {
                    producer.record_throttling();
                }
                // The runner retries a failed bundle as a whole, so its other records need no
                // answer.
                if answered.is_err() {
                    pending.reset();
                    *written = Written::default();
                } else {
                    std::mem::take(written).record(&target.connection.bootstrap_servers, topics);
                }
                emit_global(ctx, windows, rejected)?;
                answered
            }
            DeliveryTracker::Strict(strict) => {
                strict.wait_all();
                if let Some(producer) = producer {
                    producer.record_throttling();
                }
                if let Some(code) = strict.first_error() {
                    strict.reset();
                    *written = Written::default();
                    return Err(strict_async_failed(target, D::IS_ROUTED, code));
                }
                std::mem::take(written).record(&target.connection.bootstrap_servers, topics);
                Ok(())
            }
        }
    }
}

/// The producer of `connection`. Gets the shared producer at the first call.
fn record_producer<'a>(
    producer: &'a mut Option<RecordProducer>,
    connection: &Connection,
) -> beam::Result<&'a mut RecordProducer> {
    match producer {
        Some(producer) => Ok(producer),
        None => {
            let shared = shared_producer(connection)?;
            Ok(producer.insert(RecordProducer::new(shared)))
        }
    }
}

/// Sends each element to the topic of a static write.
pub(super) struct WriteFn<E: Encoder> {
    core: WriteCore<E, ()>,
}

impl<E: Encoder> WriteFn<E> {
    pub(super) fn new(target: Arc<Target>, encoder: Arc<E>) -> Self {
        Self {
            core: WriteCore::new(target, encoder),
        }
    }
}

impl<E: Encoder> Clone for WriteFn<E> {
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
        }
    }
}

impl<E: Encoder> DoFn for WriteFn<E> {
    type In = E::Element;
    type Out = Row;

    fn setup(&mut self) -> beam::Result {
        self.core.setup()
    }

    fn start_bundle(&mut self) -> beam::Result {
        self.core.start_bundle();
        Ok(())
    }

    fn process_element(
        &mut self,
        element: E::Element,
        ctx: &mut ProcessContext<'_, Row>,
    ) -> beam::Result {
        self.core.observe(ctx.timestamp());
        let mut rejected = Vec::new();
        let sent = self.core.send((), element, &mut rejected);
        ctx.emit_all(rejected)?;
        sent
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, Row>) -> beam::Result {
        let target = Arc::clone(&self.core.target);
        self.core.finish_bundle(ctx, [target.topic.as_str()])
    }
}
