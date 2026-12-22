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

//! In-flight delivery tracking, confirmed counts, and rejection helpers for Kafka writers.

use std::collections::VecDeque;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use beam::destinations::DestinationErrors;
use beam::metrics::{Lineage, Metrics};
use beam::schema::{FieldValue, Row};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

use super::delivery::{Deliveries, Delivery, StrictDeliveries};
use super::routed::RecordTopic;
use super::writer::Target;
use crate::METRICS;
use crate::codec::{CodecError, Encoder};

/// The most bytes that one DoFn copy keeps for the records that Kafka did not confirm: the
/// records, the elements for the failure output and the state of each record. With more, the
/// DoFn waits for its oldest records.
///
/// The DoFn sends at most this number of bytes in one acknowledgement time of the cluster.
/// A limit of one producer batch makes the DoFn wait for each batch, so a slow cluster limits
/// its throughput. The queue limits of a producer (`queue.buffering.max.messages`,
/// `queue.buffering.max.kbytes`) apply to all the copies that share it.
pub(super) const MAX_IN_FLIGHT_BYTES: usize = 32 << 20;

/// The wait before the DoFn sends a record again after the producer queue was full, when
/// the DoFn has no record of its own to wait for.
const QUEUE_FULL_WAIT: Duration = Duration::from_millis(10);

/// Confirmed record and byte counts accumulated across one bundle.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Written {
    pub elements: u64,
    pub bytes: usize,
}

impl Written {
    /// Adds one confirmed record of `record_len` key and value bytes.
    pub fn observe(&mut self, record_len: usize) {
        self.elements += 1;
        self.bytes = self.bytes.saturating_add(record_len);
    }

    /// Reports sink lineage for each of `topics` and the confirmed write counters of the
    /// bundle.
    pub fn record<'a>(self, bootstrap_servers: &str, topics: impl IntoIterator<Item = &'a str>) {
        for topic in topics {
            Lineage::sinks().add(METRICS, [bootstrap_servers, topic]);
        }
        Metrics::counter(METRICS, "elements_written")
            .inc_by(i64::try_from(self.elements).unwrap_or(i64::MAX));
        Metrics::counter(METRICS, "bytes_written")
            .inc_by(i64::try_from(self.bytes).unwrap_or(i64::MAX));
    }
}

/// A record that the DoFn sent, with its element for the case that Kafka rejects it.
pub(super) struct InFlight<T, D> {
    pub(super) element: T,
    pub(super) topic: D,
    /// Key and value bytes of this record.
    pub(super) record_len: usize,
    /// The bytes that this record adds to the limit [`MAX_IN_FLIGHT_BYTES`].
    pub(super) bytes: usize,
}

/// The records that one DoFn copy sent and that Kafka did not confirm yet, oldest first.
/// The record at position `i` has the entry `first + i` in `deliveries`.
pub(super) struct Pending<T, D> {
    pub(super) deliveries: Deliveries,
    records: VecDeque<InFlight<T, D>>,
    first: usize,
    pub(super) bytes: usize,
}

impl<T, D> Default for Pending<T, D> {
    fn default() -> Self {
        Self {
            deliveries: Deliveries::default(),
            records: VecDeque::new(),
            first: 0,
            bytes: 0,
        }
    }
}

impl<T, D> Pending<T, D> {
    /// The entry of the next record.
    pub(super) fn next_entry(&self) -> usize {
        self.first.wrapping_add(self.records.len())
    }

    /// Whether the next record must wait for the oldest one: all entries are in use.
    pub(super) fn is_full(&self) -> bool {
        self.records.len() >= Deliveries::CAPACITY
    }

    pub(super) fn push(&mut self, record: InFlight<T, D>) {
        self.bytes += record.bytes;
        self.records.push_back(record);
    }

    /// The oldest record and its result, if Kafka answered for it. With `wait`, waits for
    /// the answer.
    pub(super) fn pop_answered(&mut self, wait: bool) -> Option<(InFlight<T, D>, Delivery)> {
        let result = if wait {
            self.deliveries.wait_for_result(self.first)
        } else {
            self.deliveries.result(self.first)
        };
        match (result, self.records.front()) {
            (Delivery::Pending, _) | (_, None) => None,
            (result, Some(_)) => {
                let in_flight = self.records.pop_front()?;
                self.bytes -= in_flight.bytes;
                self.first = self.first.wrapping_add(1);
                Some((in_flight, result))
            }
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Drops the records with no answer. Their late answers go to the old `Deliveries`, so
    /// they do not change the entries of new records.
    pub(super) fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Tracks in-flight deliveries according to [`WriteMode`](super::writer::WriteMode).
pub(super) enum DeliveryTracker<T, D> {
    Failures(Pending<T, D>),
    Strict(StrictDeliveries),
}

/// Waits briefly when the shared producer queue is full and this writer has no in-flight
/// records of its own to wait on.
pub(super) fn wait_queue_full() {
    thread::sleep(QUEUE_FULL_WAIT);
    // A full local queue is not a broker throttle signal.
    Metrics::retry_wait_msecs(METRICS)
        .inc_by(i64::try_from(QUEUE_FULL_WAIT.as_millis()).unwrap_or(i64::MAX));
}

/// Formats an asynchronous broker delivery error in strict mode.
pub(super) fn strict_async_failed(
    target: &Target,
    routed: bool,
    code: RDKafkaErrorCode,
) -> beam::Error {
    let error = KafkaError::MessageProduction(code);
    if routed {
        beam::Error::msg(format!("A write to Kafka failed: {error}"))
    } else {
        send_failed(&target.topic, &error)
    }
}

/// Waits for the oldest record. A record that Kafka rejects goes to `rejected`.
pub(super) fn wait_for_oldest<E: Encoder, D: RecordTopic>(
    pending: &mut Pending<E::Element, D>,
    target: &Target,
    encoder: &E,
    written: &mut Written,
    rejected: &mut Vec<Row>,
) -> beam::Result {
    match pending.pop_answered(true) {
        Some((in_flight, result)) => {
            handle_result(target, encoder, in_flight, result, written, rejected)
        }
        None => Ok(()),
    }
}

/// Handles the answer of Kafka for a record. A record that Kafka rejects goes to `rejected`.
/// Another failure fails the bundle.
pub(super) fn handle_result<E: Encoder, D: RecordTopic>(
    target: &Target,
    encoder: &E,
    in_flight: InFlight<E::Element, D>,
    result: Delivery,
    written: &mut Written,
    rejected: &mut Vec<Row>,
) -> beam::Result {
    let InFlight {
        element,
        topic,
        record_len,
        ..
    } = in_flight;
    match result {
        Delivery::Delivered => {
            written.observe(record_len);
            Ok(())
        }
        Delivery::Pending => Ok(()),
        Delivery::Failed(code) => match KafkaError::MessageProduction(code) {
            error if rejects(target, &topic, &error) => reject(
                target,
                encoder,
                element,
                error.to_string(),
                topic.routed(),
                rejected,
            ),
            error => Err(send_failed(topic.routed().unwrap_or(&target.topic), &error)),
        },
    }
}

/// Whether `error` sends the record of `topic` to the failures instead of failing the bundle.
pub(super) fn rejects(target: &Target, topic: &impl RecordTopic, error: &KafkaError) -> bool {
    is_record_error(error)
        || (topic.routed().is_some()
            && target.destination_errors == DestinationErrors::ToFailures
            && is_topic_error(error))
}

/// Adds the failure row of `element` to `rejected`: the element, as the encoder gives it,
/// `message`, and the `destination` topic of a routed write.
pub(super) fn reject<E: Encoder>(
    target: &Target,
    encoder: &E,
    element: E::Element,
    message: String,
    destination: Option<&str>,
    rejected: &mut Vec<Row>,
) -> beam::Result {
    let failed = encoder
        .failed_value(element)
        .map_err(|e: CodecError| beam::Error::msg(format!("{message}, and then: {e}")))?;
    let message = Some(FieldValue::String(message));
    let values = match destination {
        Some(topic) => vec![failed, message, Some(FieldValue::String(topic.to_string()))],
        None => vec![failed, message],
    };
    rejected.push(Row::new(Arc::clone(&target.errors), values)?);
    Ok(())
}

/// Whether Kafka rejects the record itself, so that another attempt fails too.
fn is_record_error(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::MessageSizeTooLarge
                | RDKafkaErrorCode::InvalidMessageSize
                | RDKafkaErrorCode::InvalidMessage
                | RDKafkaErrorCode::InvalidRecord
        )
    )
}

/// Whether Kafka rejects the topic of the record for good: a retry does not help.
fn is_topic_error(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::UnknownTopicOrPartition
                | RDKafkaErrorCode::UnknownTopic
                | RDKafkaErrorCode::TopicAuthorizationFailed
                | RDKafkaErrorCode::InvalidTopic
        )
    )
}

pub(super) fn send_failed(topic: &str, error: &KafkaError) -> beam::Error {
    beam::Error::msg(format!("A write to Kafka topic '{topic}' failed: {error}"))
}
