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

//! The splittable DoFn that lists the partitions of a topic and resolves where each one
//! starts, either once at startup or on a polling interval.

use std::collections::HashMap;
use std::time::Duration;

use beam::Instant;
use beam::coders::{Coder, CoderError, CoderRegistry, Context, DefaultCoder, URN_KV};
use beam::transforms::ProcessContext;
use beam::transforms::sdf::{ProcessContinuation, RestrictionTracker, SplittableDoFn};
use beam::values::IsBounded;
use rdkafka::consumer::Consumer;
use rdkafka::{Offset, TopicPartitionList};

use super::StartOffset;
use super::watch::{
    PartitionWatchRestriction, PartitionWatchTracker, new_partitions, start_offset_for_poll,
};
use crate::client::{self, Connection, KafkaConsumer, broker_call};

/// The longest wait for each metadata, committed offset and watermark request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// One partition of a topic, the offset where its read starts, and the time when a bounded
/// read stops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionStart {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub stop_at: Option<Instant>,
}

/// Wire format: a KV of `(topic, partition)` and `(offset, stop_at)`, with `stop_at` in
/// milliseconds and nullable.
#[derive(Clone, Copy, Debug, Default)]
pub struct PartitionStartCoder;

impl Coder<PartitionStart> for PartitionStartCoder {
    fn urn(&self) -> &'static str {
        URN_KV
    }

    fn encode(
        &self,
        value: &PartitionStart,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        value.encode_element(writer)
    }

    fn decode(&self, reader: &mut &[u8], _context: Context) -> Result<PartitionStart, CoderError> {
        PartitionStart::decode_element(reader)
    }
}

impl DefaultCoder for PartitionStart {
    type Coder = PartitionStartCoder;

    fn coder() -> Self::Coder {
        PartitionStartCoder
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        // A KV writes its key and then its value, so the fields go out one by one.
        self.topic.encode_element(writer)?;
        self.partition.encode_element(writer)?;
        (self.offset, self.stop_at.map(Instant::as_millis)).encode_element(writer)
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        let (topic, partition) = <(String, i32)>::decode_element(reader)?;
        let (offset, stop_at) = <(i64, Option<i64>)>::decode_element(reader)?;
        Ok(Self {
            topic,
            partition,
            offset,
            stop_at: stop_at.map(Instant::from_millis),
        })
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        <((String, i32), (i64, Option<i64>))>::register_coder(registry)
    }
}

/// Emits one [`PartitionStart`] for each partition of the topic.
///
/// With `interval == None`, lists partitions once and finishes as a bounded SDF. With
/// `interval == Some(d)`, polls broker metadata every `d` as an unbounded SDF and emits only
/// newly added partitions starting from their committed offset or [`StartOffset::Earliest`].
pub(super) struct DiscoverPartitionsFn {
    connection: Connection,
    topic: String,
    start_offset: StartOffset,
    max_read_time: Option<Duration>,
    interval: Option<Duration>,
    consumer: Option<KafkaConsumer>,
}

impl DiscoverPartitionsFn {
    pub(super) fn new(
        connection: Connection,
        topic: String,
        start_offset: StartOffset,
        max_read_time: Option<Duration>,
        interval: Option<Duration>,
    ) -> Self {
        Self {
            connection,
            topic,
            start_offset,
            max_read_time,
            interval,
            consumer: None,
        }
    }

    fn list_partitions(&self, consumer: &KafkaConsumer) -> beam::Result<Vec<i32>> {
        let topic = self.topic.as_str();
        let metadata = broker_call(&self.connection, topic, "Metadata", || {
            consumer.fetch_metadata(Some(topic), REQUEST_TIMEOUT)
        })
        .map_err(|e| failed(topic, "list the partitions", &e))?;
        let partitions: Vec<i32> = metadata
            .topics()
            .iter()
            .filter(|t| t.name() == topic && t.error().is_none())
            .flat_map(|t| t.partitions().iter().map(|p| p.id()))
            .collect();
        if partitions.is_empty() {
            return Err(beam::Error::msg(format!(
                "Kafka topic '{topic}' does not exist or has no partitions"
            )));
        }
        Ok(partitions)
    }

    pub(super) fn starts(
        &self,
        consumer: &KafkaConsumer,
        partitions: &[i32],
        start_offset: StartOffset,
    ) -> beam::Result<Vec<(i32, i64)>> {
        if partitions.is_empty() {
            return Ok(Vec::new());
        }
        let committed = self.committed(consumer, partitions)?;
        partitions
            .iter()
            .copied()
            .map(|partition| {
                let offset = match committed.get(&partition) {
                    Some(offset) => *offset,
                    None => self.reset(consumer, partition, start_offset)?,
                };
                Ok((partition, offset))
            })
            .collect()
    }

    /// The committed offset of each partition that has one. Empty with no consumer group.
    fn committed(
        &self,
        consumer: &KafkaConsumer,
        partitions: &[i32],
    ) -> beam::Result<HashMap<i32, i64>> {
        if self.connection.group_id().is_none() {
            return Ok(HashMap::new());
        }
        let topic = self.topic.as_str();
        let mut list = TopicPartitionList::new();
        partitions.iter().for_each(|partition| {
            list.add_partition(topic, *partition);
        });
        let committed = broker_call(&self.connection, topic, "OffsetFetch", || {
            consumer.committed_offsets(list, REQUEST_TIMEOUT)
        })
        .map_err(|e| failed(topic, "read the committed offsets", &e))?;
        Ok(committed
            .elements_for_topic(topic)
            .iter()
            .filter_map(|element| match element.offset() {
                Offset::Offset(offset) => Some((element.partition(), offset)),
                _ => None,
            })
            .collect())
    }

    /// The start of a partition with no committed offset.
    fn reset(
        &self,
        consumer: &KafkaConsumer,
        partition: i32,
        start_offset: StartOffset,
    ) -> beam::Result<i64> {
        let topic = self.topic.as_str();
        let watermarks = || {
            broker_call(&self.connection, topic, "ListOffsets", || {
                consumer.fetch_watermarks(topic, partition, REQUEST_TIMEOUT)
            })
            .map_err(|e| failed(topic, "read the offsets of a partition", &e))
        };
        match start_offset {
            StartOffset::Earliest => watermarks().map(|(low, _)| low),
            StartOffset::Latest => watermarks().map(|(_, high)| high),
            StartOffset::Committed => Err(beam::Error::msg(format!(
                "Partition {partition} of Kafka topic '{topic}' has no committed offset, and the \
                 start offset is none"
            ))),
        }
    }
    fn discover_once(
        &self,
        tracker: &PartitionWatchTracker,
        ctx: &mut ProcessContext<'_, PartitionStart>,
    ) -> beam::Result<ProcessContinuation> {
        let consumer = client::consumer(&self.connection)?;
        let stop_at = self.max_read_time.map(|time| Instant::now() + time);
        let partitions = self.list_partitions(&consumer)?;
        let starts = self.starts(&consumer, &partitions, self.start_offset)?;
        for (partition, offset) in starts {
            if !tracker.try_claim(&partition) {
                return Ok(ProcessContinuation::Stop);
            }
            ctx.emit(PartitionStart {
                topic: self.topic.clone(),
                partition,
                offset,
                stop_at,
            })?;
        }
        tracker.finish();
        Ok(ProcessContinuation::Stop)
    }

    fn poll_new_partitions(
        &mut self,
        interval: Duration,
        tracker: &PartitionWatchTracker,
        ctx: &mut ProcessContext<'_, PartitionStart>,
    ) -> beam::Result<ProcessContinuation> {
        if self.consumer.is_none() {
            self.consumer = Some(client::consumer(&self.connection)?);
        }
        let Some(consumer) = self.consumer.as_ref() else {
            return Ok(ProcessContinuation::Stop);
        };
        let seen = tracker.seen();
        let initial_poll = seen.is_empty();
        let all = self.list_partitions(consumer)?;
        let added = new_partitions(&all, &seen);
        let start_offset = start_offset_for_poll(self.start_offset, initial_poll);
        let starts = self.starts(consumer, &added, start_offset)?;
        let timestamp = Instant::now().max(tracker.watermark());
        for (partition, offset) in starts {
            if !tracker.try_claim(&partition) {
                return Ok(ProcessContinuation::Stop);
            }
            ctx.output(PartitionStart {
                topic: self.topic.clone(),
                partition,
                offset,
                stop_at: None,
            })
            .at(timestamp)
            .emit()?;
        }
        if tracker.was_checkpointed() {
            return Ok(ProcessContinuation::Stop);
        }
        tracker.advance_watermark(timestamp);
        Ok(ProcessContinuation::ResumeAfter(interval))
    }
}

impl Clone for DiscoverPartitionsFn {
    fn clone(&self) -> Self {
        Self {
            connection: self.connection.clone(),
            topic: self.topic.clone(),
            start_offset: self.start_offset,
            max_read_time: self.max_read_time,
            interval: self.interval,
            consumer: None,
        }
    }
}

fn failed(topic: &str, action: &str, error: &rdkafka::error::KafkaError) -> beam::Error {
    beam::Error::msg(format!("Cannot {action} of Kafka topic '{topic}': {error}"))
}

impl SplittableDoFn for DiscoverPartitionsFn {
    type In = Vec<u8>;
    type Out = PartitionStart;
    type Restriction = PartitionWatchRestriction;
    type Tracker = PartitionWatchTracker;

    fn boundedness(&self) -> IsBounded {
        if self.interval.is_some() {
            IsBounded::Unbounded
        } else {
            IsBounded::Bounded
        }
    }

    fn initial_restriction(&self, _element: &Vec<u8>) -> beam::Result<PartitionWatchRestriction> {
        Ok(PartitionWatchRestriction::empty())
    }

    fn restriction_size(
        &self,
        _element: &Vec<u8>,
        _restriction: &PartitionWatchRestriction,
    ) -> f64 {
        1.0
    }

    fn create_tracker(&self, restriction: &PartitionWatchRestriction) -> PartitionWatchTracker {
        PartitionWatchTracker::new(restriction.clone(), self.boundedness())
    }

    fn process_element(
        &mut self,
        _impulse: Vec<u8>,
        tracker: &PartitionWatchTracker,
        ctx: &mut ProcessContext<'_, PartitionStart>,
    ) -> beam::Result<ProcessContinuation> {
        match self.interval {
            Some(interval) => self.poll_new_partitions(interval, tracker, ctx),
            None => self.discover_once(tracker, ctx),
        }
    }

    fn teardown(&mut self) -> beam::Result {
        self.consumer = None;
        Ok(())
    }
}
