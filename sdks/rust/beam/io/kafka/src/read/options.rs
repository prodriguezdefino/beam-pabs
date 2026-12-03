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

//! Configuration options and policies for reading a Kafka topic.

use std::fmt;
use std::num::NonZeroU32;
use std::str::FromStr;
use std::time::Duration;

use beam::transforms::DEFAULT_FINALIZER_EXPIRY;
use beam::transforms::display_data::DisplayDataBuilder;

use super::reader::{MAX_IDLE_PER_CALL, MAX_READ_CALL};
use crate::client::{
    Auth, Connection, DEFAULT_FETCH_WAIT_MS, MAX_CONSUMERS, auto_consumer_pool_size, cpus,
};

/// The default of the librdkafka consumer property `fetch.wait.max.ms`.
const DEFAULT_FETCH_WAIT: Duration = Duration::from_millis(DEFAULT_FETCH_WAIT_MS);

/// The fetch wait of the consumers of `connection`: its `fetch.wait.max.ms`, or the default.
pub(super) fn fetch_wait(connection: &Connection) -> Duration {
    connection
        .properties
        .get("fetch.wait.max.ms")
        .and_then(|millis| millis.trim().parse().ok())
        .map_or(DEFAULT_FETCH_WAIT, Duration::from_millis)
}

/// Where a partition starts when the consumer group has no committed offset for it, or when
/// the read has no consumer group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StartOffset {
    /// The first record that the partition holds.
    Earliest,
    /// The offset after the last record, so the read gets only new records.
    #[default]
    Latest,
    /// No start: the read fails for a partition with no committed offset.
    Committed,
}

impl fmt::Display for StartOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Earliest => "earliest",
            Self::Latest => "latest",
            Self::Committed => "none",
        })
    }
}

impl FromStr for StartOffset {
    type Err = beam::Error;

    /// Parses the values of the Kafka property `auto.offset.reset`, in any case.
    fn from_str(name: &str) -> beam::Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "earliest" => Ok(Self::Earliest),
            "latest" => Ok(Self::Latest),
            "none" => Ok(Self::Committed),
            _ => Err(beam::Error::msg(format!(
                "Unknown start offset '{name}': expected earliest, latest or none"
            ))),
        }
    }
}

/// The number of consumers that a worker process uses to read the partitions of one read.
///
/// A partition keeps one consumer for the life of the process, and a new partition gets the
/// consumer with the fewest partitions. Each consumer fetches its partitions in its own
/// requests, so more consumers give each partition a larger part of a fetch. Each consumer
/// also has its own librdkafka threads, broker connections and prefetch queues
/// (`queued.max.messages.kbytes` for each partition). Two reads never share a consumer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConsumerPool {
    /// Sized from the worker CPUs, clamped to `1..=[MAX_CONSUMERS]`.
    #[default]
    Auto,
    /// This number of consumers.
    Size(PoolSize),
}

impl ConsumerPool {
    /// The most consumers of one read in a worker process.
    pub fn size(self) -> usize {
        match self {
            Self::Auto => auto_consumer_pool_size(cpus()),
            Self::Size(size) => size.get(),
        }
    }
}

/// A number of consumers from 1 to [`MAX_CONSUMERS`]. Build it with [`TryFrom`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolSize(u8);

impl PoolSize {
    /// The number of consumers.
    pub fn get(self) -> usize {
        usize::from(self.0)
    }
}

impl TryFrom<usize> for PoolSize {
    type Error = beam::Error;

    /// Fails if `size` is 0 or larger than [`MAX_CONSUMERS`].
    fn try_from(size: usize) -> beam::Result<Self> {
        u8::try_from(size)
            .ok()
            .filter(|_| (1..=MAX_CONSUMERS).contains(&size))
            .map(Self)
            .ok_or_else(|| {
                beam::Error::msg(format!(
                    "Set a consumer pool of 1 to {MAX_CONSUMERS} consumers, not {size}"
                ))
            })
    }
}

/// How a read spreads its records over the workers after the reader.
///
/// A Reshuffle after the reader breaks the fusion of the reader with the next steps. Use it
/// when the topic has fewer partitions than the workers that process its records. Each
/// record keeps its timestamp.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Redistribute {
    /// No step after the reader: a record stays on the worker that read its partition.
    #[default]
    Off,
    /// A Reshuffle with a random key for each record.
    Random,
    /// A Reshuffle over this number of keys. Fewer keys give larger groups, so the runner
    /// keeps less state for each key.
    Keys(NonZeroU32),
}

impl fmt::Display for Redistribute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Off => f.write_str("off"),
            Self::Random => f.write_str("random"),
            Self::Keys(keys) => write!(f, "keys({})", keys.get()),
        }
    }
}

/// How a read assigns each element timestamp and moves the partition watermark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampPolicy {
    /// Uses the record timestamp and holds the watermark behind by `max_delay`.
    ///
    /// A record with no timestamp uses the worker wall clock. A record whose timestamp is up
    /// to `max_delay` earlier than the largest timestamp seen stays on time.
    CreateTime {
        /// Maximum out-of-order delay allowed before the watermark passes a record.
        max_delay: Duration,
    },
    /// Uses the broker log-append timestamp (`LogAppendTime`).
    ///
    /// Fails if a record carries another timestamp type, such as `CreateTime` on a topic
    /// without `message.timestamp.type=LogAppendTime`.
    LogAppendTime,
    /// Uses the worker wall clock when the reader emits each record.
    ProcessingTime,
}

impl Default for TimestampPolicy {
    fn default() -> Self {
        Self::CreateTime {
            max_delay: Duration::ZERO,
        }
    }
}

impl fmt::Display for TimestampPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateTime { max_delay } if max_delay.is_zero() => f.write_str("create_time"),
            Self::CreateTime { max_delay } => write!(f, "create_time(max_delay={max_delay:?})"),
            Self::LogAppendTime => f.write_str("log_append_time"),
            Self::ProcessingTime => f.write_str("processing_time"),
        }
    }
}

/// The cluster and the topic of a read, and how it reads them.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadOptions {
    pub(crate) connection: Connection,
    pub(crate) topic: String,
    pub(crate) start_offset: StartOffset,
    pub(crate) max_read_time: Option<Duration>,
    pub(crate) commit_expiry: Duration,
    pub(crate) max_read_time_per_call: Duration,
    pub(crate) max_idle_per_call: Duration,
    pub(crate) consumer_pool: ConsumerPool,
    pub(crate) reshuffle_partitions: bool,
    pub(crate) redistribute: Redistribute,
    pub(crate) timestamp_policy: TimestampPolicy,
    pub(crate) partition_discovery_interval: Option<Duration>,
}

impl ReadOptions {
    pub fn new(bootstrap_servers: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            connection: Connection::new(bootstrap_servers),
            topic: topic.into(),
            start_offset: StartOffset::default(),
            max_read_time: None,
            commit_expiry: DEFAULT_FINALIZER_EXPIRY,
            max_read_time_per_call: MAX_READ_CALL,
            max_idle_per_call: MAX_IDLE_PER_CALL,
            consumer_pool: ConsumerPool::default(),
            reshuffle_partitions: false,
            redistribute: Redistribute::Off,
            timestamp_policy: TimestampPolicy::default(),
            partition_discovery_interval: None,
        }
    }

    /// Returns the cluster connection.
    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    /// Returns the topic name.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Returns where a partition with no committed offset starts.
    pub fn start_offset(&self) -> StartOffset {
        self.start_offset
    }

    /// Returns the time after which the read stops, or `None` for an unbounded read.
    pub fn max_read_time(&self) -> Option<Duration> {
        self.max_read_time
    }

    /// Returns the time after a bundle during which its offset commit can run.
    pub fn commit_expiry(&self) -> Duration {
        self.commit_expiry
    }

    /// Returns the longest time that one call reads a partition.
    pub fn max_read_time_per_call(&self) -> Duration {
        self.max_read_time_per_call
    }

    /// Returns the longest time that one call waits for the next record.
    pub fn max_idle_per_call(&self) -> Duration {
        self.max_idle_per_call
    }

    /// Returns the consumer pool configuration.
    pub fn consumer_pool(&self) -> ConsumerPool {
        self.consumer_pool
    }

    /// Returns whether a Reshuffle spreads the partitions before the reader.
    pub fn reshuffle_partitions(&self) -> bool {
        self.reshuffle_partitions
    }

    /// Returns how the read spreads its records after the reader.
    pub fn redistribute(&self) -> Redistribute {
        self.redistribute
    }

    /// Returns how the read assigns element timestamps and moves partition watermarks.
    pub fn timestamp_policy(&self) -> TimestampPolicy {
        self.timestamp_policy
    }

    /// Returns the interval at which an unbounded read polls for newly added partitions, or
    /// `None` if partitions are discovered only once at startup.
    pub fn partition_discovery_interval(&self) -> Option<Duration> {
        self.partition_discovery_interval
    }

    pub fn with_start_offset(mut self, start_offset: StartOffset) -> Self {
        self.start_offset = start_offset;
        self
    }

    /// Sets the librdkafka consumer properties. A `group.id` makes the read commit offsets.
    /// They replace the consumer defaults `enable.auto.commit=false`,
    /// `enable.auto.offset.store=false`, `auto.offset.reset=earliest` and
    /// `enable.partition.eof=true` and `fetch.queue.backoff.ms=50` when they set the same
    /// names. Without the end-of-partition event, an idle partition with no record moves its
    /// watermark only after a broker request, at most once in 10 seconds. If you set
    /// `fetch.min.bytes` above `1`, keep `fetch.wait.max.ms` well below
    /// [`with_max_idle_per_call`](Self::with_max_idle_per_call) (1 second by default).
    ///
    /// `auto.offset.reset` does not choose where the read starts; see
    /// [`with_start_offset`](Self::with_start_offset). It applies only when the start offset of
    /// a partition, or a later fetch position, is out of the range of the partition: for
    /// example when retention deleted the committed offset, or records that the read did not
    /// reach yet. With the default `earliest`, the read continues at the first record that the
    /// partition still has. With `latest`, it also skips every record up to the end of the
    /// partition. When the log of the partition was truncated, or the topic was created again,
    /// the reset gives offsets at or before the claimed ones. The read then fails its bundle
    /// with an error that names the partition and the offsets, and the runner retries the
    /// bundle until someone starts the read again from a new start offset. The read claims
    /// each offset at most once, so on a runner with exactly-once processing no record is
    /// processed twice because of a reset. After deleted records, only the deleted offsets are
    /// missing.
    pub fn with_consumer_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.connection.properties.extend(properties);
        self
    }

    /// Authenticates with Google Application Default Credentials, for Google Cloud Managed
    /// Service for Apache Kafka. See [`Auth::GoogleAdc`].
    pub fn with_google_auth(mut self) -> Self {
        self.connection.auth = Auth::GoogleAdc;
        self
    }

    /// Stops the read `max_read_time` after it lists the partitions, so the output is bounded.
    pub fn with_max_read_time(mut self, max_read_time: Duration) -> Self {
        self.max_read_time = Some(max_read_time);
        self
    }

    /// Sets the longest time that one call of the reader reads a partition. The default is
    /// 5 seconds. After this time the reader checkpoints, so the runner commits the bundle
    /// and the read commits its offsets. A shorter time makes more and smaller bundles: if the
    /// runner rejects a bundle, it reads fewer records again, so the write after the read
    /// writes fewer duplicates. A longer time makes fewer bundles, with less cost for each
    /// record.
    ///
    /// The runner moves the output watermark forward only when it commits a bundle. So the
    /// data freshness and the system latency of the job are at least this time, and a step
    /// after the read that uses windows or groups waits for this time. The records go through
    /// the steps that fuse with the read as soon as the read gets them. A longer time gives
    /// fewer starts of a new call, so fewer records wait at the start of a call.
    ///
    /// On Dataflow Runner v2, stages that emit across a stage boundary (for example with
    /// [`with_redistribute`](Self::with_redistribute) or a downstream `GroupByKey`) also
    /// checkpoint at `sdf_checkpoint_after_output_bytes` (5 MiB by default) and
    /// `sdf_checkpoint_after_duration` (5 seconds by default). Raise them with
    /// `--dataflow_service_options` on high-throughput single partitions when downstream
    /// latency allows larger bundles.
    pub fn with_max_read_time_per_call(mut self, max_read_time_per_call: Duration) -> Self {
        self.max_read_time_per_call = max_read_time_per_call;
        self
    }

    /// Sets the longest time that one call of the reader waits for the next record. The
    /// default is 1 second. A partition with no record for this time ends the call, and the
    /// read resumes it in a new call. A short gap between two batches of records then does
    /// not end the call. Each new call costs a resume of the read, so a longer time gives
    /// fewer calls. An idle partition holds its thread for this time, and its watermark moves
    /// only at the end of such a call (see the module documentation).
    pub fn with_max_idle_per_call(mut self, max_idle_per_call: Duration) -> Self {
        self.max_idle_per_call = max_idle_per_call;
        self
    }

    /// Sets the number of consumers of a worker process. The default is [`ConsumerPool::Auto`]:
    /// sized from the worker CPUs, at most [`MAX_CONSUMERS`].
    pub fn with_consumer_pool(mut self, consumer_pool: ConsumerPool) -> Self {
        self.consumer_pool = consumer_pool;
        self
    }

    /// Sets how long after a bundle its offset commit can still run. A commit that the runner
    /// confirms later is dropped, and a later bundle commits a later offset.
    pub fn with_commit_expiry(mut self, commit_expiry: Duration) -> Self {
        self.commit_expiry = commit_expiry;
        self
    }

    /// Sets whether a Reshuffle spreads the partitions over the workers before the reader.
    /// The default is no Reshuffle. The Reshuffle moves only the list of partitions, not the
    /// records.
    ///
    /// Only a bounded read accepts it, so also set
    /// [`with_max_read_time`](Self::with_max_read_time). Use it on a batch runner that does
    /// not spread the input of a splittable DoFn over its workers. Such a runner reads all
    /// partitions in one task, and the partitions that start after the stop time read no
    /// record. An unbounded read does not accept it.
    pub fn with_reshuffle_partitions(mut self, reshuffle_partitions: bool) -> Self {
        self.reshuffle_partitions = reshuffle_partitions;
        self
    }

    /// Sets how the read spreads its records over the workers after the reader. The default
    /// is [`Redistribute::Off`].
    pub fn with_redistribute(mut self, redistribute: Redistribute) -> Self {
        self.redistribute = redistribute;
        self
    }

    /// Sets how the read assigns element timestamps and moves partition watermarks. The
    /// default is [`TimestampPolicy::CreateTime`] with `max_delay` set to zero.
    pub fn with_timestamp_policy(mut self, timestamp_policy: TimestampPolicy) -> Self {
        self.timestamp_policy = timestamp_policy;
        self
    }

    /// Polls broker metadata every `interval` on an unbounded read to discover and read
    /// partitions added after the pipeline starts.
    ///
    /// Initial partitions start at their committed offset or [`StartOffset`]. Newly added
    /// partitions start at their committed offset or [`StartOffset::Earliest`] so records
    /// written before discovery are not skipped. Bounded reads with
    /// [`with_max_read_time`](Self::with_max_read_time) reject this option.
    pub fn with_partition_discovery_interval(mut self, interval: Duration) -> Self {
        self.partition_discovery_interval = Some(interval);
        self
    }

    /// Fails if the connection is not valid, the topic is empty, any duration option is zero,
    /// an unbounded read reshuffles its partitions, or a bounded read enables dynamic
    /// partition discovery.
    pub fn validate(&self) -> beam::Result {
        self.connection.validate()?;
        if self.topic.trim().is_empty() {
            return Err(beam::Error::msg("Set the topic"));
        }
        if self.max_read_time == Some(Duration::ZERO) {
            return Err(beam::Error::msg("Set a max read time larger than zero"));
        }
        if self.max_read_time_per_call == Duration::ZERO {
            return Err(beam::Error::msg(
                "Set a max read time per call larger than zero",
            ));
        }
        if self.max_idle_per_call == Duration::ZERO {
            return Err(beam::Error::msg(
                "Set a max idle time per call larger than zero",
            ));
        }
        if self.max_read_time.is_none() && self.reshuffle_partitions {
            return Err(beam::Error::msg(
                "Set a max read time to reshuffle the partitions: only a bounded read \
                 reshuffles them",
            ));
        }
        if let Some(interval) = self.partition_discovery_interval {
            if interval.is_zero() {
                return Err(beam::Error::msg(
                    "Set a partition discovery interval larger than zero",
                ));
            }
            if self.max_read_time.is_some() {
                return Err(beam::Error::msg(
                    "Cannot discover new partitions on a bounded read: omit max read time or \
                     partition discovery interval",
                ));
            }
        }
        Ok(())
    }

    /// Returns warnings for consumer settings that conflict with bundle-finalizer offset
    /// commits or partition discovery.
    #[doc(hidden)]
    pub fn safety_warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        let props = &self.connection.properties;
        if props
            .get("enable.auto.commit")
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
        {
            warnings.push(format!(
                "Kafka read on topic '{}' sets enable.auto.commit=true, which commits offsets \
                 before bundles finalize and can lose records on retry",
                self.topic
            ));
        }
        if props
            .get("enable.auto.offset.store")
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
        {
            warnings.push(format!(
                "Kafka read on topic '{}' sets enable.auto.offset.store=true, which can advance \
                 stored offsets before bundle commit",
                self.topic
            ));
        }
        if props.contains_key("auto.offset.reset") {
            warnings.push(format!(
                "Kafka read on topic '{}' sets auto.offset.reset in consumer properties; the \
                 connector ignores it and uses ReadOptions::with_start_offset",
                self.topic
            ));
        }
        if self.start_offset == StartOffset::Committed && self.connection.group_id().is_none() {
            warnings.push(format!(
                "Kafka read on topic '{}' uses StartOffset::Committed without a group.id; \
                 partition discovery fails with no committed offsets",
                self.topic
            ));
        }
        if self.max_read_time.is_some()
            && self.start_offset == StartOffset::Latest
            && self.connection.group_id().is_none()
        {
            warnings.push(format!(
                "Kafka read on topic '{}' is bounded and starts at StartOffset::Latest without a \
                 group.id; it reads only records produced during max_read_time",
                self.topic
            ));
        }
        warnings
    }

    pub(super) fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text("bootstrap_servers", &self.connection.bootstrap_servers);
        builder.add_text("topic", &self.topic);
        builder.add_text("start_offset", self.start_offset.to_string());
        if let Some(duration) = self.max_read_time {
            builder.add_text("max_read_time", format!("{duration:?}"));
        }
        builder.add_text("redistribute", self.redistribute.to_string());
        builder.add_text("timestamp_policy", self.timestamp_policy.to_string());
        if let Some(interval) = self.partition_discovery_interval {
            builder.add_text("partition_discovery_interval", format!("{interval:?}"));
        }
        if let Some(group_id) = self.connection.group_id() {
            builder.add_text("group_id", group_id);
        }
    }
}
