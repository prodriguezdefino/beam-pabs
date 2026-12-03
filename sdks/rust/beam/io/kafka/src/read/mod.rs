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

//! Reads the records of a Kafka topic.
//!
//! [`Read`] emits each record as an element of its [`Decoder`]: by default the value as it is
//! ([`Raw`]), or a codec of [`codec`](super::codec), or a decoder of its own.
//! One splittable DoFn lists the partitions of the topic and resolves the offset where each one
//! starts:
//! the committed offset of the consumer group, or the [`StartOffset`]. A splittable DoFn reads
//! each partition, and the runner spreads the partitions across workers. The restriction of
//! a partition is `[offset, i64::MAX)`, so the read has no end. With
//! [`ReadOptions::with_max_read_time`] the read stops after that time and is bounded. A
//! bounded read can also reshuffle the partitions before it reads them, see
//! [`ReadOptions::with_reshuffle_partitions`]. A read can spread its records over the
//! workers after the reader, see [`ReadOptions::with_redistribute`].
//!
//! The output timestamp and partition watermark follow [`TimestampPolicy`]. By default
//! (`TimestampPolicy::CreateTime { max_delay: Duration::ZERO }`), each element gets its
//! record timestamp and the watermark moves to the largest timestamp seen. Set a non-zero
//! `max_delay` to hold the watermark behind so out-of-order records stay on time.
//! [`TimestampPolicy::LogAppendTime`] uses the broker append timestamp, and
//! [`TimestampPolicy::ProcessingTime`] uses the worker wall clock. When an idle call has read
//! every record of the partition, the watermark moves to the wall clock less the fetch wait
//! of the consumer (`fetch.wait.max.ms`, 500 ms by default) and any `max_delay`. The reader
//! knows that it has every record from the cached high watermark of librdkafka, once a record
//! or the end-of-partition event proved a fetch response for the assignment.
//!
//! By default, the read lists the partitions of the topic once at startup. Set
//! [`ReadOptions::with_partition_discovery_interval`] on an unbounded read to poll broker
//! metadata on that interval and start reading newly added partitions from their earliest
//! available offset.
//!
//! # Metrics
//!
//! In namespace `kafka`, the reader counts `new_assignments`, `bytes_read`, and
//! `elements_read`. `new_assignments` counts calls that assign a partition again instead of
//! taking a parked assignment. A new assignment seeks, waits for a first fetch, and can wait
//! up to 2 seconds for its first record. A value that grows with the calls shows that parked
//! assignments are not reused. `bytes_read` and `elements_read` count the key and value bytes
//! and the records that the read consumed. The reader also records per-call distributions:
//! `poll_wait_ms`, `process_ms`, `bytes_per_bundle`, `records_per_bundle`, and
//! `bundle_gap_ms` (when a call reuses a parked assignment). Each call also records the
//! bootstrap servers and topic in `Lineage::sources()`.
//!
//! With a `group.id` in the consumer properties, the read commits the offset after the last
//! record of each bundle when the runner has committed the bundle. Only a later offset is
//! committed, so the committed offset of a partition never moves back. The read does not need
//! the commits: a restarted pipeline uses them as its start offsets.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use beam::prelude::*;
//! use beam_io_kafka::codec::Utf8;
//! use beam_io_kafka::{Read, ReadOptions, StartOffset};
//!
//! let p = Pipeline::new();
//! let lines = p.apply(
//!     "ReadEvents",
//!     Read::new(
//!         ReadOptions::new("broker-1:9092", "events")
//!             .with_start_offset(StartOffset::Earliest)
//!             .with_consumer_properties([("group.id".to_string(), "events-reader".to_string())])
//!             .with_max_read_time(Duration::from_secs(60)),
//!     )
//!     .with_decoder(Utf8),
//! );
//! ```

#[doc(hidden)]
pub mod call;
#[doc(hidden)]
pub mod commits;
mod discover;
mod fetch;
mod options;
mod output;
#[doc(hidden)]
pub mod parking;
mod reader;
#[doc(hidden)]
pub mod restriction;
#[doc(hidden)]
pub mod watch;

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::pipeline::Pipeline;
use beam::schema::Row;
use beam::transforms::display_data::DisplayDataBuilder;
use beam::transforms::sdf::SplittableParDo;
use beam::transforms::{Impulse, Outputs, PTransform, Reshuffle, TryPTransform, WithFailures};
use beam::values::{PBegin, PCollection};
use tracing::warn;

use super::client::ReadId;
use super::codec::{Decoder, Raw};
use super::read_failure_schema;
use discover::DiscoverPartitionsFn;
pub use discover::PartitionStart;
use options::fetch_wait;
pub use options::{
    ConsumerPool, PoolSize, ReadOptions, Redistribute, StartOffset, TimestampPolicy,
};
use output::{Failures, Finalize, OutputMode, Strict};
use reader::{ReadPartitionFn, Source};

/// Adds the Reshuffle of `redistribute` after `elements`.
fn redistribute<T: DefaultCoder>(
    elements: PCollection<T>,
    redistribute: Redistribute,
) -> PCollection<T> {
    match redistribute {
        Redistribute::Off => elements,
        Redistribute::Random => elements.apply("Redistribute", Reshuffle::new()),
        Redistribute::Keys(keys) => elements.apply(
            "Redistribute",
            Reshuffle::new().with_num_buckets(keys.get()),
        ),
    }
}

/// Reads the records of a Kafka topic, as the elements of a [`Decoder`]: by default the
/// record values as they are ([`Raw`]).
///
/// ```no_run
/// use beam::prelude::*;
/// use beam_io_kafka::codec::Json;
/// use beam_io_kafka::{Read, ReadOptions};
///
/// # fn main() -> beam::Result {
/// let p = Pipeline::new();
/// let options = ReadOptions::new("broker-1:9092", "events");
/// let values: PCollection<Vec<u8>> = p.apply("ReadValues", Read::new(options.clone()));
/// let rows: PCollection<Row> = p.apply(
///     "ReadRows",
///     Read::new(options).with_decoder(Json::schema(r#"{"type":"object"}"#)?),
/// );
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Read<D = Raw> {
    options: ReadOptions,
    decoder: D,
}

impl Read<Raw> {
    /// The read of the record values as they are.
    pub fn new(options: ReadOptions) -> Self {
        Self {
            options,
            decoder: Raw,
        }
    }
}

/// The steps of a read up to the discovered partitions, and what the reader needs.
struct Partitions {
    source: Arc<Source>,
    partitions: PCollection<PartitionStart>,
}

impl<D: Decoder + Clone> Read<D> {
    /// The same read, with the elements of `decoder`.
    pub fn with_decoder<D2: Decoder + Clone>(self, decoder: D2) -> Read<D2> {
        Read {
            options: self.options,
            decoder,
        }
    }

    /// The same read, where a record that does not convert goes to
    /// [`failures`](WithFailures::failures) as a row of [`read_failure_schema`], and the
    /// read continues.
    pub fn with_failures(self) -> ReadWithFailures<D> {
        ReadWithFailures { read: self }
    }

    /// Records `error` as a construction error and returns an output with no producer.
    fn invalid(&self, pipeline: &Pipeline, error: beam::Error) -> PCollection<D::Output> {
        let coder_id = D::Element::register_coder(pipeline);
        self.decoder
            .output(pipeline.invalid_construction(error).output(&coder_id))
    }

    /// Reads each partition with the outputs of `M`.
    fn read<M: OutputMode<D::Element>>(
        &self,
        partitions: &Partitions,
    ) -> <M::Out as Outputs>::Collections {
        partitions.partitions.apply(
            "ReadPartitions",
            SplittableParDo::new(ReadPartitionFn::<D, M>::new(
                Arc::clone(&partitions.source),
                Arc::new(self.decoder.clone()),
            )),
        )
    }
}

impl<D: Decoder + Clone> Read<D> {
    fn try_expand_ref(&self, input: &PBegin) -> beam::Result<PCollection<D::Output>> {
        let partitions = expand_partitions(&self.options, &self.decoder, input)?;
        let elements = match partitions.source.connection.group_id() {
            Some(_) => self.read::<Finalize<Strict>>(&partitions),
            None => self.read::<Strict>(&partitions),
        };
        let elements = redistribute(elements, self.options.redistribute);
        Ok(self.decoder.output(elements))
    }
}

impl<D: Decoder + Clone> TryPTransform<PBegin> for Read<D> {
    type Output = PCollection<D::Output>;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.options.populate_display_data(builder);
    }

    /// Fails if the options are not valid. The first record that does not convert fails the
    /// pipeline.
    fn try_expand(self, input: &PBegin) -> beam::Result<PCollection<D::Output>> {
        self.try_expand_ref(input)
    }
}

/// An expansion error is a construction error: [`Pipeline::validate`] returns it, so the
/// pipeline does not run. Use `try_apply` to get the error as a value.
///
/// [`Pipeline::validate`]: beam::pipeline::Pipeline::validate
impl<D: Decoder + Clone> PTransform<PBegin> for Read<D> {
    type Output = PCollection<D::Output>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PBegin) -> PCollection<D::Output> {
        self.try_expand_ref(input)
            .unwrap_or_else(|e| self.invalid(input.pipeline(), e))
    }
}

/// A [`Read`] that sends the records that do not convert to
/// [`failures`](WithFailures::failures). See [`Read::with_failures`].
#[derive(Clone, Debug)]
pub struct ReadWithFailures<D = Raw> {
    read: Read<D>,
}

impl<D: Decoder + Clone> ReadWithFailures<D> {
    fn try_expand_ref(&self, input: &PBegin) -> beam::Result<WithFailures<D::Output, Row>> {
        let read = &self.read;
        let partitions = expand_partitions(&read.options, &read.decoder, input)?;
        let WithFailures { output, failures } = match partitions.source.connection.group_id() {
            Some(_) => read.read::<Finalize<Failures>>(&partitions),
            None => read.read::<Failures>(&partitions),
        };
        let output = redistribute(output, read.options.redistribute);
        Ok(WithFailures {
            output: read.decoder.output(output),
            failures: failures.with_row_schema(&partitions.source.errors),
        })
    }
}

impl<D: Decoder + Clone> TryPTransform<PBegin> for ReadWithFailures<D> {
    type Output = WithFailures<D::Output, Row>;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.read.options.populate_display_data(builder);
    }

    /// Fails if the options are not valid.
    fn try_expand(self, input: &PBegin) -> beam::Result<WithFailures<D::Output, Row>> {
        self.try_expand_ref(input)
    }
}

/// An expansion error is a construction error: [`Pipeline::validate`] returns it, so the
/// pipeline does not run. Use `try_apply` to get the error as a value.
///
/// [`Pipeline::validate`]: beam::pipeline::Pipeline::validate
impl<D: Decoder + Clone> PTransform<PBegin> for ReadWithFailures<D> {
    type Output = WithFailures<D::Output, Row>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PBegin) -> WithFailures<D::Output, Row> {
        self.try_expand_ref(input).unwrap_or_else(|e| {
            let pipeline = input.pipeline();
            let invalid = pipeline.invalid_construction(e);
            let output = self
                .read
                .decoder
                .output(invalid.output(&D::Element::register_coder(pipeline)));
            let failures = invalid.output_with_tag(
                "failures",
                &pipeline.register_row_coder(&read_failure_schema()),
            );
            WithFailures { output, failures }
        })
    }
}

/// Checks `options` and `decoder`, and adds the steps of the read up to the discovered
/// partitions.
fn expand_partitions<D: Decoder>(
    options: &ReadOptions,
    decoder: &D,
    input: &PBegin,
) -> beam::Result<Partitions> {
    let pipeline = input.pipeline();
    options
        .validate()
        .and_then(|()| decoder.validate())
        .map_err(|e| e.context(pipeline.scope_name().unwrap_or_default()))?;
    for warning in options.safety_warnings() {
        warn!("{warning}");
    }
    let ReadOptions {
        connection,
        topic,
        start_offset,
        max_read_time,
        commit_expiry,
        max_read_time_per_call,
        max_idle_per_call,
        consumer_pool,
        reshuffle_partitions,
        redistribute: _,
        timestamp_policy,
        partition_discovery_interval,
    } = options.clone();
    let impulse = pipeline.apply("Impulse", Impulse::new());
    let discovered = impulse.apply(
        "DiscoverPartitions",
        SplittableParDo::new(DiscoverPartitionsFn::new(
            connection.clone(),
            topic.clone(),
            start_offset,
            max_read_time,
            partition_discovery_interval,
        )),
    );
    let partitions = if reshuffle_partitions {
        discovered.apply("Reshuffle", Reshuffle::new())
    } else {
        discovered
    };
    let source = Arc::new(Source {
        read: ReadId::unique(),
        fetch_wait: fetch_wait(&connection),
        connection,
        topic,
        errors: Arc::new(read_failure_schema()),
        bounded: max_read_time.is_some(),
        commit_expiry,
        max_read_time_per_call,
        max_idle_per_call,
        consumer_pool,
        timestamp_policy,
    });
    Ok(Partitions { source, partitions })
}
