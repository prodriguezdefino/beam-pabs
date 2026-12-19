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

//! Output modes, offset commits, and record decoding for one partition reader call.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use beam::coders::DefaultCoder;
use beam::schema::{FieldValue, Row};
use beam::transforms::{Outputs, ProcessContext, WithFinalizer};
use beam::{Error, Instant};
use rdkafka::consumer::Consumer;

use super::call::{Output, RecordTimestamp, record_timestamps};
use super::fetch::{FetchedRecord, RecordHeaders};
use super::reader::Source;
use super::restriction::PartitionTracker;
use crate::client::KafkaConsumer;
use crate::codec::{CodecError, Decoder, RecordRef};

/// What a reader emits for the decoded records of a partition (of type `E`), and how it
/// commits their offsets.
pub(super) trait OutputMode<E>: 'static {
    type Out: Outputs;

    /// The output of a record whose value is `value` and that decoded into `decoded`.
    fn record(
        decoded: Result<E, CodecError>,
        value: Option<&[u8]>,
        source: &Source,
    ) -> beam::Result<Self::Out>;

    /// Commits `commit` when the runner confirms the bundle. Only outputs with a finalizer
    /// commit.
    fn commit(
        _ctx: &ProcessContext<'_, Self::Out>,
        _commit: Commit,
        _expiry: Duration,
    ) -> beam::Result {
        Ok(())
    }
}

/// Emits the elements, and fails the bundle on the first record that does not convert.
pub(super) struct Strict;

impl<E: DefaultCoder> OutputMode<E> for Strict {
    type Out = E;

    fn record(
        decoded: Result<E, CodecError>,
        _value: Option<&[u8]>,
        _source: &Source,
    ) -> beam::Result<E> {
        decoded.map_err(|e| Error::msg(format!("A Kafka record does not convert: {e}")))
    }
}

/// Emits the elements, and sends a record that does not convert to the failure output with
/// its value (empty for a record with no value) and the reason.
pub(super) struct Failures;

impl<E: DefaultCoder> OutputMode<E> for Failures {
    type Out = Result<E, Row>;

    fn record(
        decoded: Result<E, CodecError>,
        value: Option<&[u8]>,
        source: &Source,
    ) -> beam::Result<Result<E, Row>> {
        match decoded {
            Ok(element) => Ok(Ok(element)),
            Err(e) => Row::new(
                Arc::clone(&source.errors),
                vec![
                    Some(FieldValue::Bytes(value.unwrap_or_default().to_vec())),
                    Some(FieldValue::String(e.to_string())),
                ],
            )
            .map(Err)
            .map_err(|e| Error::msg(e.to_string())),
        }
    }
}

/// Emits the outputs of `M` and commits offsets in a bundle finalizer.
pub(super) struct Finalize<M>(PhantomData<M>);

impl<E, M: OutputMode<E>> OutputMode<E> for Finalize<M> {
    type Out = WithFinalizer<M::Out>;

    fn record(
        decoded: Result<E, CodecError>,
        value: Option<&[u8]>,
        source: &Source,
    ) -> beam::Result<Self::Out> {
        M::record(decoded, value, source).map(WithFinalizer)
    }

    fn commit(
        ctx: &ProcessContext<'_, Self::Out>,
        commit: Commit,
        expiry: Duration,
    ) -> beam::Result {
        ctx.finalizer(move || commit.run())
            .with_expiry(expiry)
            .register()
    }
}

/// The offset after the last record of a bundle, to commit for the consumer group.
pub(super) struct Commit {
    pub(super) consumer: Arc<KafkaConsumer>,
    pub(super) topic: String,
    pub(super) partition: i32,
    pub(super) offset: i64,
}

impl Commit {
    fn run(self) -> beam::Result {
        self.consumer.context().commits().commit(
            &self.consumer,
            &self.topic,
            self.partition,
            self.offset,
        )
    }
}

/// The decoder of a read, and the state and buffers that one copy of the reader owns.
pub(super) struct Decoding<D: Decoder> {
    pub(super) decoder: Arc<D>,
    state: D::State,
    /// The value of [`Decoder::decodes_batches`].
    pub(super) batches: bool,
    scratch: Scratch<D::Element>,
}

impl<D: Decoder> Decoding<D> {
    pub(super) fn new(decoder: Arc<D>) -> Self {
        Self {
            batches: decoder.decodes_batches(),
            decoder,
            state: D::State::default(),
            scratch: Scratch::default(),
        }
    }
}

/// The buffers of a batch decode. They are empty between batches, and each batch uses their
/// memory again.
struct Scratch<E> {
    timestamps: Vec<RecordTimestamp>,
    headers: Vec<Result<RecordHeaders<'static>, CodecError>>,
    refs: Vec<RecordRef<'static>>,
    decoded: Vec<Result<E, CodecError>>,
}

impl<E> Default for Scratch<E> {
    fn default() -> Self {
        Self {
            timestamps: Vec::new(),
            headers: Vec::new(),
            refs: Vec::new(),
            decoded: Vec::new(),
        }
    }
}

/// The records and the key and value bytes that one call read.
#[derive(Default)]
pub(super) struct Consumed {
    pub(super) bytes: usize,
    pub(super) records: u64,
}

/// Where a call emits the element of each record, at the timestamp of the record.
pub(super) struct Sink<'a, 'c, E, M: OutputMode<E>> {
    pub(super) source: &'a Source,
    pub(super) tracker: &'a PartitionTracker,
    pub(super) ctx: &'a mut ProcessContext<'c, M::Out>,
    pub(super) consumed: &'a mut Consumed,
    pub(super) pending_watermark: Option<Instant>,
    pub(super) batch_now: Option<Instant>,
    pub(super) mode: PhantomData<fn(E) -> M>,
}

impl<E, M: OutputMode<E>> Sink<'_, '_, E, M> {
    /// Emits the output of `record`, which decoded into `element`, with the timestamp and
    /// watermark of the configured [`TimestampPolicy`](super::TimestampPolicy).
    fn emit(
        &mut self,
        record: &FetchedRecord,
        record_timestamp: RecordTimestamp,
        element: Result<E, CodecError>,
    ) -> beam::Result {
        let batch_now = &mut self.batch_now;
        let (timestamp, watermark) = record_timestamps(
            self.source.timestamp_policy,
            record_timestamp,
            || *batch_now.get_or_insert_with(Instant::now),
            &self.source.topic,
            record.partition(),
            record.offset(),
        )?;
        let value = record.value();
        let bytes = record.key().map_or(0, <[u8]>::len) + value.map_or(0, <[u8]>::len);
        self.consumed.bytes = self.consumed.bytes.saturating_add(bytes);
        self.consumed.records += 1;
        let output = M::record(element, value, self.source)?;
        self.ctx.output(output).at(timestamp).emit()?;
        self.pending_watermark = Some(
            self.pending_watermark
                .map_or(watermark, |current| current.max(watermark)),
        );
        Ok(())
    }

    /// Advances the tracker watermark for the current batch and clears the cached wall clock.
    fn flush_batch(&mut self) {
        self.batch_now = None;
        if let Some(watermark) = self.pending_watermark.take() {
            self.tracker.advance_watermark(watermark);
        }
    }
}

/// The output of one call. It decodes and emits each claimed record at once. For a decoder
/// that decodes batches, it keeps the claimed records of a poll in `claimed` until `flush`.
pub(super) struct CallOutput<'a, 'c, D: Decoder, M: OutputMode<D::Element>> {
    pub(super) decoding: &'a mut Decoding<D>,
    pub(super) topic: &'a str,
    pub(super) claimed: Vec<FetchedRecord>,
    pub(super) sink: Sink<'a, 'c, D::Element, M>,
}

impl<D: Decoder, M: OutputMode<D::Element>> Output<FetchedRecord> for CallOutput<'_, '_, D, M> {
    fn emit(&mut self, record: FetchedRecord) -> beam::Result {
        let Self {
            decoding:
                Decoding {
                    decoder,
                    state,
                    batches,
                    ..
                },
            topic,
            claimed,
            sink,
        } = self;
        if *batches {
            claimed.push(record);
            Ok(())
        } else {
            let record_timestamp = record.timestamp();
            let element = record_headers(decoder.as_ref(), &record).and_then(|headers| {
                decoder.decode(
                    state,
                    &record_ref(topic, &record, record_timestamp.instant(), &headers),
                )
            });
            sink.emit(&record, record_timestamp, element)
        }
    }

    fn flush(&mut self) -> beam::Result {
        let Self {
            decoding:
                Decoding {
                    decoder,
                    state,
                    scratch,
                    ..
                },
            topic,
            claimed,
            sink,
        } = self;
        let emitted = if claimed.is_empty() {
            Ok(())
        } else {
            let result = decode_and_emit(decoder.as_ref(), state, scratch, topic, claimed, sink);
            claimed.clear();
            result
        };
        sink.flush_batch();
        emitted
    }

    fn flush_outbound(&mut self) -> beam::Result {
        self.sink.ctx.flush_output()
    }
}

/// Decodes `records` with one [`Decoder::decode_batch`] call, and emits their elements to
/// `sink` in their order. Leaves `scratch` empty.
fn decode_and_emit<D: Decoder, M: OutputMode<D::Element>>(
    decoder: &D,
    state: &mut D::State,
    scratch: &mut Scratch<D::Element>,
    topic: &str,
    records: &[FetchedRecord],
    sink: &mut Sink<'_, '_, D::Element, M>,
) -> beam::Result {
    let Scratch {
        timestamps,
        headers,
        refs,
        decoded,
    } = scratch;
    timestamps.extend(records.iter().map(FetchedRecord::timestamp));
    let mut record_headers_of: Vec<Result<RecordHeaders<'_>, CodecError>> =
        recycle(std::mem::take(headers));
    record_headers_of.extend(records.iter().map(|record| record_headers(decoder, record)));
    let mut record_refs: Vec<RecordRef<'_>> = recycle(std::mem::take(refs));
    record_refs.extend(
        records
            .iter()
            .zip(timestamps.iter())
            .zip(&record_headers_of)
            .filter_map(|((record, timestamp), headers)| {
                Some(record_ref(
                    topic,
                    record,
                    timestamp.instant(),
                    headers.as_ref().ok()?,
                ))
            }),
    );
    decoder.decode_batch(state, &record_refs, decoded);
    *refs = recycle(record_refs);
    let mut elements = decoded.drain(..);
    let emitted = records
        .iter()
        .zip(timestamps.drain(..))
        .zip(record_headers_of.drain(..))
        .try_for_each(|((record, timestamp), headers)| {
            let element = match headers {
                Ok(_) => elements.next().unwrap_or_else(|| {
                    Err(CodecError::new(
                        "The decoder gave fewer elements than records",
                    ))
                }),
                Err(e) => Err(e),
            };
            sink.emit(record, timestamp, element)
        });
    drop(elements);
    *headers = recycle(record_headers_of);
    emitted
}

/// The headers of `record` for `decoder`. librdkafka parses headers on request, so a decoder
/// that does not read them gets none. An empty `Vec` allocates nothing.
fn record_headers<'r>(
    decoder: &impl Decoder,
    record: &'r FetchedRecord,
) -> Result<RecordHeaders<'r>, CodecError> {
    if decoder.reads_headers() {
        record.headers()
    } else {
        Ok(Vec::new())
    }
}

/// The view of `record` that a decoder reads.
fn record_ref<'r>(
    topic: &'r str,
    record: &'r FetchedRecord,
    timestamp: Option<Instant>,
    headers: &'r [(&'r str, Option<&'r [u8]>)],
) -> RecordRef<'r> {
    RecordRef {
        topic,
        partition: record.partition(),
        offset: record.offset(),
        timestamp,
        key: record.key(),
        value: record.value(),
        headers,
    }
}

/// An empty `Vec` with the memory of `buffer`, for items that borrow for another lifetime.
/// The standard library can collect in place when the two item types have the same layout.
/// It does not promise this. If it stops, each call allocates once.
fn recycle<T, U>(buffer: Vec<T>) -> Vec<U> {
    buffer.into_iter().filter_map(|_| None).collect()
}
