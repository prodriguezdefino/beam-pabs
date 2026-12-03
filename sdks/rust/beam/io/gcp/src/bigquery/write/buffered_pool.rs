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

//! Stream state, coder, connection cache, and RPC helpers for buffered BigQuery writes.

use std::collections::{HashMap, VecDeque};
use std::fmt::Display;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use beam::Instant;
use beam::coders::{Coder, CoderError, CoderRegistry, Context, DefaultCoder, URN_KV};
use beam::metrics::Metrics;
use beam::retry::with_throttled_retries;
use beam::schema::Row;
use beam_gcp_core::retry::status_name;
use beam_io_arrow::EncodedBatch;
use google_cloud_bigquery::client::Write;
use google_cloud_bigquery::write::BufferedWriter;
use google_cloud_bigquery::write::format::Arrow;
use google_cloud_gax::error::Error;
use google_cloud_gax::error::rpc::Code;

use super::append::{Failure, append_at};
use super::buffered::{ShardState, ShardTimer};
use super::client::{CALL_RETRY, open_stream, transient_decision};
use super::encode::{Encoded, Encoder};
use super::encoded_batch::Request;
use crate::bigquery::METRICS;
use crate::bigquery::table::{api_request, record_sink_lineage};
use crate::runtime::block_on_async;

/// A stream with no append for this long is finalized. The next batch of its shard opens a
/// new stream.
pub(super) const IDLE: Duration = Duration::from_secs(60 * 60);

/// Times a batch moves to a new stream before the bundle fails.
const MAX_STREAMS_PER_BATCH: u32 = 3;

/// How many times an append opens a new connection to its stream before the bundle fails on a
/// non-quota error.
const MAX_RECONNECTS: u32 = 5;

/// The largest number of `BufferedWriter` handles that one `DoFn` copy keeps.
const MAX_CACHED_WRITERS: usize = 256;

/// The buffered stream of a shard. Rows before `next_offset` come from committed bundles.
/// Rows up to `flushed` are visible.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamState {
    pub stream: String,
    pub next_offset: i64,
    pub flushed: i64,
    /// A flush timer is set for the rows after `flushed`.
    pub flush_pending: bool,
}

impl StreamState {
    pub fn new(stream: String) -> Self {
        Self {
            stream,
            next_offset: 0,
            flushed: -1,
            flush_pending: false,
        }
    }

    /// The last offset that a flush makes visible, if a row is not flushed yet.
    pub fn unflushed(&self) -> Option<i64> {
        (self.next_offset - 1 > self.flushed).then_some(self.next_offset - 1)
    }
}

/// Encodes a [`StreamState`] as `KV<string, KV<varint, KV<varint, bool>>>`. A runner can
/// replace a coder that it does not know, such as a row coder, by a length prefix in state,
/// and only standard coders keep the state bytes the same on every runner.
#[derive(Clone, Debug, Default)]
pub struct StreamStateCoder;

impl Coder<StreamState> for StreamStateCoder {
    fn urn(&self) -> &'static str {
        URN_KV
    }

    fn encode(
        &self,
        value: &StreamState,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        value.encode_element(writer)
    }

    fn decode(&self, reader: &mut &[u8], _context: Context) -> Result<StreamState, CoderError> {
        StreamState::decode_element(reader)
    }
}

impl DefaultCoder for StreamState {
    type Coder = StreamStateCoder;

    fn coder() -> Self::Coder {
        StreamStateCoder
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        self.stream.encode_element(writer)?;
        self.next_offset.encode_element(writer)?;
        self.flushed.encode_element(writer)?;
        self.flush_pending.encode_element(writer)
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        Ok(Self {
            stream: String::decode_element(reader)?,
            next_offset: i64::decode_element(reader)?,
            flushed: i64::decode_element(reader)?,
            flush_pending: bool::decode_element(reader)?,
        })
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        let offsets = registry.register_coder(
            URN_KV,
            vec![
                i64::register_coder(registry),
                bool::register_coder(registry),
            ],
        );
        let offsets = registry.register_coder(URN_KV, vec![i64::register_coder(registry), offsets]);
        registry.register_coder(URN_KV, vec![String::register_coder(registry), offsets])
    }
}

/// A writer of a buffered stream, and the tick of its last use.
struct CachedWriter {
    writer: Arc<BufferedWriter<Arrow>>,
    used: u64,
}

pub(super) struct BufferedStreamPool {
    pub(super) client: Option<Arc<Write>>,
    pub(super) append_timeout: Duration,
    writers: HashMap<String, CachedWriter>,
    tick: u64,
}

impl BufferedStreamPool {
    pub(super) fn new(client: Option<Arc<Write>>, append_timeout: Duration) -> Self {
        Self {
            client,
            append_timeout,
            writers: HashMap::new(),
            tick: 0,
        }
    }

    fn writer(
        &mut self,
        encoder: &(Encoder, String),
        stream: Option<&str>,
    ) -> beam::Result<Arc<BufferedWriter<Arrow>>> {
        self.tick = self.tick.wrapping_add(1);
        if let Some(cached) = stream.and_then(|stream| self.writers.get_mut(stream)) {
            cached.used = self.tick;
            return Ok(Arc::clone(&cached.writer));
        }
        let (schema, table, stream) = (
            encoder.0.writer_schema(),
            encoder.1.clone(),
            stream.map(str::to_string),
        );
        let writer: BufferedWriter<Arrow> = open_stream(
            self.client.clone(),
            "Cannot open a buffered stream",
            async move |client| {
                let builder = match &stream {
                    Some(stream) => client.attach_to_stream(stream),
                    None => client.create_stream(&table),
                };
                builder.build_arrow(schema.clone()).await
            },
        )?;
        record_sink_lineage(&encoder.1);
        let writer = Arc::new(writer);
        tracing::debug!("Opened buffered stream '{}'", writer.write_stream());
        if self.writers.len() >= MAX_CACHED_WRITERS {
            // Only the least recently used stream opens a new connection at its next append.
            let oldest = self
                .writers
                .iter()
                .min_by_key(|(_, cached)| cached.used)
                .map(|(stream, _)| stream.clone());
            if let Some(oldest) = oldest {
                self.writers.remove(&oldest);
            }
        }
        let cached = CachedWriter {
            writer: Arc::clone(&writer),
            used: self.tick,
        };
        self.writers
            .insert(writer.write_stream().to_string(), cached);
        Ok(writer)
    }

    pub(super) fn retire(
        &mut self,
        encoder: &(Encoder, String),
        state: &StreamState,
    ) -> beam::Result {
        let writer = self.writer(encoder, Some(&state.stream))?;
        self.writers.remove(&state.stream);
        let (unflushed, written) = (state.unflushed(), state.next_offset);
        tracing::debug!(
            "Retiring buffered stream '{}': written {written}, flushed {}",
            state.stream,
            state.flushed
        );
        block_on_async(async move {
            if let Some(offset) = unflushed {
                flush(&writer, offset).await?;
            }
            finalize(&writer, written).await
        })
        .map_err(|e| beam::Error::from(e).context(format!("Cannot retire '{}'", state.stream)))
    }

    pub(super) fn append_batch(
        &mut self,
        shard_label: impl Display,
        encoder: &(Encoder, String),
        batch: EncodedBatch,
        cells: &mut ShardState,
        frequency: Duration,
        window_max: Instant,
    ) -> beam::Result<BatchOutcome> {
        let stored = cells.stream.read()?;
        let mut state = match &stored {
            Some(state) => state.clone(),
            None => StreamState::new(self.writer(encoder, None)?.write_stream().to_string()),
        };
        let mut rejected_rows = Vec::new();
        let mut pending = VecDeque::from([Request::from(batch)]);
        let (mut moves, mut reconnects) = (0, 0);
        let mut retried = false;
        while let Some(request) = pending.pop_front() {
            let writer = self.writer(encoder, Some(&state.stream))?;
            let (rows, offset, timeout) =
                (request.rows.clone(), state.next_offset, self.append_timeout);
            let appends = api_request(&encoder.1, "AppendRows");
            let result = block_on_async(async move {
                Ok(append_at(
                    |rows, offset| writer.append(rows).set_offset(offset).send(),
                    &appends,
                    &rows,
                    offset,
                    retried,
                    timeout,
                )
                .await)
            })?;
            retried = false;
            match result {
                Ok(()) => {
                    request.record_written();
                    state.next_offset += request.count;
                }
                Err(Failure::Rows(rejected)) if !rejected.is_empty() => {
                    let Encoded { batches, errors } =
                        encoder.0.split_rejected(&request, rejected)?;
                    rejected_rows.extend(errors);
                    batches
                        .into_iter()
                        .rev()
                        .for_each(|batch| pending.push_front(Request::from(batch)));
                }
                Err(
                    failure @ (Failure::Exists(_) | Failure::OutOfRange(_) | Failure::Stream(_)),
                ) if moves < MAX_STREAMS_PER_BATCH => {
                    tracing::warn!(
                        "Moving shard {shard_label} from buffered stream '{}' at offset {}: {}",
                        state.stream,
                        state.next_offset,
                        failure.message()
                    );
                    moves += 1;
                    Metrics::counter(METRICS, "append_retries").inc();
                    self.retire(encoder, &state)?;
                    state =
                        StreamState::new(self.writer(encoder, None)?.write_stream().to_string());
                    pending.push_front(request);
                }
                Err(failure) if failure.needs_new_connection() && reconnects < MAX_RECONNECTS => {
                    // The next call takes a writer on a new connection to the same stream. The
                    // failed call may have written the rows, so `Exists` counts as success.
                    tracing::warn!(
                        "Opening a new connection to buffered stream '{}': {}",
                        state.stream,
                        failure.message()
                    );
                    reconnects += 1;
                    Metrics::counter(METRICS, "append_retries").inc();
                    retried = true;
                    self.writers.remove(&state.stream);
                    pending.push_front(request);
                }
                Err(failure) => {
                    return Err(beam::Error::msg(format!(
                        "An append to buffered stream '{}' failed: {}",
                        state.stream,
                        failure.message()
                    )));
                }
            }
        }
        let flush_after = (!state.flush_pending).then_some(frequency);
        if flush_after.is_some() {
            state.flush_pending = true;
        }
        let expiry_at = stored.is_none().then_some(window_max);
        cells.stream.write(&state)?;
        Ok(BatchOutcome {
            flush_after,
            expiry_at,
            rejected: rejected_rows,
        })
    }

    pub(super) fn handle_timer(
        &mut self,
        timer: ShardTimer,
        encoder: &(Encoder, String),
        state: StreamState,
        cells: &mut ShardState,
    ) -> beam::Result<TimerAction> {
        match (timer, state.unflushed()) {
            (ShardTimer::Flush, Some(offset)) => {
                let writer = self.writer(encoder, Some(&state.stream))?;
                block_on_async(async move { flush(&writer, offset).await })?;
                cells.stream.write(&StreamState {
                    flushed: offset,
                    flush_pending: false,
                    ..state
                })?;
                Ok(TimerAction::ScheduleFlush(IDLE))
            }
            (ShardTimer::Flush, None) => {
                self.retire(encoder, &state)?;
                cells.stream.clear()?;
                // An idle stream has no rows left, so clear the window-expiry timer too.
                Ok(TimerAction::ClearExpiry)
            }
            (ShardTimer::Expiry, _) => {
                self.retire(encoder, &state)?;
                cells.stream.clear()?;
                // A pending flush timer holds the watermark of the step until it fires, so a
                // drained pipeline stops only after the timer is cleared.
                Ok(TimerAction::ClearFlush)
            }
        }
    }
}

pub(super) struct BatchOutcome {
    pub(super) flush_after: Option<Duration>,
    pub(super) expiry_at: Option<Instant>,
    pub(super) rejected: Vec<Row>,
}

pub(super) enum TimerAction {
    ScheduleFlush(Duration),
    ClearExpiry,
    ClearFlush,
}

/// Flushes the rows of `writer` up to `offset`, and fails unless BigQuery confirms that the
/// rows up to `offset` are visible.
///
/// - A response at or after `offset` confirms the flush.
/// - `ALREADY_EXISTS` tells that an earlier flush went past `offset`, as after a retry.
/// - An error that tells that the stream is finalized also confirms the flush: this writer
///   finalizes a stream only after a flush of all its committed rows.
///
/// Any other answer, `NOT_FOUND` included, means that the rows are not visible.
async fn flush(writer: &BufferedWriter<Arrow>, offset: i64) -> io::Result<()> {
    let stream = writer.write_stream();
    let flushes = api_request(stream, "FlushRows");
    let flushed = with_throttled_retries(CALL_RETRY, METRICS, transient_decision, || {
        flushes.time(writer.flush(offset), status_name)
    })
    .await;
    tracing::debug!("Flushed buffered stream '{stream}' to offset {offset}: {flushed:?}");
    match flushed {
        Ok(response) if response.offset >= offset => Ok(()),
        Ok(response) => Err(io::Error::other(format!(
            "The flush of '{stream}' to offset {offset} stopped at offset {}",
            response.offset
        ))),
        Err(e) if is_already_flushed(&e) || is_finalized(&e) => {
            tracing::warn!(
                "The flush of '{stream}' to offset {offset} found the rows flushed: {e}"
            );
            Ok(())
        }
        Err(e) => Err(io::Error::other(format!(
            "Cannot flush '{stream}' to offset {offset}: {e}"
        ))),
    }
}

/// Finalizes `writer`, and fails unless the stream holds at least the `written` rows of the
/// committed bundles. Rows of failed attempts can follow them. A stream that is already
/// finalized counts as finalized: the flush before the finalize confirmed its rows.
async fn finalize(writer: &BufferedWriter<Arrow>, written: i64) -> io::Result<()> {
    let stream = writer.write_stream();
    let finalizes = api_request(stream, "FinalizeWriteStream");
    let finalized = with_throttled_retries(CALL_RETRY, METRICS, transient_decision, || {
        finalizes.time(writer.finalize(), status_name)
    })
    .await;
    tracing::debug!(
        "Finalized buffered stream '{stream}' with {written} rows written: {finalized:?}"
    );
    match finalized {
        Ok(response) if response.row_count >= written => Ok(()),
        Ok(response) => Err(io::Error::other(format!(
            "'{stream}' has {} rows after finalize, but the committed bundles wrote {written}",
            response.row_count
        ))),
        Err(e) if is_finalized(&e) => Ok(()),
        Err(e) => Err(io::Error::other(format!("Cannot finalize '{stream}': {e}"))),
    }
}

/// Whether a flush failed because an earlier flush went past its offset.
fn is_already_flushed(error: &Error) -> bool {
    error.status().map(|status| status.code) == Some(Code::AlreadyExists)
}

/// Whether a call failed because the stream is finalized. The code alone does not tell, so
/// the message must also name the state.
fn is_finalized(error: &Error) -> bool {
    error.status().is_some_and(|status| {
        matches!(
            status.code,
            Code::FailedPrecondition | Code::InvalidArgument
        ) && status.message.to_ascii_lowercase().contains("finalized")
    })
}
