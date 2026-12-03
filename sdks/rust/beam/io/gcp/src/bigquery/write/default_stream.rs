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

//! The at-least-once writer: each bundle appends its rows to the default stream of the table.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::io;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use beam::coders::DefaultCoder;
use beam::destinations::{DestinationSink, DestinationWriter, MetadataCache, MetadataCacheConfig};
use beam::internals::InFlightWindow;
use beam::metrics::ApiRequest;
use beam::retry::{RetryWaits, with_throttled_retries};
use beam::schema::{Row, Schema};
use beam::transforms::{BundleWindows, DoFn, FinishBundleContext, ProcessContext};
use beam::values::{AnySideInput, SingletonView};
use beam_gcp_core::retry::{RETRY_TIME_LIMIT, observe_retries};
use google_cloud_bigquery::client::Write;
use google_cloud_bigquery::error::AppendError;
use google_cloud_bigquery::model::ArrowRecordBatch;
use google_cloud_bigquery::model_ext::AppendResponse;
use google_cloud_bigquery::write::DefaultWriter;
use google_cloud_bigquery::write::format::Arrow;
use google_cloud_bigquery::write::retry_policy::RetryableErrors;
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::retry_policy::RetryPolicyExt as _;
use tokio::task::JoinError;

use super::append::{Failure, append_status};
use super::buffer::{RowBuffer, in_flight_limit};
use super::client::{APPEND_RETRY, open_decision, write_client};
use super::encode::{Encoded, Encoder, WriteCodec};
use super::encoded_batch::Request;
use super::projection::Selection;
use super::table::{Destination, ResolvedTable, TableLoader};
use super::{GLOBAL, emit_global, finish_timestamp};
use crate::bigquery::METRICS;
use crate::bigquery::table::{api_request, record_sink_lineage};
use crate::runtime::{block_on_async, client_runtime};

/// The largest number of default stream writers that a routed sink keeps.
#[expect(dead_code, reason = "used in 56-2b")]
const MAX_CACHED_WRITERS: u64 = 256;

/// How long a routed sink keeps the writer of a table that no bundle writes to.
#[expect(dead_code, reason = "used in 56-2b")]
const WRITER_IDLE: Duration = Duration::from_secs(10 * 60);

/// How long a routed sink keeps the writer of a table at most.
#[expect(dead_code, reason = "used in 56-2b")]
const WRITER_LIFETIME: Duration = Duration::from_secs(60 * 60);

/// The encoder and the default stream writer of one table.
struct Writer {
    encoder: Arc<(Encoder, String)>,
    stream: Arc<DefaultWriter<Arrow>>,
    waits: Arc<RetryWaits>,
}

fn open_default_writer(
    encoder: Arc<(Encoder, String)>,
    client: Option<Arc<Write>>,
    append_timeout: Duration,
) -> beam::Result<Arc<Writer>> {
    let schema = encoder.0.writer_schema();
    let table = encoder.1.clone();
    let waits = Arc::new(RetryWaits::default());
    let stream_result = block_on_async(async {
        let client = write_client(client).await?;
        // This loop owns the retries of the open, as the writer's policy retries only the
        // appends. A new table can answer NOT_FOUND for a short time.
        with_throttled_retries(APPEND_RETRY, METRICS, open_decision, || {
            let (retry, backoff) = observe_retries(
                RetryableErrors.with_time_limit(RETRY_TIME_LIMIT),
                ExponentialBackoff::default(),
                Arc::clone(&waits),
            );
            client
                .open_default_stream(&table)
                .with_multiplexing(true)
                .with_retry_policy(retry)
                .with_backoff_policy(backoff)
                .with_attempt_timeout(append_timeout)
                .build_arrow(schema.clone())
        })
        .await
        .map_err(io::Error::other)
    });
    waits.record(METRICS);
    let stream = stream_result
        .map_err(|e| beam::Error::from(e).context("Cannot open the default stream"))?;
    Ok(Arc::new(Writer {
        encoder,
        stream: Arc::new(stream),
        waits,
    }))
}

struct DefaultBuffer<C, T> {
    codec: C,
    writer: Arc<Writer>,
    rows: RowBuffer<T>,
    in_flight: InFlightWindow<Request, Result<AppendResponse, AppendError>>,
}

impl<C: WriteCodec<T>, T: 'static> DefaultBuffer<C, T> {
    fn new(codec: C, writer: Arc<Writer>) -> Self {
        Self {
            codec,
            writer,
            rows: RowBuffer::default(),
            in_flight: InFlightWindow::from_limit(in_flight_limit()),
        }
    }

    fn push(&mut self, row: T, rejected: &mut Vec<Row>) -> beam::Result {
        let bytes = self.codec.estimated_bytes(&row);
        if self.rows.push(row, bytes) {
            self.send(rejected)?;
        }
        Ok(())
    }

    #[expect(dead_code, reason = "used in 56-2b")]
    fn buffered_bytes(&self) -> usize {
        self.rows.buffered_bytes()
    }

    fn send(&mut self, rejected: &mut Vec<Row>) -> beam::Result {
        if self.rows.is_empty() {
            return Ok(());
        }
        let Encoded { batches, errors } =
            match self.writer.encoder.0.encode(&self.codec, self.rows.rows()) {
                Ok(encoded) => {
                    self.rows.finish_batch(&encoded.batches);
                    encoded
                }
                Err(err) => {
                    self.rows.clear();
                    return Err(err);
                }
            };
        rejected.extend(errors);
        if batches.is_empty() {
            return Ok(());
        }
        let writer = Arc::clone(&self.writer);
        let handle = client_runtime()?.handle();
        let drain = batches.into_iter().try_for_each(|batch| {
            let request = Request::from(batch);
            let bytes = request.rows.serialized_record_batch.len();
            let stream = Arc::clone(&writer.stream);
            let rows = request.rows.clone();
            let appends = api_request(&writer.encoder.1, "AppendRows");
            self.in_flight
                .spawn(handle, request, bytes, send_append(stream, rows, appends));
            self.in_flight.drain_while_full(|request, result| {
                settle_append(&writer, &request, result, rejected)
            })
        });
        if drain.is_err() {
            self.in_flight.clear();
        }
        drain
    }

    fn finish(&mut self, rejected: &mut Vec<Row>) -> beam::Result {
        let writer = Arc::clone(&self.writer);
        let settled = self.send(rejected).and_then(|()| {
            self.in_flight
                .drain_all(|request, result| settle_append(&writer, &request, result, rejected))
        });
        if settled.is_err() {
            self.in_flight.clear();
        }
        settled
    }

    fn clear(&mut self) {
        self.in_flight.clear();
    }
}

/// Converts the elements of each bundle into Arrow batches and appends them to the default
/// stream, with no shuffle. The appends of a bundle run at the same time, and `finish_bundle`
/// waits for all of them, so the bundle succeeds only when BigQuery has every row. Emits the
/// rows that BigQuery rejects.
pub(super) struct WriteDefaultFn<C, T> {
    destination: SingletonView<Destination>,
    codec: C,
    selection: Arc<Selection>,
    errors: Arc<Schema>,
    client: Option<Arc<Write>>,
    append_timeout: Duration,
    buffer: Option<DefaultBuffer<C, T>>,
    windows: BundleWindows,
    wrote_in_bundle: bool,
    _marker: PhantomData<fn(T)>,
}

impl<C, T> WriteDefaultFn<C, T> {
    pub(super) fn new(
        destination: SingletonView<Destination>,
        codec: C,
        selection: Arc<Selection>,
        errors: Arc<Schema>,
        client: Option<Arc<Write>>,
        append_timeout: Duration,
    ) -> Self {
        Self {
            destination,
            codec,
            selection,
            errors,
            client,
            append_timeout,
            buffer: None,
            windows: BundleWindows::new(),
            wrote_in_bundle: false,
            _marker: PhantomData,
        }
    }
}

impl<C: WriteCodec<T>, T: 'static> WriteDefaultFn<C, T> {
    fn open_if_needed(&mut self, ctx: &ProcessContext<'_, Row>) -> beam::Result {
        if self.buffer.is_some() {
            return Ok(());
        }
        let destination = ctx.side_input(&self.destination)?;
        let encoder = Encoder::new(&self.selection, Arc::clone(&self.errors), &destination)?;
        let pair = Arc::new((encoder, destination.table));
        let writer = open_default_writer(pair, self.client.clone(), self.append_timeout)?;
        self.buffer = Some(DefaultBuffer::new(self.codec.clone(), writer));
        Ok(())
    }
}

/// Sends one append request. The default stream writer retries transient failures itself, so
/// the metrics count one call for all attempts.
async fn send_append(
    stream: Arc<DefaultWriter<Arrow>>,
    rows: ArrowRecordBatch,
    appends: ApiRequest,
) -> Result<AppendResponse, AppendError> {
    appends
        .time(stream.append(rows).send(), append_status)
        .await
}

/// Records an accepted append or splits rejected rows into follow-up requests.
fn handle_append_outcome(
    writer: &Writer,
    request: &Request,
    outcome: Result<AppendResponse, AppendError>,
    rejected: &mut Vec<Row>,
) -> beam::Result<Vec<Request>> {
    match outcome.map_err(Failure::from) {
        Ok(_) => {
            request.record_written();
            Ok(Vec::new())
        }
        Err(Failure::Rows(rows)) if !rows.is_empty() => {
            let Encoded { batches, errors } = writer.encoder.0.split_rejected(request, rows)?;
            rejected.extend(errors);
            Ok(batches.into_iter().map(Request::from).collect())
        }
        Err(failure) => Err(beam::Error::msg(format!(
            "An append to the default stream failed: {}",
            failure.message()
        ))),
    }
}

/// Settles one completed append. Rows that BigQuery rejects go to `rejected`, and the other
/// rows of the request are appended again.
fn settle_append(
    writer: &Writer,
    request: &Request,
    result: Result<Result<AppendResponse, AppendError>, JoinError>,
    rejected: &mut Vec<Row>,
) -> beam::Result {
    writer.waits.record(METRICS);
    let retry_batches =
        handle_append_outcome(writer, request, result.map_err(io::Error::other)?, rejected)?;
    if retry_batches.is_empty() {
        return Ok(());
    }
    let mut pending: VecDeque<Request> = retry_batches.into();
    while let Some(request) = pending.pop_front() {
        let stream = Arc::clone(&writer.stream);
        let rows = request.rows.clone();
        let appends = api_request(&writer.encoder.1, "AppendRows");
        let outcome = block_on_async(async move { Ok(send_append(stream, rows, appends).await) });
        writer.waits.record(METRICS);
        let next = handle_append_outcome(writer, &request, outcome?, rejected)?;
        next.into_iter()
            .rev()
            .for_each(|batch| pending.push_front(batch));
    }
    Ok(())
}

/// Each copy opens its own writer on the shared connections, and starts with empty buffers.
impl<C: Clone, T> Clone for WriteDefaultFn<C, T> {
    fn clone(&self) -> Self {
        Self::new(
            self.destination.clone(),
            self.codec.clone(),
            Arc::clone(&self.selection),
            Arc::clone(&self.errors),
            self.client.clone(),
            self.append_timeout,
        )
    }
}

impl<C: WriteCodec<T>, T: DefaultCoder> DoFn for WriteDefaultFn<C, T> {
    type In = T;
    type Out = Row;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        vec![&self.destination]
    }

    fn process_element(&mut self, row: T, ctx: &mut ProcessContext<'_, Row>) -> beam::Result {
        self.open_if_needed(ctx)?;
        self.wrote_in_bundle = true;
        self.windows.add(GLOBAL, ctx.timestamp());
        let mut rejected = Vec::new();
        let sent = match &mut self.buffer {
            Some(buffer) => buffer.push(row, &mut rejected),
            None => Ok(()),
        };
        ctx.emit_all(rejected)?;
        sent
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, Row>) -> beam::Result {
        let wrote = std::mem::take(&mut self.wrote_in_bundle);
        let mut rejected = Vec::new();
        let settled = match &mut self.buffer {
            Some(buffer) => {
                let res = buffer.finish(&mut rejected);
                if res.is_ok() && wrote {
                    record_sink_lineage(&buffer.writer.encoder.1);
                }
                res
            }
            None => Ok(()),
        };
        let timestamp = finish_timestamp(&mut self.windows);
        rejected
            .into_iter()
            .try_for_each(|row| emit_global(ctx, row, timestamp))?;
        settled
    }

    fn teardown(&mut self) -> beam::Result {
        if let Some(buffer) = &mut self.buffer {
            buffer.clear();
        }
        Ok(())
    }
}

/// Routed at-least-once sink with one multiplexed default stream writer for each table.
///
/// The writers stay open across bundles, so a table opens its writer once and not once for
/// each bundle. The copies of the step share the writers.
#[expect(dead_code, reason = "used in 56-2b")]
pub(super) struct DefaultStreamSink<C, T> {
    tables: TableLoader,
    codec: C,
    client: Option<Arc<Write>>,
    append_timeout: Duration,
    writers: MetadataCache<String, Arc<Writer>>,
    _marker: PhantomData<fn(T)>,
}

impl<C, T> DefaultStreamSink<C, T> {
    #[expect(dead_code, reason = "used in 56-2b")]
    pub(super) fn new(
        tables: TableLoader,
        codec: C,
        client: Option<Arc<Write>>,
        append_timeout: Duration,
    ) -> Self {
        let cache = MetadataCacheConfig::new()
            .with_max_entries(MAX_CACHED_WRITERS)
            .with_ttl(WRITER_LIFETIME)
            .with_tti(WRITER_IDLE);
        Self {
            tables,
            codec,
            client,
            append_timeout,
            writers: MetadataCache::with_config(cache),
            _marker: PhantomData,
        }
    }
}

/// The buffer of one table in one bundle, on the shared writer of the table.
#[expect(dead_code, reason = "used in 56-2b")]
pub(super) struct DefaultStreamWriter<C, T> {
    buffer: DefaultBuffer<C, T>,
}

impl<C: WriteCodec<T>, T: DefaultCoder> DestinationSink for DefaultStreamSink<C, T> {
    type Name = ResolvedTable;
    type Writer = DefaultStreamWriter<C, T>;

    fn open(&self, name: &ResolvedTable, _window: &[u8]) -> beam::Result<Self::Writer> {
        let encoder = self.tables.load(name)?;
        let open = |_: &String| {
            open_default_writer(
                Arc::clone(&encoder),
                self.client.clone(),
                self.append_timeout,
            )
        };
        let mut writer = self.writers.get_or_try_init(&name.resource, open)?;
        if !Arc::ptr_eq(&writer.encoder, &encoder) {
            // The table metadata changed, so the writer opens again with the new schema.
            self.writers.invalidate(&name.resource);
            writer = self.writers.get_or_try_init(&name.resource, open)?;
        }
        Ok(DefaultStreamWriter {
            buffer: DefaultBuffer::new(self.codec.clone(), writer),
        })
    }

    fn label(name: &ResolvedTable) -> Cow<'_, str> {
        Cow::Borrowed(name.spec.as_str())
    }

    fn lineage(&self, name: &ResolvedTable) {
        record_sink_lineage(&name.resource);
    }
}

impl<C: WriteCodec<T>, T: DefaultCoder> DestinationWriter for DefaultStreamWriter<C, T> {
    type Record = T;
    type Output = ();

    fn write(&mut self, record: T, failures: &mut Vec<Row>) -> beam::Result {
        self.buffer.push(record, failures)
    }

    fn buffered_bytes(&self) -> usize {
        self.buffer.buffered_bytes()
    }

    fn close(mut self, failures: &mut Vec<Row>) -> beam::Result<Option<()>> {
        self.buffer.finish(failures)?;
        Ok(None)
    }
}
