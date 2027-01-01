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

//! Conversion of elements into Arrow IPC batches of the table schema, and the steps that
//! convert them before the shuffle of a static or routed write.

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam::Instant;
use beam::coders::{DefaultCoder, RowCoder};
use beam::destinations::failed_row_schema;
use beam::destinations::{
    DestinationError, DestinationErrors, DestinationSink, DestinationWriter, FailedValueFn,
    Failures, MetadataCache, ResolveBytesFn, RoutingMode, WriteRouted, WriterLimits,
};
use beam::metrics::{Lineage, Metrics};
use beam::schema::{FieldValue, Row, Schema};
use beam::transforms::{BundleWindows, DoFn, FinishBundleContext, ProcessContext};
use beam::values::{AnySideInput, SingletonView};
use beam::windowing::{BoundedWindow, GlobalWindow};
use beam_io_arrow::arrow_array::RecordBatch;
use beam_io_arrow::{
    EncodedBatch, FieldSelection, Projection, RowBatchBuilder, RowCodec, encode_batch,
};
use iceberg::TableIdent;
use iceberg::spec::{Schema as TableSchema, TableMetadata};

use super::table::{TableInfo, TableResolver};
use crate::METRICS;
use crate::arrow::{Adapter, table_arrow_schema};
use crate::catalog::{Catalog, table_ident};

/// The size of the Arrow batch after which [`EncodeFn`] emits its rows, when the write sets
/// none.
pub const DEFAULT_ENCODE_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// The rows of the first batch of an [`EncodeFn`] copy, before it knows the size of a row.
const FIRST_BATCH_ROWS: usize = 1024;

/// The fewest rows of a routed batch that set the row size of its table. A smaller batch has
/// too much fixed IPC overhead to give the size of a row.
const MIN_ROWS_TO_LEARN: usize = 64;

/// The buffered bytes of a table builder that the routed byte limit closes first, when some
/// builder has them. A smaller batch costs more for each row in the shuffle and the file writer.
const MIN_CLOSE_BYTES: usize = 64 * 1024;

const GLOBAL: BoundedWindow = BoundedWindow::Global(GlobalWindow);

/// Schema of the failure output for rows of `schema`: the rejected row and the reason.
pub fn write_failure_schema(schema: &Schema) -> Schema {
    failed_row_schema(schema)
}

/// An Arrow IPC batch with the schema id and the partition spec id of the table metadata
/// that built it.
pub type IcebergBatch = (i32, i32, EncodedBatch);

fn failed_row_value<T: DefaultCoder>(
    schema: &Arc<Schema>,
    element: &T,
) -> beam::Result<FieldValue> {
    let mut bytes = Vec::new();
    element.encode_element(&mut bytes)?;
    let row = RowCoder::decode_row(schema, &mut bytes.as_slice())?;
    Ok(FieldValue::Row(row))
}

/// The batch of some elements, and an error row for each element that does not convert.
#[derive(Debug, Default)]
pub struct Encoded {
    pub batch: Option<(RecordBatch, EncodedBatch)>,
    pub errors: Vec<Row>,
}

/// Converts elements of one Beam schema into IPC batches of the Arrow schema of one table.
#[derive(Debug)]
pub struct Encoder {
    input: Arc<Schema>,
    projection: Projection,
    adapter: Adapter,
    failures: Arc<Schema>,
}

impl Encoder {
    /// An encoder from the `fields` of rows of `input` to the table schema `table`.
    ///
    /// # Errors
    ///
    /// Fails if `fields` names a field that `input` does not have, or if a written type does
    /// not change into its table type.
    pub fn new(
        input: Arc<Schema>,
        fields: &FieldSelection,
        table: &TableSchema,
    ) -> beam::Result<Self> {
        let (projection, written) = fields.projection(&input)?;
        let source = beam_io_arrow::beam_to_arrow_schema(&written)?;
        let adapter = Adapter::new(&source, table_arrow_schema(table)?)?;
        let failures = Arc::new(write_failure_schema(&input));
        Ok(Self {
            input,
            projection,
            adapter,
            failures,
        })
    }

    /// Schema of the failure rows.
    pub fn failure_schema(&self) -> &Arc<Schema> {
        &self.failures
    }

    /// Converts `elements` into one batch of the table schema.
    ///
    /// If the batch does not convert, converts the elements one at a time. An element that
    /// does not convert becomes an error row, and the batch holds the other elements. Only a
    /// batch with a bad element takes this path.
    ///
    /// # Errors
    ///
    /// Fails if an element that does not convert cannot be read back as a row.
    pub fn encode<T: DefaultCoder + 'static>(
        &self,
        codec: &dyn RowCodec<T>,
        elements: &[T],
    ) -> beam::Result<Encoded> {
        if elements.is_empty() {
            return Ok(Encoded::default());
        }
        let (good, errors) = match self.convert(codec, elements.iter()) {
            Ok(batch) => (batch, Vec::new()),
            Err(_) => {
                let (good, errors) = elements.iter().try_fold(
                    (Vec::new(), Vec::new()),
                    |(mut good, mut errors), element| {
                        match self.convert(codec, std::iter::once(element)) {
                            Ok(_) => good.push(element),
                            Err(e) => errors.push(self.error_row(element, &e.to_string())?),
                        }
                        Ok::<_, beam::Error>((good, errors))
                    },
                )?;
                (self.convert(codec, good.into_iter())?, errors)
            }
        };
        let batch = match good.num_rows() {
            0 => None,
            _ => {
                let encoded = encode_batch(&good)?;
                Some((good, encoded))
            }
        };
        Ok(Encoded { batch, errors })
    }

    fn convert<'a, T: 'static>(
        &self,
        codec: &dyn RowCodec<T>,
        elements: impl Iterator<Item = &'a T>,
    ) -> beam::Result<RecordBatch> {
        let mut builder = RowBatchBuilder::with_projection(&self.input, &self.projection)?;
        elements
            .into_iter()
            .try_for_each(|element| codec.append(element, &mut builder))?;
        self.adapter.adapt(&builder.finish()?)
    }

    /// The error row of `element`: the element as a row of the input schema, and the reason.
    /// The input PCollection has a row coder, so the coder bytes of `element` decode as a row.
    fn error_row<T: DefaultCoder>(&self, element: &T, reason: &str) -> beam::Result<Row> {
        Ok(Row::new(
            Arc::clone(&self.failures),
            vec![
                Some(failed_row_value(&self.input, element)?),
                Some(FieldValue::String(reason.to_string())),
            ],
        )?)
    }
}

/// A batch of the table with its name, or an element that does not convert.
pub type EncodeOut = Result<(String, IcebergBatch), Row>;

struct PreparedEncoder {
    table: String,
    schema_id: i32,
    partition_spec_id: i32,
    encoder: Encoder,
}

/// Converts elements into Arrow IPC batches of the table before the shuffle of the write.
///
/// A copy buffers the elements of its bundle and converts them when the next batch reaches
/// `batch_bytes`, and at the end of the bundle. It learns the size of a row from its last batch.
pub struct EncodeFn<T> {
    table: SingletonView<TableInfo>,
    codec: Arc<dyn RowCodec<T>>,
    fields: FieldSelection,
    batch_bytes: usize,
    encoder: Option<Arc<PreparedEncoder>>,
    buffer: Vec<T>,
    batch_rows: usize,
    windows: BundleWindows,
}

impl<T> EncodeFn<T> {
    pub fn new(
        table: SingletonView<TableInfo>,
        codec: Arc<dyn RowCodec<T>>,
        fields: FieldSelection,
        batch_bytes: usize,
    ) -> Self {
        Self {
            table,
            codec,
            fields,
            batch_bytes,
            encoder: None,
            buffer: Vec::new(),
            batch_rows: FIRST_BATCH_ROWS,
            windows: BundleWindows::new(),
        }
    }
}

/// Each copy starts with an empty buffer and no encoder.
impl<T> Clone for EncodeFn<T> {
    fn clone(&self) -> Self {
        Self::new(
            self.table.clone(),
            Arc::clone(&self.codec),
            self.fields.clone(),
            self.batch_bytes,
        )
    }
}

impl<T: DefaultCoder + Send + Sync + 'static> EncodeFn<T> {
    fn encoder(
        &mut self,
        ctx: &ProcessContext<'_, EncodeOut>,
    ) -> beam::Result<Arc<PreparedEncoder>> {
        if let Some(encoder) = &self.encoder {
            return Ok(Arc::clone(encoder));
        }
        let TableInfo {
            table, metadata, ..
        } = ctx.side_input(&self.table)?;
        let metadata: TableMetadata = serde_json::from_slice(&metadata)?;
        let encoder = Encoder::new(
            Arc::clone(self.codec.schema()),
            &self.fields,
            metadata.current_schema(),
        )?;
        let prepared = Arc::new(PreparedEncoder {
            table,
            schema_id: metadata.current_schema_id(),
            partition_spec_id: metadata.default_partition_spec_id(),
            encoder,
        });
        self.encoder = Some(Arc::clone(&prepared));
        Ok(prepared)
    }

    /// Converts the buffered elements: the error rows, then the batch.
    fn flush(&mut self) -> beam::Result<Vec<EncodeOut>> {
        let Some(prepared) = self.encoder.as_deref() else {
            return Ok(Vec::new());
        };
        let Encoded { batch, errors } =
            prepared.encoder.encode(self.codec.as_ref(), &self.buffer)?;
        // Clear, so the buffer keeps its capacity for the next batch.
        self.buffer.clear();
        if let Some((record_batch, _)) = &batch {
            let bytes_per_row = record_batch.get_array_memory_size() / record_batch.num_rows();
            self.batch_rows = (self.batch_bytes / bytes_per_row.max(1)).max(1);
            Metrics::counter(METRICS, "rows_encoded")
                .inc_by(i64::try_from(record_batch.num_rows()).unwrap_or(i64::MAX));
        }
        if !errors.is_empty() {
            Metrics::counter(METRICS, "rows_failed")
                .inc_by(i64::try_from(errors.len()).unwrap_or(i64::MAX));
        }
        Ok(errors
            .into_iter()
            .map(Err)
            .chain(batch.map(|(_, encoded)| {
                Ok((
                    prepared.table.clone(),
                    (prepared.schema_id, prepared.partition_spec_id, encoded),
                ))
            }))
            .collect())
    }
}

impl<T: DefaultCoder + Send + Sync + 'static> DoFn for EncodeFn<T> {
    type In = T;
    type Out = EncodeOut;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        vec![&self.table]
    }

    fn process_element(
        &mut self,
        element: T,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> beam::Result {
        self.encoder(ctx)?;
        // The write puts its input in the global window first.
        self.windows.add(GLOBAL, ctx.timestamp());
        self.buffer.push(element);
        if self.buffer.len() >= self.batch_rows {
            self.flush()?.into_iter().try_for_each(|out| ctx.emit(out))
        } else {
            Ok(())
        }
    }

    /// Emits the rest of the bundle in the global window, at the earliest timestamp of the
    /// bundle. The write puts its input in the global window first.
    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, Self::Out>) -> beam::Result {
        let timestamp = self
            .windows
            .take(&GLOBAL)
            .unwrap_or(Instant::END_OF_GLOBAL_WINDOW);
        self.flush()?
            .into_iter()
            .try_for_each(|out| ctx.emit(out, GLOBAL, timestamp))
    }
}

/// The name and the identifier of a destination table.
pub(crate) struct ResolvedTable {
    name: String,
    ident: TableIdent,
}

impl TryFrom<String> for ResolvedTable {
    type Error = beam::Error;

    fn try_from(name: String) -> beam::Result<Self> {
        let ident = table_ident(&name)?;
        Ok(Self { name, ident })
    }
}

/// Resolves the encoded route key of an element into its destination table.
pub(crate) type TableResolve = ResolveBytesFn<ResolvedTable>;

/// Resolves the key that a destination template wrote: the UTF-8 name of the table.
pub(crate) fn template_resolve() -> TableResolve {
    let resolve = beam::destinations::template_resolve();
    Arc::new(move |key| ResolvedTable::try_from(resolve(key)?))
}

/// The encoder of one table version. `row_bytes` is the size of a buffered row, or 0 before
/// the first row of the table.
struct TableEncoder {
    encoder: Encoder,
    schema_id: i32,
    partition_spec_id: i32,
    row_bytes: AtomicUsize,
}

/// Opens one Arrow batch builder for each destination table of a routed write.
pub(crate) struct IcebergEncodeSink<T> {
    tables: TableResolver,
    catalog: Catalog,
    codec: Arc<dyn RowCodec<T>>,
    fields: FieldSelection,
    batch_bytes: usize,
    encoders: MetadataCache<(TableIdent, i32, i32), Arc<TableEncoder>>,
}

/// Buffers the elements of one destination table and encodes them into one batch at close.
pub(crate) struct TableBatchWriter<T> {
    table: String,
    codec: Arc<dyn RowCodec<T>>,
    encoder: Arc<TableEncoder>,
    buffer: Vec<T>,
    row_bytes: usize,
}

impl<T: DefaultCoder + Send + Sync + 'static> DestinationSink for IcebergEncodeSink<T> {
    type Name = ResolvedTable;
    type Writer = TableBatchWriter<T>;

    fn open(&self, name: &Self::Name, _window: &[u8]) -> beam::Result<Self::Writer> {
        let metadata = self.tables.resolve_for_encode(&name.ident)?;
        let schema_id = metadata.current_schema_id();
        let partition_spec_id = metadata.default_partition_spec_id();
        let encoder = self.encoders.get_or_try_init(
            &(name.ident.clone(), schema_id, partition_spec_id),
            |_| {
                let encoder = Encoder::new(
                    Arc::clone(self.codec.schema()),
                    &self.fields,
                    metadata.current_schema(),
                )
                .map_err(|e| {
                    DestinationError::new(format!(
                        "The rows do not convert to the Iceberg table '{}': {e}",
                        name.name
                    ))
                })?;
                Ok(Arc::new(TableEncoder {
                    encoder,
                    schema_id,
                    partition_spec_id,
                    row_bytes: AtomicUsize::new(0),
                }))
            },
        )?;
        Ok(TableBatchWriter {
            table: name.name.clone(),
            codec: Arc::clone(&self.codec),
            row_bytes: encoder.row_bytes.load(Ordering::Relaxed),
            encoder,
            buffer: Vec::new(),
        })
    }

    fn label(name: &Self::Name) -> Cow<'_, str> {
        Cow::Borrowed(&name.name)
    }

    fn limits(&self) -> WriterLimits {
        WriterLimits::new()
            .without_max_writers()
            .with_max_bytes(self.batch_bytes)
            .with_min_close_bytes(MIN_CLOSE_BYTES)
    }

    fn lineage(&self, name: &Self::Name) {
        Lineage::sinks().add(METRICS, self.catalog.lineage_segments(&name.ident));
    }
}

impl<T: DefaultCoder + Send + Sync + 'static> DestinationWriter for TableBatchWriter<T> {
    type Record = T;
    type Output = (String, IcebergBatch);

    fn write(&mut self, record: Self::Record, _failures: &mut Vec<Row>) -> beam::Result {
        if self.row_bytes == 0 {
            // The first row of a table gives its size until a batch of the table gives a
            // better one. A wrong guess makes the byte limit close builders too early or late.
            let mut bytes = Vec::new();
            record.encode_element(&mut bytes)?;
            self.row_bytes = bytes.len().max(size_of::<T>()).max(1);
            self.encoder
                .row_bytes
                .store(self.row_bytes, Ordering::Relaxed);
        }
        self.buffer.push(record);
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        self.buffer.len().saturating_mul(self.row_bytes)
    }

    fn close(self, failures: &mut Vec<Row>) -> beam::Result<Option<Self::Output>> {
        let Self {
            table,
            codec,
            encoder,
            buffer,
            ..
        } = self;
        if buffer.is_empty() {
            return Ok(None);
        }
        let Encoded { batch, errors } = encoder.encoder.encode(codec.as_ref(), &buffer)?;
        if !errors.is_empty() {
            Metrics::counter(METRICS, "rows_failed")
                .inc_by(i64::try_from(errors.len()).unwrap_or(i64::MAX));
            failures.extend(errors);
        }
        let Some((record_batch, encoded)) = batch else {
            return Ok(None);
        };
        let rows = record_batch.num_rows();
        if rows >= MIN_ROWS_TO_LEARN {
            encoder
                .row_bytes
                .store((encoded.bytes.len() / rows).max(1), Ordering::Relaxed);
        }
        Metrics::counter(METRICS, "rows_encoded").inc_by(i64::try_from(rows).unwrap_or(i64::MAX));
        Ok(Some((
            table,
            (encoder.schema_id, encoder.partition_spec_id, encoded),
        )))
    }
}

/// The encode step of a routed write: one batch builder for each table, under one byte limit
/// for all builders. Rows that fail go to failure rows of `routed_errors`.
pub(crate) fn routed_encode<T, M>(
    tables: TableResolver,
    catalog: Catalog,
    codec: Arc<dyn RowCodec<T>>,
    fields: FieldSelection,
    resolve: TableResolve,
    routed_errors: Arc<Schema>,
    destination_errors: DestinationErrors,
) -> WriteRouted<IcebergEncodeSink<T>, M, Failures>
where
    T: DefaultCoder + Send + Sync + 'static,
    M: RoutingMode,
{
    let schema = Arc::clone(codec.schema());
    let failed_value: FailedValueFn<T> =
        Arc::new(move |record: T| failed_row_value(&schema, &record));
    let sink = IcebergEncodeSink {
        tables,
        catalog,
        codec,
        fields,
        batch_bytes: DEFAULT_ENCODE_BATCH_BYTES,
        encoders: MetadataCache::new(),
    };
    WriteRouted::with_failures(Arc::new(sink), resolve, routed_errors, failed_value)
        .with_destination_errors(destination_errors)
}
