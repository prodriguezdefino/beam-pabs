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

//! Arrow [`RecordBatch`] elements with an Arrow IPC stream coder, and converters that batch
//! Beam rows into them.

use std::fmt;
use std::io::{Cursor, Read, Write};
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{
    CompressionContext, DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteOptions,
    StreamWriter, write_message,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use beam::coders::{
    Coder, CoderError, CoderRegistry, Context, DefaultCoder, URN_KV, VarIntCoder,
    read_length_prefixed_slice,
};
use beam::schema::{BeamRow, Row, Schema};
use beam::transforms::BatchConverter;

use crate::convert::{
    beam_rows_to_record_batch, record_batch_to_beam_rows, record_batch_to_rows,
    rows_to_record_batch,
};

/// Rows in Arrow IPC format, with their row count. A shuffle moves these, so
/// [`EncodedBatchCoder`] writes the bytes with no copy into a row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedBatch {
    pub bytes: Vec<u8>,
    pub rows: i64,
}

/// Encodes an [`EncodedBatch`] as `KV<varint, bytes>`. Both parts take the nested context,
/// as [`DefaultCoder::encode_element`] writes them.
#[derive(Clone, Debug, Default)]
pub struct EncodedBatchCoder;

impl Coder<EncodedBatch> for EncodedBatchCoder {
    fn urn(&self) -> &'static str {
        URN_KV
    }

    fn encode(
        &self,
        value: &EncodedBatch,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        value.encode_element(writer)
    }

    fn decode(&self, reader: &mut &[u8], _context: Context) -> Result<EncodedBatch, CoderError> {
        EncodedBatch::decode_element(reader)
    }
}

impl DefaultCoder for EncodedBatch {
    type Coder = EncodedBatchCoder;

    fn coder() -> Self::Coder {
        EncodedBatchCoder
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        self.rows.encode_element(writer)?;
        self.bytes.encode_element(writer)
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        let rows = i64::decode_element(reader)?;
        let bytes = Vec::<u8>::decode_element(reader)?;
        Ok(Self { bytes, rows })
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        let rows = i64::register_coder(registry);
        let bytes = Vec::<u8>::register_coder(registry);
        registry.register_coder(URN_KV, vec![rows, bytes])
    }
}

/// Returns the Arrow IPC schema message of `schema`, which a decoder reads before batches.
pub fn schema_bytes(schema: &ArrowSchema) -> beam::Result<Vec<u8>> {
    let options = IpcWriteOptions::default();
    let encoded = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
        schema,
        &mut DictionaryTracker::new(false),
        &options,
    );
    message_bytes(encoded, &options)
}

/// Encodes `batch` into Arrow IPC bytes (any dictionary batches plus one record batch) with its
/// row count.
pub fn encode_batch(batch: &RecordBatch) -> beam::Result<EncodedBatch> {
    let options = IpcWriteOptions::default();
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    if schema_has_dictionary(batch.schema_ref()) {
        // Assign the same dictionary IDs that `schema_bytes` wrote for this schema.
        let _ = generator.schema_to_bytes_with_dictionary_tracker(
            batch.schema_ref(),
            &mut tracker,
            &options,
        );
    }
    let (dictionaries, encoded) = generator.encode(
        batch,
        &mut tracker,
        &options,
        &mut CompressionContext::default(),
    )?;
    let mut bytes = Vec::new();
    for dictionary in dictionaries {
        write_message(&mut bytes, dictionary, &options)?;
    }
    write_message(&mut bytes, encoded, &options)?;
    Ok(EncodedBatch {
        bytes,
        rows: i64::try_from(batch.num_rows())?,
    })
}

fn schema_has_dictionary(schema: &ArrowSchema) -> bool {
    schema.fields().iter().any(|f| field_has_dictionary(f))
}

fn field_has_dictionary(field: &ArrowField) -> bool {
    match field.data_type() {
        DataType::Dictionary(_, _) => true,
        DataType::List(inner)
        | DataType::LargeList(inner)
        | DataType::FixedSizeList(inner, _)
        | DataType::ListView(inner)
        | DataType::LargeListView(inner)
        | DataType::Map(inner, _)
        | DataType::RunEndEncoded(_, inner) => field_has_dictionary(inner),
        DataType::Struct(fields) => fields.iter().any(|f| field_has_dictionary(f)),
        DataType::Union(fields, _) => fields.iter().any(|(_, f)| field_has_dictionary(f)),
        _ => false,
    }
}

/// Decodes one Arrow IPC record batch (with any leading dictionary batches) from `batch` using
/// the IPC schema message `schema`.
pub fn decode_batch(schema: &[u8], batch: Vec<u8>) -> beam::Result<RecordBatch> {
    let mut reader = StreamReader::try_new(Cursor::new(schema).chain(Cursor::new(batch)), None)?;
    let (schema_cursor, batch_cursor) = reader.get_ref().get_ref();
    if schema_cursor.position() as usize != schema.len() || batch_cursor.position() != 0 {
        return Err(beam::Error::msg(
            "The IPC schema bytes must hold exactly one schema message",
        ));
    }
    let decoded = reader
        .next()
        .transpose()?
        .ok_or_else(|| beam::Error::msg("The IPC bytes hold no record batch"))?;
    let (_, batch_cursor) = reader.get_ref().get_ref();
    match &batch_cursor.get_ref()[batch_cursor.position() as usize..] {
        [] | [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0] => Ok(decoded),
        _ => Err(beam::Error::msg(
            "The IPC batch bytes hold extra batches or trailing data",
        )),
    }
}

fn message_bytes(encoded: EncodedData, options: &IpcWriteOptions) -> beam::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    write_message(&mut bytes, encoded, options)?;
    Ok(bytes)
}

/// A [`RecordBatch`] whose [`DefaultCoder`] uses the Arrow IPC streaming format.
#[derive(Clone, Debug, PartialEq)]
pub struct ArrowRecordBatch(pub RecordBatch);

impl ArrowRecordBatch {
    pub fn new(batch: RecordBatch) -> Self {
        Self(batch)
    }
}

impl Deref for ArrowRecordBatch {
    type Target = RecordBatch;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for ArrowRecordBatch {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl From<RecordBatch> for ArrowRecordBatch {
    fn from(batch: RecordBatch) -> Self {
        Self(batch)
    }
}

impl From<ArrowRecordBatch> for RecordBatch {
    fn from(wrapper: ArrowRecordBatch) -> Self {
        wrapper.0
    }
}

/// Serializes and deserializes [`ArrowRecordBatch`]es using the Arrow IPC streaming format.
#[derive(Clone, Debug, Default)]
pub struct ArrowRecordBatchCoder;

impl Coder<ArrowRecordBatch> for ArrowRecordBatchCoder {
    fn urn(&self) -> &'static str {
        "beam:coder:arrow_record_batch:v1"
    }

    fn encode(
        &self,
        value: &ArrowRecordBatch,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        let mut buffer = Vec::new();
        {
            let mut stream_writer =
                StreamWriter::try_new(&mut buffer, &value.schema()).map_err(|e| {
                    CoderError::Format(format!("Failed to create Arrow IPC writer: {e}"))
                })?;
            stream_writer.write(&value.0).map_err(|e| {
                CoderError::Format(format!("Failed to write RecordBatch to Arrow IPC: {e}"))
            })?;
            stream_writer.finish().map_err(|e| {
                CoderError::Format(format!("Failed to finish Arrow IPC stream: {e}"))
            })?;
        }
        VarIntCoder::encode_varint(buffer.len() as i64, writer)?;
        writer.write_all(&buffer)?;
        Ok(())
    }

    fn decode(
        &self,
        reader: &mut &[u8],
        _context: Context,
    ) -> Result<ArrowRecordBatch, CoderError> {
        // `read_length_prefixed_slice` checks the length against the input before it reads. The
        // reader reads the IPC stream in place.
        let stream = read_length_prefixed_slice(reader)?;
        let mut stream_reader = StreamReader::try_new(stream, None)
            .map_err(|e| CoderError::Format(format!("Failed to create Arrow IPC reader: {e}")))?;
        let batch = stream_reader
            .next()
            .ok_or_else(|| {
                CoderError::Format("Arrow IPC stream contained no RecordBatch".to_string())
            })?
            .map_err(|e| {
                CoderError::Format(format!("Failed to read RecordBatch from Arrow IPC: {e}"))
            })?;
        Ok(ArrowRecordBatch(batch))
    }
}

impl DefaultCoder for ArrowRecordBatch {
    type Coder = ArrowRecordBatchCoder;

    fn coder() -> Self::Coder {
        ArrowRecordBatchCoder
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        Self::coder().encode(self, writer, Context::WholeStream)
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        Self::coder().decode(reader, Context::WholeStream)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder("beam:coder:arrow_record_batch:v1", vec![])
    }
}

/// Batch converter accumulating dynamically typed Beam [`Row`]s into [`ArrowRecordBatch`]es.
#[derive(Clone, Debug)]
pub struct ArrowRowBatchConverter {
    schema: Arc<Schema>,
}

impl ArrowRowBatchConverter {
    /// Creates a converter targeting the given Beam schema.
    pub fn new(schema: Arc<Schema>) -> Self {
        Self { schema }
    }
}

impl BatchConverter<Row, ArrowRecordBatch> for ArrowRowBatchConverter {
    type Buffer = Vec<Row>;

    fn create_buffer(&self) -> Self::Buffer {
        Vec::new()
    }

    fn push(&self, buffer: &mut Self::Buffer, element: Row) -> beam::Result {
        buffer.push(element);
        Ok(())
    }

    fn buffer_len(&self, buffer: &Self::Buffer) -> usize {
        buffer.len()
    }

    fn finish_batch(&self, buffer: Self::Buffer) -> beam::Result<ArrowRecordBatch> {
        let batch = rows_to_record_batch(&self.schema, &buffer)?;
        Ok(ArrowRecordBatch(batch))
    }

    fn explode(&self, batch: ArrowRecordBatch) -> beam::Result<Vec<Row>> {
        Ok(record_batch_to_rows(&batch.0, &self.schema)?)
    }
}

/// Batch converter accumulating strongly-typed `#[derive(BeamRow)]` structures into [`ArrowRecordBatch`]es.
pub struct ArrowBeamRowBatchConverter<T> {
    _marker: PhantomData<T>,
}

impl<T> ArrowBeamRowBatchConverter<T> {
    pub const fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<T> Clone for ArrowBeamRowBatchConverter<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for ArrowBeamRowBatchConverter<T> {}

impl<T> Default for ArrowBeamRowBatchConverter<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> fmt::Debug for ArrowBeamRowBatchConverter<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArrowBeamRowBatchConverter").finish()
    }
}

impl<T: BeamRow + Send + Sync + 'static> BatchConverter<T, ArrowRecordBatch>
    for ArrowBeamRowBatchConverter<T>
{
    type Buffer = Vec<T>;

    fn create_buffer(&self) -> Self::Buffer {
        Vec::new()
    }

    fn push(&self, buffer: &mut Self::Buffer, element: T) -> beam::Result {
        buffer.push(element);
        Ok(())
    }

    fn buffer_len(&self, buffer: &Self::Buffer) -> usize {
        buffer.len()
    }

    fn finish_batch(&self, buffer: Self::Buffer) -> beam::Result<ArrowRecordBatch> {
        let batch = beam_rows_to_record_batch(&buffer)?;
        Ok(ArrowRecordBatch(batch))
    }

    fn explode(&self, batch: ArrowRecordBatch) -> beam::Result<Vec<T>> {
        Ok(record_batch_to_beam_rows(&batch.0)?)
    }
}
