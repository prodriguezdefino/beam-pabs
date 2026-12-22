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

//! Encodes rows into Avro datums with the direct writer or with `arrow-avro`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_avro::schema::{
    AVRO_ENUM_SYMBOLS_METADATA_KEY, FingerprintStrategy, SCHEMA_METADATA_KEY,
};
use arrow_avro::writer::format::{AvroBinaryFormat, AvroSoeFormat};
use arrow_avro::writer::{Encoder as BatchEncoder, WriterBuilder};
use beam::schema::{BeamRow, Row, RowElement, Schema};
use beam_io_arrow::RowBatchBuilder;
use beam_io_arrow::arrow_array::cast::AsArray;
use beam_io_arrow::arrow_array::types::Int32Type;
use beam_io_arrow::arrow_array::{
    Array, ArrayRef, DictionaryArray, Int32Array, ListArray, MapArray, RecordBatch, StringArray,
    StructArray,
};
use beam_io_arrow::arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef};

use super::decode::build_decoder;
use super::{PLAIN_ID, WireFormat, avro_error};
use crate::datum_direct::DirectWriter;

/// Stateful datum encoder for one writer worker.
///
/// Compiles the Avro and Beam schemas once and writes datums directly into the caller buffer
/// when the direct encoder handles the schema. Falls back to `arrow-avro` for other schemas.
#[derive(Default)]
pub struct DatumEncoder(Option<Writer>);

enum Writer {
    Direct(DirectWriter),
    Arrow(Box<BatchWriter>),
}

struct BatchWriter {
    encoder: BatchEncoder,
    rows: RowBatchBuilder,
    conform: Conform,
}

/// How a batch of the row schema becomes a batch of the encoder schema.
enum Conform {
    /// The fields are equal, so the encoder takes the batch as it is.
    Same,
    /// The column types are equal, so the columns get the encoder schema with no cast.
    Relabel(SchemaRef),
    /// One or more column types differ, so each column follows its compiled cast plan.
    Cast {
        schema: SchemaRef,
        columns: Vec<ColumnCast>,
    },
}

/// Pre-compiled cast for one column of the `arrow-avro` fallback path.
enum ColumnCast {
    /// Source and target types match; share the column buffer.
    Identity,
    /// Avro enum: map strings to pre-parsed symbol indices and shared dictionary values.
    Enum(EnumDict),
    /// Struct whose child columns follow `children`.
    Struct {
        fields: Fields,
        children: Vec<ColumnCast>,
    },
    /// List whose item column follows `values`.
    List {
        item: Arc<Field>,
        values: Box<ColumnCast>,
    },
    /// Map whose entry struct columns follow `children`.
    Map {
        entries: Arc<Field>,
        entry_fields: Fields,
        children: Vec<ColumnCast>,
        sorted: bool,
    },
    /// Any other Arrow cast.
    Arrow(DataType),
}

/// Pre-parsed Avro enum symbols for the `arrow-avro` fallback path.
struct EnumDict {
    indices: HashMap<String, i32>,
    values: ArrayRef,
}

impl DatumEncoder {
    /// Encodes `element`, a row element of `row_schema`, into `buffer` using `avro_schema`
    /// and `format`.
    ///
    /// The first call builds the encoder. Later calls use the same encoder, so give each call
    /// the same `avro_schema`, `format` and `row_schema`.
    ///
    /// # Errors
    ///
    /// Fails if `element` does not match `avro_schema` or cannot encode.
    pub fn encode_row_element(
        &mut self,
        avro_schema: &Arc<str>,
        format: WireFormat,
        row_schema: &Schema,
        element: &RowElement,
        buffer: &mut Vec<u8>,
    ) -> Result<(), String> {
        self.encode_with(
            avro_schema,
            format,
            row_schema,
            buffer,
            |direct, out| direct.encode_row_element(element, out),
            |rows| rows.append(element),
        )
    }

    /// Encodes `row` as [`encode_row_element`](Self::encode_row_element) does.
    ///
    /// # Errors
    ///
    /// Fails if `row` does not match `avro_schema` or cannot encode.
    pub fn encode_row(
        &mut self,
        avro_schema: &Arc<str>,
        format: WireFormat,
        row_schema: &Schema,
        row: &Row,
        buffer: &mut Vec<u8>,
    ) -> Result<(), String> {
        self.encode_with(
            avro_schema,
            format,
            row_schema,
            buffer,
            |direct, out| direct.encode_row(row, out),
            |rows| rows.append_row(row),
        )
    }

    /// Encodes `value`, a value of a `#[derive(BeamRow)]` type, with no [`Row`] between them.
    /// `row_schema` is the schema of `T`. See [`encode_row_element`](Self::encode_row_element).
    ///
    /// # Errors
    ///
    /// Fails if `value` does not match `avro_schema` or cannot encode.
    pub fn encode_beam_row<T: BeamRow>(
        &mut self,
        avro_schema: &Arc<str>,
        format: WireFormat,
        row_schema: &Schema,
        value: &T,
        buffer: &mut Vec<u8>,
    ) -> Result<(), String> {
        self.encode_with(
            avro_schema,
            format,
            row_schema,
            buffer,
            |direct, out| direct.encode_beam_row(value, out),
            |rows| rows.append_beam_row(value),
        )
    }

    fn encode_with(
        &mut self,
        avro_schema: &Arc<str>,
        format: WireFormat,
        row_schema: &Schema,
        buffer: &mut Vec<u8>,
        direct: impl FnOnce(&mut DirectWriter, &mut Vec<u8>) -> Result<(), String>,
        arrow: impl FnOnce(&mut RowBatchBuilder) -> beam_io_arrow::Result<()>,
    ) -> Result<(), String> {
        let writer = match &mut self.0 {
            Some(writer) => writer,
            slot @ None => slot.insert(Writer::new(avro_schema, format, row_schema)?),
        };
        let (encoded, reset) = match writer {
            Writer::Direct(writer) => (direct(writer, buffer), false),
            Writer::Arrow(writer) => (writer.encode(arrow, buffer), true),
        };
        if reset && encoded.is_err() {
            // The builder or the encoder can hold part of a row after a failure; drop them.
            self.0 = None;
        }
        encoded
    }
}

impl Writer {
    fn new(
        avro_schema: &Arc<str>,
        format: WireFormat,
        row_schema: &Schema,
    ) -> Result<Self, String> {
        if let Some(direct) = DirectWriter::try_new(avro_schema, format, row_schema) {
            return Ok(Self::Direct(direct));
        }
        BatchWriter::new(avro_schema, format, row_schema).map(|w| Self::Arrow(Box::new(w)))
    }
}

impl BatchWriter {
    fn new(
        avro_schema: &Arc<str>,
        format: WireFormat,
        row_schema: &Schema,
    ) -> Result<Self, String> {
        let encoder = build_encoder(avro_schema, format)?;
        let source = beam_io_arrow::beam_to_arrow_schema(row_schema).map_err(|e| e.to_string())?;
        let target = encoder.schema();
        let same_types = source.fields().len() == target.fields().len()
            && source
                .fields()
                .iter()
                .zip(target.fields())
                .all(|(source, target)| source.data_type() == target.data_type());
        let conform = if source.fields() == target.fields() {
            Conform::Same
        } else if same_types {
            Conform::Relabel(target)
        } else {
            let columns = compile_casts(source.fields(), target.fields())?;
            Conform::Cast {
                schema: target,
                columns,
            }
        };
        Ok(Self {
            encoder,
            rows: RowBatchBuilder::new(row_schema).map_err(|e| e.to_string())?,
            conform,
        })
    }

    fn encode(
        &mut self,
        append: impl FnOnce(&mut RowBatchBuilder) -> beam_io_arrow::Result<()>,
        buffer: &mut Vec<u8>,
    ) -> Result<(), String> {
        buffer.clear();
        append(&mut self.rows).map_err(|e| e.to_string())?;
        let batch = self.rows.finish().map_err(|e| e.to_string())?;
        let batch = match &self.conform {
            Conform::Same => batch,
            Conform::Relabel(schema) => {
                let (_, columns, _) = batch.into_parts();
                RecordBatch::try_new(Arc::clone(schema), columns).map_err(avro_error)?
            }
            Conform::Cast { schema, columns } => cast_batch(&batch, Arc::clone(schema), columns)?,
        };
        self.encoder.encode(&batch).map_err(avro_error)?;
        // The batch has one row, so the encoded bytes are its datum.
        let encoded = self.encoder.flush();
        buffer.extend_from_slice(encoded.bytes());
        Ok(())
    }
}

pub(super) fn build_encoder(
    avro_schema: &Arc<str>,
    format: WireFormat,
) -> Result<BatchEncoder, String> {
    let arrow_schema = build_decoder(
        avro_schema,
        &HashMap::from([(PLAIN_ID, Arc::clone(avro_schema))]),
    )?
    .schema();
    let metadata = HashMap::from([(SCHEMA_METADATA_KEY.to_string(), avro_schema.to_string())]);
    let builder = WriterBuilder::new(ArrowSchema::new_with_metadata(
        arrow_schema.fields().clone(),
        metadata,
    ));
    match format {
        WireFormat::Plain => builder.build_encoder::<AvroBinaryFormat>(),
        WireFormat::Confluent(id) => builder
            .with_fingerprint_strategy(FingerprintStrategy::Id(id))
            .build_encoder::<AvroSoeFormat>(),
    }
    .map_err(|e| format!("Avro: {e}"))
}

fn compile_casts(source: &Fields, target: &Fields) -> Result<Vec<ColumnCast>, String> {
    if source.len() != target.len() {
        return Err(format!(
            "The rows have {} fields, but the Avro schema has {}",
            source.len(),
            target.len(),
        ));
    }
    source
        .iter()
        .zip(target)
        .map(|(source, target)| compile_cast(source.data_type(), target))
        .collect()
}

/// Compiles a cast plan from `source` to `target`, parsing enum symbol tables once.
fn compile_cast(source: &DataType, target: &Field) -> Result<ColumnCast, String> {
    if source == target.data_type() {
        return Ok(ColumnCast::Identity);
    }
    if let Some(symbols) = target.metadata().get(AVRO_ENUM_SYMBOLS_METADATA_KEY) {
        return compile_enum_dict(symbols).map(ColumnCast::Enum);
    }
    match (source, target.data_type()) {
        (DataType::Struct(source_fields), DataType::Struct(target_fields))
            if source_fields.len() == target_fields.len() =>
        {
            Ok(ColumnCast::Struct {
                fields: target_fields.clone(),
                children: compile_casts(source_fields, target_fields)?,
            })
        }
        (DataType::List(source_item), DataType::List(target_item)) => Ok(ColumnCast::List {
            item: Arc::clone(target_item),
            values: Box::new(compile_cast(source_item.data_type(), target_item)?),
        }),
        (DataType::Map(source_entries, _), DataType::Map(target_entries, sorted)) => {
            match (source_entries.data_type(), target_entries.data_type()) {
                (DataType::Struct(source_kv), DataType::Struct(target_kv))
                    if source_kv.len() == target_kv.len() =>
                {
                    Ok(ColumnCast::Map {
                        entries: Arc::clone(target_entries),
                        entry_fields: target_kv.clone(),
                        children: compile_casts(source_kv, target_kv)?,
                        sorted: *sorted,
                    })
                }
                _ => Ok(ColumnCast::Arrow(target.data_type().clone())),
            }
        }
        _ => Ok(ColumnCast::Arrow(target.data_type().clone())),
    }
}

fn compile_enum_dict(raw_symbols: &str) -> Result<EnumDict, String> {
    let symbols: Vec<String> = serde_json::from_str(raw_symbols)
        .map_err(|e| format!("The enum symbols are not JSON: {e}"))?;
    let mut indices = HashMap::with_capacity(symbols.len());
    for (index, symbol) in symbols.iter().enumerate() {
        let index =
            i32::try_from(index).map_err(|_| format!("The enum has too many symbols ({index})"))?;
        indices.insert(symbol.clone(), index);
    }
    let values: ArrayRef = Arc::new(StringArray::from(symbols));
    Ok(EnumDict { indices, values })
}

fn cast_batch(
    batch: &RecordBatch,
    schema: SchemaRef,
    plans: &[ColumnCast],
) -> Result<RecordBatch, String> {
    let columns = cast_columns(batch.columns(), plans)?;
    RecordBatch::try_new(schema, columns).map_err(avro_error)
}

fn cast_columns(columns: &[ArrayRef], plans: &[ColumnCast]) -> Result<Vec<ArrayRef>, String> {
    columns
        .iter()
        .zip(plans)
        .map(|(column, plan)| cast_column(column, plan))
        .collect()
}

/// Casts `column` using its pre-compiled `plan`, reusing parsed enum dictionaries.
fn cast_column(column: &ArrayRef, plan: &ColumnCast) -> Result<ArrayRef, String> {
    match plan {
        ColumnCast::Identity => Ok(Arc::clone(column)),
        ColumnCast::Enum(dict) => cast_enum(column, dict),
        ColumnCast::Struct { fields, children } => {
            let Some(array) = column.as_struct_opt() else {
                return Err("A struct column does not match the encoder schema".to_string());
            };
            cast_struct(array, fields, children).map(|array| Arc::new(array) as ArrayRef)
        }
        ColumnCast::List { item, values } => {
            let Some(array) = column.as_list_opt::<i32>() else {
                return Err("A list column does not match the encoder schema".to_string());
            };
            ListArray::try_new(
                Arc::clone(item),
                array.offsets().clone(),
                cast_column(array.values(), values)?,
                array.nulls().cloned(),
            )
            .map(|array| Arc::new(array) as ArrayRef)
            .map_err(avro_error)
        }
        ColumnCast::Map {
            entries,
            entry_fields,
            children,
            sorted,
        } => {
            let Some(array) = column.as_map_opt() else {
                return Err("A map column does not match the encoder schema".to_string());
            };
            MapArray::try_new(
                Arc::clone(entries),
                array.offsets().clone(),
                cast_struct(array.entries(), entry_fields, children)?,
                array.nulls().cloned(),
                *sorted,
            )
            .map(|array| Arc::new(array) as ArrayRef)
            .map_err(avro_error)
        }
        ColumnCast::Arrow(data_type) => arrow_cast::cast(column, data_type).map_err(avro_error),
    }
}

fn cast_struct(
    array: &StructArray,
    fields: &Fields,
    children: &[ColumnCast],
) -> Result<StructArray, String> {
    if fields.is_empty() {
        return Ok(StructArray::new_empty_fields(
            array.len(),
            array.nulls().cloned(),
        ));
    }
    let children = cast_columns(array.columns(), children)?;
    StructArray::try_new(fields.clone(), children, array.nulls().cloned()).map_err(avro_error)
}

fn cast_enum(column: &ArrayRef, dict: &EnumDict) -> Result<ArrayRef, String> {
    let cast_buf;
    let strings = if let Some(strings) = column.as_any().downcast_ref::<StringArray>() {
        strings
    } else {
        cast_buf = arrow_cast::cast(column, &DataType::Utf8).map_err(avro_error)?;
        cast_buf
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| "An enum column is not strings".to_string())?
    };
    let keys = strings
        .iter()
        .map(|value| {
            value
                .map(|value| {
                    dict.indices
                        .get(value)
                        .copied()
                        .ok_or_else(|| format!("'{value}' is not a symbol of the enum"))
                })
                .transpose()
        })
        .collect::<Result<Int32Array, _>>()?;
    DictionaryArray::<Int32Type>::try_new(keys, Arc::clone(&dict.values))
        .map(|array| Arc::new(array) as ArrayRef)
        .map_err(avro_error)
}
