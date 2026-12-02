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

//! Fixtures and a reference `arrow-avro` encoder for the datum tests.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{
    AVRO_ENUM_SYMBOLS_METADATA_KEY, AvroSchema, Fingerprint, FingerprintAlgorithm,
    FingerprintStrategy, SCHEMA_METADATA_KEY, SchemaStore,
};
use arrow_avro::writer::WriterBuilder;
use arrow_avro::writer::format::{AvroBinaryFormat, AvroSoeFormat};
use beam::schema::{FieldValue, Row, RowElement, Schema};
use beam_io_arrow::RowBatchBuilder;
use beam_io_arrow::arrow_array::cast::AsArray;
use beam_io_arrow::arrow_array::types::Int32Type;
use beam_io_arrow::arrow_array::{
    Array, ArrayRef, DictionaryArray, Int32Array, ListArray, MapArray, RecordBatch, StringArray,
    StructArray,
};
use beam_io_arrow::arrow_schema::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema};
use beam_io_avro::datum::{
    CONFLUENT_MAGIC, DatumDecoder, DatumEncoder, Frame, PLAIN_ID, WireFormat,
};

pub(super) const PERSON: &str = r#"{"type": "record", "name": "Person", "fields": [
    {"name": "id", "type": "long"},
    {"name": "name", "type": "string"}
]}"#;

pub(super) fn person(row_schema: &Arc<Schema>, id: i64, name: &str) -> Row {
    Row::new(
        Arc::clone(row_schema),
        vec![
            Some(FieldValue::Int64(id)),
            Some(FieldValue::String(name.into())),
        ],
    )
    .unwrap()
}

pub(super) fn encode_plain(
    encoder: &mut DatumEncoder,
    row_schema: &Schema,
    row: &RowElement,
) -> Vec<u8> {
    let schema: Arc<str> = PERSON.into();
    let mut bytes = Vec::new();
    encoder
        .encode_row_element(&schema, WireFormat::Plain, row_schema, row, &mut bytes)
        .unwrap();
    bytes
}

/// Encodes one `Row` directly through `arrow-avro`'s `BatchEncoder` for byte-for-byte parity.
fn arrow_avro_encode(
    avro_schema: &str,
    format: WireFormat,
    row_schema: &Schema,
    row: &Row,
) -> Vec<u8> {
    let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
    store
        .set(
            Fingerprint::Id(PLAIN_ID),
            AvroSchema::new(avro_schema.to_string()),
        )
        .unwrap();
    let target = ReaderBuilder::new()
        .with_reader_schema(AvroSchema::new(avro_schema.to_string()))
        .with_writer_schema_store(store)
        .build_decoder()
        .unwrap()
        .schema();
    let metadata = HashMap::from([(SCHEMA_METADATA_KEY.to_string(), avro_schema.to_string())]);
    let builder = WriterBuilder::new(ArrowSchema::new_with_metadata(
        target.fields().clone(),
        metadata,
    ));
    let mut encoder = match format {
        WireFormat::Plain => builder.build_encoder::<AvroBinaryFormat>(),
        WireFormat::Confluent(id) => builder
            .with_fingerprint_strategy(FingerprintStrategy::Id(id))
            .build_encoder::<AvroSoeFormat>(),
    }
    .unwrap();
    let mut rows = RowBatchBuilder::new(row_schema).unwrap();
    rows.append_row(row).unwrap();
    let batch = rows.finish().unwrap();
    let target_schema = encoder.schema();
    let columns = ref_cast_columns(batch.columns(), target_schema.fields());
    let conformed = RecordBatch::try_new(target_schema, columns).unwrap();
    encoder.encode(&conformed).unwrap();
    encoder.flush().bytes().to_vec()
}

fn ref_cast_columns(columns: &[ArrayRef], fields: &Fields) -> Vec<ArrayRef> {
    columns
        .iter()
        .zip(fields)
        .map(|(column, field)| ref_cast_column(column, field))
        .collect()
}

fn ref_cast_column(column: &ArrayRef, field: &ArrowField) -> ArrayRef {
    if column.data_type() == field.data_type() {
        return Arc::clone(column);
    }
    if let Some(raw_symbols) = field.metadata().get(AVRO_ENUM_SYMBOLS_METADATA_KEY) {
        let symbols: Vec<String> = serde_json::from_str(raw_symbols).unwrap();
        let strings = arrow_cast::cast(column, &DataType::Utf8).unwrap();
        let strings = strings.as_any().downcast_ref::<StringArray>().unwrap();
        let keys: Int32Array = strings
            .iter()
            .map(|val| {
                val.map(|s| {
                    let pos = symbols.iter().position(|sym| sym == s).unwrap();
                    i32::try_from(pos).unwrap()
                })
            })
            .collect();
        let values: ArrayRef = Arc::new(StringArray::from(symbols));
        return Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).unwrap());
    }
    match field.data_type() {
        DataType::Struct(fields) => {
            if let Some(array) = column.as_struct_opt() {
                let children = ref_cast_columns(array.columns(), fields);
                let struct_array =
                    StructArray::try_new(fields.clone(), children, array.nulls().cloned()).unwrap();
                Arc::new(struct_array)
            } else {
                arrow_cast::cast(column, field.data_type()).unwrap()
            }
        }
        DataType::List(item) => {
            if let Some(array) = column.as_list_opt::<i32>() {
                Arc::new(
                    ListArray::try_new(
                        Arc::clone(item),
                        array.offsets().clone(),
                        ref_cast_column(array.values(), item),
                        array.nulls().cloned(),
                    )
                    .unwrap(),
                )
            } else {
                arrow_cast::cast(column, field.data_type()).unwrap()
            }
        }
        DataType::Map(entries, sorted) => {
            if let Some(array) = column.as_map_opt() {
                let DataType::Struct(fields) = entries.data_type() else {
                    panic!("map entries struct");
                };
                let children = ref_cast_columns(array.entries().columns(), fields);
                let pairs = StructArray::try_new(
                    fields.clone(),
                    children,
                    array.entries().nulls().cloned(),
                )
                .unwrap();
                Arc::new(
                    MapArray::try_new(
                        Arc::clone(entries),
                        array.offsets().clone(),
                        pairs,
                        array.nulls().cloned(),
                        *sorted,
                    )
                    .unwrap(),
                )
            } else {
                arrow_cast::cast(column, field.data_type()).unwrap()
            }
        }
        other => arrow_cast::cast(column, other).unwrap(),
    }
}

pub(super) fn decode_single(
    avro_schema: &Arc<str>,
    row_schema: &Arc<Schema>,
    format: WireFormat,
    bytes: &[u8],
) -> Row {
    let frame = match format {
        WireFormat::Plain => Frame {
            schema_id: PLAIN_ID,
            datum: bytes,
        },
        WireFormat::Confluent(id) => {
            let [a, b, c, d] = id.to_be_bytes();
            assert_eq!(&bytes[..5], &[CONFLUENT_MAGIC, a, b, c, d]);
            Frame {
                schema_id: id,
                datum: &bytes[5..],
            }
        }
    };
    let mut decoder = DatumDecoder::default();
    decoder
        .decode_frames(avro_schema, row_schema, &[frame], |_| {
            Ok(Arc::clone(avro_schema))
        })
        .pop()
        .unwrap()
        .unwrap()
}

pub(super) fn assert_matches_arrow_avro(
    encoder: &mut DatumEncoder,
    buffer: &mut Vec<u8>,
    avro_schema: &Arc<str>,
    format: WireFormat,
    row_schema: &Schema,
    row: &Row,
) -> Vec<u8> {
    let expected = arrow_avro_encode(avro_schema, format, row_schema, row);

    encoder
        .encode_row(avro_schema, format, row_schema, row, buffer)
        .unwrap();
    assert_eq!(buffer.as_slice(), expected.as_slice(), "encode_row");

    let as_row = RowElement::Row(row.clone());
    encoder
        .encode_row_element(avro_schema, format, row_schema, &as_row, buffer)
        .unwrap();
    assert_eq!(
        buffer.as_slice(),
        expected.as_slice(),
        "encode_row_element(Row)"
    );

    let as_encoded = RowElement::Encoded(row.to_row_bytes().unwrap());
    encoder
        .encode_row_element(avro_schema, format, row_schema, &as_encoded, buffer)
        .unwrap();
    assert_eq!(
        buffer.as_slice(),
        expected.as_slice(),
        "encode_row_element(Encoded)"
    );

    expected
}
