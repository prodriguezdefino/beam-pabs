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

//! Support functions for code that `#[derive(BeamRow)]` and `#[derive(BeamEnum)]` generate.
//! Not part of the stable public API: it changes together with the derive macros.

use std::sync::Arc;

use super::{
    AtomicType, BeamField, BeamRow, CoderError, Context, FieldMap, FieldType, FieldValue, Row,
    Schema, SchemaError, TypeInfo,
};
pub use crate::coders::row::header::{bit_is_null, read_row_header, write_row_header};
use crate::coders::row::{decode_field_value, encoding_order, skip_field_value};
use crate::coders::standard::{read_bytes, read_nested_bytes, write_bytes};
use crate::coders::{CoderRegistry, URN_ROW};

/// Field type for a `Vec<u8>` field annotated `#[beam(bytes)]`. `Vec<u8>` has no
/// [`BeamField`](super::BeamField) implementation (see the module docs).
pub fn bytes_field_type() -> FieldType {
    FieldType::bytes()
}

pub fn bytes_matches_field_type(field_type: &FieldType) -> bool {
    !field_type.nullable && matches!(field_type.type_info, TypeInfo::Atomic(AtomicType::Bytes))
}

pub fn bytes_to_field_value(value: &[u8]) -> Result<Option<FieldValue>, SchemaError> {
    Ok(Some(FieldValue::Bytes(value.to_vec())))
}

pub fn bytes_from_field_value(value: Option<&FieldValue>) -> Result<Vec<u8>, SchemaError> {
    from_field_value_arms!(value, Bytes, "BYTES", |v: &Vec<u8>| Ok(v.clone()))
}

pub fn bytes_encode_field(value: &[u8], writer: &mut Vec<u8>) -> Result<(), CoderError> {
    write_bytes(value, writer, Context::Nested)
}

pub fn bytes_decode_field(reader: &mut &[u8]) -> Result<Vec<u8>, CoderError> {
    read_bytes(reader, Context::Nested)
}

pub fn bytes_decode_null() -> Result<Vec<u8>, CoderError> {
    Err(CoderError::Schema(SchemaError::UnexpectedNull {
        expected: "BYTES".to_string(),
    }))
}

pub fn bytes_decode_matched_field(
    field_type: &FieldType,
    reader: &mut &[u8],
) -> Result<Vec<u8>, CoderError> {
    if matches!(field_type.type_info, TypeInfo::Atomic(AtomicType::Bytes)) {
        bytes_decode_field(reader)
    } else {
        let value = decode_field_value(field_type, reader)?;
        bytes_from_field_value(Some(&value)).map_err(CoderError::Schema)
    }
}

/// The field value of `value`, a value of a `#[derive(BeamRow)]` type.
#[inline]
pub fn row_to_field_value<T: BeamRow>(value: &T) -> Result<Option<FieldValue>, SchemaError> {
    value.to_row().map(|row| Some(FieldValue::Row(row)))
}

#[inline]
pub fn row_from_field_value<T: BeamRow>(value: Option<&FieldValue>) -> Result<T, SchemaError> {
    from_field_value_arms!(value, Row, "ROW", |row: &Row| T::from_row(row))
}

pub fn row_decode_null<T>() -> Result<T, CoderError> {
    Err(CoderError::Schema(SchemaError::UnexpectedNull {
        expected: "ROW".to_string(),
    }))
}

#[inline]
pub fn row_matches_type_info<T: BeamRow>(type_info: &TypeInfo) -> bool {
    matches!(type_info, TypeInfo::Row(inner) if T::matches_schema(inner))
}

/// Reads `T` from the bytes of a row of `writer`: in the layout of `T` when `writer` has
/// it, else by field name.
#[inline]
fn decode_row_of_writer<T: BeamRow>(
    writer: &Arc<Schema>,
    reader: &mut &[u8],
) -> Result<T, CoderError> {
    match T::field_map(writer)? {
        FieldMap::Same => T::decode_row_bytes(reader),
        FieldMap::ByName(indices) => T::decode_row_bytes_mapped(writer, &indices, reader),
    }
}

/// Reads a field of a `#[derive(BeamRow)]` type that the writer encoded with `field_type`.
#[inline]
pub fn row_decode_field_with_type<T: BeamRow>(
    field_type: &FieldType,
    reader: &mut &[u8],
) -> Result<T, CoderError> {
    if let TypeInfo::Row(writer) = &field_type.type_info {
        decode_row_of_writer(writer, reader)
    } else {
        let value = decode_field_value(field_type, reader)?;
        row_from_field_value(Some(&value)).map_err(CoderError::Schema)
    }
}

/// Reads an element of a `#[derive(BeamRow)]` type. `schema` is the schema of the writer,
/// and `field_map` its field map for `T` if the caller has it.
#[inline]
pub fn row_decode_element<T: BeamRow>(
    reader: &mut &[u8],
    schema: Option<&Arc<Schema>>,
    field_map: Option<&FieldMap>,
) -> Result<T, CoderError> {
    match (schema, field_map) {
        (None, _) | (_, Some(FieldMap::Same)) => T::decode_row_bytes(reader),
        (Some(writer), Some(FieldMap::ByName(indices))) => {
            T::decode_row_bytes_mapped(writer, indices, reader)
        }
        (Some(writer), None) => decode_row_of_writer(writer, reader),
    }
}

#[inline]
pub fn row_resolve_field_map<T: BeamRow>(schema: &Schema) -> Result<Option<FieldMap>, SchemaError> {
    T::field_map(schema).map(Some)
}

/// Registers the row coder with the schema of `T`.
pub fn row_register_coder<T: BeamRow, R: CoderRegistry + ?Sized>(registry: &R) -> String {
    registry.register_coder_with_payload(URN_ROW, vec![], T::beam_schema().to_proto_bytes())
}

/// Reads the non-null fields of `writer` in wire order, decoding matched reader fields and
/// skipping extra writer fields.
pub fn decode_mapped_fields(
    writer: &Schema,
    indices: &[Option<usize>],
    reader: &mut &[u8],
    mut decode_reader_field: impl FnMut(usize, &FieldType, &mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    let num_writer = writer.num_fields();
    let null_bits = read_row_header(num_writer, reader)?;
    let order = encoding_order(writer);
    for position in 0..num_writer {
        if bit_is_null(null_bits, position) {
            continue;
        }
        let writer_index = order.as_ref().map_or(position, |o| o[position]);
        let field_type = &writer.fields[writer_index].field_type;
        match indices
            .iter()
            .position(|&mapped| mapped == Some(writer_index))
        {
            Some(reader_index) => decode_reader_field(reader_index, field_type, reader)?,
            None => skip_field_value(field_type, reader)?,
        }
    }
    Ok(())
}

pub fn finish_mapped_field<F: BeamField>(
    decoded: Option<F>,
    writer_index: Option<usize>,
    name: &str,
) -> Result<F, CoderError> {
    match decoded {
        Some(value) => Ok(value),
        None => match writer_index {
            Some(_) => F::decode_null(),
            None if F::NULLABLE => F::decode_null(),
            None => Err(CoderError::Schema(SchemaError::FieldNotFound(
                name.to_string(),
            ))),
        },
    }
}

pub fn finish_mapped_bytes_field(
    decoded: Option<Vec<u8>>,
    writer_index: Option<usize>,
    name: &str,
) -> Result<Vec<u8>, CoderError> {
    match decoded {
        Some(value) => Ok(value),
        None => match writer_index {
            Some(_) => bytes_decode_null(),
            None => Err(CoderError::Schema(SchemaError::FieldNotFound(
                name.to_string(),
            ))),
        },
    }
}

pub fn encode_str_field(label: &str, writer: &mut Vec<u8>) -> Result<(), CoderError> {
    write_bytes(label.as_bytes(), writer, Context::Nested)
}

pub fn read_str_field<'a>(reader: &mut &'a [u8]) -> Result<&'a str, CoderError> {
    std::str::from_utf8(read_nested_bytes(reader)?)
        .map_err(|e| CoderError::Format(format!("Invalid UTF-8 in a STRING field: {e}")))
}

/// Returns the value at `index` of a row.
pub fn row_slot(
    values: &[Option<FieldValue>],
    index: usize,
) -> Result<Option<&FieldValue>, SchemaError> {
    values
        .get(index)
        .map(Option::as_ref)
        .ok_or(SchemaError::IndexOutOfBounds(index, values.len()))
}

/// Returns the value of the field `name` at `writer_index` of a row. A field that the row
/// does not have is null if `nullable`, and an error if not.
pub fn mapped_slot<'a>(
    values: &'a [Option<FieldValue>],
    writer_index: Option<usize>,
    nullable: bool,
    name: &str,
) -> Result<Option<&'a FieldValue>, SchemaError> {
    match writer_index {
        Some(index) => row_slot(values, index),
        None if nullable => Ok(None),
        None => Err(SchemaError::FieldNotFound(name.to_string())),
    }
}
