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

use std::str;
use std::sync::Arc;

use super::{
    AtomicType, BeamField, BeamRow, CoderError, Context, FieldMap, FieldType, FieldValue, Row,
    Schema, SchemaError, TypeInfo, from_field_value_arms,
};
pub use crate::coders::row::header::{bit_is_null, read_row_header, write_row_header};
use crate::coders::row::{
    check_supported_schema, decode_field_value, encoding_order, row_schema_wire_payload,
    skip_field_value, unexpected_null_field,
};
use crate::coders::standard::{read_bytes, read_nested_bytes, write_bytes};
use crate::coders::{CoderRegistry, URN_ROW};
use crate::schema::Field;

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

pub fn bytes_encode_field(value: &[u8], output: &mut Vec<u8>) -> Result<(), CoderError> {
    write_bytes(value, output, Context::Nested)
}

pub fn bytes_decode_field(input: &mut &[u8]) -> Result<Vec<u8>, CoderError> {
    read_bytes(input, Context::Nested)
}

fn unexpected_null(expected: &'static str) -> CoderError {
    CoderError::Schema(SchemaError::UnexpectedNull {
        expected: expected.to_string(),
    })
}

pub fn bytes_decode_null() -> Result<Vec<u8>, CoderError> {
    Err(unexpected_null("BYTES"))
}

pub fn bytes_decode_matched_field(
    field_type: &FieldType,
    input: &mut &[u8],
) -> Result<Vec<u8>, CoderError> {
    if matches!(field_type.type_info, TypeInfo::Atomic(AtomicType::Bytes)) {
        bytes_decode_field(input)
    } else {
        let value = decode_field_value(field_type, input)?;
        bytes_from_field_value(Some(&value)).map_err(CoderError::Schema)
    }
}

/// Returns true when `schema` uses a wire encoding supported by the row coder.
pub fn schema_is_supported(schema: &Schema) -> bool {
    check_supported_schema(schema).is_ok()
}

/// Returns the field value of `value`, a value of a `#[derive(BeamRow)]` type.
pub fn row_to_field_value<T: BeamRow>(value: &T) -> Result<Option<FieldValue>, SchemaError> {
    value.to_row().map(|row| Some(FieldValue::Row(row)))
}

pub fn row_from_field_value<T: BeamRow>(value: Option<&FieldValue>) -> Result<T, SchemaError> {
    from_field_value_arms!(value, Row, "ROW", |row: &Row| T::from_row(row))
}

pub fn row_decode_null<T>() -> Result<T, CoderError> {
    Err(unexpected_null("ROW"))
}

pub fn row_matches_type_info<T: BeamRow>(type_info: &TypeInfo) -> bool {
    matches!(type_info, TypeInfo::Row(inner) if T::matches_schema(inner))
}

/// Reads `T` from the bytes of a row of `writer`: in the layout of `T` when `writer` has
/// it, else by field name.
fn decode_row_of_writer<T: BeamRow>(
    writer: &Arc<Schema>,
    input: &mut &[u8],
) -> Result<T, CoderError> {
    check_supported_schema(writer)?;
    match T::field_map(writer)? {
        FieldMap::Same => T::decode_row_bytes(input),
        FieldMap::ByName(indices) => T::decode_row_bytes_mapped(writer, &indices, input),
    }
}

/// Reads a field of a `#[derive(BeamRow)]` type that the writer encoded with `field_type`.
pub fn row_decode_field_with_type<T: BeamRow>(
    field_type: &FieldType,
    input: &mut &[u8],
) -> Result<T, CoderError> {
    if let TypeInfo::Row(writer) = &field_type.type_info {
        decode_row_of_writer(writer, input)
    } else {
        let value = decode_field_value(field_type, input)?;
        row_from_field_value(Some(&value)).map_err(CoderError::Schema)
    }
}

/// Reads an element of a `#[derive(BeamRow)]` type. `schema` is the schema of the writer,
/// and `field_map` its field map for `T` if the caller has it.
pub fn row_decode_element<T: BeamRow>(
    input: &mut &[u8],
    schema: Option<&Arc<Schema>>,
    field_map: Option<&FieldMap>,
) -> Result<T, CoderError> {
    if let Some(writer) = schema {
        check_supported_schema(writer)?;
    }
    match (schema, field_map) {
        (None, _) | (_, Some(FieldMap::Same)) => T::decode_row_bytes(input),
        (Some(writer), Some(FieldMap::ByName(indices))) => {
            T::decode_row_bytes_mapped(writer, indices, input)
        }
        (Some(writer), None) => decode_row_of_writer(writer, input),
    }
}

pub fn row_resolve_field_map<T: BeamRow>(schema: &Schema) -> Result<Option<FieldMap>, SchemaError> {
    T::field_map(schema).map(Some)
}

/// Registers the row coder with the schema of `T`.
pub fn row_register_coder<T: BeamRow, R: CoderRegistry + ?Sized>(registry: &R) -> String {
    registry.register_coder_with_payload(
        URN_ROW,
        vec![],
        row_schema_wire_payload(&T::beam_schema()),
    )
}

/// Maximum writer field count stored in the stack lookup array of [`ReverseFieldMap`].
const STACK_REVERSE_MAP_LIMIT: usize = 64;
/// Maximum reader field count whose indices fit in `u8` slots of [`ReverseFieldMap::Small`].
const MAX_SMALL_READER_FIELDS: usize = (u8::MAX as usize) + 1;
/// Reader field count at or below which linear scan avoids initializing the stack lookup array.
const LINEAR_REVERSE_MAP_READER_LIMIT: usize = 8;

/// Maps a writer field index back to its matching reader field index.
enum ReverseFieldMap<'a> {
    Small([Option<u8>; STACK_REVERSE_MAP_LIMIT]),
    Linear(&'a [Option<usize>]),
}

impl<'a> ReverseFieldMap<'a> {
    fn new(num_writer: usize, indices: &'a [Option<usize>]) -> Self {
        if indices.len() <= LINEAR_REVERSE_MAP_READER_LIMIT
            || num_writer > STACK_REVERSE_MAP_LIMIT
            || indices.len() > MAX_SMALL_READER_FIELDS
        {
            return Self::Linear(indices);
        }
        let mut map = [None; STACK_REVERSE_MAP_LIMIT];
        for (reader_index, mapped) in indices.iter().enumerate() {
            // Keep the first matching reader index to match `Linear`'s `Iterator::position`.
            if let Some(writer_index) = *mapped
                && let Some(slot) = map.get_mut(writer_index)
                && slot.is_none()
                && let Ok(small_reader) = u8::try_from(reader_index)
            {
                *slot = Some(small_reader);
            }
        }
        Self::Small(map)
    }

    fn reader_index(&self, writer_index: usize) -> Option<usize> {
        match self {
            Self::Small(map) => map.get(writer_index).copied().flatten().map(usize::from),
            Self::Linear(indices) => indices
                .iter()
                .position(|&mapped| mapped == Some(writer_index)),
        }
    }
}

fn decode_or_skip_mapped_field(
    position: usize,
    writer_index: usize,
    field: &Field,
    null_bits: &[u8],
    reverse: &ReverseFieldMap<'_>,
    input: &mut &[u8],
    decode_reader_field: &mut impl FnMut(usize, &FieldType, &mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    if !null_bits.is_empty() && bit_is_null(null_bits, position) {
        if !field.field_type.nullable {
            return Err(unexpected_null_field(field));
        }
        return Ok(());
    }
    match reverse.reader_index(writer_index) {
        Some(reader_index) => decode_reader_field(reader_index, &field.field_type, input),
        None => skip_field_value(&field.field_type, input).map_err(CoderError::from),
    }
}

/// Reads the non-null fields of `writer` in wire order, decoding matched reader fields and
/// skipping extra writer fields.
pub fn decode_mapped_fields(
    writer: &Schema,
    indices: &[Option<usize>],
    input: &mut &[u8],
    mut decode_reader_field: impl FnMut(usize, &FieldType, &mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    check_supported_schema(writer)?;
    if !writer.encoding_positions_set {
        return decode_mapped_in_schema_order(
            writer.fields(),
            indices,
            input,
            &mut decode_reader_field,
        );
    }
    decode_mapped_reordered(writer, indices, input, &mut decode_reader_field)
}

fn decode_mapped_in_schema_order(
    fields: &[Field],
    indices: &[Option<usize>],
    input: &mut &[u8],
    decode_reader_field: &mut impl FnMut(usize, &FieldType, &mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    let null_bits = read_row_header(fields.len(), input)?;
    let reverse = ReverseFieldMap::new(fields.len(), indices);
    for (position, field) in fields.iter().enumerate() {
        decode_or_skip_mapped_field(
            position,
            position,
            field,
            null_bits,
            &reverse,
            input,
            decode_reader_field,
        )?;
    }
    Ok(())
}

fn decode_mapped_reordered(
    writer: &Schema,
    indices: &[Option<usize>],
    input: &mut &[u8],
    decode_reader_field: &mut impl FnMut(usize, &FieldType, &mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    let Some(order) = encoding_order(writer)? else {
        return decode_mapped_in_schema_order(writer.fields(), indices, input, decode_reader_field);
    };
    let fields = writer.fields();
    let null_bits = read_row_header(fields.len(), input)?;
    let reverse = ReverseFieldMap::new(fields.len(), indices);
    for (position, &writer_index) in order.iter().enumerate() {
        let Some(field) = fields.get(writer_index) else {
            return Err(CoderError::Format(format!(
                "Field index {writer_index} out of bounds for schema"
            )));
        };
        decode_or_skip_mapped_field(
            position,
            writer_index,
            field,
            null_bits,
            &reverse,
            input,
            decode_reader_field,
        )?;
    }
    Ok(())
}

pub fn finish_mapped_field<F: BeamField>(
    decoded: Option<F>,
    writer_index: Option<usize>,
    name: &str,
) -> Result<F, CoderError> {
    match (decoded, writer_index) {
        (Some(value), _) => Ok(value),
        (None, Some(_)) => F::decode_null(),
        (None, None) if F::NULLABLE => F::decode_null(),
        (None, None) => Err(CoderError::Schema(SchemaError::FieldNotFound(
            name.to_string(),
        ))),
    }
}

pub fn finish_mapped_bytes_field(
    decoded: Option<Vec<u8>>,
    writer_index: Option<usize>,
    name: &str,
) -> Result<Vec<u8>, CoderError> {
    match (decoded, writer_index) {
        (Some(value), _) => Ok(value),
        (None, Some(_)) => bytes_decode_null(),
        (None, None) => Err(CoderError::Schema(SchemaError::FieldNotFound(
            name.to_string(),
        ))),
    }
}

pub fn encode_str_field(label: &str, output: &mut Vec<u8>) -> Result<(), CoderError> {
    write_bytes(label.as_bytes(), output, Context::Nested)
}

pub fn read_str_field<'a>(input: &mut &'a [u8]) -> Result<&'a str, CoderError> {
    str::from_utf8(read_nested_bytes(input)?)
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
