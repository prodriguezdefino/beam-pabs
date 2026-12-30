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

//! Decodes row field values with the field types of the schema.

use super::RowCoder;
use super::plan::{ResolvedType, resolve_logical_type, unsupported_nullable_logical};
use crate::coders::iterable::decode_strict_inline_iterable;
use crate::coders::standard::{
    VarIntCoder, cautious_reserve_count, consumed, read_bool, read_count, read_f32, read_f64,
    read_i8, read_i16, read_i32_varint, read_nested_bytes, read_presence, read_timestamp,
};
use crate::coders::traits::CoderError;
use crate::schema::logical::read_decimal_parts;
use crate::schema::{AtomicType, FieldType, FieldValue, MapEntry, TypeInfo};

pub(crate) fn decode_field_value(
    field_type: &FieldType,
    input: &mut &[u8],
) -> Result<FieldValue, CoderError> {
    match &field_type.type_info {
        TypeInfo::Atomic(atomic) => decode_atomic_value(*atomic, input),
        TypeInfo::Array(elem_type) | TypeInfo::Iterable(elem_type) => {
            decode_array_elements(elem_type.nullable, input, |i| {
                decode_field_value(elem_type, i)
            })
        }
        TypeInfo::Map(k_type, v_type) => decode_map_entries(
            k_type.nullable,
            v_type.nullable,
            input,
            |i| decode_field_value(k_type, i),
            |i| decode_field_value(v_type, i),
        ),
        TypeInfo::Row(inner_schema) => {
            RowCoder::decode_row(inner_schema, input).map(FieldValue::Row)
        }
        TypeInfo::Logical {
            urn,
            representation,
            ..
        } => decode_logical_field_value(urn, representation, input),
    }
}

fn decode_logical_field_value(
    urn: &str,
    representation: &FieldType,
    input: &mut &[u8],
) -> Result<FieldValue, CoderError> {
    match resolve_logical_type(urn, representation).map_err(unsupported_nullable_logical)? {
        ResolvedType::Atomic(atomic) => decode_atomic_value(atomic, input),
        ResolvedType::Decimal => decode_decimal(input),
        ResolvedType::MillisInstant => Ok(FieldValue::Int64(read_timestamp(input)?)),
        ResolvedType::Iterable(elem_type) => {
            decode_array_elements(elem_type.nullable, input, |i| {
                decode_field_value(elem_type, i)
            })
        }
        ResolvedType::Map(k_type, v_type) => decode_map_entries(
            k_type.nullable,
            v_type.nullable,
            input,
            |i| decode_field_value(k_type, i),
            |i| decode_field_value(v_type, i),
        ),
        ResolvedType::Row(inner_schema) => {
            RowCoder::decode_row(inner_schema, input).map(FieldValue::Row)
        }
    }
}

/// Reads a self-delimiting `decimal` wire payload (`VarInt(scale) || VarInt(len) || unscaled`).
pub(super) fn decode_decimal(input: &mut &[u8]) -> Result<FieldValue, CoderError> {
    let start = *input;
    let _ = read_decimal_parts(input)?;
    Ok(FieldValue::Bytes(consumed(start, input).to_vec()))
}

fn decode_nullable_element(
    nullable: bool,
    input: &mut &[u8],
    decode_inner: impl FnOnce(&mut &[u8]) -> Result<FieldValue, CoderError>,
) -> Result<Option<FieldValue>, CoderError> {
    if !nullable || read_presence(input)? {
        decode_inner(input).map(Some)
    } else {
        Ok(None)
    }
}

pub(super) fn decode_array_elements(
    nullable: bool,
    input: &mut &[u8],
    mut decode_elem: impl FnMut(&mut &[u8]) -> Result<FieldValue, CoderError>,
) -> Result<FieldValue, CoderError> {
    let elements = decode_strict_inline_iterable(input, |i| {
        decode_nullable_element(nullable, i, &mut decode_elem)
    })?;
    Ok(FieldValue::Array(elements))
}

pub(super) fn decode_map_entries(
    key_nullable: bool,
    value_nullable: bool,
    input: &mut &[u8],
    mut decode_key: impl FnMut(&mut &[u8]) -> Result<FieldValue, CoderError>,
    mut decode_val: impl FnMut(&mut &[u8]) -> Result<FieldValue, CoderError>,
) -> Result<FieldValue, CoderError> {
    let count = read_count(input)?;
    // Each entry needs at least two bytes (key + value); cap initial reservation against hostile counts.
    let initial_cap = cautious_reserve_count::<MapEntry>(count, input.len() / 2);
    let mut entries = Vec::with_capacity(initial_cap);
    for _ in 0..count {
        if key_nullable && !read_presence(input)? {
            return Err(CoderError::Format(
                "Null key in map field is not supported".into(),
            ));
        }
        let key = decode_key(input)?;
        let value = decode_nullable_element(value_nullable, input, &mut decode_val)?;
        entries.push((key, value));
    }
    Ok(FieldValue::Map(entries))
}

pub(super) fn decode_atomic_value(
    atomic: AtomicType,
    input: &mut &[u8],
) -> Result<FieldValue, CoderError> {
    match atomic {
        AtomicType::Byte => Ok(FieldValue::Byte(read_i8(input)?)),
        AtomicType::Int16 => Ok(FieldValue::Int16(read_i16(input)?)),
        AtomicType::Int32 => read_i32_varint(input).map(FieldValue::Int32),
        AtomicType::Int64 => Ok(FieldValue::Int64(VarIntCoder::decode_varint(input)?)),
        AtomicType::Float => Ok(FieldValue::Float(read_f32(input)?)),
        AtomicType::Double => Ok(FieldValue::Double(read_f64(input)?)),
        AtomicType::String => {
            let bytes = read_nested_bytes(input)?;
            Ok(FieldValue::String(String::from_utf8(bytes.to_vec())?))
        }
        AtomicType::Boolean => read_bool(input).map(FieldValue::Boolean),
        AtomicType::Bytes => Ok(FieldValue::Bytes(read_nested_bytes(input)?.to_vec())),
    }
}
