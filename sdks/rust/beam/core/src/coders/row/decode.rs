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
use super::plan::{ResolvedType, resolve_type};
use crate::coders::standard::{
    VarIntCoder, consumed, decode_iterable, read_bool, read_count, read_exact_vec, read_f32,
    read_f64, read_i8, read_i16, read_i32_varint, read_presence, read_timestamp, read_varint_len,
};
use crate::coders::traits::CoderError;
use crate::schema::logical::read_decimal_parts;
use crate::schema::{AtomicType, FieldType, FieldValue};

pub(crate) fn decode_field_value(
    field_type: &FieldType,
    reader: &mut &[u8],
) -> Result<FieldValue, CoderError> {
    match resolve_type(field_type) {
        ResolvedType::Atomic(atomic) => decode_atomic_value(atomic, reader),
        ResolvedType::Decimal => decode_decimal(reader),
        ResolvedType::MillisInstant => Ok(FieldValue::Int64(read_timestamp(reader)?)),
        ResolvedType::Iterable(elem_type) => {
            decode_array_elements(elem_type.nullable, reader, |r| {
                decode_field_value(elem_type, r)
            })
        }
        ResolvedType::Map(k_type, v_type) => decode_map_entries(
            v_type.nullable,
            reader,
            |r| decode_field_value(k_type, r),
            |r| decode_field_value(v_type, r),
        ),
        ResolvedType::Row(inner_schema) => {
            let row = RowCoder::decode_row(inner_schema, reader)?;
            Ok(FieldValue::Row(row))
        }
    }
}

/// Reads a `decimal` payload into the self-delimiting form that `Decimal::from_field_value`
/// expects.
pub(super) fn decode_decimal(reader: &mut &[u8]) -> Result<FieldValue, CoderError> {
    let start = *reader;
    let _ = read_decimal_parts(reader)?;
    Ok(FieldValue::Bytes(consumed(start, reader).to_vec()))
}

fn decode_nullable_element(
    nullable: bool,
    reader: &mut &[u8],
    decode_inner: impl FnOnce(&mut &[u8]) -> Result<FieldValue, CoderError>,
) -> Result<Option<FieldValue>, CoderError> {
    if !nullable || read_presence(reader)? {
        decode_inner(reader).map(Some)
    } else {
        Ok(None)
    }
}

pub(super) fn decode_array_elements(
    nullable: bool,
    reader: &mut &[u8],
    mut decode_elem: impl FnMut(&mut &[u8]) -> Result<FieldValue, CoderError>,
) -> Result<FieldValue, CoderError> {
    let elements = decode_iterable(reader, |r| {
        decode_nullable_element(nullable, r, &mut decode_elem)
    })?;
    Ok(FieldValue::Array(elements))
}

pub(super) fn decode_map_entries(
    value_nullable: bool,
    reader: &mut &[u8],
    mut decode_key: impl FnMut(&mut &[u8]) -> Result<FieldValue, CoderError>,
    mut decode_val: impl FnMut(&mut &[u8]) -> Result<FieldValue, CoderError>,
) -> Result<FieldValue, CoderError> {
    let count = read_count(reader)?;
    let entries = (0..count)
        .map(|_| {
            let key = decode_key(reader)?;
            let value = decode_nullable_element(value_nullable, reader, &mut decode_val)?;
            Ok((key, value))
        })
        .collect::<Result<Vec<_>, CoderError>>()?;
    Ok(FieldValue::Map(entries))
}

pub(super) fn decode_atomic_value(
    atomic: AtomicType,
    reader: &mut &[u8],
) -> Result<FieldValue, CoderError> {
    match atomic {
        AtomicType::Byte => Ok(FieldValue::Byte(read_i8(reader)?)),
        AtomicType::Int16 => Ok(FieldValue::Int16(read_i16(reader)?)),
        AtomicType::Int32 => read_i32_varint(reader).map(FieldValue::Int32),
        AtomicType::Int64 => Ok(FieldValue::Int64(VarIntCoder::decode_varint(reader)?)),
        AtomicType::Float => Ok(FieldValue::Float(read_f32(reader)?)),
        AtomicType::Double => Ok(FieldValue::Double(read_f64(reader)?)),
        AtomicType::String => {
            let len = read_varint_len(reader)?;
            let s = String::from_utf8(read_exact_vec(reader, len)?)?;
            Ok(FieldValue::String(s))
        }
        AtomicType::Boolean => read_bool(reader).map(FieldValue::Boolean),
        AtomicType::Bytes => {
            let len = read_varint_len(reader)?;
            Ok(FieldValue::Bytes(read_exact_vec(reader, len)?))
        }
    }
}
