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

//! Encodes row field values with the field types of the schema.

use super::RowCoder;
use super::plan::{ResolvedType, resolve_type};
use crate::coders::standard::{
    VarIntCoder, encode_timestamp, write_bool, write_count, write_f32, write_f64, write_i8,
    write_i16, write_i32_varint,
};
use crate::coders::traits::CoderError;
use crate::schema::{AtomicType, FieldType, FieldValue};

/// Encodes one field value. Logical types usually encode as their representation type; two
/// portable logical types override that rule:
///
/// - `decimal` writes its self-delimiting varint scale and length-prefixed big integer with
///   no outer `BYTES` length prefix.
/// - `millis_instant` writes a sign-flipped big-endian `INT64`, not a varint.
pub(crate) fn encode_field_value(
    val: &FieldValue,
    field_type: &FieldType,
    writer: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match (resolve_type(field_type), val) {
        (ResolvedType::Atomic(atomic), _) => encode_atomic_value(val, atomic, writer),
        (ResolvedType::Decimal, _) => encode_decimal_value(val, writer),
        (ResolvedType::MillisInstant, _) => encode_millis_instant_value(val, writer),
        (ResolvedType::Iterable(elem_type), FieldValue::Array(elements)) => {
            encode_array_elements(elements, elem_type.nullable, writer, |v, w| {
                encode_field_value(v, elem_type, w)
            })
        }
        (ResolvedType::Map(k_type, v_type), FieldValue::Map(entries)) => encode_map_entries(
            entries,
            v_type.nullable,
            writer,
            |k, w| encode_field_value(k, k_type, w),
            |v, w| encode_field_value(v, v_type, w),
        ),
        (ResolvedType::Row(_), FieldValue::Row(inner_row)) => {
            RowCoder::encode_row(inner_row, writer)
        }
        (_, actual) => Err(CoderError::Format(format!(
            "Mismatched field value: expected type info {:?}, got value {actual:?}",
            field_type.type_info
        ))),
    }
}

pub(super) fn encode_decimal_value(
    val: &FieldValue,
    writer: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match val {
        FieldValue::Bytes(payload) => {
            writer.extend_from_slice(payload);
            Ok(())
        }
        _ => encode_atomic_value(val, AtomicType::Bytes, writer),
    }
}

pub(super) fn encode_millis_instant_value(
    val: &FieldValue,
    writer: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match val {
        FieldValue::Int64(millis) => {
            writer.extend_from_slice(&encode_timestamp(*millis));
            Ok(())
        }
        _ => encode_atomic_value(val, AtomicType::Int64, writer),
    }
}

/// Encodes one element of an array, iterable or map. A nullable element has a presence byte
/// first, as in `beam:coder:nullable:v1`: 1 means *present*, the opposite polarity of the row
/// null bitmask.
fn encode_nullable_element(
    val: Option<&FieldValue>,
    nullable: bool,
    writer: &mut Vec<u8>,
    encode_inner: impl FnOnce(&FieldValue, &mut Vec<u8>) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    if nullable {
        match val {
            None => {
                writer.push(0);
                Ok(())
            }
            Some(v) => {
                writer.push(1);
                encode_inner(v, writer)
            }
        }
    } else {
        let v = val.ok_or_else(|| {
            CoderError::Format("Null element found in non-nullable collection".into())
        })?;
        encode_inner(v, writer)
    }
}

pub(super) fn encode_array_elements(
    elements: &[Option<FieldValue>],
    nullable: bool,
    writer: &mut Vec<u8>,
    mut encode_elem: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    // Known-length iterable: a 32-bit big-endian element count comes first.
    write_count(elements.len(), writer)?;
    elements.iter().try_for_each(|elem| {
        encode_nullable_element(elem.as_ref(), nullable, writer, &mut encode_elem)
    })
}

pub(super) fn encode_map_entries(
    entries: &[(FieldValue, Option<FieldValue>)],
    value_nullable: bool,
    writer: &mut Vec<u8>,
    mut encode_key: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), CoderError>,
    mut encode_val: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    // A 32-bit big-endian entry count comes first.
    write_count(entries.len(), writer)?;
    entries.iter().try_for_each(|(k, v)| {
        encode_key(k, writer)?;
        encode_nullable_element(v.as_ref(), value_nullable, writer, &mut encode_val)
    })
}

pub(super) fn encode_atomic_value(
    val: &FieldValue,
    atomic: AtomicType,
    writer: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match (atomic, val) {
        (AtomicType::Byte, FieldValue::Byte(b)) => {
            write_i8(*b, writer);
            Ok(())
        }
        (AtomicType::Int16, FieldValue::Int16(n)) => {
            write_i16(*n, writer);
            Ok(())
        }
        (AtomicType::Int32, FieldValue::Int32(n)) => {
            write_i32_varint(*n, writer);
            Ok(())
        }
        (AtomicType::Int64, FieldValue::Int64(n)) => {
            VarIntCoder::encode_varint_to_vec(*n, writer);
            Ok(())
        }
        (AtomicType::Float, FieldValue::Float(f)) => {
            write_f32(*f, writer);
            Ok(())
        }
        (AtomicType::Double, FieldValue::Double(d)) => {
            write_f64(*d, writer);
            Ok(())
        }
        (AtomicType::String, FieldValue::String(s)) => {
            VarIntCoder::encode_varint_to_vec(s.len() as i64, writer);
            writer.extend_from_slice(s.as_bytes());
            Ok(())
        }
        (AtomicType::Boolean, FieldValue::Boolean(b)) => {
            write_bool(*b, writer);
            Ok(())
        }
        (AtomicType::Bytes, FieldValue::Bytes(bytes)) => {
            VarIntCoder::encode_varint_to_vec(bytes.len() as i64, writer);
            writer.extend_from_slice(bytes);
            Ok(())
        }
        (expected, actual) => Err(CoderError::Format(format!(
            "Atomic type mismatch: expected {expected:?}, got {actual:?}"
        ))),
    }
}
