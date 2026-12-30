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

use std::sync::Arc;

use super::RowCoder;
use super::plan::{ResolvedType, resolve_logical_type, unsupported_nullable_logical};
use crate::coders::standard::{
    VarIntCoder, encode_timestamp, write_bool, write_bytes, write_count, write_f32, write_f64,
    write_i8, write_i16, write_i32_varint,
};
use crate::coders::traits::{CoderError, Context};
use crate::schema::logical::read_decimal_parts;
use crate::schema::{AtomicType, FieldType, FieldValue, Row, Schema, TypeInfo};

/// Encodes one field value. Logical types usually encode as their representation type; two
/// portable logical types override that rule:
///
/// - `decimal` writes its self-delimiting varint scale and length-prefixed big integer with
///   no outer `BYTES` length prefix.
/// - `millis_instant` writes a sign-flipped big-endian `INT64`, not a varint.
pub(crate) fn encode_field_value(
    val: &FieldValue,
    field_type: &FieldType,
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match (&field_type.type_info, val) {
        (TypeInfo::Atomic(atomic), _) => encode_atomic_value(val, *atomic, output),
        (
            TypeInfo::Array(elem_type) | TypeInfo::Iterable(elem_type),
            FieldValue::Array(elements),
        ) => encode_array_elements(elements, elem_type.nullable, output, |v, out| {
            encode_field_value(v, elem_type, out)
        }),
        (TypeInfo::Map(k_type, v_type), FieldValue::Map(entries)) => encode_map_entries(
            entries,
            k_type.nullable,
            v_type.nullable,
            output,
            |k, out| encode_field_value(k, k_type, out),
            |v, out| encode_field_value(v, v_type, out),
        ),
        (TypeInfo::Row(expected), FieldValue::Row(inner_row)) => {
            encode_nested_row(expected, inner_row, output)
        }
        (
            TypeInfo::Logical {
                urn,
                representation,
                ..
            },
            _,
        ) => encode_logical_field_value(urn, representation, val, field_type, output),
        (_, actual) => Err(mismatched_field_value(field_type, actual)),
    }
}

fn encode_nested_row(
    expected: &Arc<Schema>,
    inner_row: &Row,
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    if !Arc::ptr_eq(inner_row.schema(), expected) && inner_row.schema() != expected {
        return Err(nested_row_schema_mismatch());
    }
    RowCoder::encode_row(inner_row, output)
}

fn encode_logical_field_value(
    urn: &str,
    representation: &FieldType,
    val: &FieldValue,
    field_type: &FieldType,
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match (
        resolve_logical_type(urn, representation).map_err(unsupported_nullable_logical)?,
        val,
    ) {
        (ResolvedType::Atomic(atomic), _) => encode_atomic_value(val, atomic, output),
        (ResolvedType::Decimal, _) => encode_decimal_value(val, output),
        (ResolvedType::MillisInstant, _) => encode_millis_instant_value(val, output),
        (ResolvedType::Iterable(elem_type), FieldValue::Array(elements)) => {
            encode_array_elements(elements, elem_type.nullable, output, |v, out| {
                encode_field_value(v, elem_type, out)
            })
        }
        (ResolvedType::Map(k_type, v_type), FieldValue::Map(entries)) => encode_map_entries(
            entries,
            k_type.nullable,
            v_type.nullable,
            output,
            |k, out| encode_field_value(k, k_type, out),
            |v, out| encode_field_value(v, v_type, out),
        ),
        (ResolvedType::Row(expected), FieldValue::Row(inner_row)) => {
            encode_nested_row(expected, inner_row, output)
        }
        (_, actual) => Err(mismatched_field_value(field_type, actual)),
    }
}

fn nested_row_schema_mismatch() -> CoderError {
    CoderError::Format("Nested row schema does not match enclosing schema".into())
}

fn mismatched_field_value(field_type: &FieldType, actual: &FieldValue) -> CoderError {
    CoderError::Format(format!(
        "Mismatched field value: expected type info {:?}, got value {actual:?}",
        field_type.type_info
    ))
}

fn atomic_type_mismatch(expected: AtomicType, actual: &FieldValue) -> CoderError {
    CoderError::Format(format!(
        "Atomic type mismatch: expected {expected:?}, got {actual:?}"
    ))
}

pub(super) fn encode_decimal_value(
    val: &FieldValue,
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match val {
        FieldValue::Bytes(payload) => {
            let mut cursor = payload.as_slice();
            read_decimal_parts(&mut cursor).map_err(|err| match err {
                CoderError::Io(io_err) => {
                    CoderError::Format(format!("Invalid decimal payload: {io_err}"))
                }
                other => other,
            })?;
            if !cursor.is_empty() {
                return Err(CoderError::Format(format!(
                    "Invalid decimal payload: {} trailing bytes",
                    cursor.len()
                )));
            }
            output.extend_from_slice(payload);
            Ok(())
        }
        _ => encode_atomic_value(val, AtomicType::Bytes, output),
    }
}

pub(super) fn encode_millis_instant_value(
    val: &FieldValue,
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match val {
        FieldValue::Int64(millis) => {
            output.extend_from_slice(&encode_timestamp(*millis));
            Ok(())
        }
        _ => encode_atomic_value(val, AtomicType::Int64, output),
    }
}

/// Encodes one element of an array, iterable or map. A nullable element has a presence byte
/// first, as in `beam:coder:nullable:v1`: 1 means *present*, the opposite polarity of the row
/// null bitmask.
fn encode_nullable_element(
    val: Option<&FieldValue>,
    nullable: bool,
    output: &mut Vec<u8>,
    encode_inner: impl FnOnce(&FieldValue, &mut Vec<u8>) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    if nullable {
        match val {
            None => {
                output.push(0);
                Ok(())
            }
            Some(v) => {
                output.push(1);
                encode_inner(v, output)
            }
        }
    } else {
        let v = val.ok_or_else(|| {
            CoderError::Format("Null element found in non-nullable collection".into())
        })?;
        encode_inner(v, output)
    }
}

pub(super) fn encode_array_elements(
    elements: &[Option<FieldValue>],
    nullable: bool,
    output: &mut Vec<u8>,
    mut encode_elem: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    // Known-length iterable: a 32-bit big-endian element count comes first.
    write_count(elements.len(), output)?;
    elements.iter().try_for_each(|elem| {
        encode_nullable_element(elem.as_ref(), nullable, output, &mut encode_elem)
    })
}

pub(super) fn encode_map_entries(
    entries: &[(FieldValue, Option<FieldValue>)],
    key_nullable: bool,
    value_nullable: bool,
    output: &mut Vec<u8>,
    mut encode_key: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), CoderError>,
    mut encode_val: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    // A 32-bit big-endian entry count comes first.
    write_count(entries.len(), output)?;
    entries.iter().try_for_each(|(k, v)| {
        if key_nullable {
            output.push(1);
        }
        encode_key(k, output)?;
        encode_nullable_element(v.as_ref(), value_nullable, output, &mut encode_val)
    })
}

pub(super) fn encode_atomic_value(
    val: &FieldValue,
    atomic: AtomicType,
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match (atomic, val) {
        (AtomicType::Byte, FieldValue::Byte(b)) => {
            write_i8(*b, output);
            Ok(())
        }
        (AtomicType::Int16, FieldValue::Int16(n)) => {
            write_i16(*n, output);
            Ok(())
        }
        (AtomicType::Int32, FieldValue::Int32(n)) => {
            write_i32_varint(*n, output);
            Ok(())
        }
        (AtomicType::Int64, FieldValue::Int64(n)) => {
            VarIntCoder::encode_varint_to_vec(*n, output);
            Ok(())
        }
        (AtomicType::Float, FieldValue::Float(f)) => {
            write_f32(*f, output);
            Ok(())
        }
        (AtomicType::Double, FieldValue::Double(d)) => {
            write_f64(*d, output);
            Ok(())
        }
        (AtomicType::String, FieldValue::String(s)) => {
            write_bytes(s.as_bytes(), output, Context::Nested)
        }
        (AtomicType::Boolean, FieldValue::Boolean(b)) => {
            write_bool(*b, output);
            Ok(())
        }
        (AtomicType::Bytes, FieldValue::Bytes(bytes)) => {
            write_bytes(bytes, output, Context::Nested)
        }
        (expected, actual) => Err(atomic_type_mismatch(expected, actual)),
    }
}
