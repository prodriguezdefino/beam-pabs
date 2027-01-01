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

//! Wire primitives of encoded row field values.

use std::io::{self, ErrorKind};
use std::sync::Arc;

use super::RowCoder;
use super::plan::{ResolvedType, resolve_type, unsupported_nullable_logical};
use crate::coders::iterable::skip_iterable_io;
use crate::coders::standard::{
    VarIntCoder, read_bool_byte, read_count_io, read_i32_varint_io, read_presence_io, take_bytes,
};
use crate::coders::traits::CoderError;
use crate::coders::traversal::skip_length_prefixed;
use crate::schema::{AtomicType, FieldType, Schema, TypeInfo};

/// Wire primitive that encodes one row field value, after resolving logical types.
pub(crate) enum FieldWire<'a> {
    Fixed(usize),
    Bool,
    VarInt32,
    VarInt,
    LengthPrefixed,
    Decimal,
    Iterable(&'a FieldType),
    Map(&'a FieldType, &'a FieldType),
    Row(&'a Arc<Schema>),
}

fn field_wire_raw(field_type: &FieldType) -> Result<FieldWire<'_>, &str> {
    resolve_type(field_type).map(|resolved| match resolved {
        ResolvedType::Atomic(atomic) => match atomic {
            AtomicType::Byte => FieldWire::Fixed(1),
            AtomicType::Boolean => FieldWire::Bool,
            AtomicType::Int16 => FieldWire::Fixed(2),
            AtomicType::Float => FieldWire::Fixed(4),
            AtomicType::Double => FieldWire::Fixed(8),
            AtomicType::Int32 => FieldWire::VarInt32,
            AtomicType::Int64 => FieldWire::VarInt,
            AtomicType::String | AtomicType::Bytes => FieldWire::LengthPrefixed,
        },
        ResolvedType::Decimal => FieldWire::Decimal,
        ResolvedType::MillisInstant => FieldWire::Fixed(8),
        ResolvedType::Iterable(elem_type) => FieldWire::Iterable(elem_type),
        ResolvedType::Map(k_type, v_type) => FieldWire::Map(k_type, v_type),
        ResolvedType::Row(inner_schema) => FieldWire::Row(inner_schema),
    })
}

/// Maps `field_type` to the wire primitive that encodes its value.
pub(crate) fn field_wire(field_type: &FieldType) -> Result<FieldWire<'_>, CoderError> {
    field_wire_raw(field_type).map_err(unsupported_nullable_logical)
}

fn unsupported_nullable_logical_io(urn: &str) -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        format!("Logical type '{urn}' with a nullable representation type is not supported"),
    )
}

fn field_wire_io(field_type: &FieldType) -> io::Result<FieldWire<'_>> {
    field_wire_raw(field_type).map_err(unsupported_nullable_logical_io)
}

/// Moves `input` past one encoded value of `field_type` without materializing a [`FieldValue`](crate::schema::FieldValue).
///
/// Allocates only when skipping a nested row whose schema sets non-identity encoding positions.
pub fn skip_field_value(field_type: &FieldType, input: &mut &[u8]) -> io::Result<()> {
    match &field_type.type_info {
        TypeInfo::Atomic(atomic) => skip_atomic_value(*atomic, input),
        TypeInfo::Array(elem) | TypeInfo::Iterable(elem) => skip_iterable_field(elem, input),
        TypeInfo::Map(key, value) => skip_map_field(key, value, input),
        TypeInfo::Row(schema) => RowCoder::skip_row(schema, input),
        TypeInfo::Logical { .. } => {
            let wire = field_wire_io(field_type)?;
            skip_field_wire(&wire, input)
        }
    }
}

fn skip_atomic_value(atomic: AtomicType, input: &mut &[u8]) -> io::Result<()> {
    match atomic {
        AtomicType::Byte => take_bytes(input, 1).map(|_| ()),
        AtomicType::Boolean => read_bool_byte(input).map(|_| ()),
        AtomicType::Int16 => take_bytes(input, 2).map(|_| ()),
        AtomicType::Float => take_bytes(input, 4).map(|_| ()),
        AtomicType::Double => take_bytes(input, 8).map(|_| ()),
        AtomicType::Int32 => read_i32_varint_io(input).map(|_| ()),
        AtomicType::Int64 => VarIntCoder::decode_varint(input).map(|_| ()),
        AtomicType::String | AtomicType::Bytes => skip_length_prefixed(input),
    }
}

fn skip_iterable_field(elem: &FieldType, input: &mut &[u8]) -> io::Result<()> {
    let elem_wire = field_wire_io(elem)?;
    skip_iterable_io(input, false, |input| {
        skip_container_wire(&elem_wire, elem.nullable, input)
    })
}

fn skip_map_field(key: &FieldType, value: &FieldType, input: &mut &[u8]) -> io::Result<()> {
    let key_wire = field_wire_io(key)?;
    let value_wire = field_wire_io(value)?;
    let count = read_count_io(input)?;
    (0..count).try_for_each(|_| {
        skip_container_wire(&key_wire, key.nullable, input)?;
        skip_container_wire(&value_wire, value.nullable, input)
    })
}

fn skip_field_wire(wire: &FieldWire<'_>, input: &mut &[u8]) -> io::Result<()> {
    match wire {
        FieldWire::Fixed(len) => take_bytes(input, *len).map(|_| ()),
        FieldWire::Bool => read_bool_byte(input).map(|_| ()),
        FieldWire::VarInt32 => read_i32_varint_io(input).map(|_| ()),
        FieldWire::VarInt => VarIntCoder::decode_varint(input).map(|_| ()),
        FieldWire::LengthPrefixed => skip_length_prefixed(input),
        FieldWire::Decimal => {
            VarIntCoder::decode_varint(input)?;
            skip_length_prefixed(input)
        }
        FieldWire::Iterable(elem) => skip_iterable_field(elem, input),
        FieldWire::Map(key, value) => skip_map_field(key, value, input),
        FieldWire::Row(schema) => RowCoder::skip_row(schema, input),
    }
}

/// Skips an array, iterable or map element. A nullable element has a presence byte:
/// 0 is absent, 1 is present, any other byte is invalid data.
fn skip_container_wire(wire: &FieldWire<'_>, nullable: bool, input: &mut &[u8]) -> io::Result<()> {
    if !nullable || read_presence_io(input)? {
        skip_field_wire(wire, input)
    } else {
        Ok(())
    }
}
