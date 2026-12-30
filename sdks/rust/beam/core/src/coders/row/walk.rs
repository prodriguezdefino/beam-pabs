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

//! [`RowWalk`]: a row schema compiled once to read many encoded rows, with no [`Row`] and no
//! copy of the field values.
//!
//! [`Row`]: crate::schema::Row

use std::io::{self, ErrorKind};

use super::header::{bit_is_null, read_row_header};
use super::plan::{ResolvedType, resolve_type, unsupported_nullable_logical};
use super::{check_supported_schema, encoding_order};
use crate::coders::standard::{
    VarIntCoder, read_be_i32, read_bool, read_count, read_f32, read_f64, read_i8, read_i16,
    read_i32_varint, read_nested_bytes, read_presence, read_timestamp,
};
use crate::coders::traits::CoderError;
use crate::schema::logical::read_decimal_parts;
use crate::schema::{AtomicType, FieldType, Schema, SchemaError};

/// One field value of an encoded row, borrowed from the row bytes.
///
/// A `millis_instant` value is `Int64` milliseconds. Other logical types give the value of
/// their representation type, except `decimal`.
#[derive(Clone, Copy, Debug)]
pub enum WireValue<'a> {
    Boolean(bool),
    Byte(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float(f32),
    Double(f64),
    String(&'a str),
    Bytes(&'a [u8]),
    /// A `decimal` value: the scale and the big-endian two's-complement unscaled value.
    Decimal {
        scale: i64,
        unscaled: &'a [u8],
    },
}

/// Tree of operations with the shape of a row schema, read by [`RowWalk::compile`].
///
/// [`RowWalk`] and [`RowVisitor`] keep the row wire rules in this module, so a format encoder
/// only writes its own bytes. Pipeline authors do not need them.
pub trait RowOps {
    /// Operation passed to the visitor with each value.
    type Op;

    /// Returns the operation attached to this schema node.
    fn op(&self) -> Self::Op;

    /// Returns the child at `index`.
    ///
    /// Uses schema field index for rows, `0` for array or iterable elements, and `0`/`1` for map
    /// keys and values.
    fn child(&self, index: usize) -> Option<&Self>;
}

/// Receives the values of an encoded row from [`RowWalk::walk`], in wire order.
pub trait RowVisitor {
    /// Operation that [`RowOps::op`] gave for the value.
    type Op;
    /// Token returned by [`begin_container`](Self::begin_container) and passed to the matching end call.
    type Mark;
    /// Error type of the visitor. A wire error converts into it.
    type Error: From<CoderError>;

    /// Receives a null row field or container element.
    fn null(&mut self, op: &Self::Op) -> Result<(), Self::Error>;
    /// Receives the start of a row field or container element that is not null.
    ///
    /// A map key gets no `null` or `present` call.
    fn present(&mut self, op: &Self::Op);
    /// Receives an atomic or logical value.
    fn value(&mut self, op: &Self::Op, value: WireValue<'_>) -> Result<(), Self::Error>;
    /// Receives the raw bytes of a `STRING` field.
    ///
    /// The default checks UTF-8 and calls [`value`](Self::value) with [`WireValue::String`].
    fn string_bytes(&mut self, op: &Self::Op, bytes: &[u8]) -> Result<(), Self::Error> {
        let text = std::str::from_utf8(bytes).map_err(invalid_utf8)?;
        self.value(op, WireValue::String(text))
    }
    /// Starts an array, iterable, or map.
    ///
    /// `count` is bounded by remaining input bytes, or `None` for a chunked iterable whose count
    /// is known only at [`end_container`](Self::end_container).
    fn begin_container(
        &mut self,
        op: &Self::Op,
        count: Option<usize>,
    ) -> Result<Self::Mark, Self::Error>;
    /// Ends the container that `mark` started after `count` elements.
    fn end_container(
        &mut self,
        op: &Self::Op,
        mark: Self::Mark,
        count: usize,
    ) -> Result<(), Self::Error>;
}

/// Row schema compiled with one operation for each value.
#[derive(Debug)]
pub struct RowWalk<T>(WalkRow<T>);

/// Fields of a row in wire order, where each index is its null-bitmask position.
#[derive(Debug)]
struct WalkRow<T> {
    fields: Box<[WalkNode<T>]>,
    /// Expected type label for non-nullable fields; `None` for nullable fields.
    non_null_labels: Box<[Option<Box<str>>]>,
}

#[derive(Debug)]
struct WalkNode<T> {
    op: T,
    /// True when the row field, container element, or map key is nullable.
    nullable: bool,
    wire: Wire<T>,
}

/// Wire form of a value after logical types resolve.
#[derive(Debug)]
enum Wire<T> {
    Boolean,
    Byte,
    Int16,
    Int32,
    Int64,
    Float,
    Double,
    String,
    Bytes,
    MillisInstant,
    Decimal,
    Iterable(Box<WalkNode<T>>),
    Map(Box<(WalkNode<T>, WalkNode<T>)>),
    Row(Box<WalkRow<T>>),
}

impl<T> RowWalk<T> {
    /// Compiles `schema` with the operations of `root`, whose children are the row fields.
    ///
    /// # Errors
    ///
    /// Fails when `schema` has invalid encoding positions, unsupported options, or a logical type
    /// with a nullable representation, or when `root` has no child for a value of `schema`.
    pub fn compile<O: RowOps<Op = T>>(schema: &Schema, root: &O) -> Result<Self, CoderError> {
        compile_row(schema, root).map(Self)
    }

    /// Reads one encoded row from `input` and gives its values to `visitor`.
    ///
    /// # Errors
    ///
    /// Fails when the bytes do not hold a valid row of the compiled schema, or when `visitor`
    /// returns an error.
    pub fn walk<V: RowVisitor<Op = T>>(
        &self,
        input: &mut &[u8],
        visitor: &mut V,
    ) -> Result<(), V::Error> {
        walk_row(&self.0, input, visitor)
    }
}

fn compile_row<O: RowOps>(schema: &Schema, ops: &O) -> Result<WalkRow<O::Op>, CoderError> {
    check_supported_schema(schema)?;
    let order = encoding_order(schema)?;
    let num_fields = schema.num_fields();
    let mut fields = Vec::with_capacity(num_fields);
    let mut non_null_labels = Vec::with_capacity(num_fields);
    for position in 0..num_fields {
        let index = order
            .as_ref()
            .and_then(|o| o.get(position).copied())
            .unwrap_or(position);
        let field = schema.fields().get(index).ok_or_else(|| {
            CoderError::Format(format!("Field index {index} out of bounds for schema"))
        })?;
        fields.push(compile_node(&field.field_type, child(ops, index)?)?);
        let label = (!field.field_type.nullable)
            .then(|| format!("{} (field '{}')", field.field_type, field.name).into_boxed_str());
        non_null_labels.push(label);
    }
    Ok(WalkRow {
        fields: fields.into_boxed_slice(),
        non_null_labels: non_null_labels.into_boxed_slice(),
    })
}

fn compile_node<O: RowOps>(field_type: &FieldType, ops: &O) -> Result<WalkNode<O::Op>, CoderError> {
    Ok(WalkNode {
        op: ops.op(),
        nullable: field_type.nullable,
        wire: compile_wire(field_type, ops)?,
    })
}

fn compile_wire<O: RowOps>(field_type: &FieldType, ops: &O) -> Result<Wire<O::Op>, CoderError> {
    Ok(
        match resolve_type(field_type).map_err(unsupported_nullable_logical)? {
            ResolvedType::Atomic(atomic) => match atomic {
                AtomicType::Byte => Wire::Byte,
                AtomicType::Int16 => Wire::Int16,
                AtomicType::Int32 => Wire::Int32,
                AtomicType::Int64 => Wire::Int64,
                AtomicType::Float => Wire::Float,
                AtomicType::Double => Wire::Double,
                AtomicType::String => Wire::String,
                AtomicType::Boolean => Wire::Boolean,
                AtomicType::Bytes => Wire::Bytes,
            },
            ResolvedType::Decimal => Wire::Decimal,
            ResolvedType::MillisInstant => Wire::MillisInstant,
            ResolvedType::Iterable(elem_type) => {
                Wire::Iterable(Box::new(compile_node(elem_type, child(ops, 0)?)?))
            }
            ResolvedType::Map(k_type, v_type) => Wire::Map(Box::new((
                compile_node(k_type, child(ops, 0)?)?,
                compile_node(v_type, child(ops, 1)?)?,
            ))),
            ResolvedType::Row(inner_schema) => Wire::Row(Box::new(compile_row(inner_schema, ops)?)),
        },
    )
}

fn child<O: RowOps>(ops: &O, index: usize) -> Result<&O, CoderError> {
    ops.child(index).ok_or_else(|| {
        CoderError::Format(format!("The row operations have no child at index {index}"))
    })
}

fn invalid_utf8(error: std::str::Utf8Error) -> CoderError {
    CoderError::Format(format!("Invalid UTF-8 string: {error}"))
}

fn unexpected_null_walk_field(label: Option<&str>) -> CoderError {
    CoderError::Schema(SchemaError::UnexpectedNull {
        expected: label.unwrap_or("non-nullable row field").to_owned(),
    })
}

fn null_map_key() -> CoderError {
    CoderError::Format("Null key in map field is not supported".into())
}

fn unexpected_container_eof(wanted: usize, left: usize) -> CoderError {
    CoderError::Io(io::Error::new(
        ErrorKind::UnexpectedEof,
        format!("Expected at least {wanted} bytes for container elements, got {left}"),
    ))
}

fn invalid_iterable_count(count: i32) -> CoderError {
    CoderError::Format(format!("Invalid iterable count: {count}"))
}

fn inline_continuation_error() -> CoderError {
    CoderError::Format("inline iterable cannot carry a continuation token".into())
}

fn invalid_chunk_header(header: i64) -> CoderError {
    CoderError::Format(format!("Invalid iterable chunk header: {header}"))
}

fn walk_row<V: RowVisitor>(
    row: &WalkRow<V::Op>,
    input: &mut &[u8],
    visitor: &mut V,
) -> Result<(), V::Error> {
    let null_bits = read_row_header(row.fields.len(), input)?;
    if null_bits.is_empty() {
        return row.fields.iter().try_for_each(|field| {
            visitor.present(&field.op);
            walk_value(field, input, visitor)
        });
    }
    row.fields
        .iter()
        .enumerate()
        .try_for_each(|(position, field)| {
            if bit_is_null(null_bits, position) {
                if !field.nullable {
                    return Err(unexpected_null_walk_field(
                        row.non_null_labels.get(position).and_then(Option::as_deref),
                    )
                    .into());
                }
                visitor.null(&field.op)
            } else {
                visitor.present(&field.op);
                walk_value(field, input, visitor)
            }
        })
}

fn walk_value<V: RowVisitor>(
    node: &WalkNode<V::Op>,
    input: &mut &[u8],
    visitor: &mut V,
) -> Result<(), V::Error> {
    let io = CoderError::from;
    let value = match &node.wire {
        Wire::Boolean => WireValue::Boolean(read_bool(input)?),
        Wire::Byte => WireValue::Byte(read_i8(input).map_err(io)?),
        Wire::Int16 => WireValue::Int16(read_i16(input).map_err(io)?),
        Wire::Int32 => WireValue::Int32(read_i32_varint(input)?),
        Wire::Int64 => WireValue::Int64(VarIntCoder::decode_varint(input).map_err(io)?),
        Wire::Float => WireValue::Float(read_f32(input).map_err(io)?),
        Wire::Double => WireValue::Double(read_f64(input).map_err(io)?),
        Wire::String => return visitor.string_bytes(&node.op, read_nested_bytes(input)?),
        Wire::Bytes => WireValue::Bytes(read_nested_bytes(input)?),
        Wire::MillisInstant => WireValue::Int64(read_timestamp(input).map_err(io)?),
        Wire::Decimal => {
            let (scale, unscaled) = read_decimal_parts(input)?;
            WireValue::Decimal { scale, unscaled }
        }
        Wire::Iterable(element) => return walk_iterable(node, element, input, visitor),
        Wire::Map(pair) => {
            let (key, value) = &**pair;
            let count = read_count(input)?;
            if count > input.len() / 2 {
                return Err(unexpected_container_eof(count.saturating_mul(2), input.len()).into());
            }
            let mark = visitor.begin_container(&node.op, Some(count))?;
            (0..count).try_for_each(|_| {
                if key.nullable && !read_presence(input)? {
                    return Err(null_map_key().into());
                }
                walk_value(key, input, visitor)?;
                walk_element(value, input, visitor)
            })?;
            return visitor.end_container(&node.op, mark, count);
        }
        Wire::Row(row) => return walk_row(row, input, visitor),
    };
    visitor.value(&node.op, value)
}

fn walk_iterable<V: RowVisitor>(
    node: &WalkNode<V::Op>,
    element: &WalkNode<V::Op>,
    input: &mut &[u8],
    visitor: &mut V,
) -> Result<(), V::Error> {
    // Counted iterables carry a non-negative 4-byte count and walk straight through.
    let count = read_be_i32(input).map_err(CoderError::from)?;
    if let Ok(len) = usize::try_from(count) {
        if len > input.len() {
            return Err(unexpected_container_eof(len, input.len()).into());
        }
        let mark = visitor.begin_container(&node.op, Some(len))?;
        (0..len).try_for_each(|_| walk_element(element, input, visitor))?;
        return visitor.end_container(&node.op, mark, len);
    }
    if count == -1 {
        return walk_chunked_iterable(node, element, input, visitor);
    }
    Err(invalid_iterable_count(count).into())
}

fn walk_chunked_iterable<V: RowVisitor>(
    node: &WalkNode<V::Op>,
    element: &WalkNode<V::Op>,
    input: &mut &[u8],
    visitor: &mut V,
) -> Result<(), V::Error> {
    let mark = visitor.begin_container(&node.op, None)?;
    let mut total = 0usize;
    loop {
        match VarIntCoder::decode_varint(input).map_err(CoderError::from)? {
            0 => return visitor.end_container(&node.op, mark, total),
            -1 => return Err(inline_continuation_error().into()),
            raw_chunk => {
                let Ok(chunk_len) = u64::try_from(raw_chunk) else {
                    return Err(invalid_chunk_header(raw_chunk).into());
                };
                let Some(chunk_count) = usize::try_from(chunk_len)
                    .ok()
                    .filter(|&len| len <= input.len())
                else {
                    return Err(unexpected_container_eof(
                        usize::try_from(chunk_len).unwrap_or(usize::MAX),
                        input.len(),
                    )
                    .into());
                };
                (0..chunk_count).try_for_each(|_| walk_element(element, input, visitor))?;
                total = total.saturating_add(chunk_count);
            }
        }
    }
}

fn walk_element<V: RowVisitor>(
    node: &WalkNode<V::Op>,
    input: &mut &[u8],
    visitor: &mut V,
) -> Result<(), V::Error> {
    if !node.nullable || read_presence(input)? {
        visitor.present(&node.op);
        walk_value(node, input, visitor)
    } else {
        visitor.null(&node.op)
    }
}
