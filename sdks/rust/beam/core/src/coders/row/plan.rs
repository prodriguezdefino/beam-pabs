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

//! Compiled wire plan for encoding and decoding [`Row`] values of a fixed [`Schema`].

use std::sync::Arc;

use super::RowCoder;
use super::decode::{
    decode_array_elements, decode_atomic_value, decode_decimal, decode_map_entries,
};
use super::encode::{
    encode_array_elements, encode_atomic_value, encode_decimal_value, encode_map_entries,
    encode_millis_instant_value,
};
use super::encoding_order;
use super::header::{bit_is_null, read_row_header, write_row_header};
use crate::coders::standard::read_timestamp;
use crate::coders::traits::CoderError;
use crate::schema::{
    AtomicType, FieldType, FieldValue, Row, Schema, TypeInfo, URN_DECIMAL, URN_MILLIS_INSTANT,
};

/// Wire shape of a row field after resolving non-special logical types.
pub(super) enum ResolvedType<'a> {
    Atomic(AtomicType),
    Decimal,
    MillisInstant,
    Iterable(&'a FieldType),
    Map(&'a FieldType, &'a FieldType),
    Row(&'a Arc<Schema>),
}

/// Resolves `field_type` to its wire shape, unwrapping logical types that encode as their
/// representation type.
pub(super) fn resolve_type(field_type: &FieldType) -> ResolvedType<'_> {
    match &field_type.type_info {
        TypeInfo::Atomic(atomic) => ResolvedType::Atomic(*atomic),
        TypeInfo::Array(elem) | TypeInfo::Iterable(elem) => ResolvedType::Iterable(elem),
        TypeInfo::Map(key, value) => ResolvedType::Map(key, value),
        TypeInfo::Row(schema) => ResolvedType::Row(schema),
        TypeInfo::Logical {
            urn,
            representation,
            ..
        } => match urn.as_str() {
            URN_DECIMAL => ResolvedType::Decimal,
            URN_MILLIS_INSTANT => ResolvedType::MillisInstant,
            _ => resolve_type(representation),
        },
    }
}

/// Precompiled per-schema plan for [`RowCoder`] encoding and decoding.
///
/// Resolves wire field order and logical types once per schema so hot paths skip per-row
/// order computation and logical URN string matching.
#[derive(Debug)]
pub(crate) struct RowPlan {
    schema: Arc<Schema>,
    fields: Box<[RowFieldPlan]>,
    in_schema_order: bool,
}

#[derive(Debug)]
struct RowFieldPlan {
    /// Index in `Schema::fields` and `Row::values`.
    index: usize,
    wire: RowFieldWire,
}

#[derive(Debug)]
struct ContainerPlan {
    nullable: bool,
    wire: RowFieldWire,
}

#[derive(Debug)]
enum RowFieldWire {
    Atomic(AtomicType),
    Decimal,
    MillisInstant,
    Iterable(Box<ContainerPlan>),
    Map(Box<RowFieldWire>, Box<ContainerPlan>),
    Row(RowPlan),
}

impl RowFieldWire {
    fn type_label(&self) -> &'static str {
        match self {
            Self::Atomic(_) => "Atomic",
            Self::Decimal => "Decimal",
            Self::MillisInstant => "MillisInstant",
            Self::Iterable(_) => "Iterable",
            Self::Map(_, _) => "Map",
            Self::Row(_) => "Row",
        }
    }
}

impl RowPlan {
    /// Compiles `schema` into a reusable wire plan.
    pub(crate) fn compile(schema: Arc<Schema>) -> Self {
        let order = encoding_order(&schema);
        let in_schema_order = order.is_none();
        let fields = (0..schema.num_fields())
            .map(|position| {
                let index = order.as_ref().map_or(position, |o| o[position]);
                RowFieldPlan {
                    index,
                    wire: compile_wire(&schema.fields[index].field_type),
                }
            })
            .collect();
        Self {
            schema,
            fields,
            in_schema_order,
        }
    }

    pub(super) fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Encodes `row` using this compiled plan when `row` shares the compiled schema.
    pub(super) fn encode_row(&self, row: &Row, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        if !Arc::ptr_eq(row.schema(), &self.schema) {
            return RowCoder::encode_row(row, writer);
        }
        let values = row.values();
        write_row_header(
            self.fields.len(),
            |position| values[self.fields[position].index].is_none(),
            writer,
        );
        self.fields
            .iter()
            .try_for_each(|field| match values[field.index].as_ref() {
                Some(value) => encode_wire(value, &field.wire, writer),
                None => Ok(()),
            })
    }

    /// Decodes one [`Row`] matching this compiled schema.
    pub(super) fn decode_row(&self, reader: &mut &[u8]) -> Result<Row, CoderError> {
        let num_fields = self.fields.len();
        let null_bits = read_row_header(num_fields, reader)?;
        let values = if null_bits.is_empty() {
            if self.in_schema_order {
                self.fields
                    .iter()
                    .map(|field| decode_wire(&field.wire, reader).map(Some))
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                let mut values = vec![None; num_fields];
                self.fields.iter().try_for_each(|field| {
                    values[field.index] = Some(decode_wire(&field.wire, reader)?);
                    Ok::<_, CoderError>(())
                })?;
                values
            }
        } else if self.in_schema_order {
            self.fields
                .iter()
                .enumerate()
                .map(|(position, field)| {
                    if bit_is_null(null_bits, position) {
                        Ok(None)
                    } else {
                        decode_wire(&field.wire, reader).map(Some)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            let mut values = vec![None; num_fields];
            self.fields
                .iter()
                .enumerate()
                .filter(|&(position, _)| !bit_is_null(null_bits, position))
                .try_for_each(|(_, field)| {
                    values[field.index] = Some(decode_wire(&field.wire, reader)?);
                    Ok::<_, CoderError>(())
                })?;
            values
        };
        Row::new(Arc::clone(&self.schema), values).map_err(CoderError::Schema)
    }
}

fn compile_wire(field_type: &FieldType) -> RowFieldWire {
    match resolve_type(field_type) {
        ResolvedType::Atomic(atomic) => RowFieldWire::Atomic(atomic),
        ResolvedType::Decimal => RowFieldWire::Decimal,
        ResolvedType::MillisInstant => RowFieldWire::MillisInstant,
        ResolvedType::Iterable(elem) => RowFieldWire::Iterable(Box::new(ContainerPlan {
            nullable: elem.nullable,
            wire: compile_wire(elem),
        })),
        ResolvedType::Map(key, value) => RowFieldWire::Map(
            Box::new(compile_wire(key)),
            Box::new(ContainerPlan {
                nullable: value.nullable,
                wire: compile_wire(value),
            }),
        ),
        ResolvedType::Row(inner) => RowFieldWire::Row(RowPlan::compile(Arc::clone(inner))),
    }
}

fn encode_wire(
    val: &FieldValue,
    wire: &RowFieldWire,
    writer: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match (wire, val) {
        (RowFieldWire::Atomic(atomic), _) => encode_atomic_value(val, *atomic, writer),
        (RowFieldWire::Decimal, _) => encode_decimal_value(val, writer),
        (RowFieldWire::MillisInstant, _) => encode_millis_instant_value(val, writer),
        (RowFieldWire::Iterable(elem), FieldValue::Array(elements)) => {
            encode_array_elements(elements, elem.nullable, writer, |v, w| {
                encode_wire(v, &elem.wire, w)
            })
        }
        (RowFieldWire::Map(key, value), FieldValue::Map(entries)) => encode_map_entries(
            entries,
            value.nullable,
            writer,
            |k, w| encode_wire(k, key, w),
            |v, w| encode_wire(v, &value.wire, w),
        ),
        (RowFieldWire::Row(inner_plan), FieldValue::Row(inner_row)) => {
            inner_plan.encode_row(inner_row, writer)
        }
        (expected, actual) => Err(CoderError::Format(format!(
            "Mismatched field value: expected {}, got value {actual:?}",
            expected.type_label()
        ))),
    }
}

fn decode_wire(wire: &RowFieldWire, reader: &mut &[u8]) -> Result<FieldValue, CoderError> {
    match wire {
        RowFieldWire::Atomic(atomic) => decode_atomic_value(*atomic, reader),
        RowFieldWire::Decimal => decode_decimal(reader),
        RowFieldWire::MillisInstant => Ok(FieldValue::Int64(read_timestamp(reader)?)),
        RowFieldWire::Iterable(elem) => {
            decode_array_elements(elem.nullable, reader, |r| decode_wire(&elem.wire, r))
        }
        RowFieldWire::Map(key, value) => decode_map_entries(
            value.nullable,
            reader,
            |r| decode_wire(key, r),
            |r| decode_wire(&value.wire, r),
        ),
        RowFieldWire::Row(inner_plan) => inner_plan.decode_row(reader).map(FieldValue::Row),
    }
}
