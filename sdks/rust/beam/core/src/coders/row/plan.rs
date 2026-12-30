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

use super::decode::{
    decode_array_elements, decode_atomic_value, decode_decimal, decode_map_entries,
};
use super::encode::{
    encode_array_elements, encode_atomic_value, encode_decimal_value, encode_map_entries,
    encode_millis_instant_value,
};
use super::header::{bit_is_null, read_row_header, write_row_header};
use super::{RowCoder, check_supported_schema, encoding_order, unexpected_null_field};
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
/// representation type. Returns the offending logical URN when a logical type uses a nullable
/// representation type.
pub(super) fn resolve_type(field_type: &FieldType) -> Result<ResolvedType<'_>, &str> {
    match &field_type.type_info {
        TypeInfo::Atomic(atomic) => Ok(ResolvedType::Atomic(*atomic)),
        TypeInfo::Array(elem) | TypeInfo::Iterable(elem) => Ok(ResolvedType::Iterable(elem)),
        TypeInfo::Map(key, value) => Ok(ResolvedType::Map(key, value)),
        TypeInfo::Row(schema) => Ok(ResolvedType::Row(schema)),
        TypeInfo::Logical {
            urn,
            representation,
            ..
        } => resolve_logical_type(urn, representation),
    }
}

pub(super) fn resolve_logical_type<'a>(
    urn: &'a str,
    representation: &'a FieldType,
) -> Result<ResolvedType<'a>, &'a str> {
    if representation.nullable {
        return Err(urn);
    }
    match (urn, &representation.type_info) {
        (URN_DECIMAL, TypeInfo::Atomic(AtomicType::Bytes)) => Ok(ResolvedType::Decimal),
        (URN_MILLIS_INSTANT, TypeInfo::Atomic(AtomicType::Int64)) => {
            Ok(ResolvedType::MillisInstant)
        }
        _ => resolve_type(representation),
    }
}

pub(super) fn unsupported_nullable_logical(urn: &str) -> CoderError {
    CoderError::Format(format!(
        "Logical type '{urn}' with a nullable representation type is not supported"
    ))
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
    nullable: bool,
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
    Map(Box<(ContainerPlan, ContainerPlan)>),
    Row(Box<RowPlan>),
}

impl RowFieldWire {
    fn type_label(&self) -> &'static str {
        match self {
            Self::Atomic(_) => "Atomic",
            Self::Decimal => "Decimal",
            Self::MillisInstant => "MillisInstant",
            Self::Iterable(_) => "Iterable",
            Self::Map(_) => "Map",
            Self::Row(_) => "Row",
        }
    }
}

impl RowPlan {
    /// Compiles `schema` into a reusable wire plan.
    pub(crate) fn compile(schema: Arc<Schema>) -> Result<Self, CoderError> {
        check_supported_schema(&schema)?;
        let order = encoding_order(&schema)?;
        let in_schema_order = order.is_none();
        let fields = (0..schema.num_fields())
            .map(|position| {
                let index = order.as_ref().map_or(position, |o| o[position]);
                let field_type = &schema.fields()[index].field_type;
                Ok(RowFieldPlan {
                    index,
                    nullable: field_type.nullable,
                    wire: compile_wire(field_type)?,
                })
            })
            .collect::<Result<Box<[_]>, CoderError>>()?;
        Ok(Self {
            schema,
            fields,
            in_schema_order,
        })
    }

    pub(super) fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Encodes `row` using this compiled plan when `row` shares the compiled schema.
    pub(super) fn encode_row(&self, row: &Row, output: &mut Vec<u8>) -> Result<(), CoderError> {
        if !Arc::ptr_eq(row.schema(), &self.schema) {
            return RowCoder::encode_row(row, output);
        }
        self.encode_row_fields(row, output)
    }

    fn encode_row_fields(&self, row: &Row, output: &mut Vec<u8>) -> Result<(), CoderError> {
        let values = row.values();
        write_row_header(
            self.fields.len(),
            |position| values[self.fields[position].index].is_none(),
            output,
        );
        self.fields
            .iter()
            .try_for_each(|field| match values[field.index].as_ref() {
                Some(value) => encode_wire(value, &field.wire, output),
                None if field.nullable => Ok(()),
                None => Err(unexpected_null_field(&self.schema.fields()[field.index])),
            })
    }

    /// Decodes one [`Row`] matching this compiled schema.
    pub(super) fn decode_row(&self, input: &mut &[u8]) -> Result<Row, CoderError> {
        let num_fields = self.fields.len();
        let null_bits = read_row_header(num_fields, input)?;
        let values = if null_bits.is_empty() {
            if self.in_schema_order {
                let mut values = Vec::with_capacity(num_fields);
                for field in &self.fields {
                    values.push(Some(decode_wire(&field.wire, input)?));
                }
                values
            } else {
                let mut values = vec![None; num_fields];
                self.fields.iter().try_for_each(|field| {
                    values[field.index] = Some(decode_wire(&field.wire, input)?);
                    Ok::<_, CoderError>(())
                })?;
                values
            }
        } else if self.in_schema_order {
            let mut values = Vec::with_capacity(num_fields);
            for (position, field) in self.fields.iter().enumerate() {
                if bit_is_null(null_bits, position) {
                    if field.nullable {
                        values.push(None);
                    } else {
                        return Err(unexpected_null_field(&self.schema.fields()[field.index]));
                    }
                } else {
                    values.push(Some(decode_wire(&field.wire, input)?));
                }
            }
            values
        } else {
            let mut values = vec![None; num_fields];
            self.fields
                .iter()
                .enumerate()
                .try_for_each(|(position, field)| {
                    if bit_is_null(null_bits, position) {
                        if !field.nullable {
                            return Err(unexpected_null_field(&self.schema.fields()[field.index]));
                        }
                    } else {
                        values[field.index] = Some(decode_wire(&field.wire, input)?);
                    }
                    Ok(())
                })?;
            values
        };
        Row::from_checked_values(Arc::clone(&self.schema), values).map_err(CoderError::Schema)
    }
}

fn compile_wire(field_type: &FieldType) -> Result<RowFieldWire, CoderError> {
    Ok(
        match resolve_type(field_type).map_err(unsupported_nullable_logical)? {
            ResolvedType::Atomic(atomic) => RowFieldWire::Atomic(atomic),
            ResolvedType::Decimal => RowFieldWire::Decimal,
            ResolvedType::MillisInstant => RowFieldWire::MillisInstant,
            ResolvedType::Iterable(elem) => RowFieldWire::Iterable(Box::new(ContainerPlan {
                nullable: elem.nullable,
                wire: compile_wire(elem)?,
            })),
            ResolvedType::Map(key, value) => RowFieldWire::Map(Box::new((
                ContainerPlan {
                    nullable: key.nullable,
                    wire: compile_wire(key)?,
                },
                ContainerPlan {
                    nullable: value.nullable,
                    wire: compile_wire(value)?,
                },
            ))),
            ResolvedType::Row(inner) => {
                RowFieldWire::Row(Box::new(RowPlan::compile(Arc::clone(inner))?))
            }
        },
    )
}

fn encode_wire(
    val: &FieldValue,
    wire: &RowFieldWire,
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    match (wire, val) {
        (RowFieldWire::Atomic(atomic), _) => encode_atomic_value(val, *atomic, output),
        (RowFieldWire::Decimal, _) => encode_decimal_value(val, output),
        (RowFieldWire::MillisInstant, _) => encode_millis_instant_value(val, output),
        (RowFieldWire::Iterable(elem), FieldValue::Array(elements)) => {
            encode_array_elements(elements, elem.nullable, output, |v, out| {
                encode_wire(v, &elem.wire, out)
            })
        }
        (RowFieldWire::Map(pair), FieldValue::Map(entries)) => {
            let (key, value) = pair.as_ref();
            encode_map_entries(
                entries,
                key.nullable,
                value.nullable,
                output,
                |k, out| encode_wire(k, &key.wire, out),
                |v, out| encode_wire(v, &value.wire, out),
            )
        }
        (RowFieldWire::Row(inner_plan), FieldValue::Row(inner_row)) => {
            if !Arc::ptr_eq(inner_row.schema(), &inner_plan.schema)
                && inner_row.schema() != &inner_plan.schema
            {
                return Err(CoderError::Format(
                    "Nested row schema does not match enclosing schema".into(),
                ));
            }
            inner_plan.encode_row_fields(inner_row, output)
        }
        (expected, actual) => Err(CoderError::Format(format!(
            "Mismatched field value: expected {}, got value {actual:?}",
            expected.type_label()
        ))),
    }
}

fn decode_wire(wire: &RowFieldWire, input: &mut &[u8]) -> Result<FieldValue, CoderError> {
    match wire {
        RowFieldWire::Atomic(atomic) => decode_atomic_value(*atomic, input),
        RowFieldWire::Decimal => decode_decimal(input),
        RowFieldWire::MillisInstant => Ok(FieldValue::Int64(read_timestamp(input)?)),
        RowFieldWire::Iterable(elem) => {
            decode_array_elements(elem.nullable, input, |i| decode_wire(&elem.wire, i))
        }
        RowFieldWire::Map(pair) => {
            let (key, value) = pair.as_ref();
            decode_map_entries(
                key.nullable,
                value.nullable,
                input,
                |i| decode_wire(&key.wire, i),
                |i| decode_wire(&value.wire, i),
            )
        }
        RowFieldWire::Row(inner_plan) => inner_plan.decode_row(input).map(FieldValue::Row),
    }
}
