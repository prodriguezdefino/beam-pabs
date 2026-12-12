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

//! Compiled schema plan for writing decoded Beam rows as JSON objects.

use beam::schema::{FieldType, FieldValue, Row, Schema, TypeInfo};

use super::field_prefix;
use super::format::{write_base64, write_finite, write_json_str, write_number, write_quoted_i64};

/// Compiled schema plan for [`super::JsonWriter::write_row`], in schema field order.
pub(super) struct RowPlan {
    fields: Box<[RowFieldPlan]>,
}

struct RowFieldPlan {
    prefix: Box<[u8]>,
    value: ValuePlan,
}

enum ValuePlan {
    Atomic,
    Array(Box<ValuePlan>),
    Map(Box<ValuePlan>, Box<ValuePlan>),
    Row(RowPlan),
}

impl RowPlan {
    pub(super) fn compile(schema: &Schema) -> Result<Self, String> {
        let fields = schema
            .fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                Ok(RowFieldPlan {
                    prefix: field_prefix(&field.name, index > 0)?,
                    value: ValuePlan::compile(&field.field_type)?,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok(Self {
            fields: fields.into_boxed_slice(),
        })
    }
}

impl ValuePlan {
    fn compile(field_type: &FieldType) -> Result<Self, String> {
        match &field_type.type_info {
            TypeInfo::Atomic(_) => Ok(Self::Atomic),
            TypeInfo::Array(element) | TypeInfo::Iterable(element) => {
                Ok(Self::Array(Box::new(Self::compile(element)?)))
            }
            TypeInfo::Map(key, value) => Ok(Self::Map(
                Box::new(Self::compile(key)?),
                Box::new(Self::compile(value)?),
            )),
            TypeInfo::Row(schema) => Ok(Self::Row(RowPlan::compile(schema)?)),
            TypeInfo::Logical { representation, .. } => Self::compile(representation),
        }
    }
}

pub(super) fn write_planned_row(
    plan: &RowPlan,
    row: &Row,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    out.push(b'{');
    plan.fields
        .iter()
        .zip(row.values())
        .try_for_each(|(field, value)| {
            out.extend_from_slice(&field.prefix);
            match value {
                Some(value) => write_planned_value(&field.value, value, out),
                None => {
                    out.extend_from_slice(b"null");
                    Ok(())
                }
            }
        })?;
    out.push(b'}');
    Ok(())
}

fn write_planned_value(
    plan: &ValuePlan,
    value: &FieldValue,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    match (plan, value) {
        (ValuePlan::Atomic, FieldValue::Byte(n)) => write_number(out, n),
        (ValuePlan::Atomic, FieldValue::Int16(n)) => write_number(out, n),
        (ValuePlan::Atomic, FieldValue::Int32(n)) => write_number(out, n),
        (ValuePlan::Atomic, FieldValue::Int64(n)) => write_number(out, n),
        (ValuePlan::Atomic, FieldValue::Float(n)) => write_finite(out, f64::from(*n)),
        (ValuePlan::Atomic, FieldValue::Double(n)) => write_finite(out, *n),
        (ValuePlan::Atomic, FieldValue::String(s)) => write_json_str(out, s),
        (ValuePlan::Atomic, FieldValue::Boolean(b)) => {
            out.extend_from_slice(if *b { b"true" } else { b"false" });
            Ok(())
        }
        (ValuePlan::Atomic, FieldValue::Bytes(bytes)) => write_base64(out, bytes),
        (ValuePlan::Row(row_plan), FieldValue::Row(row)) => write_planned_row(row_plan, row, out),
        (ValuePlan::Array(elem_plan), FieldValue::Array(items)) => {
            out.push(b'[');
            items.iter().enumerate().try_for_each(|(index, item)| {
                if index > 0 {
                    out.push(b',');
                }
                match item {
                    Some(item) => write_planned_value(elem_plan, item, out),
                    None => {
                        out.extend_from_slice(b"null");
                        Ok(())
                    }
                }
            })?;
            out.push(b']');
            Ok(())
        }
        (ValuePlan::Map(key_plan, value_plan), FieldValue::Map(entries)) => {
            out.push(b'{');
            entries
                .iter()
                .enumerate()
                .try_for_each(|(index, (key, value))| {
                    if index > 0 {
                        out.push(b',');
                    }
                    write_planned_map_key(key_plan, key, out)?;
                    out.push(b':');
                    match value {
                        Some(value) => write_planned_value(value_plan, value, out),
                        None => {
                            out.extend_from_slice(b"null");
                            Ok(())
                        }
                    }
                })?;
            out.push(b'}');
            Ok(())
        }
        _ => Err(format!("{value} does not match the schema")),
    }
}

fn write_planned_map_key(
    plan: &ValuePlan,
    key: &FieldValue,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    match (plan, key) {
        (ValuePlan::Atomic, FieldValue::String(s)) => write_json_str(out, s),
        (ValuePlan::Atomic, FieldValue::Byte(n)) => write_quoted_i64(out, i64::from(*n)),
        (ValuePlan::Atomic, FieldValue::Int16(n)) => write_quoted_i64(out, i64::from(*n)),
        (ValuePlan::Atomic, FieldValue::Int32(n)) => write_quoted_i64(out, i64::from(*n)),
        (ValuePlan::Atomic, FieldValue::Int64(n)) => write_quoted_i64(out, *n),
        (ValuePlan::Atomic, FieldValue::Bytes(bytes)) => write_base64(out, bytes),
        _ => Err("key must be a string".to_string()),
    }
}
