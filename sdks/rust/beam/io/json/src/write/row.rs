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

//! Direct and schema-planned JSON writing for decoded Beam rows.

use beam::schema::{FieldType, FieldValue, Row, Schema, TypeInfo};

use super::field_prefix;
use super::format::{write_json_str, write_map_key_value, write_scalar_value};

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
            .fields()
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

/// Writes `row` directly as a JSON object using its own schema without compiling a plan.
pub(super) fn write_row_direct(row: &Row, out: &mut Vec<u8>) -> Result<(), String> {
    out.push(b'{');
    row.schema()
        .fields()
        .iter()
        .zip(row.values())
        .enumerate()
        .try_for_each(|(index, (field, value))| {
            if index > 0 {
                out.push(b',');
            }
            write_json_str(out, &field.name)?;
            out.push(b':');
            write_optional(value.as_ref(), out, |v, out| {
                write_direct_value(v, &field.field_type, out)
            })
        })?;
    out.push(b'}');
    Ok(())
}

fn write_direct_value(
    value: &FieldValue,
    field_type: &FieldType,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    if let TypeInfo::Logical { representation, .. } = &field_type.type_info {
        return write_direct_value(value, representation, out);
    }
    if let Some(result) = write_scalar_value(out, value) {
        return result;
    }
    match (value, &field_type.type_info) {
        (FieldValue::Row(nested), _) => write_row_direct(nested, out),
        (FieldValue::Array(items), TypeInfo::Array(element) | TypeInfo::Iterable(element)) => {
            write_array(items, out, |item, out| {
                write_direct_value(item, element, out)
            })
        }
        (FieldValue::Map(entries), TypeInfo::Map(_, value_type)) => write_map(
            entries,
            out,
            |key, out| write_map_key_value(out, key),
            |val, out| write_direct_value(val, value_type, out),
        ),
        _ => Err(format!("{value} does not match the type {field_type}")),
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
            write_optional(value.as_ref(), out, |v, out| {
                write_planned_value(&field.value, v, out)
            })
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
        (ValuePlan::Atomic, value) => write_scalar_value(out, value)
            .unwrap_or_else(|| Err(format!("{value} does not match the schema"))),
        (ValuePlan::Row(row_plan), FieldValue::Row(row)) => write_planned_row(row_plan, row, out),
        (ValuePlan::Array(elem_plan), FieldValue::Array(items)) => {
            write_array(items, out, |item, out| {
                write_planned_value(elem_plan, item, out)
            })
        }
        (ValuePlan::Map(key_plan, value_plan), FieldValue::Map(entries)) => write_map(
            entries,
            out,
            |key, out| match key_plan.as_ref() {
                ValuePlan::Atomic => write_map_key_value(out, key),
                _ => Err("key must be a string".to_string()),
            },
            |val, out| write_planned_value(value_plan, val, out),
        ),
        _ => Err(format!("{value} does not match the schema")),
    }
}

fn write_optional(
    value: Option<&FieldValue>,
    out: &mut Vec<u8>,
    write: impl FnOnce(&FieldValue, &mut Vec<u8>) -> Result<(), String>,
) -> Result<(), String> {
    match value {
        Some(value) => write(value, out),
        None => {
            out.extend_from_slice(b"null");
            Ok(())
        }
    }
}

fn write_array(
    items: &[Option<FieldValue>],
    out: &mut Vec<u8>,
    mut write_item: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), String>,
) -> Result<(), String> {
    out.push(b'[');
    items.iter().enumerate().try_for_each(|(index, item)| {
        if index > 0 {
            out.push(b',');
        }
        write_optional(item.as_ref(), out, &mut write_item)
    })?;
    out.push(b']');
    Ok(())
}

fn write_map(
    entries: &[(FieldValue, Option<FieldValue>)],
    out: &mut Vec<u8>,
    mut write_key: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), String>,
    mut write_val: impl FnMut(&FieldValue, &mut Vec<u8>) -> Result<(), String>,
) -> Result<(), String> {
    out.push(b'{');
    entries
        .iter()
        .enumerate()
        .try_for_each(|(index, (key, value))| {
            if index > 0 {
                out.push(b',');
            }
            write_key(key, out)?;
            out.push(b':');
            write_optional(value.as_ref(), out, &mut write_val)
        })?;
    out.push(b'}');
    Ok(())
}
