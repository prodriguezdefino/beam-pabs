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

//! Schema and row renderers for comparing cross-language payloads against literal fixtures.

use std::sync::Arc;

use beam::schema::{FieldType, FieldValue, Row, Schema, TypeInfo};
use beam_model::pipeline as proto;
use prost::Message;

/// Renders a field type such as `ARRAY<STRING>?` (`?` = nullable), to compare schemas with
/// literal fixtures without depending on IDs.
fn type_str(ft: &FieldType) -> String {
    format_field_type(ft, false)
}

pub(crate) fn format_field_type(ft: &FieldType, sort_row_fields: bool) -> String {
    let base = format_type_info(&ft.type_info, sort_row_fields);
    if ft.nullable {
        format!("{base}?")
    } else {
        base
    }
}

pub(crate) fn format_type_info(type_info: &TypeInfo, sort_row_fields: bool) -> String {
    match type_info {
        TypeInfo::Atomic(a) => a.to_string(),
        TypeInfo::Array(e) => format!("ARRAY<{}>", format_field_type(e, sort_row_fields)),
        TypeInfo::Iterable(e) => format!("ITERABLE<{}>", format_field_type(e, sort_row_fields)),
        TypeInfo::Map(k, v) => format!(
            "MAP<{}, {}>",
            format_field_type(k, sort_row_fields),
            format_field_type(v, sort_row_fields)
        ),
        TypeInfo::Row(s) => {
            let mut fields: Vec<String> = s
                .fields()
                .iter()
                .map(|f| {
                    format!(
                        "{}: {}",
                        f.name,
                        format_field_type(&f.field_type, sort_row_fields)
                    )
                })
                .collect();
            if sort_row_fields {
                fields.sort();
            }
            format!("ROW<{}>", fields.join(", "))
        }
        TypeInfo::Logical { urn, .. } => format!("LOGICAL<{urn}>"),
    }
}

/// `(name, type)` of each top-level field, in schema order.
pub fn describe(schema: &Schema) -> Vec<(String, String)> {
    schema
        .fields()
        .iter()
        .map(|f| (f.name.clone(), type_str(&f.field_type)))
        .collect()
}

/// Converts a literal fixture into the shape returned by [`describe`].
pub fn fixture(fields: &[(&str, &str)]) -> Vec<(String, String)> {
    fields
        .iter()
        .map(|(n, t)| (n.to_string(), t.to_string()))
        .collect()
}

/// `(name, value)` of each top-level field, in schema order.
pub fn values(row: &Row) -> Vec<(String, Option<FieldValue>)> {
    row.schema()
        .fields()
        .iter()
        .map(|f| (f.name.clone(), row.get_value(&f.name).cloned().flatten()))
        .collect()
}

/// A non-null STRING field value.
pub fn string_value(v: &str) -> Option<FieldValue> {
    Some(FieldValue::String(v.to_string()))
}

/// A non-null ARRAY<STRING> field value.
pub fn string_array(items: &[&str]) -> Option<FieldValue> {
    Some(FieldValue::Array(
        items.iter().map(|i| string_value(i)).collect(),
    ))
}

/// Decodes a `SchemaTransformPayload` into its identifier and configuration row.
pub fn decode_payload(payload: &[u8]) -> (String, Row) {
    try_decode_payload(payload).expect("valid SchemaTransformPayload")
}

pub(super) fn try_decode_payload(payload: &[u8]) -> Option<(String, Row)> {
    let payload = proto::SchemaTransformPayload::decode(payload).ok()?;
    let schema: Schema = payload.configuration_schema?.try_into().ok()?;
    let row = Row::from_row_bytes(&Arc::new(schema), &payload.configuration_row).ok()?;
    Some((payload.identifier, row))
}
