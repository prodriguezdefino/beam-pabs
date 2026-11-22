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

//! Decoder from [`RowElement`] (`mutation_schema` or `batched_mutation_schema`) into
//! [`proto::mutate_rows_request::Entry`](crate::bigtable::proto::mutate_rows_request::Entry).

mod batched;
mod flat;
mod spec;

use std::sync::Arc;

use beam::coders::{Coder, Context, RowCoder, VarIntCoder, take_bytes};
use beam::schema::{AtomicType, FieldValue, Row, RowElement, Schema, TypeInfo};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::bigtable::mutation_schema;
use crate::bigtable::proto::{mutate_rows_request::Entry, mutation};

/// Input schema layout for [`Write`](super::Write) and [`WriteRows`](super::WriteRows).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MutationInputKind {
    /// Flat single-mutation row matching [`mutation_schema`](crate::bigtable::mutation_schema).
    Flat,
    /// Batched row-mutations row matching
    /// [`batched_mutation_schema`](crate::bigtable::batched_mutation_schema)
    /// (`key: BYTES, mutations: ARRAY<MAP<STRING, BYTES>>`).
    Batched,
}

impl MutationInputKind {
    /// Detects the mutation schema kind from `schema`.
    pub fn from_schema(schema: &Schema) -> Result<Self, String> {
        let has_key = schema.fields.iter().any(|f| f.name == "key");
        let has_type = schema.fields.iter().any(|f| f.name == "type");
        let has_mutations = schema.fields.iter().any(|f| f.name == "mutations");
        match (has_key, has_type, has_mutations) {
            (true, true, false) => Ok(Self::Flat),
            (true, false, true) => Ok(Self::Batched),
            _ => Err(format!(
                "Unsupported Bigtable write input schema: expected fields (key, type, ...) or (key, mutations), got {:?}",
                schema
                    .fields
                    .iter()
                    .map(|f| f.name.as_str())
                    .collect::<Vec<_>>()
            )),
        }
    }
}

/// One decoded `MutateRows` entry with its estimated wire size.
#[derive(Clone, Debug)]
pub struct PendingEntry {
    pub entry: Entry,
    pub byte_size: usize,
}

impl PendingEntry {
    /// Materializes a failure [`Row`] with
    /// [`write_failure_schema`](super::write_failure_schema) from this rejected entry.
    pub fn into_error_row(
        self,
        kind: MutationInputKind,
        input_schema: &Arc<Schema>,
        err_schema: &Arc<Schema>,
        error_message: impl Into<String>,
    ) -> beam::Result<Row> {
        let failed_row = entry_to_row(self.entry, kind, input_schema)?;
        wrap_error_row(failed_row, err_schema, error_message)
    }
}

pub(super) fn entry_to_row(
    entry: Entry,
    kind: MutationInputKind,
    input_schema: &Arc<Schema>,
) -> beam::Result<Row> {
    match kind {
        MutationInputKind::Flat => flat::flat_entry_to_row(entry, input_schema),
        MutationInputKind::Batched => batched::batched_entry_to_row(entry, input_schema),
    }
}

/// Converts a [`RowElement`] and error message into an error [`Row`] matching `err_schema`.
pub fn element_to_error_row(
    raw_row: RowElement,
    input_schema: &Arc<Schema>,
    err_schema: &Arc<Schema>,
    error_message: impl Into<String>,
) -> beam::Result<Row> {
    let failed_row = match raw_row {
        RowElement::Row(row) => row,
        RowElement::Encoded(bytes) => decode_row(&bytes, input_schema)?,
    };
    wrap_error_row(failed_row, err_schema, error_message)
}

fn wrap_error_row(
    failed_row: Row,
    err_schema: &Arc<Schema>,
    error_message: impl Into<String>,
) -> beam::Result<Row> {
    Row::new(
        Arc::clone(err_schema),
        vec![
            Some(FieldValue::Row(failed_row)),
            Some(FieldValue::String(error_message.into())),
        ],
    )
    .map_err(beam::Error::from)
}

/// Decodes `element` into a [`PendingEntry`], or returns an error [`Row`] if the mutation is
/// invalid (for example, an empty row key, an unknown mutation type, or missing required fields).
pub fn decode_mutation_row(
    element: RowElement,
    kind: MutationInputKind,
    input_schema: &Arc<Schema>,
    err_schema: &Arc<Schema>,
) -> beam::Result<Result<PendingEntry, Row>> {
    let decoded = match (element, kind) {
        (RowElement::Encoded(vec), MutationInputKind::Flat) => {
            if is_mutation_layout(input_schema) {
                decode_encoded_or_fallback(vec, input_schema, flat::decode_flat_encoded)?
            } else {
                decode_row_entry(decode_row(&vec, input_schema)?, kind)
            }
        }
        (RowElement::Encoded(vec), MutationInputKind::Batched) => {
            if let Some(layout) = batched_mutation_layout(input_schema) {
                decode_encoded_or_fallback(vec, input_schema, |raw| {
                    batched::decode_batched_encoded(raw, layout)
                })?
            } else {
                decode_row_entry(decode_row(&vec, input_schema)?, kind)
            }
        }
        (RowElement::Row(row), kind) => decode_row_entry(row, kind),
    };

    match decoded {
        Ok(entry) => {
            let byte_size = estimate_entry_bytes(&entry);
            Ok(Ok(PendingEntry { entry, byte_size }))
        }
        Err((failed_row, reason)) => Ok(Err(wrap_error_row(failed_row, err_schema, reason)?)),
    }
}

fn decode_encoded_or_fallback(
    vec: Vec<u8>,
    input_schema: &Arc<Schema>,
    decode: impl FnOnce(&Bytes) -> Result<Entry, String>,
) -> beam::Result<Result<Entry, (Row, String)>> {
    let raw = Bytes::from(vec);
    match decode(&raw) {
        Ok(entry) => Ok(Ok(entry)),
        Err(reason) => Ok(Err((decode_row(&raw, input_schema)?, reason))),
    }
}

/// Checks whether `schema` writes its fields in slice order on the wire.
fn has_identity_wire_order(schema: &Schema) -> bool {
    !schema.encoding_positions_set
        || schema.fields.windows(2).all(|pair| {
            pair[0].encoding_position.unwrap_or(0) <= pair[1].encoding_position.unwrap_or(0)
        })
}

/// The encoded fast path reads the fields by position, so it needs the field names and types
/// of [`mutation_schema`] in the same order. Nullability does not change the encoding.
fn is_mutation_layout(schema: &Schema) -> bool {
    let layout = mutation_schema();
    has_identity_wire_order(schema)
        && schema.fields.len() == layout.fields.len()
        && schema
            .fields
            .iter()
            .zip(&layout.fields)
            .all(|(field, expected)| {
                field.name == expected.name
                    && field.field_type.type_info == expected.field_type.type_info
            })
}

/// Checks whether `schema` matches the wire layout of
/// [`batched_mutation_schema`](crate::bigtable::batched_mutation_schema) and returns the
/// nullability of the array elements and map values.
fn batched_mutation_layout(schema: &Schema) -> Option<batched::BatchedLayout> {
    if !has_identity_wire_order(schema) {
        return None;
    }
    let [key, mutations] = schema.fields.as_slice() else {
        return None;
    };
    if key.name != "key"
        || key.field_type.type_info != TypeInfo::Atomic(AtomicType::Bytes)
        || mutations.name != "mutations"
    {
        return None;
    }
    let (TypeInfo::Array(elem) | TypeInfo::Iterable(elem)) = &mutations.field_type.type_info else {
        return None;
    };
    let TypeInfo::Map(map_key, map_val) = &elem.type_info else {
        return None;
    };
    if map_key.type_info != TypeInfo::Atomic(AtomicType::String)
        || map_val.type_info != TypeInfo::Atomic(AtomicType::Bytes)
    {
        return None;
    }
    Some(batched::BatchedLayout {
        elem_nullable: elem.nullable,
        value_nullable: map_val.nullable,
    })
}

/// Reads the field count and first byte of the null bitmask for a row with at most 8 fields.
pub(super) fn read_row_null_mask(
    cursor: &mut &[u8],
    expected_fields: usize,
    schema_name: &str,
) -> Result<u8, String> {
    let field_count = VarIntCoder::decode_varint(cursor)
        .map_err(|e| format!("Failed to decode row field count: {e}"))?;
    let field_count = usize::try_from(field_count)
        .map_err(|_| format!("Negative row field count {field_count}"))?;
    if field_count != expected_fields {
        return Err(format!(
            "Expected {expected_fields} fields in {schema_name} row, got {field_count}"
        ));
    }
    let bitmask_len = VarIntCoder::decode_varint(cursor)
        .map_err(|e| format!("Failed to decode null bitmask length: {e}"))?;
    let bitmask_len = usize::try_from(bitmask_len)
        .map_err(|_| format!("Negative null bitmask length {bitmask_len}"))?;
    let bitmask = take_bytes(cursor, bitmask_len)
        .map_err(|_| "Truncated null bitmask in mutation row".to_string())?;
    Ok(bitmask.first().copied().unwrap_or(0))
}

/// Borrows a varint length-prefixed byte slice from `cursor`.
pub(super) fn read_len_prefixed<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], String> {
    let len = VarIntCoder::decode_varint(cursor)
        .map_err(|e| format!("Failed to decode byte length: {e}"))?;
    let len = usize::try_from(len).map_err(|_| format!("Negative byte length {len}"))?;
    take_bytes(cursor, len).map_err(|_| "Truncated byte field in mutation row".to_string())
}

/// Reads a length-prefixed field as a zero-copy slice of `raw`.
pub(super) fn read_bytes(raw: &Bytes, cursor: &mut &[u8]) -> Result<Bytes, String> {
    let slice = read_len_prefixed(cursor)?;
    Ok(raw.slice_ref(slice))
}

/// Borrows a length-prefixed UTF-8 string from `cursor`.
pub(super) fn read_utf8<'a>(cursor: &mut &'a [u8], field: &str) -> Result<&'a str, String> {
    let slice = read_len_prefixed(cursor)?;
    std::str::from_utf8(slice).map_err(|e| format!("Invalid UTF-8 in '{field}': {e}"))
}

fn decode_row_entry(row: Row, kind: MutationInputKind) -> Result<Entry, (Row, String)> {
    match kind {
        MutationInputKind::Flat => flat::decode_flat_row(row),
        MutationInputKind::Batched => batched::decode_batched_row(row),
    }
}

fn decode_row(bytes: &[u8], schema: &Arc<Schema>) -> beam::Result<Row> {
    RowCoder::new(Arc::clone(schema))
        .decode(&mut &bytes[..], Context::Nested)
        .map_err(beam::Error::from)
}

fn estimate_entry_bytes(entry: &Entry) -> usize {
    let mutations: usize = entry
        .mutations
        .iter()
        .map(|m| match &m.mutation {
            Some(mutation::Mutation::SetCell(sc)) => {
                sc.family_name.len() + sc.column_qualifier.len() + sc.value.len() + 16
            }
            Some(mutation::Mutation::DeleteFromColumn(dc)) => {
                dc.family_name.len() + dc.column_qualifier.len() + 20
            }
            Some(mutation::Mutation::DeleteFromFamily(df)) => df.family_name.len() + 8,
            Some(mutation::Mutation::DeleteFromRow(_)) | None => 4,
            // The decoders do not build aggregate mutations. Count their encoded size.
            Some(mutation::Mutation::AddToCell(_) | mutation::Mutation::MergeToCell(_)) => {
                prost::Message::encoded_len(m)
            }
        })
        .sum();
    (entry.row_key.len() + 8 + mutations).max(1)
}
