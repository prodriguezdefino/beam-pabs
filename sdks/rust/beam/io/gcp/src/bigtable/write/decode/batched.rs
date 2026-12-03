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

//! Decoding of row mutations with
//! [`batched_mutation_schema`](crate::bigtable::batched_mutation_schema):
//! `key: BYTES, mutations: ARRAY<MAP<STRING, BYTES>>`.

use std::borrow::Cow;
use std::sync::Arc;

use beam::coders::{CoderError, decode_iterable_with_state, take_bytes};
use beam::schema::{FieldValue, MapEntry, Row, Schema};
use bytes::Bytes;

use super::spec::{MutationSpec, build_proto_mutation};
use super::{read_bytes, read_len_prefixed, read_row_null_mask};
use crate::bigtable::proto::{Mutation, mutate_rows_request::Entry, mutation};
use crate::bigtable::{
    MUTATION_DELETE_FROM_COLUMN, MUTATION_DELETE_FROM_FAMILY, MUTATION_DELETE_FROM_ROW,
    MUTATION_SET_CELL,
};

/// Wire nullability of the container elements in a batched mutation schema.
#[derive(Clone, Copy)]
pub(super) struct BatchedLayout {
    pub(super) elem_nullable: bool,
    pub(super) value_nullable: bool,
}

/// Decodes `RowElement::Encoded` bytes with the field order of `batched_mutation_schema`,
/// slicing byte fields directly from `raw` with no intermediate [`Row`] or buffer copy.
pub(super) fn decode_batched_encoded(raw: &Bytes, layout: BatchedLayout) -> Result<Entry, String> {
    let mut cursor = raw.as_ref();
    let null_mask = read_row_null_mask(&mut cursor, 2, "batched_mutation_schema")?;
    let is_null = |idx: usize| -> bool { (null_mask & (1u8 << idx)) != 0 };

    if is_null(0) {
        return Err("Bigtable mutation 'key' must not be null".to_string());
    }
    let row_key = read_bytes(raw, &mut cursor)?;
    if row_key.is_empty() {
        return Err("Bigtable mutation 'key' must not be empty".to_string());
    }

    if is_null(1) {
        return Err("Bigtable 'mutations' field must be a non-null ARRAY".to_string());
    }
    let mutations = decode_iterable_with_state(
        &mut cursor,
        |c| decode_encoded_mutation_element(raw, c, layout),
        None,
    )
    .map_err(|err| match err {
        CoderError::Format(msg) => msg,
        other => other.to_string(),
    })?;
    if mutations.is_empty() {
        return Err("Bigtable 'mutations' array must not be empty".to_string());
    }

    Ok(Entry {
        row_key,
        mutations,
        idempotency: None,
    })
}

fn decode_encoded_mutation_element(
    raw: &Bytes,
    cursor: &mut &[u8],
    layout: BatchedLayout,
) -> Result<Mutation, CoderError> {
    if layout.elem_nullable && !read_presence(cursor)? {
        return Err(CoderError::Format(
            "Each element of 'mutations' must be a non-null MAP<STRING, BYTES>".to_string(),
        ));
    }
    decode_encoded_map(raw, cursor, layout.value_nullable).map_err(CoderError::Format)
}

fn decode_encoded_map(
    raw: &Bytes,
    cursor: &mut &[u8],
    value_nullable: bool,
) -> Result<Mutation, String> {
    let entry_count = read_be_count(cursor)?;
    let spec = (0..entry_count).try_fold(MutationSpec::default(), |spec, _| {
        let key = read_len_prefixed(cursor)?;
        let present = !value_nullable || read_presence(cursor).map_err(|e| e.to_string())?;
        if present {
            let val_bytes = read_len_prefixed(cursor)?;
            with_encoded_field(spec, raw, key, val_bytes)
        } else {
            // Check UTF-8 on the map key even when its nullable value is absent.
            std::str::from_utf8(key)
                .map_err(|e| format!("Invalid UTF-8 in mutation map key: {e}"))?;
            Ok(spec)
        }
    })?;
    if spec.kind.is_empty() {
        return Err("Mutation map is missing 'type'".to_string());
    }
    build_proto_mutation(spec)
}

fn with_encoded_field<'a>(
    spec: MutationSpec<'a>,
    raw: &Bytes,
    key: &[u8],
    val_bytes: &'a [u8],
) -> Result<MutationSpec<'a>, String> {
    Ok(match key {
        b"type" => MutationSpec {
            kind: Cow::Borrowed(
                std::str::from_utf8(val_bytes)
                    .map_err(|e| format!("Invalid UTF-8 in mutation 'type': {e}"))?,
            ),
            ..spec
        },
        b"family_name" => MutationSpec {
            family: Some(
                std::str::from_utf8(val_bytes)
                    .map_err(|e| format!("Invalid UTF-8 in 'family_name': {e}"))?
                    .to_string(),
            ),
            ..spec
        },
        b"column_qualifier" => MutationSpec {
            qualifier: Some(raw.slice_ref(val_bytes)),
            ..spec
        },
        b"value" => MutationSpec {
            value: Some(raw.slice_ref(val_bytes)),
            ..spec
        },
        b"timestamp_micros" => MutationSpec {
            timestamp_micros: Some(parse_timestamp_bytes(val_bytes)?),
            ..spec
        },
        b"start_timestamp_micros" => MutationSpec {
            start_timestamp_micros: Some(parse_timestamp_bytes(val_bytes)?),
            ..spec
        },
        b"end_timestamp_micros" => MutationSpec {
            end_timestamp_micros: Some(parse_timestamp_bytes(val_bytes)?),
            ..spec
        },
        other => {
            std::str::from_utf8(other)
                .map_err(|e| format!("Invalid UTF-8 in mutation map key: {e}"))?;
            spec
        }
    })
}

fn read_be_count(cursor: &mut &[u8]) -> Result<usize, String> {
    let bytes = take_bytes(cursor, 4)
        .map_err(|_| "Truncated map entry count in mutation row".to_string())?;
    let Ok(arr) = <[u8; 4]>::try_from(bytes) else {
        return Err("Truncated map entry count in mutation row".to_string());
    };
    let count = i32::from_be_bytes(arr);
    usize::try_from(count).map_err(|_| format!("Negative map entry count: {count}"))
}

fn read_presence(cursor: &mut &[u8]) -> Result<bool, CoderError> {
    match take_bytes(cursor, 1)? {
        [0] => Ok(false),
        [1] => Ok(true),
        [other] => Err(CoderError::Format(format!(
            "Invalid nullable presence byte: {other}"
        ))),
        _ => Err(CoderError::Format(
            "Truncated nullable presence byte".to_string(),
        )),
    }
}

/// Validates `row` and moves its owned byte buffers into an [`Entry`]. Returns
/// `Err((row, reason))` if `row` is invalid so the caller can emit `row` unchanged.
pub(super) fn decode_batched_row(row: Row) -> Result<Entry, (Row, String)> {
    if let Err(reason) = validate_batched_row(&row) {
        return Err((row, reason));
    }
    let schema = Arc::clone(row.schema());
    let mut values = row.into_values();
    let mut take = |name: &str| {
        schema
            .field_index(name)
            .and_then(|idx| values.get_mut(idx))
            .and_then(Option::take)
    };
    let row_key = match take("key") {
        Some(FieldValue::Bytes(vec)) => Bytes::from(vec),
        _ => Bytes::new(),
    };
    let items = match take("mutations") {
        Some(FieldValue::Array(items)) => items,
        _ => Vec::new(),
    };
    let mutations = items
        .into_iter()
        .filter_map(|item| match item {
            Some(FieldValue::Map(entries)) => decode_owned_map(entries).ok(),
            _ => None,
        })
        .collect();

    Ok(Entry {
        row_key,
        mutations,
        idempotency: None,
    })
}

fn validate_batched_row(row: &Row) -> Result<(), String> {
    let key = row
        .get_bytes("key")
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "Bigtable mutation 'key' must not be null".to_string())?;
    if key.is_empty() {
        return Err("Bigtable mutation 'key' must not be empty".to_string());
    }

    let mutations_val = row
        .get_value("mutations")
        .ok_or_else(|| "Missing 'mutations' field".to_string())?;
    let Some(FieldValue::Array(items)) = mutations_val else {
        return Err("Bigtable 'mutations' field must be a non-null ARRAY".to_string());
    };
    if items.is_empty() {
        return Err("Bigtable 'mutations' array must not be empty".to_string());
    }

    items.iter().try_for_each(|item| match item {
        Some(FieldValue::Map(entries)) => validate_mutation_map(entries),
        _ => Err("Each element of 'mutations' must be a non-null MAP<STRING, BYTES>".to_string()),
    })
}

fn validate_mutation_map(entries: &[MapEntry]) -> Result<(), String> {
    let mut kind: Option<&str> = None;
    let mut family: Option<&str> = None;
    let mut has_qualifier = false;
    let mut has_value = false;
    for entry in entries {
        let (FieldValue::String(name), Some(FieldValue::Bytes(bytes))) = entry else {
            continue;
        };
        match name.as_str() {
            "type" => {
                kind = Some(
                    std::str::from_utf8(bytes)
                        .map_err(|e| format!("Invalid UTF-8 in mutation 'type': {e}"))?,
                );
            }
            "family_name" => {
                family = Some(
                    std::str::from_utf8(bytes)
                        .map_err(|e| format!("Invalid UTF-8 in 'family_name': {e}"))?,
                );
            }
            "column_qualifier" => has_qualifier = true,
            "value" => has_value = true,
            "timestamp_micros" | "start_timestamp_micros" | "end_timestamp_micros" => {
                let _ = parse_timestamp_bytes(bytes)?;
            }
            _ => {}
        }
    }
    let Some(kind) = kind.filter(|k| !k.is_empty()) else {
        return Err("Mutation map is missing 'type'".to_string());
    };
    match kind {
        MUTATION_SET_CELL => {
            let fam = family.ok_or_else(|| "SetCell requires 'family_name'".to_string())?;
            if fam.is_empty() {
                return Err("SetCell 'family_name' must not be empty".to_string());
            }
            if !has_qualifier {
                return Err("SetCell requires 'column_qualifier'".to_string());
            }
            if !has_value {
                return Err("SetCell requires 'value'".to_string());
            }
        }
        MUTATION_DELETE_FROM_COLUMN => {
            let fam =
                family.ok_or_else(|| "DeleteFromColumn requires 'family_name'".to_string())?;
            if fam.is_empty() {
                return Err("DeleteFromColumn 'family_name' must not be empty".to_string());
            }
            if !has_qualifier {
                return Err("DeleteFromColumn requires 'column_qualifier'".to_string());
            }
        }
        MUTATION_DELETE_FROM_FAMILY => {
            let fam =
                family.ok_or_else(|| "DeleteFromFamily requires 'family_name'".to_string())?;
            if fam.is_empty() {
                return Err("DeleteFromFamily 'family_name' must not be empty".to_string());
            }
        }
        MUTATION_DELETE_FROM_ROW => {}
        other => {
            return Err(format!(
                "Unknown Bigtable mutation type '{other}': expected SetCell, DeleteFromColumn, DeleteFromFamily, or DeleteFromRow"
            ));
        }
    }
    Ok(())
}

/// Builds one mutation by moving the byte buffers out of `entries`.
fn decode_owned_map(entries: Vec<MapEntry>) -> Result<Mutation, String> {
    let spec =
        entries
            .into_iter()
            .try_fold(MutationSpec::default(), |spec, entry| match entry {
                (FieldValue::String(name), Some(FieldValue::Bytes(bytes))) => {
                    with_owned_field(spec, &name, bytes)
                }
                _ => Ok(spec),
            })?;
    build_proto_mutation(spec)
}

fn with_owned_field(
    spec: MutationSpec<'static>,
    name: &str,
    bytes: Vec<u8>,
) -> Result<MutationSpec<'static>, String> {
    Ok(match name {
        "type" => MutationSpec {
            kind: Cow::Owned(
                String::from_utf8(bytes)
                    .map_err(|e| format!("Invalid UTF-8 in mutation 'type': {e}"))?,
            ),
            ..spec
        },
        "family_name" => MutationSpec {
            family: Some(
                String::from_utf8(bytes)
                    .map_err(|e| format!("Invalid UTF-8 in 'family_name': {e}"))?,
            ),
            ..spec
        },
        "column_qualifier" => MutationSpec {
            qualifier: Some(Bytes::from(bytes)),
            ..spec
        },
        "value" => MutationSpec {
            value: Some(Bytes::from(bytes)),
            ..spec
        },
        "timestamp_micros" => MutationSpec {
            timestamp_micros: Some(parse_timestamp_bytes(&bytes)?),
            ..spec
        },
        "start_timestamp_micros" => MutationSpec {
            start_timestamp_micros: Some(parse_timestamp_bytes(&bytes)?),
            ..spec
        },
        "end_timestamp_micros" => MutationSpec {
            end_timestamp_micros: Some(parse_timestamp_bytes(&bytes)?),
            ..spec
        },
        _ => spec,
    })
}

/// Reads an 8-byte big-endian integer, or else a decimal integer string.
fn parse_timestamp_bytes(bytes: &[u8]) -> Result<i64, String> {
    if let Ok(arr) = <[u8; 8]>::try_from(bytes) {
        return Ok(i64::from_be_bytes(arr));
    }
    let s = std::str::from_utf8(bytes)
        .map_err(|_| format!("Invalid timestamp bytes of length {}", bytes.len()))?;
    s.parse::<i64>()
        .map_err(|e| format!("Invalid timestamp integer '{s}': {e}"))
}

/// Rebuilds a batched mutation [`Row`] matching `schema` from a rejected [`Entry`].
pub(super) fn batched_entry_to_row(entry: Entry, schema: &Arc<Schema>) -> beam::Result<Row> {
    let mut key = Some(Vec::from(entry.row_key));
    let mut items: Option<Vec<Option<FieldValue>>> = Some(
        entry
            .mutations
            .into_iter()
            .filter_map(|m| m.mutation.map(mutation_to_map))
            .map(|entries| Some(FieldValue::Map(entries)))
            .collect(),
    );
    let values = schema
        .fields
        .iter()
        .map(|f| match f.name.as_str() {
            "key" => key.take().map(FieldValue::Bytes),
            "mutations" => items.take().map(FieldValue::Array),
            _ => None,
        })
        .collect();
    Row::new(Arc::clone(schema), values).map_err(beam::Error::from)
}

fn map_entry(key: &str, value: Vec<u8>) -> MapEntry {
    (
        FieldValue::String(key.to_string()),
        Some(FieldValue::Bytes(value)),
    )
}

fn mutation_to_map(inner: mutation::Mutation) -> Vec<MapEntry> {
    match inner {
        mutation::Mutation::SetCell(sc) => {
            let mut out = vec![
                map_entry("type", MUTATION_SET_CELL.as_bytes().to_vec()),
                map_entry("family_name", sc.family_name.into_bytes()),
                map_entry("column_qualifier", Vec::from(sc.column_qualifier)),
                map_entry("value", Vec::from(sc.value)),
            ];
            if sc.timestamp_micros != -1 {
                out.push(map_entry(
                    "timestamp_micros",
                    sc.timestamp_micros.to_be_bytes().to_vec(),
                ));
            }
            out
        }
        mutation::Mutation::DeleteFromColumn(dc) => {
            let mut out = vec![
                map_entry("type", MUTATION_DELETE_FROM_COLUMN.as_bytes().to_vec()),
                map_entry("family_name", dc.family_name.into_bytes()),
                map_entry("column_qualifier", Vec::from(dc.column_qualifier)),
            ];
            if let Some(range) = dc.time_range {
                out.push(map_entry(
                    "start_timestamp_micros",
                    range.start_timestamp_micros.to_be_bytes().to_vec(),
                ));
                if range.end_timestamp_micros != 0 {
                    out.push(map_entry(
                        "end_timestamp_micros",
                        range.end_timestamp_micros.to_be_bytes().to_vec(),
                    ));
                }
            }
            out
        }
        mutation::Mutation::DeleteFromFamily(df) => vec![
            map_entry("type", MUTATION_DELETE_FROM_FAMILY.as_bytes().to_vec()),
            map_entry("family_name", df.family_name.into_bytes()),
        ],
        mutation::Mutation::DeleteFromRow(_)
        | mutation::Mutation::AddToCell(_)
        | mutation::Mutation::MergeToCell(_) => {
            vec![map_entry(
                "type",
                MUTATION_DELETE_FROM_ROW.as_bytes().to_vec(),
            )]
        }
    }
}
