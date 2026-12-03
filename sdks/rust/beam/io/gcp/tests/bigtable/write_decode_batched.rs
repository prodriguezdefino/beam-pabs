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

//! Unit tests for batched Bigtable mutation decoding across valid schemas and wire layouts.

use std::sync::Arc;

use beam::coders::{Coder, Context, RowCoder, VarIntCoder};
use beam::schema::{Field, FieldType, FieldValue, MapEntry, Row, RowElement, Schema};
use beam_io_gcp::bigtable::proto::{TimestampRange, mutation};
use beam_io_gcp::bigtable::write::decode::{MutationInputKind, decode_mutation_row};
use beam_io_gcp::bigtable::{
    BigtableMutation, batched_mutation_schema, mutation_schema, write_failure_schema,
};

pub(super) fn kv(key: &str, value: &[u8]) -> MapEntry {
    (
        FieldValue::String(key.to_string()),
        Some(FieldValue::Bytes(value.to_vec())),
    )
}

pub(super) fn batched_row(schema: &Arc<Schema>, key: &[u8], maps: Vec<Vec<MapEntry>>) -> Row {
    let items = maps
        .into_iter()
        .map(|entries| Some(FieldValue::Map(entries)))
        .collect();
    Row::new(
        Arc::clone(schema),
        vec![
            Some(FieldValue::Bytes(key.to_vec())),
            Some(FieldValue::Array(items)),
        ],
    )
    .unwrap()
}

pub(super) fn assert_batched_error_parity(schema: &Arc<Schema>, row: Row, expected_substr: &str) {
    let err_schema = Arc::new(write_failure_schema(schema));
    let encoded_bytes = row.to_row_bytes().unwrap();

    let encoded_err = decode_mutation_row(
        RowElement::Encoded(encoded_bytes),
        MutationInputKind::Batched,
        schema,
        &err_schema,
    )
    .unwrap()
    .expect_err("invalid encoded batched row must produce an error row");
    let row_err = decode_mutation_row(
        RowElement::Row(row.clone()),
        MutationInputKind::Batched,
        schema,
        &err_schema,
    )
    .unwrap()
    .expect_err("invalid batched row must produce an error row");

    let encoded_msg = encoded_err.get_string("error_message").unwrap().unwrap();
    let row_msg = row_err.get_string("error_message").unwrap().unwrap();
    assert_eq!(encoded_msg, row_msg);
    assert!(
        encoded_msg.contains(expected_substr),
        "expected error message containing '{expected_substr}', got '{encoded_msg}'"
    );
    assert_eq!(
        encoded_err.get_value("failed_row"),
        Some(&Some(FieldValue::Row(row.clone())))
    );
    assert_eq!(
        row_err.get_value("failed_row"),
        Some(&Some(FieldValue::Row(row)))
    );
}

pub(super) fn encode_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) {
    VarIntCoder::encode_varint_to_vec(bytes.len() as i64, buf);
    buf.extend_from_slice(bytes);
}

pub(super) fn encode_raw_map(buf: &mut Vec<u8>, entries: &[(&[u8], &[u8])]) {
    buf.extend_from_slice(&(entries.len() as i32).to_be_bytes());
    for (k, v) in entries {
        encode_len_prefixed(buf, k);
        encode_len_prefixed(buf, v);
    }
}

#[test]
fn decode_mutation_row_supports_batched_mutation_schema_and_routes_invalid_rows_to_errors() {
    let batched_schema = batched_mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&batched_schema));

    let map_entry = vec![
        kv("type", b"SetCell"),
        kv("family_name", b"cf"),
        kv("column_qualifier", b"q"),
        kv("value", b"val"),
        kv("timestamp_micros", &12345i64.to_be_bytes()),
    ];
    let valid_row = batched_row(&batched_schema, b"batch-key", vec![map_entry]);

    let encoded = decode_mutation_row(
        RowElement::Encoded(valid_row.to_row_bytes().unwrap()),
        MutationInputKind::Batched,
        &batched_schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid encoded batched row");
    let decoded = decode_mutation_row(
        RowElement::Row(valid_row),
        MutationInputKind::Batched,
        &batched_schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid batched row");
    assert_eq!(encoded.entry, decoded.entry);
    assert_eq!(decoded.entry.row_key.as_ref(), b"batch-key");
    assert_eq!(decoded.entry.mutations.len(), 1);

    // Empty row key is rejected into an error Row rather than failing the bundle.
    let bad_row = Row::from(BigtableMutation::DeleteFromRow { key: Vec::new() });
    let flat_schema = mutation_schema();
    let flat_err_schema = Arc::new(write_failure_schema(&flat_schema));
    let err = decode_mutation_row(
        RowElement::Row(bad_row),
        MutationInputKind::Flat,
        &flat_schema,
        &flat_err_schema,
    )
    .unwrap()
    .expect_err("empty key must produce error row");
    assert!(
        err.get_string("error_message")
            .unwrap()
            .unwrap()
            .contains("must not be empty")
    );
}

/// Encoded and decoded batched rows produce the same entry across all four mutation types,
/// both timestamp encodings, empty qualifier/value payloads, and unknown map keys.
#[test]
fn decode_batched_encoded_matches_row_across_all_mutation_types() {
    let schema = batched_mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&schema));

    let row = batched_row(
        &schema,
        b"multi-key",
        vec![
            vec![
                kv("type", b"SetCell"),
                kv("family_name", b"cf1"),
                kv("column_qualifier", b"q1"),
                kv("value", b"v1"),
                kv("timestamp_micros", &1_700_000_000_000_000i64.to_be_bytes()),
                kv("ignored_extra", b"skip-me"),
            ],
            vec![
                kv("type", b"SetCell"),
                kv("family_name", b"cf1"),
                kv("column_qualifier", b""),
                kv("value", b""),
                kv("timestamp_micros", b"987654321"),
            ],
            vec![
                kv("type", b"SetCell"),
                kv("family_name", b"cf1"),
                kv("column_qualifier", b"q-server-ts"),
                kv("value", b"v2"),
            ],
            vec![
                kv("type", b"DeleteFromColumn"),
                kv("family_name", b"cf1"),
                kv("column_qualifier", b"q1"),
                kv("start_timestamp_micros", &1000i64.to_be_bytes()),
                kv("end_timestamp_micros", b"5000"),
            ],
            vec![
                kv("type", b"DeleteFromColumn"),
                kv("family_name", b"cf1"),
                kv("column_qualifier", b"q2"),
            ],
            vec![kv("type", b"DeleteFromFamily"), kv("family_name", b"cf2")],
            vec![kv("type", b"DeleteFromRow")],
        ],
    );

    let from_encoded = decode_mutation_row(
        RowElement::Encoded(row.to_row_bytes().unwrap()),
        MutationInputKind::Batched,
        &schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid encoded multi-mutation row");
    let from_row = decode_mutation_row(
        RowElement::Row(row),
        MutationInputKind::Batched,
        &schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid multi-mutation row");

    assert_eq!(from_encoded.entry, from_row.entry);
    assert_eq!(from_encoded.byte_size, from_row.byte_size);
    assert_eq!(from_encoded.entry.row_key.as_ref(), b"multi-key");
    assert_eq!(from_encoded.entry.mutations.len(), 7);

    match &from_encoded.entry.mutations[0].mutation {
        Some(mutation::Mutation::SetCell(sc)) => {
            assert_eq!(sc.family_name, "cf1");
            assert_eq!(sc.column_qualifier.as_ref(), b"q1");
            assert_eq!(sc.value.as_ref(), b"v1");
            assert_eq!(sc.timestamp_micros, 1_700_000_000_000_000);
        }
        other => panic!("expected SetCell at index 0, got {other:?}"),
    }
    match &from_encoded.entry.mutations[1].mutation {
        Some(mutation::Mutation::SetCell(sc)) => {
            assert!(sc.column_qualifier.is_empty());
            assert!(sc.value.is_empty());
            assert_eq!(sc.timestamp_micros, 987_654_321);
        }
        other => panic!("expected SetCell at index 1, got {other:?}"),
    }
    match &from_encoded.entry.mutations[2].mutation {
        Some(mutation::Mutation::SetCell(sc)) => {
            assert_eq!(sc.timestamp_micros, -1);
        }
        other => panic!("expected SetCell at index 2, got {other:?}"),
    }
    match &from_encoded.entry.mutations[3].mutation {
        Some(mutation::Mutation::DeleteFromColumn(dc)) => {
            assert_eq!(dc.family_name, "cf1");
            assert_eq!(dc.column_qualifier.as_ref(), b"q1");
            assert_eq!(
                dc.time_range,
                Some(TimestampRange {
                    start_timestamp_micros: 1000,
                    end_timestamp_micros: 5000,
                })
            );
        }
        other => panic!("expected DeleteFromColumn at index 3, got {other:?}"),
    }
    match &from_encoded.entry.mutations[4].mutation {
        Some(mutation::Mutation::DeleteFromColumn(dc)) => {
            assert_eq!(dc.time_range, None);
        }
        other => panic!("expected DeleteFromColumn at index 4, got {other:?}"),
    }
    match &from_encoded.entry.mutations[5].mutation {
        Some(mutation::Mutation::DeleteFromFamily(df)) => {
            assert_eq!(df.family_name, "cf2");
        }
        other => panic!("expected DeleteFromFamily at index 5, got {other:?}"),
    }
    assert!(matches!(
        from_encoded.entry.mutations[6].mutation,
        Some(mutation::Mutation::DeleteFromRow(_))
    ));
}

/// Chunked iterable encoding (`-1` sentinel with varint chunk sizes and `0` terminator)
/// decodes identically to `RowCoder` + `RowElement::Row`, including an empty chunked array.
#[test]
fn decode_batched_encoded_handles_chunked_iterable_encoding() {
    let schema = batched_mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&schema));

    let mut raw = Vec::new();
    // Row header: 2 fields, empty null bitmask.
    VarIntCoder::encode_varint_to_vec(2, &mut raw);
    VarIntCoder::encode_varint_to_vec(0, &mut raw);
    encode_len_prefixed(&mut raw, b"chunked-key");
    // Chunked iterable: `-1` header, chunk of 1 map, chunk of 1 map, `0` terminator.
    raw.extend_from_slice(&(-1i32).to_be_bytes());
    VarIntCoder::encode_varint_to_vec(1, &mut raw);
    encode_raw_map(
        &mut raw,
        &[(b"type", b"DeleteFromFamily"), (b"family_name", b"cf")],
    );
    VarIntCoder::encode_varint_to_vec(1, &mut raw);
    encode_raw_map(&mut raw, &[(b"type", b"DeleteFromRow")]);
    VarIntCoder::encode_varint_to_vec(0, &mut raw);

    let decoded_row = RowCoder::new(Arc::clone(&schema))
        .decode(&mut raw.as_slice(), Context::Nested)
        .unwrap();
    let from_encoded = decode_mutation_row(
        RowElement::Encoded(raw),
        MutationInputKind::Batched,
        &schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid chunked batched row");
    let from_row = decode_mutation_row(
        RowElement::Row(decoded_row),
        MutationInputKind::Batched,
        &schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid decoded chunked row");
    assert_eq!(from_encoded.entry, from_row.entry);
    assert_eq!(from_encoded.entry.mutations.len(), 2);

    // Empty chunked iterable (`-1`, `0`) routes to an error row.
    let mut empty_chunked = Vec::new();
    VarIntCoder::encode_varint_to_vec(2, &mut empty_chunked);
    VarIntCoder::encode_varint_to_vec(0, &mut empty_chunked);
    encode_len_prefixed(&mut empty_chunked, b"empty-chunked");
    empty_chunked.extend_from_slice(&(-1i32).to_be_bytes());
    VarIntCoder::encode_varint_to_vec(0, &mut empty_chunked);

    let empty_err = decode_mutation_row(
        RowElement::Encoded(empty_chunked),
        MutationInputKind::Batched,
        &schema,
        &err_schema,
    )
    .unwrap()
    .expect_err("empty chunked array must produce an error row");
    assert!(
        empty_err
            .get_string("error_message")
            .unwrap()
            .unwrap()
            .contains("must not be empty")
    );
}

/// Batched schemas with nullable map values or nullable array elements decode on the fast
/// path and match `RowElement::Row` on both valid and null-element rows.
#[test]
fn decode_batched_encoded_handles_nullable_map_values_and_array_elements() {
    let nullable_val_schema = Arc::new(
        Schema::new(vec![
            Field::new("key", FieldType::bytes()),
            Field::new(
                "mutations",
                FieldType::array(FieldType::map(
                    FieldType::string(),
                    FieldType::bytes().with_nullable(true),
                )),
            ),
        ])
        .expect("valid schema"),
    );
    let err_schema = Arc::new(write_failure_schema(&nullable_val_schema));

    let valid_nullable_val = batched_row(
        &nullable_val_schema,
        b"k-null-val",
        vec![vec![
            kv("type", b"SetCell"),
            kv("family_name", b"cf"),
            kv("column_qualifier", b"q"),
            kv("value", b"v"),
            (FieldValue::String("timestamp_micros".to_string()), None),
            (FieldValue::String("extra".to_string()), None),
        ]],
    );
    let from_encoded = decode_mutation_row(
        RowElement::Encoded(valid_nullable_val.to_row_bytes().unwrap()),
        MutationInputKind::Batched,
        &nullable_val_schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid row with null optional map values");
    let from_row = decode_mutation_row(
        RowElement::Row(valid_nullable_val),
        MutationInputKind::Batched,
        &nullable_val_schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid row with null optional map values");
    assert_eq!(from_encoded.entry, from_row.entry);

    // Null required map value (`value: None`) routes to an error row.
    let missing_required_val = batched_row(
        &nullable_val_schema,
        b"k-null-req",
        vec![vec![
            kv("type", b"SetCell"),
            kv("family_name", b"cf"),
            kv("column_qualifier", b"q"),
            (FieldValue::String("value".to_string()), None),
        ]],
    );
    assert_batched_error_parity(
        &nullable_val_schema,
        missing_required_val,
        "SetCell requires 'value'",
    );

    // Nullable array element schema: present map succeeds, null element routes to an error row.
    let nullable_elem_schema = Arc::new(
        Schema::new(vec![
            Field::new("key", FieldType::bytes()),
            Field::new(
                "mutations",
                FieldType::array(
                    FieldType::map(FieldType::string(), FieldType::bytes()).with_nullable(true),
                ),
            ),
        ])
        .expect("valid schema"),
    );
    let elem_err_schema = Arc::new(write_failure_schema(&nullable_elem_schema));
    let valid_elem_row = batched_row(
        &nullable_elem_schema,
        b"k-elem",
        vec![vec![kv("type", b"DeleteFromRow")]],
    );
    let from_encoded = decode_mutation_row(
        RowElement::Encoded(valid_elem_row.to_row_bytes().unwrap()),
        MutationInputKind::Batched,
        &nullable_elem_schema,
        &elem_err_schema,
    )
    .unwrap()
    .expect("valid row with nullable array elements");
    let from_row = decode_mutation_row(
        RowElement::Row(valid_elem_row),
        MutationInputKind::Batched,
        &nullable_elem_schema,
        &elem_err_schema,
    )
    .unwrap()
    .expect("valid row with nullable array elements");
    assert_eq!(from_encoded.entry, from_row.entry);

    let null_elem_row = Row::new(
        Arc::clone(&nullable_elem_schema),
        vec![
            Some(FieldValue::Bytes(b"k-null-elem".to_vec())),
            Some(FieldValue::Array(vec![
                Some(FieldValue::Map(vec![kv("type", b"DeleteFromRow")])),
                None,
            ])),
        ],
    )
    .unwrap();
    assert_batched_error_parity(
        &nullable_elem_schema,
        null_elem_row,
        "must be a non-null MAP<STRING, BYTES>",
    );
}

/// Reordered fields, swapped encoding positions, and mismatched field types fall back cleanly
/// to decoding by field name.
#[test]
fn decode_batched_encoded_falls_back_on_reordered_schema_and_wrong_types() {
    let standard = batched_mutation_schema();
    let maps = vec![vec![
        kv("type", b"SetCell"),
        kv("family_name", b"cf"),
        kv("column_qualifier", b"q"),
        kv("value", b"v"),
    ]];
    let standard_row = batched_row(&standard, b"rk", maps.clone());
    let expected = decode_mutation_row(
        RowElement::Row(standard_row),
        MutationInputKind::Batched,
        &standard,
        &Arc::new(write_failure_schema(&standard)),
    )
    .unwrap()
    .expect("valid standard batched row");

    // Reordered schema: `mutations` first, `key` second.
    let mut reordered_fields = standard.fields().to_vec();
    reordered_fields.swap(0, 1);
    let reordered_schema = Arc::new(Schema::new(reordered_fields).expect("valid schema"));
    let reordered_row = Row::new(
        Arc::clone(&reordered_schema),
        vec![
            Some(FieldValue::Array(vec![Some(FieldValue::Map(
                maps[0].clone(),
            ))])),
            Some(FieldValue::Bytes(b"rk".to_vec())),
        ],
    )
    .unwrap();
    let from_reordered = decode_mutation_row(
        RowElement::Encoded(reordered_row.to_row_bytes().unwrap()),
        MutationInputKind::Batched,
        &reordered_schema,
        &Arc::new(write_failure_schema(&reordered_schema)),
    )
    .unwrap()
    .expect("valid reordered batched row");
    assert_eq!(from_reordered.entry, expected.entry);

    // Swapped encoding positions: `key` has wire position 1, `mutations` has wire position 0.
    let swapped_pos_schema = Arc::new(
        Schema::new(vec![
            Field::new("key", FieldType::bytes()).with_encoding_position(1),
            Field::new(
                "mutations",
                FieldType::array(FieldType::map(FieldType::string(), FieldType::bytes())),
            )
            .with_encoding_position(0),
        ])
        .expect("valid schema"),
    );
    let swapped_pos_row = batched_row(&swapped_pos_schema, b"rk", maps);
    let from_swapped_pos = decode_mutation_row(
        RowElement::Encoded(swapped_pos_row.to_row_bytes().unwrap()),
        MutationInputKind::Batched,
        &swapped_pos_schema,
        &Arc::new(write_failure_schema(&swapped_pos_schema)),
    )
    .unwrap()
    .expect("valid batched row with swapped encoding positions");
    assert_eq!(from_swapped_pos.entry, expected.entry);

    // Wrong `key` field type (`STRING` instead of `BYTES`) falls back and produces an error row.
    let wrong_type_schema = Arc::new(
        Schema::new(vec![
            Field::new("key", FieldType::string()),
            Field::new(
                "mutations",
                FieldType::array(FieldType::map(FieldType::string(), FieldType::bytes())),
            ),
        ])
        .expect("valid schema"),
    );
    let wrong_type_row = Row::new(
        Arc::clone(&wrong_type_schema),
        vec![
            Some(FieldValue::String("rk".to_string())),
            Some(FieldValue::Array(vec![Some(FieldValue::Map(vec![kv(
                "type",
                b"DeleteFromRow",
            )]))])),
        ],
    )
    .unwrap();
    let rejected = decode_mutation_row(
        RowElement::Encoded(wrong_type_row.to_row_bytes().unwrap()),
        MutationInputKind::Batched,
        &wrong_type_schema,
        &Arc::new(write_failure_schema(&wrong_type_schema)),
    )
    .unwrap()
    .expect_err("STRING key must produce an error row");
    assert_eq!(
        rejected.get_value("failed_row"),
        Some(&Some(FieldValue::Row(wrong_type_row)))
    );
}
