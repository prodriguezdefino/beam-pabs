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

//! Unit tests for flat and batched Bigtable mutation decoding and error-row reconstruction.

use std::sync::Arc;

use beam::coders::{Coder, Context, RowCoder, VarIntCoder};
use beam::schema::{Field, FieldType, FieldValue, MapEntry, Row, RowElement, Schema};
use beam_io_gcp::bigtable::proto::{TimestampRange, mutation};
use beam_io_gcp::bigtable::write::decode::{MutationInputKind, decode_mutation_row};
use beam_io_gcp::bigtable::{
    BigtableMutation, batched_mutation_schema, mutation_schema, write_failure_schema,
};

#[test]
fn decode_mutation_row_supports_encoded_fast_path_and_row_values() {
    let schema = mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&schema));

    let m = BigtableMutation::SetCell {
        key: b"row-1".to_vec(),
        family_name: "cf".to_string(),
        column_qualifier: b"q1".to_vec(),
        value: b"v1".to_vec(),
        timestamp_micros: Some(42),
    };
    let row = Row::from(m);
    let encoded_bytes = row.to_row_bytes().unwrap();

    let from_encoded = decode_mutation_row(
        RowElement::Encoded(encoded_bytes),
        MutationInputKind::Flat,
        &schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid encoded mutation");
    let from_row = decode_mutation_row(
        RowElement::Row(row),
        MutationInputKind::Flat,
        &schema,
        &err_schema,
    )
    .unwrap()
    .expect("valid row mutation");

    assert_eq!(from_encoded.entry, from_row.entry);
    assert_eq!(from_encoded.entry.row_key.as_ref(), b"row-1");
    assert_eq!(from_encoded.entry.mutations.len(), 1);
}

/// An encoded row whose schema has the fields of `mutation_schema` in another order decodes
/// by field name, and gives the entry of the same mutation in the standard order.
#[test]
fn decode_mutation_row_reads_an_encoded_row_of_a_reordered_schema_by_name() {
    let standard = mutation_schema();
    let standard_row = Row::from(BigtableMutation::SetCell {
        key: b"row-1".to_vec(),
        family_name: "cf".to_string(),
        column_qualifier: b"q1".to_vec(),
        value: b"v1".to_vec(),
        timestamp_micros: Some(42),
    });

    // `value` and `column_qualifier` have the same type, so a read by position swaps them.
    let mut fields = standard.fields.clone();
    fields.swap(2, 3);
    let mut values = standard_row.clone().into_values();
    values.swap(2, 3);
    let schema = Arc::new(Schema::new(fields));
    let row = Row::new(Arc::clone(&schema), values).unwrap();

    let expected = decode_mutation_row(
        RowElement::Row(standard_row),
        MutationInputKind::Flat,
        &standard,
        &Arc::new(write_failure_schema(&standard)),
    )
    .unwrap()
    .expect("valid row mutation");
    let from_encoded = decode_mutation_row(
        RowElement::Encoded(row.to_row_bytes().unwrap()),
        MutationInputKind::Flat,
        &schema,
        &Arc::new(write_failure_schema(&schema)),
    )
    .unwrap()
    .expect("valid encoded mutation");

    assert_eq!(from_encoded.entry, expected.entry);
}

/// An encoded row whose schema has a field type that differs from `mutation_schema` gets the
/// type checks of the decode by field name.
#[test]
fn decode_mutation_row_rejects_an_encoded_row_with_a_wrong_field_type() {
    let mut fields = mutation_schema().fields.clone();
    fields[4] = Field::nullable("family_name", FieldType::bytes());
    let schema = Arc::new(Schema::new(fields));
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Bytes(b"row-1".to_vec())),
            Some(FieldValue::String("SetCell".to_string())),
            Some(FieldValue::Bytes(b"v1".to_vec())),
            Some(FieldValue::Bytes(b"q1".to_vec())),
            Some(FieldValue::Bytes(b"cf".to_vec())),
            None,
            None,
            None,
        ],
    )
    .unwrap();

    let rejected = decode_mutation_row(
        RowElement::Encoded(row.to_row_bytes().unwrap()),
        MutationInputKind::Flat,
        &schema,
        &Arc::new(write_failure_schema(&schema)),
    )
    .unwrap()
    .expect_err("a BYTES family name is not a valid mutation");
    assert_eq!(
        rejected.get_value("failed_row"),
        Some(&Some(FieldValue::Row(row)))
    );
}

#[test]
fn decode_mutation_row_supports_batched_mutation_schema_and_routes_invalid_rows_to_errors() {
    let batched_schema = batched_mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&batched_schema));

    let map_entry = vec![
        (
            FieldValue::String("type".to_string()),
            Some(FieldValue::Bytes(b"SetCell".to_vec())),
        ),
        (
            FieldValue::String("family_name".to_string()),
            Some(FieldValue::Bytes(b"cf".to_vec())),
        ),
        (
            FieldValue::String("column_qualifier".to_string()),
            Some(FieldValue::Bytes(b"q".to_vec())),
        ),
        (
            FieldValue::String("value".to_string()),
            Some(FieldValue::Bytes(b"val".to_vec())),
        ),
        (
            FieldValue::String("timestamp_micros".to_string()),
            Some(FieldValue::Bytes(12345i64.to_be_bytes().to_vec())),
        ),
    ];
    let valid_row = Row::new(
        Arc::clone(&batched_schema),
        vec![
            Some(FieldValue::Bytes(b"batch-key".to_vec())),
            Some(FieldValue::Array(vec![Some(FieldValue::Map(map_entry))])),
        ],
    )
    .unwrap();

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

fn kv(key: &str, value: &[u8]) -> MapEntry {
    (
        FieldValue::String(key.to_string()),
        Some(FieldValue::Bytes(value.to_vec())),
    )
}

fn batched_row(schema: &Arc<Schema>, key: &[u8], maps: Vec<Vec<MapEntry>>) -> Row {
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

fn assert_batched_error_parity(schema: &Arc<Schema>, row: Row, expected_substr: &str) {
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

fn encode_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) {
    VarIntCoder::encode_varint_to_vec(bytes.len() as i64, buf);
    buf.extend_from_slice(bytes);
}

fn encode_raw_map(buf: &mut Vec<u8>, entries: &[(&[u8], &[u8])]) {
    buf.extend_from_slice(&(entries.len() as i32).to_be_bytes());
    for (k, v) in entries {
        encode_len_prefixed(buf, k);
        encode_len_prefixed(buf, v);
    }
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
    let nullable_val_schema = Arc::new(Schema::new(vec![
        Field::new("key", FieldType::bytes()),
        Field::new(
            "mutations",
            FieldType::array(FieldType::map(
                FieldType::string(),
                FieldType::bytes().with_nullable(true),
            )),
        ),
    ]));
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
    let nullable_elem_schema = Arc::new(Schema::new(vec![
        Field::new("key", FieldType::bytes()),
        Field::new(
            "mutations",
            FieldType::array(
                FieldType::map(FieldType::string(), FieldType::bytes()).with_nullable(true),
            ),
        ),
    ]));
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
    let mut reordered_fields = standard.fields.clone();
    reordered_fields.swap(0, 1);
    let reordered_schema = Arc::new(Schema::new(reordered_fields));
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
    let swapped_pos_schema = Arc::new(Schema::new(vec![
        Field::new("key", FieldType::bytes()).with_encoding_position(1),
        Field::new(
            "mutations",
            FieldType::array(FieldType::map(FieldType::string(), FieldType::bytes())),
        )
        .with_encoding_position(0),
    ]));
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
    let wrong_type_schema = Arc::new(Schema::new(vec![
        Field::new("key", FieldType::string()),
        Field::new(
            "mutations",
            FieldType::array(FieldType::map(FieldType::string(), FieldType::bytes())),
        ),
    ]));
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

/// Every invalid batched mutation case yields the same dead-letter error row for
/// `RowElement::Encoded` and `RowElement::Row`.
#[test]
fn decode_batched_encoded_routes_all_validation_errors_to_error_rows() {
    let schema = batched_mutation_schema();

    // Nullable top-level fields: null `key` and null `mutations`.
    let nullable_top_schema = Arc::new(Schema::new(vec![
        Field::nullable("key", FieldType::bytes()),
        Field::nullable(
            "mutations",
            FieldType::array(FieldType::map(FieldType::string(), FieldType::bytes())),
        ),
    ]));
    let null_key_row = Row::new(
        Arc::clone(&nullable_top_schema),
        vec![
            None,
            Some(FieldValue::Array(vec![Some(FieldValue::Map(vec![kv(
                "type",
                b"DeleteFromRow",
            )]))])),
        ],
    )
    .unwrap();
    assert_batched_error_parity(
        &nullable_top_schema,
        null_key_row,
        "Bigtable mutation 'key' must not be null",
    );

    let null_mutations_row = Row::new(
        Arc::clone(&nullable_top_schema),
        vec![Some(FieldValue::Bytes(b"k".to_vec())), None],
    )
    .unwrap();
    assert_batched_error_parity(
        &nullable_top_schema,
        null_mutations_row,
        "Bigtable 'mutations' field must be a non-null ARRAY",
    );

    let cases: Vec<(Row, &str)> = vec![
        (
            batched_row(&schema, b"", vec![vec![kv("type", b"DeleteFromRow")]]),
            "Bigtable mutation 'key' must not be empty",
        ),
        (
            batched_row(&schema, b"k", vec![]),
            "Bigtable 'mutations' array must not be empty",
        ),
        (
            batched_row(&schema, b"k", vec![vec![]]),
            "Mutation map is missing 'type'",
        ),
        (
            batched_row(&schema, b"k", vec![vec![kv("type", b"")]]),
            "Mutation map is missing 'type'",
        ),
        (
            batched_row(&schema, b"k", vec![vec![kv("type", b"Bogus")]]),
            "Unknown Bigtable mutation type 'Bogus'",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"SetCell"),
                    kv("column_qualifier", b"q"),
                    kv("value", b"v"),
                ]],
            ),
            "SetCell requires 'family_name'",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"SetCell"),
                    kv("family_name", b""),
                    kv("column_qualifier", b"q"),
                    kv("value", b"v"),
                ]],
            ),
            "SetCell 'family_name' must not be empty",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"SetCell"),
                    kv("family_name", b"cf"),
                    kv("value", b"v"),
                ]],
            ),
            "SetCell requires 'column_qualifier'",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"SetCell"),
                    kv("family_name", b"cf"),
                    kv("column_qualifier", b"q"),
                ]],
            ),
            "SetCell requires 'value'",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"DeleteFromColumn"),
                    kv("column_qualifier", b"q"),
                ]],
            ),
            "DeleteFromColumn requires 'family_name'",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"DeleteFromColumn"),
                    kv("family_name", b"cf"),
                ]],
            ),
            "DeleteFromColumn requires 'column_qualifier'",
        ),
        (
            batched_row(&schema, b"k", vec![vec![kv("type", b"DeleteFromFamily")]]),
            "DeleteFromFamily requires 'family_name'",
        ),
        (
            batched_row(&schema, b"k", vec![vec![kv("type", &[0xff, 0xfe])]]),
            "Invalid UTF-8 in mutation 'type'",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"DeleteFromFamily"),
                    kv("family_name", &[0xff, 0xfe]),
                ]],
            ),
            "Invalid UTF-8 in 'family_name'",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"SetCell"),
                    kv("family_name", b"cf"),
                    kv("column_qualifier", b"q"),
                    kv("value", b"v"),
                    kv("timestamp_micros", &[0xff, 0x00, 0x01]),
                ]],
            ),
            "Invalid timestamp bytes of length 3",
        ),
        (
            batched_row(
                &schema,
                b"k",
                vec![vec![
                    kv("type", b"SetCell"),
                    kv("family_name", b"cf"),
                    kv("column_qualifier", b"q"),
                    kv("value", b"v"),
                    kv("timestamp_micros", b"not-a-timestamp"),
                ]],
            ),
            "Invalid timestamp integer 'not-a-timestamp'",
        ),
    ];

    for (row, expected_substr) in cases {
        assert_batched_error_parity(&schema, row, expected_substr);
    }
}

/// Truncated or corrupt `beam:coder:row:v1` payloads return a bundle error instead of
/// panicking or producing a bogus entry.
#[test]
fn decode_batched_encoded_errors_on_truncated_or_corrupt_wire_bytes() {
    let schema = batched_mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&schema));

    let valid = batched_row(
        &schema,
        b"row-key",
        vec![vec![
            kv("type", b"SetCell"),
            kv("family_name", b"cf"),
            kv("column_qualifier", b"q"),
            kv("value", b"val"),
        ]],
    )
    .to_row_bytes()
    .unwrap();

    // Empty payload and truncated prefixes fail decoding.
    for prefix_len in [0, 1, 2, valid.len() / 2, valid.len() - 1] {
        let result = decode_mutation_row(
            RowElement::Encoded(valid[..prefix_len].to_vec()),
            MutationInputKind::Batched,
            &schema,
            &err_schema,
        );
        assert!(
            result.is_err(),
            "truncated prefix of length {prefix_len} must return Err"
        );
    }

    // Wrong field count (3 instead of 2).
    let wrong_count = vec![3u8, 0u8];
    assert!(
        decode_mutation_row(
            RowElement::Encoded(wrong_count),
            MutationInputKind::Batched,
            &schema,
            &err_schema,
        )
        .is_err()
    );

    // Negative map entry count (`-5`).
    let mut neg_map = Vec::new();
    VarIntCoder::encode_varint_to_vec(2, &mut neg_map);
    VarIntCoder::encode_varint_to_vec(0, &mut neg_map);
    encode_len_prefixed(&mut neg_map, b"k");
    neg_map.extend_from_slice(&1i32.to_be_bytes());
    neg_map.extend_from_slice(&(-5i32).to_be_bytes());
    assert!(
        decode_mutation_row(
            RowElement::Encoded(neg_map),
            MutationInputKind::Batched,
            &schema,
            &err_schema,
        )
        .is_err()
    );

    // Invalid UTF-8 in a `STRING` map key.
    let mut bad_key = Vec::new();
    VarIntCoder::encode_varint_to_vec(2, &mut bad_key);
    VarIntCoder::encode_varint_to_vec(0, &mut bad_key);
    encode_len_prefixed(&mut bad_key, b"k");
    bad_key.extend_from_slice(&1i32.to_be_bytes());
    encode_raw_map(
        &mut bad_key,
        &[(b"type", b"DeleteFromRow"), (&[0xff, 0xfe], b"v")],
    );
    assert!(
        decode_mutation_row(
            RowElement::Encoded(bad_key),
            MutationInputKind::Batched,
            &schema,
            &err_schema,
        )
        .is_err()
    );
}

#[test]
fn into_error_row_reconstructs_flat_and_batched_failed_rows() {
    let flat_schema = mutation_schema();
    let flat_err = Arc::new(write_failure_schema(&flat_schema));
    let original_flat = Row::from(BigtableMutation::SetCell {
        key: b"k-err".to_vec(),
        family_name: "cf".to_string(),
        column_qualifier: b"q".to_vec(),
        value: b"v".to_vec(),
        timestamp_micros: Some(99),
    });
    let pending = decode_mutation_row(
        RowElement::Row(original_flat.clone()),
        MutationInputKind::Flat,
        &flat_schema,
        &flat_err,
    )
    .unwrap()
    .unwrap();
    let err_row = pending
        .into_error_row(MutationInputKind::Flat, &flat_schema, &flat_err, "denied")
        .unwrap();
    assert_eq!(err_row.get_string("error_message").unwrap(), Some("denied"));
    assert_eq!(
        err_row.get_value("failed_row"),
        Some(&Some(FieldValue::Row(original_flat)))
    );

    let batched_schema = batched_mutation_schema();
    let batched_err = Arc::new(write_failure_schema(&batched_schema));
    let original_batched = Row::new(
        Arc::clone(&batched_schema),
        vec![
            Some(FieldValue::Bytes(b"bk".to_vec())),
            Some(FieldValue::Array(vec![Some(FieldValue::Map(vec![
                (
                    FieldValue::String("type".to_string()),
                    Some(FieldValue::Bytes(b"SetCell".to_vec())),
                ),
                (
                    FieldValue::String("family_name".to_string()),
                    Some(FieldValue::Bytes(b"cf".to_vec())),
                ),
                (
                    FieldValue::String("column_qualifier".to_string()),
                    Some(FieldValue::Bytes(b"q".to_vec())),
                ),
                (
                    FieldValue::String("value".to_string()),
                    Some(FieldValue::Bytes(b"v".to_vec())),
                ),
            ]))])),
        ],
    )
    .unwrap();
    let pending_batched = decode_mutation_row(
        RowElement::Row(original_batched.clone()),
        MutationInputKind::Batched,
        &batched_schema,
        &batched_err,
    )
    .unwrap()
    .unwrap();
    let batched_err_row = pending_batched
        .into_error_row(
            MutationInputKind::Batched,
            &batched_schema,
            &batched_err,
            "rejected",
        )
        .unwrap();
    assert_eq!(
        batched_err_row.get_value("failed_row"),
        Some(&Some(FieldValue::Row(original_batched)))
    );
}
