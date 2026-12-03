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

//! Validation error parity and corrupt wire-bytes tests for batched Bigtable mutation decoding.

use std::sync::Arc;

use beam::coders::VarIntCoder;
use beam::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema};
use beam_io_gcp::bigtable::write::decode::{MutationInputKind, decode_mutation_row};
use beam_io_gcp::bigtable::{batched_mutation_schema, write_failure_schema};

use super::write_decode_batched::{
    assert_batched_error_parity, batched_row, encode_len_prefixed, encode_raw_map, kv,
};

/// Every invalid batched mutation case yields the same dead-letter error row for
/// `RowElement::Encoded` and `RowElement::Row`.
#[test]
fn decode_batched_encoded_routes_all_validation_errors_to_error_rows() {
    let schema = batched_mutation_schema();

    // Nullable top-level fields: null `key` and null `mutations`.
    let nullable_top_schema = Arc::new(
        Schema::new(vec![
            Field::nullable("key", FieldType::bytes()),
            Field::nullable(
                "mutations",
                FieldType::array(FieldType::map(FieldType::string(), FieldType::bytes())),
            ),
        ])
        .expect("valid schema"),
    );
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
