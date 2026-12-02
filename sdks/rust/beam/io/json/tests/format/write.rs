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

//! `write_json` and `JsonWriter` tests.

use std::sync::Arc;

use beam::coders::VarIntCoder;
use beam::schema::{
    Field, FieldType, FieldValue, Row, RowElement, Schema, TypeInfo, URN_DECIMAL,
    URN_MILLIS_INSTANT,
};
use beam_io_json::{JsonWriter, write_json};
use serde_json::Value;

/// Asserts that `JsonWriter::write_row`, `JsonWriter::write_encoded`, and
/// `JsonWriter::write_row_element` produce the exact same JSON bytes as `write_json`.
fn assert_json_writer_exact_parity(writer: &JsonWriter, row: &Row) {
    let mut expected = Vec::new();
    write_json(row, &mut expected).expect("write_json succeeds");

    let mut from_row = b"stale".to_vec();
    writer.write_row(row, &mut from_row).expect("write_row");
    assert_eq!(
        String::from_utf8_lossy(&from_row),
        String::from_utf8_lossy(&expected),
        "write_row parity"
    );

    let encoded_bytes = row.to_row_bytes().expect("row encodes");
    let mut from_encoded = b"stale".to_vec();
    writer
        .write_encoded(&encoded_bytes, &mut from_encoded)
        .expect("write_encoded");
    assert_eq!(
        String::from_utf8_lossy(&from_encoded),
        String::from_utf8_lossy(&expected),
        "write_encoded parity"
    );

    let mut from_element = Vec::new();
    writer
        .write_row_element(&RowElement::Encoded(encoded_bytes), &mut from_element)
        .expect("write_row_element(Encoded)");
    assert_eq!(from_element, expected);
}

#[test]
fn write_json_replaces_the_buffer_contents() {
    let schema =
        Arc::new(Schema::new(vec![Field::new("s", FieldType::string())]).expect("unique fields"));
    let row = Row::new(schema, vec![Some(FieldValue::String("x".to_string()))]).unwrap();
    let mut buffer = b"old contents".to_vec();
    write_json(&row, &mut buffer).unwrap();
    assert_eq!(buffer, br#"{"s":"x"}"#);
}

#[test]
fn json_writer_matches_write_json_across_all_atomic_null_nested_and_logical_types() {
    let empty_schema = Arc::new(Schema::default());
    let leaf_schema = Arc::new(
        Schema::new(vec![
            Field::new("x", FieldType::int64()),
            Field::nullable("y", FieldType::string()),
        ])
        .expect("unique fields"),
    );
    let deep_schema = Arc::new(
        Schema::new(vec![
            Field::new("first", FieldType::boolean()),
            Field::nullable("leaf", FieldType::row(Arc::clone(&leaf_schema))),
        ])
        .expect("unique fields"),
    );
    let instant_repr = Arc::new(
        Schema::new(vec![
            Field::new("seconds", FieldType::int64()),
            Field::new("micros", FieldType::int64()),
        ])
        .expect("unique fields"),
    );
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("b", FieldType::byte()),
            Field::new("i16", FieldType::int16()),
            Field::new("i32", FieldType::int32()),
            Field::new("i64", FieldType::int64()),
            Field::new("f32", FieldType::float()),
            Field::new("f64", FieldType::double()),
            Field::new("bool_t", FieldType::boolean()),
            Field::new("bool_f", FieldType::boolean()),
            Field::new("text\"\\with\nquote", FieldType::string()),
            Field::new("bytes", FieldType::bytes()),
            Field::new("empty_bytes", FieldType::bytes()),
            Field::nullable("null_scalar", FieldType::int64()),
            Field::new(
                "arr_nullable",
                FieldType::array(FieldType::int32().with_nullable(true)),
            ),
            Field::new("arr_empty", FieldType::array(FieldType::string())),
            Field::new(
                "arr_nested",
                FieldType::array(FieldType::array(FieldType::int64()).with_nullable(true)),
            ),
            Field::new(
                "arr_rows",
                FieldType::array(FieldType::row(Arc::clone(&leaf_schema)).with_nullable(true)),
            ),
            Field::new(
                "iter_vals",
                FieldType::new(TypeInfo::Iterable(Box::new(FieldType::string())), false),
            ),
            Field::new(
                "map_str",
                FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true)),
            ),
            Field::new(
                "map_int",
                FieldType::map(
                    FieldType::int32(),
                    FieldType::array(FieldType::string()).with_nullable(true),
                ),
            ),
            Field::new(
                "map_empty",
                FieldType::map(FieldType::int16(), FieldType::string()),
            ),
            Field::new(
                "map_rows",
                FieldType::map(FieldType::byte(), FieldType::row(Arc::clone(&leaf_schema))),
            ),
            Field::new(
                "millis",
                FieldType::logical(URN_MILLIS_INSTANT, vec![], FieldType::int64()),
            ),
            Field::new(
                "dec",
                FieldType::logical(URN_DECIMAL, vec![], FieldType::bytes()),
            ),
            Field::new(
                "micros_ts",
                FieldType::logical(
                    "beam:logical_type:micros_instant:v1",
                    vec![],
                    FieldType::row(Arc::clone(&instant_repr)),
                ),
            ),
            Field::nullable("empty_row", FieldType::row(Arc::clone(&empty_schema))),
            Field::nullable("deep", FieldType::row(Arc::clone(&deep_schema))),
        ])
        .expect("unique fields"),
    );

    let writer = JsonWriter::new(Arc::clone(&schema)).expect("writer compiles");

    let mut decimal_payload = Vec::new();
    VarIntCoder::encode_varint_to_vec(2, &mut decimal_payload);
    VarIntCoder::encode_varint_to_vec(2, &mut decimal_payload);
    decimal_payload.extend_from_slice(&[0x04, 0xd2]); // 1234 -> 12.34

    let leaf_a = Row::new(
        Arc::clone(&leaf_schema),
        vec![
            Some(FieldValue::Int64(10)),
            Some(FieldValue::String("ok".to_string())),
        ],
    )
    .unwrap();
    let leaf_null = Row::new(
        Arc::clone(&leaf_schema),
        vec![Some(FieldValue::Int64(-5)), None],
    )
    .unwrap();
    let empty_row = Row::new(Arc::clone(&empty_schema), vec![]).unwrap();
    let deep_present = Row::new(
        Arc::clone(&deep_schema),
        vec![
            Some(FieldValue::Boolean(true)),
            Some(FieldValue::Row(leaf_a.clone())),
        ],
    )
    .unwrap();
    let deep_null_leaf = Row::new(
        Arc::clone(&deep_schema),
        vec![Some(FieldValue::Boolean(false)), None],
    )
    .unwrap();
    let ts_row = Row::new(
        Arc::clone(&instant_repr),
        vec![
            Some(FieldValue::Int64(1_700_000_000)),
            Some(FieldValue::Int64(42)),
        ],
    )
    .unwrap();

    let populated = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Byte(-7)),
            Some(FieldValue::Int16(1_024)),
            Some(FieldValue::Int32(-99_999)),
            Some(FieldValue::Int64(i64::MAX)),
            Some(FieldValue::Float(0.5)),
            Some(FieldValue::Double(-12.25)),
            Some(FieldValue::Boolean(true)),
            Some(FieldValue::Boolean(false)),
            Some(FieldValue::String("line1\n\"quoted\"\\é".to_string())),
            Some(FieldValue::Bytes(vec![0, 1, 255])),
            Some(FieldValue::Bytes(vec![])),
            None,
            Some(FieldValue::Array(vec![
                Some(FieldValue::Int32(1)),
                None,
                Some(FieldValue::Int32(3)),
            ])),
            Some(FieldValue::Array(vec![])),
            Some(FieldValue::Array(vec![
                Some(FieldValue::Array(vec![
                    Some(FieldValue::Int64(1)),
                    Some(FieldValue::Int64(2)),
                ])),
                None,
                Some(FieldValue::Array(vec![])),
            ])),
            Some(FieldValue::Array(vec![
                Some(FieldValue::Row(leaf_a.clone())),
                None,
                Some(FieldValue::Row(leaf_null)),
            ])),
            Some(FieldValue::Array(vec![
                Some(FieldValue::String("a".to_string())),
                Some(FieldValue::String("b".to_string())),
            ])),
            Some(FieldValue::Map(vec![
                (
                    FieldValue::String("k1".to_string()),
                    Some(FieldValue::Int64(1)),
                ),
                (FieldValue::String("k2".to_string()), None),
            ])),
            Some(FieldValue::Map(vec![
                (
                    FieldValue::Int32(7),
                    Some(FieldValue::Array(vec![Some(FieldValue::String(
                        "v".to_string(),
                    ))])),
                ),
                (FieldValue::Int32(-2), None),
            ])),
            Some(FieldValue::Map(vec![])),
            Some(FieldValue::Map(vec![(
                FieldValue::Byte(1),
                Some(FieldValue::Row(leaf_a)),
            )])),
            Some(FieldValue::Int64(1_700_000_000_123)),
            Some(FieldValue::Bytes(decimal_payload.clone())),
            Some(FieldValue::Row(ts_row)),
            Some(FieldValue::Row(empty_row)),
            Some(FieldValue::Row(deep_present)),
        ],
    )
    .unwrap();
    assert_json_writer_exact_parity(&writer, &populated);

    // Exercise null nested leaf, null empty row, and null deep nested row (closing braces).
    let mut values = populated.values().to_vec();
    values[24] = None;
    values[25] = Some(FieldValue::Row(deep_null_leaf));
    let with_null_leaf = Row::new(Arc::clone(&schema), values.clone()).unwrap();
    assert_json_writer_exact_parity(&writer, &with_null_leaf);

    values[25] = None;
    let with_null_deep = Row::new(Arc::clone(&schema), values).unwrap();
    assert_json_writer_exact_parity(&writer, &with_null_deep);
}

#[test]
fn json_writer_handles_empty_root_schema_and_empty_last_nested_row() {
    let empty = Arc::new(Schema::default());
    let empty_writer = JsonWriter::new(Arc::clone(&empty)).unwrap();
    let empty_row = Row::new(Arc::clone(&empty), vec![]).unwrap();
    assert_json_writer_exact_parity(&empty_writer, &empty_row);

    let outer = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::nullable("inner", FieldType::row(Arc::clone(&empty))),
        ])
        .expect("unique fields"),
    );
    let outer_writer = JsonWriter::new(Arc::clone(&outer)).unwrap();
    let present = Row::new(
        Arc::clone(&outer),
        vec![Some(FieldValue::Int64(1)), Some(FieldValue::Row(empty_row))],
    )
    .unwrap();
    assert_json_writer_exact_parity(&outer_writer, &present);

    let null_inner = Row::new(Arc::clone(&outer), vec![Some(FieldValue::Int64(2)), None]).unwrap();
    assert_json_writer_exact_parity(&outer_writer, &null_inner);
}

#[test]
fn json_writer_handles_custom_encoding_positions() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("a", FieldType::int64()).with_encoding_position(1),
            Field::new("b", FieldType::string()).with_encoding_position(0),
        ])
        .expect("unique fields"),
    );
    let writer = JsonWriter::new(Arc::clone(&schema)).unwrap();
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Int64(42)),
            Some(FieldValue::String("hi".to_string())),
        ],
    )
    .unwrap();
    let expected: Value = serde_json::from_str(r#"{"a":42,"b":"hi"}"#).unwrap();

    let mut from_row = Vec::new();
    writer.write_row(&row, &mut from_row).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&from_row).unwrap(),
        expected
    );

    let mut from_encoded = Vec::new();
    writer
        .write_encoded(&row.to_row_bytes().unwrap(), &mut from_encoded)
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&from_encoded).unwrap(),
        expected
    );
}

#[test]
fn json_writer_rejects_non_finite_numbers_and_corrupt_row_bytes_and_clears_buffer() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("f", FieldType::float()),
            Field::new("d", FieldType::double()),
        ])
        .expect("unique fields"),
    );
    let writer = JsonWriter::new(Arc::clone(&schema)).unwrap();

    for row in [
        Row::new(
            Arc::clone(&schema),
            vec![
                Some(FieldValue::Float(f32::INFINITY)),
                Some(FieldValue::Double(1.0)),
            ],
        )
        .unwrap(),
        Row::new(
            Arc::clone(&schema),
            vec![
                Some(FieldValue::Float(1.0)),
                Some(FieldValue::Double(f64::NAN)),
            ],
        )
        .unwrap(),
    ] {
        let mut buf = b"old".to_vec();
        let err = writer.write_row(&row, &mut buf).unwrap_err();
        assert!(err.contains("no JSON number"), "{err}");
        assert!(buf.is_empty());

        let mut buf = b"old".to_vec();
        let err = writer
            .write_encoded(&row.to_row_bytes().unwrap(), &mut buf)
            .unwrap_err();
        assert!(err.contains("no JSON number"), "{err}");
        assert!(buf.is_empty());
    }

    let mut buf = b"old".to_vec();
    assert!(writer.write_encoded(&[2, 0, 1], &mut buf).is_err());
    assert!(buf.is_empty());
}
