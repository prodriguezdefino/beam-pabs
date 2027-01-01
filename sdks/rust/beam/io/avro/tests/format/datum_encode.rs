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

//! Checks the state and the errors of the datum encoder.

use std::sync::Arc;

use beam::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema, URN_MICROS_INSTANT};
use beam_io_avro::datum::{DatumEncoder, WireFormat, beam_schema};

use crate::datum_common::{PERSON, assert_matches_arrow_avro, decode_single, encode_plain, person};

#[test]
fn an_encoder_state_writes_a_good_row_after_a_row_that_fails_partway() {
    let row_schema = beam_schema(PERSON).unwrap();
    let good = RowElement::Row(person(&row_schema, 7, "ok"));
    let fresh = encode_plain(&mut DatumEncoder::default(), &row_schema, &good);
    // The bytes end inside `name`, so the builder holds the `id` of the bad row.
    let bytes = person(&row_schema, 1, "cut").to_row_bytes().unwrap();
    let cut = RowElement::Encoded(bytes[..bytes.len() - 1].to_vec());
    let schema: Arc<str> = PERSON.into();
    let mut reused = DatumEncoder::default();
    encode_plain(&mut reused, &row_schema, &good);
    let mut out = Vec::new();
    assert!(
        reused
            .encode_row_element(&schema, WireFormat::Plain, &row_schema, &cut, &mut out)
            .is_err()
    );
    assert_eq!(encode_plain(&mut reused, &row_schema, &good), fresh);
}

#[test]
fn one_encoder_state_writes_each_row_as_a_new_encoder_does() {
    let row_schema = beam_schema(PERSON).unwrap();
    let mut reused = DatumEncoder::default();
    for id in 0..100 {
        let row = person(&row_schema, id, &format!("name-{id}"));
        let encoded = RowElement::Encoded(row.to_row_bytes().unwrap());
        let row = RowElement::Row(row);
        let fresh = encode_plain(&mut DatumEncoder::default(), &row_schema, &row);
        assert_eq!(encode_plain(&mut reused, &row_schema, &row), fresh);
        assert_eq!(encode_plain(&mut reused, &row_schema, &encoded), fresh);
    }
}

#[test]
fn direct_encoder_rejects_invalid_inputs_without_corrupting_buffer_or_state() {
    let avro: Arc<str> = r#"{
      "type": "record", "name": "Check",
      "fields": [
        {"name": "name", "type": "string"},
        {"name": "day", "type": {"type": "int", "logicalType": "date"}}
      ]
    }"#
    .into();
    let row_schema = beam_schema(&avro).unwrap();
    let good = Row::new(
        Arc::clone(&row_schema),
        vec![
            Some(FieldValue::String("ok".into())),
            Some(FieldValue::Int64(10)),
        ],
    )
    .unwrap();
    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    let expected = assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &avro,
        WireFormat::Confluent(3),
        &row_schema,
        &good,
    );

    // Wrong field count.
    let short_schema = Arc::new(
        Schema::new(vec![Field::new("name", FieldType::string())]).expect("unique fields"),
    );
    let short_row = Row::new(short_schema, vec![Some(FieldValue::String("x".into()))]).unwrap();
    buffer.extend_from_slice(&[0xaa; 8]);
    assert!(
        encoder
            .encode_row(
                &avro,
                WireFormat::Confluent(3),
                &row_schema,
                &short_row,
                &mut buffer
            )
            .is_err()
    );
    assert!(buffer.is_empty());

    // Wrong value type (Int64 where String expected).
    let wrong_schema = Arc::new(
        Schema::new(vec![
            Field::new("name", FieldType::int64()),
            Field::new("day", FieldType::int64()),
        ])
        .expect("unique fields"),
    );
    let wrong_row = Row::new(
        wrong_schema,
        vec![Some(FieldValue::Int64(1)), Some(FieldValue::Int64(2))],
    )
    .unwrap();
    buffer.extend_from_slice(&[0xaa; 8]);
    assert!(
        encoder
            .encode_row(
                &avro,
                WireFormat::Confluent(3),
                &row_schema,
                &wrong_row,
                &mut buffer
            )
            .is_err()
    );
    assert!(buffer.is_empty());

    // Out-of-range Date32 value.
    let bad_date = Row::new(
        Arc::clone(&row_schema),
        vec![
            Some(FieldValue::String("ok".into())),
            Some(FieldValue::Int64(i64::MAX)),
        ],
    )
    .unwrap();
    buffer.extend_from_slice(&[0xaa; 8]);
    assert!(
        encoder
            .encode_row(
                &avro,
                WireFormat::Confluent(3),
                &row_schema,
                &bad_date,
                &mut buffer
            )
            .is_err()
    );
    assert!(buffer.is_empty());

    // Invalid UTF-8 in RowElement::Encoded.
    let invalid_utf8 = RowElement::Encoded(vec![2, 0, 2, 0xff, 0xfe, 10]);
    buffer.extend_from_slice(&[0xaa; 8]);
    assert!(
        encoder
            .encode_row_element(
                &avro,
                WireFormat::Confluent(3),
                &row_schema,
                &invalid_utf8,
                &mut buffer,
            )
            .is_err()
    );
    assert!(buffer.is_empty());

    // Truncated RowElement::Encoded.
    let truncated = RowElement::Encoded(vec![2, 0, 5, b'a', b'b']);
    buffer.extend_from_slice(&[0xaa; 8]);
    assert!(
        encoder
            .encode_row_element(
                &avro,
                WireFormat::Confluent(3),
                &row_schema,
                &truncated,
                &mut buffer,
            )
            .is_err()
    );
    assert!(buffer.is_empty());

    // Same encoder produces exact bytes on the next valid row.
    encoder
        .encode_row(
            &avro,
            WireFormat::Confluent(3),
            &row_schema,
            &good,
            &mut buffer,
        )
        .unwrap();
    assert_eq!(buffer, expected);
}

#[test]
fn reordered_encoding_positions_fall_back_and_encode_exact_bytes() {
    let avro: Arc<str> = PERSON.into();
    let row_schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()).with_encoding_position(1),
            Field::new("name", FieldType::string()).with_encoding_position(0),
        ])
        .expect("unique fields"),
    );
    let row = person(&row_schema, 123, "alice");
    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    let bytes = assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &avro,
        WireFormat::Plain,
        &row_schema,
        &row,
    );
    let read_schema = beam_schema(&avro).unwrap();
    let decoded = decode_single(&avro, &read_schema, WireFormat::Plain, &bytes);
    assert_eq!(decoded.get_i64("id").unwrap(), Some(123));
    assert_eq!(decoded.get_string("name").unwrap(), Some("alice"));
}

#[test]
fn direct_encoder_writes_chunked_arrays_as_the_arrow_path_does() {
    let avro: Arc<str> = r#"{"type": "record", "name": "Chunks", "fields": [
      {"name": "tags", "type": {"type": "array", "items": "string"}},
      {"name": "scores", "type": {"type": "array", "items": ["null", "int"]}},
      {"name": "empty", "type": {"type": "array", "items": "long"}}
    ]}"#
    .into();
    let row_schema = Arc::new(
        Schema::new(vec![
            Field::new("tags", FieldType::array(FieldType::string())),
            Field::new(
                "scores",
                FieldType::array(FieldType::int32().with_nullable(true)),
            ),
            Field::new("empty", FieldType::array(FieldType::int64())),
        ])
        .expect("unique fields"),
    );
    let text = |s: &str| Some(FieldValue::String(s.into()));
    let row = Row::new(
        Arc::clone(&row_schema),
        vec![
            Some(FieldValue::Array(vec![text("a"), text("bb"), text("ccc")])),
            Some(FieldValue::Array(vec![Some(FieldValue::Int32(4)), None])),
            Some(FieldValue::Array(Vec::new())),
        ],
    )
    .unwrap();
    // Each array in chunks: count -1, then varint chunk sizes, and a 0 chunk at the end.
    let chunked = vec![
        3, 0, // 3 fields, no null field.
        0xff, 0xff, 0xff, 0xff, 2, 1, b'a', 2, b'b', b'b', 1, 3, b'c', b'c', b'c', 0, // tags
        0xff, 0xff, 0xff, 0xff, 1, 1, 4, 1, 0, 0, // scores
        0xff, 0xff, 0xff, 0xff, 0, // empty
    ];
    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    let expected = assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &avro,
        WireFormat::Plain,
        &row_schema,
        &row,
    );
    encoder
        .encode_row_element(
            &avro,
            WireFormat::Plain,
            &row_schema,
            &RowElement::Encoded(chunked),
            &mut buffer,
        )
        .unwrap();
    assert_eq!(buffer, expected);
}

/// A `micros_instant` row whose `micros` field is `INT32`.
fn int32_micros_schema() -> (Arc<Schema>, Arc<Schema>) {
    let instant = Arc::new(
        Schema::new(vec![
            Field::new("seconds", FieldType::int64()),
            Field::new("micros", FieldType::int32()),
        ])
        .expect("unique fields"),
    );
    let row_schema = Arc::new(
        Schema::new(vec![Field::new(
            "at",
            FieldType::logical(
                URN_MICROS_INSTANT,
                Vec::new(),
                FieldType::row(Arc::clone(&instant)),
            ),
        )])
        .expect("unique fields"),
    );
    (instant, row_schema)
}

const AT_MICROS: &str = r#"{"type": "record", "name": "At", "fields": [
  {"name": "at", "type": {"type": "long", "logicalType": "timestamp-micros"}}
]}"#;

#[test]
fn direct_encoder_matches_arrow_avro_for_an_int32_micros_field() {
    let avro: Arc<str> = AT_MICROS.into();
    let (instant, row_schema) = int32_micros_schema();
    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    for (seconds, micros) in [(2, -1), (-3, 999_999), (0, i32::MIN)] {
        let value = Row::new(
            Arc::clone(&instant),
            vec![
                Some(FieldValue::Int64(seconds)),
                Some(FieldValue::Int32(micros)),
            ],
        )
        .unwrap();
        let row = Row::new(Arc::clone(&row_schema), vec![Some(FieldValue::Row(value))]).unwrap();
        let expected = assert_matches_arrow_avro(
            &mut encoder,
            &mut buffer,
            &avro,
            WireFormat::Plain,
            &row_schema,
            &row,
        );
        let micros = seconds * 1_000_000 + i64::from(micros);
        assert_eq!(expected, crate::common::long(micros));
    }
}

#[test]
fn direct_encoder_rejects_an_int32_micros_field_outside_the_i32_range() {
    let avro: Arc<str> = AT_MICROS.into();
    let (_, row_schema) = int32_micros_schema();
    // `micros` is 2^32, outside the 32-bit zero-extended varint range (`0..=u32::MAX`).
    let encoded = RowElement::Encoded(vec![1, 0, 2, 0, 2, 0x80, 0x80, 0x80, 0x80, 0x10]);
    let mut encoder = DatumEncoder::default();
    let mut buffer = vec![0xaa; 8];
    let result =
        encoder.encode_row_element(&avro, WireFormat::Plain, &row_schema, &encoded, &mut buffer);

    assert!(result.is_err(), "{buffer:?}");
    assert!(buffer.is_empty());
}
