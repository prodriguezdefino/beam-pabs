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

//! Checks that the direct datum encoder writes the same bytes as `arrow-avro`.

use std::collections::BTreeMap;
use std::sync::Arc;

use beam::Instant;
use beam::schema::{BeamRow, Field, FieldType, FieldValue, Row, RowElement, Schema, TypeInfo};
use beam_io_avro::datum::{DatumEncoder, WireFormat, avro_schema, beam_schema};
use chrono::{DateTime, NaiveDate, Utc};

use crate::datum_common::{assert_matches_arrow_avro, decode_single};

fn micros_instant_value(seconds: i64, micros: i64) -> FieldValue {
    let schema = Arc::new(Schema::new(vec![
        Field::new("seconds", FieldType::int64()),
        Field::new("micros", FieldType::int64()),
    ]));
    FieldValue::Row(
        Row::new(
            schema,
            vec![
                Some(FieldValue::Int64(seconds)),
                Some(FieldValue::Int64(micros)),
            ],
        )
        .unwrap(),
    )
}

#[test]
fn direct_encoder_matches_arrow_avro_for_all_primitives_and_logical_types() {
    let avro: Arc<str> = r#"{
      "type": "record", "name": "AllPrimitives",
      "fields": [
        {"name": "b", "type": "boolean"},
        {"name": "i8", "type": "int"},
        {"name": "i16", "type": "int"},
        {"name": "i32", "type": "int"},
        {"name": "i64", "type": "long"},
        {"name": "f32", "type": "float"},
        {"name": "f64", "type": "double"},
        {"name": "s", "type": "string"},
        {"name": "bin", "type": "bytes"},
        {"name": "day", "type": {"type": "int", "logicalType": "date"}},
        {"name": "ms", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "us", "type": {"type": "long", "logicalType": "timestamp-micros"}}
      ]
    }"#
    .into();
    let row_schema = Arc::new(Schema::new(vec![
        Field::new("b", FieldType::boolean()),
        Field::new("i8", FieldType::byte()),
        Field::new("i16", FieldType::int16()),
        Field::new("i32", FieldType::int32()),
        Field::new("i64", FieldType::int64()),
        Field::new("f32", FieldType::float()),
        Field::new("f64", FieldType::double()),
        Field::new("s", FieldType::string()),
        Field::new("bin", FieldType::bytes()),
        Field::new("day", beam_io_arrow::date_type()),
        Field::new("ms", beam_io_arrow::millis_instant_type()),
        Field::new("us", beam_io_arrow::micros_instant_type()),
    ]));

    let samples = [
        Row::new(
            Arc::clone(&row_schema),
            vec![
                Some(FieldValue::Boolean(false)),
                Some(FieldValue::Byte(i8::MIN)),
                Some(FieldValue::Int16(i16::MIN)),
                Some(FieldValue::Int32(i32::MIN)),
                Some(FieldValue::Int64(i64::MIN)),
                Some(FieldValue::Float(-123.25)),
                Some(FieldValue::Double(-0.25)),
                Some(FieldValue::String(String::new())),
                Some(FieldValue::Bytes(Vec::new())),
                Some(FieldValue::Int64(-1)),
                Some(FieldValue::Int64(-1)),
                Some(micros_instant_value(-1, 999_999)),
            ],
        )
        .unwrap(),
        Row::new(
            Arc::clone(&row_schema),
            vec![
                Some(FieldValue::Boolean(true)),
                Some(FieldValue::Byte(0)),
                Some(FieldValue::Int16(0)),
                Some(FieldValue::Int32(-1)),
                Some(FieldValue::Int64(64)),
                Some(FieldValue::Float(0.0)),
                Some(FieldValue::Double(12.5)),
                Some(FieldValue::String("héllo 🚀".into())),
                Some(FieldValue::Bytes(vec![0x00, 0x7f, 0xff])),
                Some(FieldValue::Int64(0)),
                Some(FieldValue::Int64(0)),
                Some(micros_instant_value(0, 0)),
            ],
        )
        .unwrap(),
        Row::new(
            Arc::clone(&row_schema),
            vec![
                Some(FieldValue::Boolean(true)),
                Some(FieldValue::Byte(i8::MAX)),
                Some(FieldValue::Int16(i16::MAX)),
                Some(FieldValue::Int32(i32::MAX)),
                Some(FieldValue::Int64(i64::MAX)),
                Some(FieldValue::Float(1.5)),
                Some(FieldValue::Double(f64::MAX)),
                Some(FieldValue::String("ascii-text".into())),
                Some(FieldValue::Bytes(b"payload".to_vec())),
                Some(FieldValue::Int64(19_723)),
                Some(FieldValue::Int64(1_700_000_000_123)),
                Some(micros_instant_value(1_700_000_000, 123_456)),
            ],
        )
        .unwrap(),
    ];

    for format in [WireFormat::Plain, WireFormat::Confluent(42)] {
        let mut encoder = DatumEncoder::default();
        let mut buffer = Vec::new();
        for row in &samples {
            let bytes = assert_matches_arrow_avro(
                &mut encoder,
                &mut buffer,
                &avro,
                format,
                &row_schema,
                row,
            );
            assert_eq!(decode_single(&avro, &row_schema, format, &bytes), *row);
        }
    }

    // Widening casts: BYTE/INT16/INT32 -> Avro long, FLOAT -> Avro double.
    let widened_avro: Arc<str> = r#"{
      "type": "record", "name": "Widened",
      "fields": [
        {"name": "a", "type": "long"},
        {"name": "b", "type": "long"},
        {"name": "c", "type": "long"},
        {"name": "d", "type": "double"}
      ]
    }"#
    .into();
    let widened_schema = Arc::new(Schema::new(vec![
        Field::new("a", FieldType::byte()),
        Field::new("b", FieldType::int16()),
        Field::new("c", FieldType::int32()),
        Field::new("d", FieldType::float()),
    ]));
    let widened_row = Row::new(
        Arc::clone(&widened_schema),
        vec![
            Some(FieldValue::Byte(-7)),
            Some(FieldValue::Int16(-300)),
            Some(FieldValue::Int32(-100_000)),
            Some(FieldValue::Float(3.5)),
        ],
    )
    .unwrap();
    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    let bytes = assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &widened_avro,
        WireFormat::Plain,
        &widened_schema,
        &widened_row,
    );
    let read_schema = beam_schema(&widened_avro).unwrap();
    let decoded = decode_single(&widened_avro, &read_schema, WireFormat::Plain, &bytes);
    assert_eq!(decoded.get_i64("a").unwrap(), Some(-7));
    assert_eq!(decoded.get_i64("b").unwrap(), Some(-300));
    assert_eq!(decoded.get_i64("c").unwrap(), Some(-100_000));
    assert_eq!(decoded.get_f64("d").unwrap(), Some(3.5));
}

#[test]
fn direct_encoder_matches_arrow_avro_for_both_union_orders_and_nested_containers() {
    let avro: Arc<str> = r#"{
      "type": "record", "name": "Nested",
      "fields": [
        {"name": "null_first", "type": ["null", "string"]},
        {"name": "null_second", "type": ["string", "null"]},
        {"name": "opt_struct", "type": ["null", {
          "type": "record", "name": "Child",
          "fields": [
            {"name": "k", "type": "int"},
            {"name": "v", "type": ["long", "null"]}
          ]
        }]},
        {"name": "rev_struct", "type": ["Child", "null"]},
        {"name": "list_nf", "type": {"type": "array", "items": ["null", "string"]}},
        {"name": "list_ns", "type": {"type": "array", "items": ["int", "null"]}},
        {"name": "map_nf", "type": {"type": "map", "values": ["null", "long"]}},
        {"name": "map_ns", "type": {"type": "map", "values": ["string", "null"]}},
        {"name": "tail_null", "type": ["null", "boolean"]},
        {"name": "tail_rev", "type": ["boolean", "null"]}
      ]
    }"#
    .into();
    let row_schema = beam_schema(&avro).unwrap();
    let TypeInfo::Row(child_schema) = &row_schema.fields[2].field_type.type_info else {
        panic!("child schema");
    };
    let child_present = Row::new(
        Arc::clone(child_schema),
        vec![Some(FieldValue::Int32(9)), Some(FieldValue::Int64(-5))],
    )
    .unwrap();
    let child_null_v = Row::new(
        Arc::clone(child_schema),
        vec![Some(FieldValue::Int32(0)), None],
    )
    .unwrap();

    // Exercises multi-byte null bitmasks (10 fields), empty containers, and both union orders.
    let rows = [
        Row::new(
            Arc::clone(&row_schema),
            vec![
                None,
                Some(FieldValue::String("second".into())),
                None,
                Some(FieldValue::Row(child_present)),
                Some(FieldValue::Array(Vec::new())),
                Some(FieldValue::Array(vec![
                    Some(FieldValue::Int32(1)),
                    None,
                    Some(FieldValue::Int32(-2)),
                ])),
                Some(FieldValue::Map(Vec::new())),
                Some(FieldValue::Map(vec![
                    (
                        FieldValue::String("a".into()),
                        Some(FieldValue::String("x".into())),
                    ),
                    (FieldValue::String("b".into()), None),
                ])),
                None,
                Some(FieldValue::Boolean(true)),
            ],
        )
        .unwrap(),
        Row::new(
            Arc::clone(&row_schema),
            vec![
                Some(FieldValue::String("first".into())),
                None,
                Some(FieldValue::Row(child_null_v)),
                None,
                Some(FieldValue::Array(vec![
                    None,
                    Some(FieldValue::String("hi".into())),
                ])),
                Some(FieldValue::Array(Vec::new())),
                Some(FieldValue::Map(vec![
                    (FieldValue::String("k1".into()), None),
                    (FieldValue::String("k2".into()), Some(FieldValue::Int64(77))),
                ])),
                Some(FieldValue::Map(Vec::new())),
                Some(FieldValue::Boolean(false)),
                None,
            ],
        )
        .unwrap(),
    ];

    for format in [WireFormat::Plain, WireFormat::Confluent(99)] {
        let mut encoder = DatumEncoder::default();
        let mut buffer = Vec::new();
        for row in &rows {
            let bytes = assert_matches_arrow_avro(
                &mut encoder,
                &mut buffer,
                &avro,
                format,
                &row_schema,
                row,
            );
            assert_eq!(decode_single(&avro, &row_schema, format, &bytes), *row);
        }
    }
}

#[test]
fn direct_encoder_handles_nullability_mismatches_between_beam_and_avro() {
    // Non-nullable Beam fields targeting nullable Avro unions (both branch orders).
    let avro_nullable: Arc<str> = r#"{
      "type": "record", "name": "Unions",
      "fields": [
        {"name": "a", "type": ["null", "string"]},
        {"name": "b", "type": ["string", "null"]},
        {"name": "items", "type": {"type": "array", "items": ["string", "null"]}}
      ]
    }"#
    .into();
    let beam_required = Arc::new(Schema::new(vec![
        Field::new("a", FieldType::string()),
        Field::new("b", FieldType::string()),
        Field::new("items", FieldType::array(FieldType::string())),
    ]));
    let row = Row::new(
        Arc::clone(&beam_required),
        vec![
            Some(FieldValue::String("x".into())),
            Some(FieldValue::String("y".into())),
            Some(FieldValue::Array(vec![Some(FieldValue::String(
                "z".into(),
            ))])),
        ],
    )
    .unwrap();
    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    let bytes = assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &avro_nullable,
        WireFormat::Plain,
        &beam_required,
        &row,
    );
    let read_schema = beam_schema(&avro_nullable).unwrap();
    let decoded = decode_single(&avro_nullable, &read_schema, WireFormat::Plain, &bytes);
    assert_eq!(decoded.values(), row.values());

    // Nullable Beam field targeting non-nullable Avro field: non-null encodes, null fails.
    let avro_required: Arc<str> = r#"{
      "type": "record", "name": "Req",
      "fields": [{"name": "a", "type": "string"}]
    }"#
    .into();
    let beam_nullable = Arc::new(Schema::new(vec![Field::nullable("a", FieldType::string())]));
    let present = Row::new(
        Arc::clone(&beam_nullable),
        vec![Some(FieldValue::String("ok".into()))],
    )
    .unwrap();
    let null_row = Row::new(Arc::clone(&beam_nullable), vec![None]).unwrap();
    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &avro_required,
        WireFormat::Plain,
        &beam_nullable,
        &present,
    );
    assert!(
        encoder
            .encode_row(
                &avro_required,
                WireFormat::Plain,
                &beam_nullable,
                &null_row,
                &mut buffer
            )
            .is_err()
    );
    assert!(buffer.is_empty());
    let null_encoded = RowElement::Encoded(null_row.to_row_bytes().unwrap());
    assert!(
        encoder
            .encode_row_element(
                &avro_required,
                WireFormat::Plain,
                &beam_nullable,
                &null_encoded,
                &mut buffer,
            )
            .is_err()
    );
    assert!(buffer.is_empty());
}

#[test]
fn direct_encoder_matches_arrow_avro_for_enums_and_named_types() {
    let avro: Arc<str> = r#"{
      "type": "record", "name": "EnumHost", "namespace": "org.beam.test",
      "fields": [
        {"name": "primary", "type": {
          "type": "enum", "name": "Color", "symbols": ["RED", "GREEN", "BLUE"]
        }},
        {"name": "opt_nf", "type": ["null", "Color"]},
        {"name": "opt_ns", "type": ["Color", "null"]},
        {"name": "nested", "type": {
          "type": "record", "name": "Swatch",
          "fields": [{"name": "c", "type": "Color"}]
        }},
        {"name": "list", "type": {"type": "array", "items": "org.beam.test.Color"}},
        {"name": "map", "type": {"type": "map", "values": ["null", "Color"]}}
      ]
    }"#
    .into();
    let row_schema = beam_schema(&avro).unwrap();
    let TypeInfo::Row(swatch_schema) = &row_schema.fields[3].field_type.type_info else {
        panic!("swatch schema");
    };
    let swatch = Row::new(
        Arc::clone(swatch_schema),
        vec![Some(FieldValue::String("BLUE".into()))],
    )
    .unwrap();
    let good = Row::new(
        Arc::clone(&row_schema),
        vec![
            Some(FieldValue::String("RED".into())),
            None,
            Some(FieldValue::String("GREEN".into())),
            Some(FieldValue::Row(swatch)),
            Some(FieldValue::Array(vec![
                Some(FieldValue::String("BLUE".into())),
                Some(FieldValue::String("RED".into())),
            ])),
            Some(FieldValue::Map(vec![
                (
                    FieldValue::String("a".into()),
                    Some(FieldValue::String("GREEN".into())),
                ),
                (FieldValue::String("b".into()), None),
            ])),
        ],
    )
    .unwrap();

    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    let bytes = assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &avro,
        WireFormat::Confluent(7),
        &row_schema,
        &good,
    );
    assert_eq!(
        decode_single(&avro, &row_schema, WireFormat::Confluent(7), &bytes),
        good
    );

    // Invalid enum symbol fails cleanly for both Row and Encoded, and state recovers.
    let mut bad_vals = good.values().to_vec();
    bad_vals[0] = Some(FieldValue::String("MAGENTA".into()));
    let bad = Row::new(Arc::clone(&row_schema), bad_vals).unwrap();
    buffer.extend_from_slice(&[0xaa; 8]);
    let err = encoder
        .encode_row(
            &avro,
            WireFormat::Confluent(7),
            &row_schema,
            &bad,
            &mut buffer,
        )
        .unwrap_err();
    assert!(err.contains("MAGENTA"), "{err}");
    assert!(buffer.is_empty());

    let bad_encoded = RowElement::Encoded(bad.to_row_bytes().unwrap());
    buffer.extend_from_slice(&[0xbb; 8]);
    let err = encoder
        .encode_row_element(
            &avro,
            WireFormat::Confluent(7),
            &row_schema,
            &bad_encoded,
            &mut buffer,
        )
        .unwrap_err();
    assert!(err.contains("MAGENTA"), "{err}");
    assert!(buffer.is_empty());

    assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &avro,
        WireFormat::Confluent(7),
        &row_schema,
        &good,
    );
}

#[derive(Clone, Debug, PartialEq, BeamRow)]
struct DerivedAddr {
    city: String,
    zip: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, BeamRow)]
struct DerivedEvent {
    id: i64,
    small: i8,
    medium: i16,
    user: String,
    score: Option<f64>,
    ratio: f32,
    active: bool,
    tags: Vec<String>,
    attrs: BTreeMap<String, Option<i64>>,
    home: DerivedAddr,
    previous: Option<DerivedAddr>,
    day: NaiveDate,
    at: DateTime<Utc>,
    ts_ms: Instant,
    #[beam(bytes)]
    blob: Vec<u8>,
}

#[test]
fn direct_encoder_matches_arrow_avro_for_beam_row_derive() {
    let row_schema = DerivedEvent::beam_schema();
    let derived: Arc<str> = avro_schema(&row_schema).unwrap().into();
    let reversed: Arc<str> = r#"{
      "type": "record", "name": "DerivedEvent",
      "fields": [
        {"name": "id", "type": "long"},
        {"name": "small", "type": "int"},
        {"name": "medium", "type": "int"},
        {"name": "user", "type": "string"},
        {"name": "score", "type": ["double", "null"]},
        {"name": "ratio", "type": "float"},
        {"name": "active", "type": "boolean"},
        {"name": "tags", "type": {"type": "array", "items": "string"}},
        {"name": "attrs", "type": {"type": "map", "values": ["long", "null"]}},
        {"name": "home", "type": {
          "type": "record", "name": "DerivedAddr",
          "fields": [
            {"name": "city", "type": "string"},
            {"name": "zip", "type": ["int", "null"]}
          ]
        }},
        {"name": "previous", "type": ["DerivedAddr", "null"]},
        {"name": "day", "type": {"type": "int", "logicalType": "date"}},
        {"name": "at", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "ts_ms", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "blob", "type": "bytes"}
      ]
    }"#
    .into();

    let events = [
        DerivedEvent {
            id: 42,
            small: -5,
            medium: 1200,
            user: "alice".into(),
            score: Some(98.5),
            ratio: 0.25,
            active: true,
            tags: vec!["x".into(), "yy".into()],
            attrs: BTreeMap::from([("a".into(), Some(1)), ("b".into(), None)]),
            home: DerivedAddr {
                city: "Lisbon".into(),
                zip: Some(1100),
            },
            previous: Some(DerivedAddr {
                city: "Porto".into(),
                zip: None,
            }),
            day: NaiveDate::from_ymd_opt(2024, 1, 1).unwrap(),
            at: DateTime::from_timestamp(1_700_000_000, 123_456_000).unwrap(),
            ts_ms: Instant::from_millis(1_700_000_000_789),
            blob: vec![0, 1, 255],
        },
        DerivedEvent {
            id: -1,
            small: 0,
            medium: 0,
            user: String::new(),
            score: None,
            ratio: -1.5,
            active: false,
            tags: Vec::new(),
            attrs: BTreeMap::new(),
            home: DerivedAddr {
                city: String::new(),
                zip: None,
            },
            previous: None,
            day: NaiveDate::from_ymd_opt(1969, 12, 31).unwrap(),
            at: DateTime::from_timestamp(-1, 999_999_000).unwrap(),
            ts_ms: Instant::from_millis(-500),
            blob: Vec::new(),
        },
    ];

    for avro in [&derived, &reversed] {
        for format in [WireFormat::Plain, WireFormat::Confluent(13)] {
            let mut encoder = DatumEncoder::default();
            let mut buffer = Vec::new();
            for event in &events {
                let row = event.to_row().unwrap();
                let expected = assert_matches_arrow_avro(
                    &mut encoder,
                    &mut buffer,
                    avro,
                    format,
                    &row_schema,
                    &row,
                );
                encoder
                    .encode_beam_row(avro, format, &row_schema, event, &mut buffer)
                    .unwrap();
                assert_eq!(buffer.as_slice(), expected.as_slice(), "encode_beam_row");
                let decoded = decode_single(avro, &row_schema, format, &buffer);
                assert_eq!(DerivedEvent::from_row(&decoded).unwrap(), *event);
            }
        }
    }
}

#[test]
fn arrow_fallback_with_fixed_and_enum_reuses_preparsed_symbols() {
    // `fixed` triggers the arrow-avro fallback while the enum fields test pre-parsed symbols.
    let avro: Arc<str> = r#"{
      "type": "record", "name": "WithFixed", "namespace": "fallback",
      "fields": [
        {"name": "tag", "type": {"type": "fixed", "name": "Tag2", "size": 2}},
        {"name": "color", "type": {
          "type": "enum", "name": "Shade", "symbols": ["LIGHT", "DARK"]
        }},
        {"name": "palette", "type": {"type": "array", "items": "Shade"}},
        {"name": "named", "type": {"type": "map", "values": ["null", "Shade"]}}
      ]
    }"#
    .into();
    let row_schema = beam_schema(&avro).unwrap();
    let good1 = Row::new(
        Arc::clone(&row_schema),
        vec![
            Some(FieldValue::Bytes(vec![0xab, 0xcd])),
            Some(FieldValue::String("DARK".into())),
            Some(FieldValue::Array(vec![
                Some(FieldValue::String("LIGHT".into())),
                Some(FieldValue::String("DARK".into())),
            ])),
            Some(FieldValue::Map(vec![
                (
                    FieldValue::String("k".into()),
                    Some(FieldValue::String("LIGHT".into())),
                ),
                (FieldValue::String("n".into()), None),
            ])),
        ],
    )
    .unwrap();
    let good2 = Row::new(
        Arc::clone(&row_schema),
        vec![
            Some(FieldValue::Bytes(vec![0x01, 0x02])),
            Some(FieldValue::String("LIGHT".into())),
            Some(FieldValue::Array(Vec::new())),
            Some(FieldValue::Map(Vec::new())),
        ],
    )
    .unwrap();

    let mut encoder = DatumEncoder::default();
    let mut buffer = Vec::new();
    for row in [&good1, &good2] {
        let bytes = assert_matches_arrow_avro(
            &mut encoder,
            &mut buffer,
            &avro,
            WireFormat::Confluent(5),
            &row_schema,
            row,
        );
        assert_eq!(
            decode_single(&avro, &row_schema, WireFormat::Confluent(5), &bytes),
            *row
        );
    }

    let mut bad_vals = good1.values().to_vec();
    bad_vals[1] = Some(FieldValue::String("NEON".into()));
    let bad = Row::new(Arc::clone(&row_schema), bad_vals).unwrap();
    buffer.extend_from_slice(&[0xff; 4]);
    let err = encoder
        .encode_row(
            &avro,
            WireFormat::Confluent(5),
            &row_schema,
            &bad,
            &mut buffer,
        )
        .unwrap_err();
    assert!(err.contains("NEON"), "{err}");
    assert!(buffer.is_empty());

    // Recovers after fallback error.
    assert_matches_arrow_avro(
        &mut encoder,
        &mut buffer,
        &avro,
        WireFormat::Confluent(5),
        &row_schema,
        &good1,
    );
}
