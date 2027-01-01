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

//! Checks direct datum encoder parity with `arrow-avro` for enums, `BeamRow` derives, and
//! `arrow-avro` fallback recovery.

use std::collections::BTreeMap;
use std::sync::Arc;

use beam::Instant;
use beam::schema::{BeamRow, FieldValue, Row, RowElement, TypeInfo};
use beam_io_avro::datum::{DatumEncoder, WireFormat, avro_schema, beam_schema};
use chrono::{DateTime, NaiveDate, Utc};

use crate::datum_common::{assert_matches_arrow_avro, decode_single};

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
    let TypeInfo::Row(swatch_schema) = &row_schema.fields()[3].field_type.type_info else {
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
