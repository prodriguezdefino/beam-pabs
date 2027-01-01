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

use std::sync::Arc;

use beam::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema, TypeInfo};
use beam_io_avro::datum::{DatumEncoder, WireFormat, beam_schema};

use crate::datum_common::{assert_matches_arrow_avro, decode_single};

fn micros_instant_value(seconds: i64, micros: i64) -> FieldValue {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("seconds", FieldType::int64()),
            Field::new("micros", FieldType::int64()),
        ])
        .expect("unique fields"),
    );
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
    let row_schema = Arc::new(
        Schema::new(vec![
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
        ])
        .expect("unique fields"),
    );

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
    let widened_schema = Arc::new(
        Schema::new(vec![
            Field::new("a", FieldType::byte()),
            Field::new("b", FieldType::int16()),
            Field::new("c", FieldType::int32()),
            Field::new("d", FieldType::float()),
        ])
        .expect("unique fields"),
    );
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
    let TypeInfo::Row(child_schema) = &row_schema.fields()[2].field_type.type_info else {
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
    let beam_required = Arc::new(
        Schema::new(vec![
            Field::new("a", FieldType::string()),
            Field::new("b", FieldType::string()),
            Field::new("items", FieldType::array(FieldType::string())),
        ])
        .expect("unique fields"),
    );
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
    let beam_nullable = Arc::new(
        Schema::new(vec![Field::nullable("a", FieldType::string())]).expect("unique fields"),
    );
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
