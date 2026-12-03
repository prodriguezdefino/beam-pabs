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

//! Avro datum, Confluent wire framing, nested enums, and batch decoder tests.

use std::sync::Arc;

use beam::schema::{Field, FieldType, FieldValue, RowElement, Schema, TypeInfo};
use beam_io_avro::datum::{DatumDecoder, DatumEncoder};
use beam_io_kafka::codec::{Avro, Decoder, Encoder, Framing};

use super::common::{bind, decode, encode, make_row, record};

pub(super) const AVRO_SCHEMA: &str = r#"{
  "type": "record", "name": "Event", "namespace": "test",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "name", "type": ["null", "string"]},
    {"name": "tags", "type": {"type": "array", "items": "string"}},
    {"name": "color", "type": {"type": "enum", "name": "Color", "symbols": ["RED", "GREEN"]}},
    {"name": "day", "type": {"type": "int", "logicalType": "date"}}
  ]
}"#;

/// The datum of `{id: 1, name: "ab", tags: ["x"], color: GREEN, day: 3}`: zigzag varints,
/// the union branch, length-prefixed strings, one array block and its end, the enum index.
const AVRO_DATUM: [u8; 11] = [
    0x02, 0x02, 0x04, b'a', b'b', 0x02, 0x02, b'x', 0x00, 0x02, 0x06,
];

#[test]
fn avro_reads_a_datum_into_a_row_of_the_avro_schema() {
    let avro = Avro::schema(AVRO_SCHEMA).unwrap();
    let schema = avro.row_schema().unwrap();
    let names: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| format!("{}: {}", f.name, f.field_type))
        .collect();
    assert_eq!(names[0], "id: INT64");
    assert!(schema.fields()[1].field_type.nullable);
    let RowElement::Row(row) = decode(&avro, &record(Some(&AVRO_DATUM))).unwrap() else {
        panic!("a row")
    };
    assert_eq!(row.get_i64("id").unwrap(), Some(1));
    assert_eq!(row.get_string("name").unwrap(), Some("ab"));
    assert_eq!(row.get_string("color").unwrap(), Some("GREEN"));
    assert_eq!(
        row.values()[2],
        Some(FieldValue::Array(vec![Some(FieldValue::String(
            "x".into()
        ))]))
    );
    assert_eq!(row.values()[4], Some(FieldValue::Int64(3)));

    let mut trailing = AVRO_DATUM.to_vec();
    trailing.push(0);
    let error = decode(&avro, &record(Some(&trailing))).unwrap_err();
    assert!(error.message().contains("not one Avro datum"), "{error}");
    let error = decode(&avro, &record(Some(&AVRO_DATUM[..4]))).unwrap_err();
    assert!(error.message().contains("not one Avro datum"), "{error}");
}

#[test]
fn avro_writes_the_datum_that_it_reads() {
    let mut avro = Avro::schema(AVRO_SCHEMA).unwrap();
    let schema = avro.row_schema().unwrap();
    let RowElement::Row(row) = decode(&avro, &record(Some(&AVRO_DATUM))).unwrap() else {
        panic!("a row")
    };
    bind(&mut avro, &schema).unwrap();
    assert_eq!(
        encode(&avro, &RowElement::Row(row.clone())).unwrap(),
        AVRO_DATUM
    );
    let mut null_name = row.values().to_vec();
    null_name[1] = None;
    let null_row = make_row(&schema, null_name);
    let datum = encode(&avro, &RowElement::Row(null_row)).unwrap();
    assert_eq!(&datum[..2], &[0x02, 0x00], "the null branch of the union");
}

#[test]
fn avro_writes_rows_of_any_schema_with_the_avro_schema_of_their_beam_schema() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::nullable("name", FieldType::string()),
        ])
        .expect("valid schema"),
    );
    let mut avro = Avro::new();
    bind(&mut avro, &schema).unwrap();
    let values = vec![
        Some(FieldValue::Int64(-1)),
        Some(FieldValue::String("ab".into())),
    ];
    let element = RowElement::Row(make_row(&schema, values));
    assert_eq!(
        encode(&avro, &element).unwrap(),
        [0x01, 0x02, 0x04, b'a', b'b']
    );

    // A given Avro schema must have the fields of the rows.
    let mut other = Avro::schema(AVRO_SCHEMA).unwrap();
    let error = bind(&mut other, &schema).unwrap_err().to_string();
    assert!(error.contains("fields"), "{error}");
}

#[test]
fn avro_in_the_confluent_wire_format_has_a_header() {
    let mut framed = vec![0, 0, 0, 0, 7];
    framed.extend_from_slice(&AVRO_DATUM);
    let avro = Avro::schema(AVRO_SCHEMA)
        .unwrap()
        .with_framing(Framing::Confluent { schema_id: Some(7) });
    assert!(decode(&avro, &record(Some(&framed))).is_ok());
    let other_id = Avro::schema(AVRO_SCHEMA)
        .unwrap()
        .with_framing(Framing::Confluent { schema_id: Some(8) });
    let error = decode(&other_id, &record(Some(&framed))).unwrap_err();
    assert!(error.message().contains("schema ID 7"), "{error}");
    let error = decode(&avro, &record(Some(&AVRO_DATUM))).unwrap_err();
    assert!(error.message().contains("Confluent"), "{error}");

    let mut writer = avro.clone();
    let RowElement::Row(row) = decode(&avro, &record(Some(&framed))).unwrap() else {
        panic!("a row")
    };
    bind(&mut writer, &avro.row_schema().unwrap()).unwrap();
    assert_eq!(encode(&writer, &RowElement::Row(row)).unwrap(), framed);
}

#[test]
fn an_avro_batch_gives_an_error_only_to_the_records_that_do_not_convert() {
    let avro = Avro::schema(AVRO_SCHEMA).unwrap();
    let good = record(Some(&AVRO_DATUM));
    let mut trailing = AVRO_DATUM.to_vec();
    trailing.push(7);
    let records = [
        good,
        record(Some(&AVRO_DATUM[..4])),
        good,
        record(None),
        record(Some(&trailing)),
        good,
    ];
    let mut state = DatumDecoder::default();
    let mut decoded = Vec::new();
    avro.decode_batch(&mut state, &records, &mut decoded);
    let converted: Vec<bool> = decoded.iter().map(Result::is_ok).collect();
    assert_eq!(converted, [true, false, true, false, false, true]);
    let single = decode(&avro, &good).unwrap();
    assert!(decoded.iter().flatten().all(|row| *row == single));
}

#[test]
fn avro_writes_nested_enums_in_records_arrays_and_maps() {
    let avro_schema = r#"{
      "type": "record", "name": "Outer", "namespace": "test",
      "fields": [
        {"name": "inner", "type": {
          "type": "record", "name": "Inner",
          "fields": [
            {"name": "color", "type": {
              "type": "enum", "name": "Color", "symbols": ["RED", "GREEN", "BLUE"]
            }}
          ]
        }},
        {"name": "palette", "type": {"type": "array", "items": "Color"}},
        {"name": "named", "type": {"type": "map", "values": "Color"}}
      ]
    }"#;
    let mut codec = Avro::schema(avro_schema).unwrap();
    let row_schema = codec.row_schema().unwrap();
    bind(&mut codec, &row_schema).unwrap();
    let TypeInfo::Row(inner_schema) = &row_schema.fields()[0].field_type.type_info else {
        panic!("nested row schema")
    };
    let inner = make_row(inner_schema, vec![Some(FieldValue::String("BLUE".into()))]);
    let row = make_row(
        &row_schema,
        vec![
            Some(FieldValue::Row(inner)),
            Some(FieldValue::Array(vec![
                Some(FieldValue::String("RED".into())),
                Some(FieldValue::String("BLUE".into())),
            ])),
            Some(FieldValue::Map(vec![(
                FieldValue::String("primary".into()),
                Some(FieldValue::String("GREEN".into())),
            )])),
        ],
    );
    let bytes = encode(&codec, &RowElement::Row(row.clone())).unwrap();
    let RowElement::Row(decoded) = decode(&codec, &record(Some(&bytes))).unwrap() else {
        panic!("a row")
    };
    assert_eq!(decoded, row);

    let bad_inner = make_row(
        inner_schema,
        vec![Some(FieldValue::String("YELLOW".into()))],
    );
    let bad_row = make_row(
        &row_schema,
        vec![
            Some(FieldValue::Row(bad_inner)),
            Some(FieldValue::Array(Vec::new())),
            Some(FieldValue::Map(Vec::new())),
        ],
    );
    let error = encode(&codec, &RowElement::Row(bad_row)).unwrap_err();
    assert!(error.message().contains("YELLOW"), "{error}");
}

#[test]
fn avro_states_are_independent_and_recover_after_an_error() {
    let mut first = Avro::schema(AVRO_SCHEMA).unwrap();
    let second_schema = r#"{"type": "record", "name": "Note", "fields": [
        {"name": "text", "type": "string"}
    ]}"#;
    let mut second = Avro::schema(second_schema).unwrap();
    let first_row_schema = first.row_schema().unwrap();
    let second_row_schema = second.row_schema().unwrap();
    bind(&mut first, &first_row_schema).unwrap();
    bind(&mut second, &second_row_schema).unwrap();

    let mut first_read = DatumDecoder::default();
    let mut second_read = DatumDecoder::default();

    // A truncated datum fails in a batch, and the next batch on the same state still decodes.
    let mut broken = Vec::new();
    first.decode_batch(
        &mut first_read,
        &[record(Some(&AVRO_DATUM[..4]))],
        &mut broken,
    );
    assert!(broken[0].is_err());

    let note_row = make_row(
        &second_row_schema,
        vec![Some(FieldValue::String("hi".into()))],
    );
    let mut second_write = DatumEncoder::default();
    let mut note_buf = Vec::new();
    let note_bytes = second
        .encode(
            &mut second_write,
            &RowElement::Row(note_row.clone()),
            &mut note_buf,
        )
        .unwrap()
        .value
        .unwrap()
        .to_vec();

    let mut recovered = Vec::new();
    first.decode_batch(
        &mut first_read,
        &[record(Some(&AVRO_DATUM))],
        &mut recovered,
    );
    assert!(recovered[0].is_ok());
    let RowElement::Row(decoded_note) = second
        .decode(&mut second_read, &record(Some(&note_bytes)))
        .unwrap()
    else {
        panic!("a row")
    };
    assert_eq!(decoded_note, note_row);

    // An invalid enum symbol fails on encode, and the next row on the same state encodes.
    let RowElement::Row(valid_row) = recovered.pop().unwrap().unwrap() else {
        panic!("a row")
    };
    let mut bad_values = valid_row.values().to_vec();
    bad_values[3] = Some(FieldValue::String("PURPLE".into()));
    let bad_row = make_row(&first_row_schema, bad_values);
    let mut first_write = DatumEncoder::default();
    let mut buf = Vec::new();
    assert!(
        first
            .encode(&mut first_write, &RowElement::Row(bad_row), &mut buf)
            .is_err()
    );
    let valid = RowElement::Row(valid_row);
    let ok = first.encode(&mut first_write, &valid, &mut buf).unwrap();
    assert_eq!(ok.value, Some(AVRO_DATUM.as_slice()));
}
