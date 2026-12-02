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

//! Maps Avro schemas to Beam schemas and decodes Avro datums into [`Row`]s.

use std::sync::Arc;

use beam::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema, TypeInfo};
use beam_io_avro::datum::{
    DatumDecoder, DatumEncoder, Frame, PLAIN_ID, WireFormat, avro_schema, beam_schema,
};

use crate::datum_common::{PERSON, encode_plain, person};

#[test]
fn logical_types_map_to_beam_logical_types() {
    let schema = r#"{"type": "record", "name": "Times", "fields": [
        {"name": "day", "type": {"type": "int", "logicalType": "date"}},
        {"name": "millis", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "micros", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "counts", "type": {"type": "map", "values": "long"}},
        {"name": "hash", "type": {"type": "fixed", "name": "Hash", "size": 2}}
    ]}"#;
    let row_schema = beam_schema(schema).unwrap();
    let types: Vec<FieldType> = row_schema
        .fields()
        .iter()
        .map(|f| f.field_type.clone())
        .collect();
    assert_eq!(
        types,
        [
            beam_io_arrow::date_type(),
            beam_io_arrow::millis_instant_type(),
            beam_io_arrow::micros_instant_type(),
            FieldType::map(FieldType::string(), FieldType::int64()),
            FieldType::bytes(),
        ]
    );
}

#[test]
fn nested_enums_in_records_arrays_and_maps_round_trip() {
    let raw_schema: Arc<str> = r#"{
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
    }"#
    .into();
    let row_schema = beam_schema(&raw_schema).unwrap();
    let TypeInfo::Row(inner_schema) = &row_schema.fields()[0].field_type.type_info else {
        panic!("nested row schema")
    };
    let inner = Row::new(
        Arc::clone(inner_schema),
        vec![Some(FieldValue::String("BLUE".into()))],
    )
    .unwrap();
    let row = Row::new(
        Arc::clone(&row_schema),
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
    )
    .unwrap();

    let mut encoder = DatumEncoder::default();
    let mut bytes = Vec::new();
    encoder
        .encode_row_element(
            &raw_schema,
            WireFormat::Plain,
            &row_schema,
            &RowElement::Row(row.clone()),
            &mut bytes,
        )
        .unwrap();

    let frame = Frame {
        schema_id: PLAIN_ID,
        datum: &bytes,
    };
    let mut decoder = DatumDecoder::default();
    let mut rows = decoder.decode_frames(&raw_schema, &row_schema, &[frame], |_| {
        Ok(Arc::clone(&raw_schema))
    });
    assert_eq!(rows.pop().unwrap().unwrap(), row);
}

#[test]
fn beam_schema_derives_round_trippable_avro_schema() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::nullable("name", FieldType::string()),
        ])
        .expect("unique fields"),
    );
    let derived: Arc<str> = avro_schema(&schema).unwrap().into();
    assert_eq!(beam_schema(&derived).unwrap().as_ref(), schema.as_ref());
}

#[test]
fn a_bad_frame_fails_alone_and_each_writer_schema_is_asked_once() {
    let schema: Arc<str> = PERSON.into();
    let row_schema = beam_schema(PERSON).unwrap();
    let rows: Vec<Row> = (0..4).map(|id| person(&row_schema, id, "x")).collect();
    let mut encoder = DatumEncoder::default();
    let datums: Vec<Vec<u8>> = rows
        .iter()
        .map(|row| encode_plain(&mut encoder, &row_schema, &RowElement::Row(row.clone())))
        .collect();
    let mut trailing = datums[2].clone();
    trailing.push(7);
    // IDs 1 and 2 have the same writer schema, so the decoder changes schema in the batch.
    let frame = |schema_id, datum| Frame { schema_id, datum };
    let frames = [
        frame(1, datums[0].as_slice()),
        frame(1, &datums[1][..1]),
        frame(2, datums[1].as_slice()),
        frame(1, trailing.as_slice()),
        frame(9, datums[2].as_slice()),
        frame(2, datums[3].as_slice()),
    ];
    let mut asked = Vec::new();
    let mut decoder = DatumDecoder::default();
    let mut writer = |id| {
        asked.push(id);
        match id {
            9 => Err("no schema 9".to_string()),
            _ => Ok(Arc::clone(&schema)),
        }
    };
    let decoded = decoder.decode_frames(&schema, &row_schema, &frames, &mut writer);
    let decoded: Vec<Option<Row>> = decoded.into_iter().map(Result::ok).collect();
    assert_eq!(
        decoded,
        [
            Some(rows[0].clone()),
            None,
            Some(rows[1].clone()),
            None,
            None,
            Some(rows[3].clone()),
        ]
    );
    let again = decoder.decode_frames(&schema, &row_schema, &frames[..1], &mut writer);
    assert_eq!(again.into_iter().next().unwrap().unwrap(), rows[0]);
    assert_eq!(asked, [1, 2, 9]);
}

#[test]
fn a_row_that_does_not_convert_fails_alone() {
    let schema: Arc<str> = r#"{"type": "record", "name": "Note", "fields": [
        {"name": "id", "type": "long"},
        {"name": "name", "type": ["null", "string"]}
    ]}"#
    .into();
    // `name` is not nullable in the row schema, so a datum with a null `name` does not convert.
    let row_schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::new("name", FieldType::string()),
        ])
        .expect("unique fields"),
    );
    // Each datum is the `id`, the branch of the union, and the string of branch 1.
    let datums: [&[u8]; 3] = [&[2, 2, 2, b'a'], &[4, 0], &[6, 2, 2, b'c']];
    let frames = datums.map(|datum| Frame {
        schema_id: PLAIN_ID,
        datum,
    });
    let mut decoder = DatumDecoder::default();
    let decoded = decoder.decode_frames(&schema, &row_schema, &frames, |_| Ok(Arc::clone(&schema)));
    let error = decoded[1].as_ref().unwrap_err();
    assert!(error.contains("'name'"), "{error}");
    let decoded: Vec<Option<Row>> = decoded.into_iter().map(Result::ok).collect();
    assert_eq!(
        decoded,
        [
            Some(person(&row_schema, 1, "a")),
            None,
            Some(person(&row_schema, 3, "c")),
        ]
    );
}

#[test]
fn flush_error_on_non_last_row_isolates_only_the_bad_frame() {
    // Invalid UTF-8 string bytes fail during `decoder.flush()` after all frames are fed.
    let person_schema: Arc<str> = PERSON.into();
    let person_row_schema = beam_schema(PERSON).unwrap();
    let mut encoder = DatumEncoder::default();
    let good_0 = person(&person_row_schema, 1, "a");
    let good_2 = person(&person_row_schema, 3, "c");
    let good_0_bytes = encode_plain(
        &mut encoder,
        &person_row_schema,
        &RowElement::Row(good_0.clone()),
    );
    let good_2_bytes = encode_plain(
        &mut encoder,
        &person_row_schema,
        &RowElement::Row(good_2.clone()),
    );
    // id = 2 (zigzag 0x04), string len = 2 (zigzag 0x04), invalid UTF-8 bytes 0xff, 0xfe.
    let bad_utf8: &[u8] = &[0x04, 0x04, 0xff, 0xfe];
    let frames = [
        Frame {
            schema_id: PLAIN_ID,
            datum: &good_0_bytes,
        },
        Frame {
            schema_id: PLAIN_ID,
            datum: bad_utf8,
        },
        Frame {
            schema_id: PLAIN_ID,
            datum: &good_2_bytes,
        },
    ];
    let mut decoder = DatumDecoder::default();
    let decoded = decoder.decode_frames(&person_schema, &person_row_schema, &frames, |_| {
        Ok(Arc::clone(&person_schema))
    });
    assert_eq!(decoded[0].as_ref().unwrap(), &good_0);
    assert!(decoded[1].is_err(), "invalid UTF-8 frame must fail");
    assert_eq!(decoded[2].as_ref().unwrap(), &good_2);

    // Out-of-range enum index on index 1 also isolates cleanly without dropping index 2.
    let enum_schema: Arc<str> = r#"{"type": "record", "name": "Status", "fields": [
        {"name": "id", "type": "long"},
        {"name": "color", "type": {"type": "enum", "name": "Color", "symbols": ["RED", "GREEN"]}}
    ]}"#
    .into();
    let enum_row_schema = beam_schema(&enum_schema).unwrap();
    // id = 1 (0x02), color = 0 (RED, 0x00); id = 2 (0x04), color = 5 (0x0a, invalid);
    // id = 3 (0x06), color = 1 (GREEN, 0x02).
    let enum_frames = [
        Frame {
            schema_id: PLAIN_ID,
            datum: &[0x02, 0x00],
        },
        Frame {
            schema_id: PLAIN_ID,
            datum: &[0x04, 0x0a],
        },
        Frame {
            schema_id: PLAIN_ID,
            datum: &[0x06, 0x02],
        },
    ];
    let mut enum_decoder = DatumDecoder::default();
    let enum_decoded =
        enum_decoder.decode_frames(&enum_schema, &enum_row_schema, &enum_frames, |_| {
            Ok(Arc::clone(&enum_schema))
        });
    assert_eq!(
        enum_decoded[0]
            .as_ref()
            .unwrap()
            .get_string("color")
            .unwrap(),
        Some("RED")
    );
    assert!(
        enum_decoded[1].is_err(),
        "out-of-range enum index must fail"
    );
    assert_eq!(
        enum_decoded[2]
            .as_ref()
            .unwrap()
            .get_string("color")
            .unwrap(),
        Some("GREEN")
    );

    // Decoder recovers for a subsequent valid batch.
    let next =
        enum_decoder.decode_frames(&enum_schema, &enum_row_schema, &enum_frames[..1], |_| {
            Ok(Arc::clone(&enum_schema))
        });
    assert_eq!(
        next[0].as_ref().unwrap().get_string("color").unwrap(),
        Some("RED")
    );
}
