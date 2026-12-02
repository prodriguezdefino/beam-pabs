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

//! Schema inference and `JsonReader` tests.

use std::sync::Arc;

use beam::schema::{Field, FieldType, FieldValue, Row, Schema};
use beam_io_json::{JsonReader, schema_from_json_schema, write_json};
use serde_json::Value;

const SCHEMA: &str = r#"{
    "type": "object",
    "properties": {
        "name": {"type": "string"},
        "id": {"type": "integer"},
        "score": {"type": "number"},
        "tags": {"type": "array", "items": {"type": "string"}},
        "point": {
            "type": "object",
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}},
            "required": ["x", "y"]
        },
        "note": {"type": ["string", "null"]}
    },
    "required": ["id", "name", "note"]
}"#;

fn reader() -> JsonReader {
    let schema = schema_from_json_schema(SCHEMA).expect("SCHEMA is a valid JSON Schema");
    JsonReader::new(Arc::new(schema)).expect("SCHEMA has only supported types")
}

fn reader_of(fields: Vec<Field>) -> JsonReader {
    JsonReader::new(Arc::new(Schema::new(fields).expect("unique fields")))
        .expect("the schema has only supported types")
}

fn json(row: &Row) -> Value {
    let mut buffer = Vec::new();
    write_json(row, &mut buffer).expect("the row has a JSON form");
    serde_json::from_slice(&buffer).expect("write_json writes JSON")
}

#[test]
fn required_properties_come_first_in_order_then_the_others_by_name() {
    let schema = schema_from_json_schema(SCHEMA).unwrap();
    let fields: Vec<(&str, bool)> = schema
        .fields()
        .iter()
        .map(|f| (f.name.as_str(), f.field_type.nullable))
        .collect();
    assert_eq!(
        fields,
        [
            ("id", false),
            ("name", false),
            ("note", true),
            ("point", true),
            ("score", true),
            ("tags", true),
        ]
    );
    let types: Vec<String> = schema.fields()[..3]
        .iter()
        .chain(&schema.fields()[4..])
        .map(|f| f.field_type.to_string())
        .collect();
    assert_eq!(
        types,
        ["INT64", "STRING", "STRING?", "DOUBLE?", "ARRAY<STRING>?"]
    );
}

#[test]
fn unsupported_schemas_name_the_property() {
    let cases = [
        (
            r#"{"properties": {"t": {"type": "array", "items": [{"type": "string"}]}}}"#,
            ".t",
        ),
        (r##"{"properties": {"r": {"$ref": "#/defs/x"}}}"##, "$ref"),
        (r#"{"properties": {}, "required": ["x"]}"#, "'x'"),
        (
            r#"{"properties": {"u": {"type": ["string", "integer"]}}}"#,
            ".u",
        ),
        (r#"{"type": "string"}"#, "properties"),
        ("{", "not JSON"),
    ];
    cases.iter().for_each(|(schema, expected)| {
        let error = schema_from_json_schema(schema).unwrap_err();
        assert!(error.contains(expected), "{schema}: {error}");
    });
}

#[test]
fn an_object_round_trips_through_a_row_and_unknown_members_are_ignored() {
    let reader = reader();
    let text = r#"{"id": 7, "name": "a", "note": null, "point": {"x": 1, "y": -2},
                   "score": 1.5, "tags": ["p", "q"], "extra": {"deep": [1, {"x": null}]}}"#;
    let row = reader.read(text.as_bytes()).unwrap();
    assert_eq!(row.get_i64("id").unwrap(), Some(7));
    assert_eq!(row.get_string("note").unwrap(), None);
    let expected: Value = serde_json::from_str(
        r#"{"id": 7, "name": "a", "note": null, "point": {"x": 1, "y": -2},
            "score": 1.5, "tags": ["p", "q"]}"#,
    )
    .unwrap();
    assert_eq!(json(&row), expected);
}

/// Each message is exact: the reader keeps its own text, so serde_json adds no position.
#[test]
fn bad_values_fail_with_the_path_of_the_field_and_the_reason() {
    let reader = reader();
    let cases: [(&[u8], &str); 9] = [
        (
            br#"{"name": "a", "note": null}"#,
            "field 'id': null in a field that is not nullable",
        ),
        (
            br#"{"id": null, "name": "a"}"#,
            "field 'id': null in a field that is not nullable",
        ),
        (
            br#"{"id": "7", "name": "a"}"#,
            "field 'id': expected INT64, found a string",
        ),
        (
            br#"{"id": 7, "name": "a", "point": {"x": 1}}"#,
            "field 'point': field 'y': null in a field that is not nullable",
        ),
        (
            br#"{"id": 7, "name": "a", "point": {"x": true, "y": 1}}"#,
            "field 'point': field 'x': expected INT64, found a boolean",
        ),
        (
            br#"{"id": 7, "name": "a", "point": [1, 2]}"#,
            "field 'point': expected a JSON object, found an array",
        ),
        (
            br#"{"id": 7, "name": "a", "tags": "p"}"#,
            "field 'tags': expected an array, found a string",
        ),
        (
            br#"{"id": 7, "name": "a", "tags": ["p", 1]}"#,
            "field 'tags': expected STRING, found a number",
        ),
        (
            br#"{"id": 1.5, "name": "a"}"#,
            "field 'id': expected INT64, found a number",
        ),
    ];
    cases.iter().for_each(|(text, expected)| {
        assert_eq!(&reader.read(text).unwrap_err(), expected);
    });
}

#[test]
fn a_root_that_is_not_an_object_names_what_it_is() {
    let reader = reader();
    let cases: [(&[u8], &str); 5] = [
        (b"null", "expected a JSON object, found null"),
        (b"5", "expected a JSON object, found a number"),
        (br#""x""#, "expected a JSON object, found a string"),
        (b"true", "expected a JSON object, found a boolean"),
        (b"[1]", "expected a JSON object, found an array"),
    ];
    cases.iter().for_each(|(text, expected)| {
        assert_eq!(&reader.read(text).unwrap_err(), expected);
    });
}

#[test]
fn text_that_is_not_json_fails_as_not_json() {
    let reader = reader();
    let cases: [&[u8]; 4] = [
        b"{",
        br#"{"id": 7, "name": "a"} trailing"#,
        br#"{"id": 7 "name": "a"}"#,
        b"",
    ];
    cases.iter().for_each(|text| {
        let error = reader.read(text).unwrap_err();
        assert!(error.starts_with("not JSON: "), "{error}");
    });
}

#[test]
fn the_last_member_with_a_name_counts_and_escaped_names_match() {
    let reader = reader();
    let row = reader
        .read(br#"{"id": 1, "na\u006de": "escaped", "name": "last", "id": 2}"#)
        .unwrap();
    assert_eq!(row.get_i64("id").unwrap(), Some(2));
    assert_eq!(row.get_string("name").unwrap(), Some("last"));

    let row = reader
        .read(br#"{"id": 1, "na\u006de": "escaped"}"#)
        .unwrap();
    assert_eq!(row.get_string("name").unwrap(), Some("escaped"));
}

#[test]
fn map_entries_are_in_key_order_and_a_repeated_key_keeps_its_last_value() {
    let reader = reader_of(vec![Field::new(
        "m",
        FieldType::map(FieldType::string(), FieldType::int64()),
    )]);
    let row = reader.read(br#"{"m": {"b": 1, "a": 2, "b": 3}}"#).unwrap();
    assert_eq!(
        row.values()[0],
        Some(FieldValue::Map(vec![
            (
                FieldValue::String("a".to_string()),
                Some(FieldValue::Int64(2))
            ),
            (
                FieldValue::String("b".to_string()),
                Some(FieldValue::Int64(3))
            ),
        ]))
    );
}

#[test]
fn map_keys_of_integer_types_must_hold_integers_in_range() {
    let reader = reader_of(vec![Field::new(
        "m",
        FieldType::map(FieldType::byte(), FieldType::string()),
    )]);
    assert_eq!(
        reader.read(br#"{"m": {"x": "a"}}"#).unwrap_err(),
        "field 'm': the map key 'x' is not an integer"
    );
    assert_eq!(
        reader.read(br#"{"m": {"300": "a"}}"#).unwrap_err(),
        "field 'm': 300 is out of range for BYTE"
    );
}

/// A reader accepts only the map key types that it can parse from a member name.
#[test]
fn map_keys_that_a_member_name_cannot_hold_fail_at_construction() {
    for key in [
        FieldType::boolean(),
        FieldType::float(),
        FieldType::double(),
        FieldType::bytes(),
    ] {
        let schema = Schema::new(vec![Field::new(
            "m",
            FieldType::map(key.clone(), FieldType::string()),
        )])
        .expect("unique fields");
        let err = JsonReader::new(Arc::new(schema)).expect_err("the key type is not supported");
        assert!(
            err.contains(&format!("the map key type {key} is not supported")),
            "{err}"
        );
    }
    for key in [
        FieldType::string(),
        FieldType::byte(),
        FieldType::int16(),
        FieldType::int32(),
        FieldType::int64(),
    ] {
        reader_of(vec![Field::new(
            "m",
            FieldType::map(key, FieldType::string()),
        )]);
    }
}

#[test]
fn a_schema_with_many_fields_finds_each_member() {
    let fields: Vec<Field> = (0..40)
        .map(|i| Field::nullable(format!("f{i}"), FieldType::int64()))
        .collect();
    let reader = reader_of(fields);
    let row = reader
        .read(br#"{"f39": 39, "f0": 0, "f17": 17, "unknown": 1}"#)
        .unwrap();
    assert_eq!(row.get_i64("f0").unwrap(), Some(0));
    assert_eq!(row.get_i64("f17").unwrap(), Some(17));
    assert_eq!(row.get_i64("f39").unwrap(), Some(39));
    assert_eq!(row.get_i64("f1").unwrap(), None);
}

#[test]
fn numbers_convert_to_the_numeric_type_of_the_field() {
    let reader = reader_of(vec![
        Field::nullable("i", FieldType::int64()),
        Field::nullable("d", FieldType::double()),
        Field::nullable("f", FieldType::float()),
    ]);
    let row = reader
        .read(br#"{"i": -9223372036854775808, "d": 18446744073709551615, "f": 3}"#)
        .unwrap();
    assert_eq!(row.get_i64("i").unwrap(), Some(i64::MIN));
    assert_eq!(
        row.values()[1],
        Some(FieldValue::Double(18_446_744_073_709_551_615_f64))
    );
    assert_eq!(row.values()[2], Some(FieldValue::Float(3.0)));
    assert_eq!(
        reader.read(br#"{"i": 18446744073709551615}"#).unwrap_err(),
        "field 'i': expected INT64, found a number"
    );
}

#[test]
fn a_number_outside_the_float_range_fails_and_gives_no_infinity() {
    let reader = reader_of(vec![Field::new("f", FieldType::float())]);
    assert_eq!(
        reader.read(br#"{"f": 1e39}"#).unwrap_err(),
        "field 'f': 1e39 is out of range for FLOAT"
    );
    assert_eq!(
        reader.read(br#"{"f": -1e39}"#).unwrap_err(),
        "field 'f': -1e39 is out of range for FLOAT"
    );
    let row = reader.read(br#"{"f": 3.4028234e38}"#).unwrap();
    assert_eq!(row.values()[0], Some(FieldValue::Float(f32::MAX)));
}

#[test]
fn bytes_are_base64_and_maps_are_objects_with_integer_keys() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("b", FieldType::bytes()),
            Field::new("m", FieldType::map(FieldType::int32(), FieldType::string())),
            Field::new("f", FieldType::float()),
            Field::nullable("n", FieldType::int16()),
        ])
        .expect("unique fields"),
    );
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Bytes(vec![0, 1, 255])),
            Some(FieldValue::Map(vec![(
                FieldValue::Int32(3),
                Some(FieldValue::String("three".to_string())),
            )])),
            Some(FieldValue::Float(0.5)),
            None,
        ],
    )
    .unwrap();
    let object = json(&row);
    assert_eq!(object["b"], "AAH/");
    assert_eq!(object["m"]["3"], "three");
    assert_eq!(object["n"], Value::Null);
    let back = JsonReader::new(schema)
        .unwrap()
        .read(object.to_string().as_bytes())
        .unwrap();
    assert_eq!(back, row);

    let reader = reader_of(vec![Field::new("b", FieldType::bytes())]);
    let error = reader.read(br#"{"b": "not base64!"}"#).unwrap_err();
    assert!(error.starts_with("field 'b': not base64: "), "{error}");
}

#[test]
fn a_null_item_needs_a_nullable_item_type() {
    let strict = reader_of(vec![Field::new("a", FieldType::array(FieldType::int64()))]);
    assert_eq!(
        strict.read(br#"{"a": [1, null]}"#).unwrap_err(),
        "field 'a': null in a field that is not nullable"
    );
    let lenient = reader_of(vec![Field::new(
        "a",
        FieldType::array(FieldType::int64().with_nullable(true)),
    )]);
    let row = lenient.read(br#"{"a": [1, null]}"#).unwrap();
    assert_eq!(
        row.values()[0],
        Some(FieldValue::Array(vec![Some(FieldValue::Int64(1)), None]))
    );
}

#[test]
fn values_with_no_json_form_or_out_of_range_fail() {
    let schema =
        Arc::new(Schema::new(vec![Field::new("d", FieldType::double())]).expect("unique fields"));
    let row = Row::new(schema, vec![Some(FieldValue::Double(f64::NAN))]).unwrap();
    let error = write_json(&row, &mut Vec::new()).unwrap_err();
    assert!(error.contains("no JSON number"), "{error}");

    let narrow = reader_of(vec![Field::new("n", FieldType::int16())]);
    assert_eq!(
        narrow.read(br#"{"n": 70000}"#).unwrap_err(),
        "field 'n': 70000 is out of range for INT16"
    );
}

#[test]
fn json_reader_matches_fields_in_schema_reverse_and_rotated_order_and_empty_schema() {
    let reader = reader_of(vec![
        Field::new("a", FieldType::int64()),
        Field::new("b", FieldType::int64()),
        Field::new("c", FieldType::int64()),
        Field::new("d", FieldType::int64()),
    ]);
    for input in [
        br#"{"a":1,"b":2,"c":3,"d":4}"#.as_slice(),
        br#"{"d":4,"c":3,"b":2,"a":1}"#.as_slice(),
        br#"{"c":3,"d":4,"a":1,"b":2}"#.as_slice(),
        br#"{"x":0,"b":2,"y":0,"d":4,"a":1,"c":3,"a":1}"#.as_slice(),
    ] {
        let row = reader.read(input).unwrap();
        assert_eq!(row.get_i64("a").unwrap(), Some(1));
        assert_eq!(row.get_i64("b").unwrap(), Some(2));
        assert_eq!(row.get_i64("c").unwrap(), Some(3));
        assert_eq!(row.get_i64("d").unwrap(), Some(4));
    }

    let empty = reader_of(vec![]);
    let row = empty.read(br#"{"ignored": 1}"#).unwrap();
    assert!(row.values().is_empty());
}
