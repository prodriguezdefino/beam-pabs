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

use std::sync::Arc;
use std::time::Duration;

use beam_core::Instant;
use beam_core::coders::{PaneInfo, RowCoder, Timing, WindowedHeader};
use beam_core::destinations::RowTemplate;
use beam_core::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema};
use beam_core::windowing::{FixedWindows, WindowFn};
use chrono::{TimeZone, Utc};

fn sample_schemas() -> (Arc<Schema>, Arc<Schema>, Arc<Schema>) {
    let doubly = Arc::new(
        Schema::new(vec![
            Field::new("doubly_nested_str", FieldType::string()),
            Field::new("doubly_nested_int", FieldType::int32()),
        ])
        .expect("doubly nested schema"),
    );
    let nested = Arc::new(
        Schema::new(vec![
            Field::new("nested_str", FieldType::string()),
            Field::new("nested_int", FieldType::int32()),
            Field::new("nested_float", FieldType::float()),
            Field::new("nested_row", FieldType::row((*doubly).clone())),
        ])
        .expect("nested schema"),
    );
    let top = Arc::new(
        Schema::new(vec![
            Field::new("str", FieldType::string()),
            Field::new("bool", FieldType::boolean()),
            Field::new("int", FieldType::int32()),
            Field::nullable("nullable_int", FieldType::int32()),
            Field::new("arr_int", FieldType::array(FieldType::int32())),
            Field::new("row", FieldType::row((*nested).clone())),
            Field::nullable("nullable_row", FieldType::row((*nested).clone())),
        ])
        .expect("top schema"),
    );
    (top, nested, doubly)
}

fn sample_row() -> (Arc<Schema>, Row, Vec<u8>) {
    let (top, nested, doubly) = sample_schemas();
    let inner2 = Row::new(
        doubly,
        vec![
            Some(FieldValue::String("doubly_nested_str_value".to_string())),
            Some(FieldValue::Int32(789)),
        ],
    )
    .unwrap();
    let inner1 = Row::new(
        nested,
        vec![
            Some(FieldValue::String("nested_str_value".to_string())),
            Some(FieldValue::Int32(456)),
            Some(FieldValue::Float(1.234)),
            Some(FieldValue::Row(inner2)),
        ],
    )
    .unwrap();
    let row = Row::new(
        Arc::clone(&top),
        vec![
            Some(FieldValue::String("str_value".to_string())),
            Some(FieldValue::Boolean(true)),
            Some(FieldValue::Int32(123)),
            None,
            Some(FieldValue::Array(vec![
                Some(FieldValue::Int32(1)),
                Some(FieldValue::Int32(2)),
            ])),
            Some(FieldValue::Row(inner1)),
            None,
        ],
    )
    .unwrap();
    let mut bytes = Vec::new();
    RowCoder::encode_row(&row, &mut bytes).unwrap();
    (top, row, bytes)
}

#[test]
fn top_nested_and_null_fields_match_encoded_and_decoded_rows() {
    let (schema, row, bytes) = sample_row();
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);

    let t1 = RowTemplate::new(
        "foo {str}, bar {bool}, baz {int}, xyz {nullable_int}, miss {nullable_row.nested_str}",
        &schema,
    )
    .unwrap();
    let expected1 = "foo str_value, bar true, baz 123, xyz , miss ";
    let encoded = RowElement::Encoded(bytes.clone());
    let decoded = RowElement::Row(row.clone());
    assert_eq!(
        t1.interpolate_element(&encoded, &header).unwrap(),
        expected1
    );
    assert_eq!(
        t1.interpolate_element(&decoded, &header).unwrap(),
        expected1
    );

    let t2 = RowTemplate::new(
        "foo {str}, bar {row.nested_str}, baz {row.nested_row.doubly_nested_int}",
        &schema,
    )
    .unwrap();
    let expected2 = "foo str_value, bar nested_str_value, baz 789";
    assert_eq!(
        t2.interpolate_element(&RowElement::Encoded(bytes), &header)
            .unwrap(),
        expected2
    );
    assert_eq!(
        t2.interpolate_element(&RowElement::Row(row), &header)
            .unwrap(),
        expected2
    );
}

#[test]
fn window_pane_and_unpadded_date_tokens_match_spec() {
    let (schema, _row, bytes) = sample_row();
    let tpl = RowTemplate::new(
        "str: {str}, window: {$WINDOW}, pane: {$PANE_INDEX}, year: {$YYYY}, month: {$MM}, day: {$DD}",
        &schema,
    )
    .unwrap();

    let ts = Utc.with_ymd_and_hms(2024, 8, 28, 12, 0, 0).unwrap();
    let pane = PaneInfo::new(false, false, Timing::OnTime, Some(2), Some(0));
    let global_hdr = WindowedHeader::global(ts.timestamp_millis(), pane);
    assert_eq!(
        tpl.interpolate_element(&RowElement::Encoded(bytes.clone()), &global_hdr)
            .unwrap(),
        "str: str_value, window: GlobalWindow, pane: 2, year: 2024, month: 8, day: 28"
    );

    let win = FixedWindows::of(Duration::from_secs(60))
        .assign_windows(Instant::from_millis(ts.timestamp_millis()));
    let interval_hdr = global_hdr.with_windows(&win).unwrap();
    assert_eq!(
        tpl.interpolate_element(&RowElement::Encoded(bytes), &interval_hdr)
            .unwrap(),
        "str: str_value, window: [2024-08-28T12:00:00.000Z..2024-08-28T12:01:00.000Z), pane: 2, year: 2024, month: 8, day: 28"
    );
}

#[test]
fn invalid_field_paths_and_container_leaves_fail_validation() {
    let (schema, _, _) = sample_row();
    assert!(RowTemplate::new("table_{missing}", &schema).is_err());
    assert!(RowTemplate::new("table_{row.missing}", &schema).is_err());
    assert!(RowTemplate::new("table_{arr_int}", &schema).is_err());
    assert!(RowTemplate::new("table_{}", &schema).is_err());
    assert!(!RowTemplate::has_placeholders("project.dataset.table"));
    assert!(RowTemplate::has_placeholders("project.dataset.table_{str}"));
}

#[test]
fn doubled_braces_give_literal_braces_and_lone_braces_fail() {
    let (schema, row, _) = sample_row();
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let tpl = RowTemplate::new("{{literal}}_{str}", &schema).unwrap();
    assert_eq!(
        tpl.interpolate_element(&RowElement::Row(row), &header)
            .unwrap(),
        "{literal}_str_value"
    );
    assert!(!RowTemplate::has_placeholders("table_{{x}}"));
    assert!(RowTemplate::has_placeholders("table_{x"));
    assert!(RowTemplate::new("table_{str", &schema).is_err());
    assert!(RowTemplate::new("table_}", &schema).is_err());
}

#[test]
fn path_values_reject_empty_dot_and_control_segments() {
    let schema = Arc::new(
        Schema::new(vec![Field::nullable("dir", FieldType::string())]).expect("dir schema"),
    );
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let tpl = RowTemplate::new("gs://bucket/{dir}/part", &schema)
        .unwrap()
        .with_path_values();
    let render = |value: Option<&str>| {
        let row = Row::new(
            Arc::clone(&schema),
            vec![value.map(|v| FieldValue::String(v.to_string()))],
        )
        .unwrap();
        tpl.interpolate_element(&RowElement::Row(row), &header)
    };
    assert_eq!(render(Some("eu/2024")).unwrap(), "gs://bucket/eu/2024/part");
    for bad in [
        None,
        Some(""),
        Some(".."),
        Some("eu/../x"),
        Some("eu/"),
        Some("a\nb"),
    ] {
        let err = render(bad).unwrap_err().to_string();
        assert!(err.contains("gs://bucket/{dir}/part"), "{err}");
    }
}

#[test]
fn write_bytes_appends_to_the_buffer_of_the_caller() {
    let (schema, _, bytes) = sample_row();
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let tpl = RowTemplate::new("t_{str}_{row.nested_int}", &schema).unwrap();
    let mut out = b"prefix:".to_vec();
    tpl.write_bytes(&bytes, &header, &mut out).unwrap();
    assert_eq!(out, b"prefix:t_str_value_456");
}
