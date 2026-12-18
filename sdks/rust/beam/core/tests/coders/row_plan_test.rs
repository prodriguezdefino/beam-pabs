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

//! Tests for compiled `RowPlan` encoding/decoding and `FieldMapCache` resolution.

use std::sync::Arc;

use beam_core::coders::{Coder, Context, FieldMap, FieldMapCache, RowCoder, RowElementCoder};
use beam_core::schema::{
    BeamRow, Field, FieldType, FieldValue, Row, RowElement, Schema, URN_DECIMAL, URN_MILLIS_INSTANT,
};

fn assert_plan_matches_static(schema: &Arc<Schema>, row: &Row) {
    let coder = RowCoder::new(Arc::clone(schema));
    let elem_coder = RowElementCoder::new(Arc::clone(schema));
    let mut cache = FieldMapCache::<Row>::new();

    let mut via_plan = Vec::new();
    let mut via_static = Vec::new();
    let mut via_elem = Vec::new();
    coder.encode(row, &mut via_plan, Context::Nested).unwrap();
    RowCoder::encode_row(row, &mut via_static).unwrap();
    elem_coder
        .encode(
            &RowElement::Row(row.clone()),
            &mut via_elem,
            Context::Nested,
        )
        .unwrap();
    assert_eq!(via_plan, via_static);
    assert_eq!(via_elem, via_static);

    let decoded_plan = coder
        .decode(&mut via_plan.as_slice(), Context::Nested)
        .unwrap();
    let decoded_cached = cache.decode(&via_plan, Some(schema), None).unwrap();
    let decoded_elem = elem_coder
        .decode(&mut via_plan.as_slice(), Context::Nested)
        .unwrap();
    assert_eq!(&decoded_plan, row);
    assert_eq!(&decoded_cached, row);
    assert_eq!(decoded_elem, RowElement::Row(row.clone()));
}

#[test]
fn compiled_row_plan_roundtrips_positioned_nulls_and_nested_fields() {
    let inner_schema = Arc::new(Schema::new(vec![
        Field::new("x", FieldType::int32()).with_encoding_position(1),
        Field::nullable("y", FieldType::string()).with_encoding_position(0),
    ]));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", FieldType::int64()).with_encoding_position(2),
        Field::nullable("note", FieldType::string()).with_encoding_position(0),
        Field::new("inner", FieldType::row(Arc::clone(&inner_schema))).with_encoding_position(1),
        Field::new(
            "at",
            FieldType::logical(URN_MILLIS_INSTANT, Vec::new(), FieldType::int64()),
        )
        .with_encoding_position(3),
    ]));
    let present = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Int64(42)),
            Some(FieldValue::String("ok".to_string())),
            Some(FieldValue::Row(
                Row::new(
                    Arc::clone(&inner_schema),
                    vec![
                        Some(FieldValue::Int32(-7)),
                        Some(FieldValue::String("nested".to_string())),
                    ],
                )
                .unwrap(),
            )),
            Some(FieldValue::Int64(1_700_000_000_000)),
        ],
    )
    .unwrap();
    let with_nulls = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Int64(99)),
            None,
            Some(FieldValue::Row(
                Row::new(
                    Arc::clone(&inner_schema),
                    vec![Some(FieldValue::Int32(0)), None],
                )
                .unwrap(),
            )),
            Some(FieldValue::Int64(0)),
        ],
    )
    .unwrap();

    assert_plan_matches_static(&schema, &present);
    assert_plan_matches_static(&schema, &with_nulls);

    // Encoding a row whose Arc<Schema> differs from the coder's compiled plan still works.
    let coder = RowCoder::new(schema);
    let other_schema = Arc::new(Schema::builder().field("a", FieldType::int64()).build());
    let other_row = Row::new(other_schema, vec![Some(FieldValue::Int64(7))]).unwrap();
    let mut other_bytes = Vec::new();
    coder
        .encode(&other_row, &mut other_bytes, Context::Nested)
        .unwrap();
    let mut expected = Vec::new();
    RowCoder::encode_row(&other_row, &mut expected).unwrap();
    assert_eq!(other_bytes, expected);
}

#[test]
fn compiled_row_plan_handles_in_order_nulls_decimal_and_collections() {
    let decimal_ty = FieldType::logical(URN_DECIMAL, Vec::new(), FieldType::bytes());
    let schema = Arc::new(
        Schema::builder()
            .nullable_field("amount", decimal_ty)
            .field("nums", FieldType::array(FieldType::int32()))
            .nullable_field(
                "opt_nums",
                FieldType::array(FieldType::int32().with_nullable(true)),
            )
            .field(
                "strict_map",
                FieldType::map(FieldType::string(), FieldType::int64()),
            )
            .nullable_field(
                "nullable_map",
                FieldType::map(FieldType::string(), FieldType::string().with_nullable(true)),
            )
            .build(),
    );

    // Java BigDecimal payload: scale=2 (varint 0x02), length=2 (varint 0x02), unscaled=0x3039.
    let decimal_payload = vec![0x02, 0x02, 0x30, 0x39];
    let full = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Bytes(decimal_payload)),
            Some(FieldValue::Array(vec![
                Some(FieldValue::Int32(-1)),
                Some(FieldValue::Int32(i32::MIN)),
            ])),
            Some(FieldValue::Array(vec![Some(FieldValue::Int32(5)), None])),
            Some(FieldValue::Map(vec![(
                FieldValue::String("k".into()),
                Some(FieldValue::Int64(10)),
            )])),
            Some(FieldValue::Map(vec![
                (
                    FieldValue::String("a".into()),
                    Some(FieldValue::String("v".into())),
                ),
                (FieldValue::String("b".into()), None),
            ])),
        ],
    )
    .unwrap();
    let with_nulls = Row::new(
        Arc::clone(&schema),
        vec![
            None,
            Some(FieldValue::Array(Vec::new())),
            None,
            Some(FieldValue::Map(Vec::new())),
            None,
        ],
    )
    .unwrap();

    assert_plan_matches_static(&schema, &full);
    assert_plan_matches_static(&schema, &with_nulls);
}

#[test]
fn compiled_row_plan_handles_empty_and_wide_schemas() {
    let empty_schema = Arc::new(Schema::new(Vec::new()));
    let empty_row = Row::new(Arc::clone(&empty_schema), Vec::new()).unwrap();
    assert_plan_matches_static(&empty_schema, &empty_row);

    // 130 fields exercise multi-byte field count varints (>= 128) and >8-byte null bitmasks.
    let wide_fields: Vec<Field> = (0..130)
        .map(|i| Field::nullable(format!("f{i}"), FieldType::int32()))
        .collect();
    let wide_schema = Arc::new(Schema::new(wide_fields));
    let all_present = Row::new(
        Arc::clone(&wide_schema),
        (0..130).map(|i| Some(FieldValue::Int32(i - 65))).collect(),
    )
    .unwrap();
    let sparse_nulls = Row::new(
        Arc::clone(&wide_schema),
        (0..130)
            .map(|i| (i % 13 != 0).then_some(FieldValue::Int32(i)))
            .collect(),
    )
    .unwrap();
    assert_plan_matches_static(&wide_schema, &all_present);
    assert_plan_matches_static(&wide_schema, &sparse_nulls);
}

#[derive(Debug, PartialEq, BeamRow)]
#[beam(crate = "beam_core")]
struct NeedsId {
    id: i64,
}

#[test]
fn field_map_cache_preserves_cached_entry_when_another_schema_fails() {
    let good = Arc::new(Schema::builder().field("id", FieldType::int64()).build());
    let bad = Arc::new(
        Schema::builder()
            .field("other", FieldType::string())
            .build(),
    );

    let mut cache = FieldMapCache::<NeedsId>::new();
    let first_ptr = cache.get(Some(&good)).unwrap().unwrap() as *const FieldMap;
    assert!(cache.get(Some(&bad)).is_err());
    // The prior valid entry for `good` must still be cached in place without reallocation.
    let second_ptr = cache.get(Some(&good)).unwrap().unwrap() as *const FieldMap;
    assert_eq!(first_ptr, second_ptr);
}
