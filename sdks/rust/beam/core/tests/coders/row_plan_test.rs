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
use std::sync::atomic::{AtomicUsize, Ordering};

use beam_core::coders::{
    BeamIterable, Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, FieldMap,
    FieldMapCache, PageStream, RowCoder, RowElementCoder, StateStreamReader, URN_BYTES,
};
use beam_core::schema::{
    Field, FieldType, FieldValue, Row, RowElement, Schema, SchemaError, SchemaOption, TypeInfo,
    TypedValue, URN_DATE, URN_DECIMAL, URN_MICROS_INSTANT, URN_MILLIS_INSTANT,
};

fn assert_plan_matches_static(schema: &Arc<Schema>, row: &Row) {
    let coder = RowCoder::new(Arc::clone(schema));
    let elem_coder = RowElementCoder::new(Arc::clone(schema));
    let mut cache = FieldMapCache::<Row>::new();

    let mut via_plan = Vec::new();
    let mut via_static = Vec::new();
    let mut via_elem = Vec::new();
    let row_elem = RowElement::Row(row.clone());
    coder.encode(row, &mut via_plan, Context::Nested).unwrap();
    RowCoder::encode_row(row, &mut via_static).unwrap();
    elem_coder
        .encode(&row_elem, &mut via_elem, Context::Nested)
        .unwrap();
    assert_eq!(via_plan, via_static);
    assert_eq!(row.to_row_bytes().unwrap(), via_static);
    assert_eq!(via_elem, via_static);

    let decoded_plan = coder
        .decode(&mut via_plan.as_slice(), Context::Nested)
        .unwrap();
    let decoded_static = RowCoder::decode_row(schema, &mut via_static.as_slice()).unwrap();
    let decoded_bytes = Row::from_row_bytes(schema, &via_static).unwrap();
    let decoded_cached = cache.decode(&via_plan, Some(schema), None).unwrap();
    let mut elem_cur = via_plan.as_slice();
    assert_eq!(&decoded_plan, row);
    assert_eq!(&decoded_static, row);
    assert_eq!(&decoded_bytes, row);
    assert_eq!(&decoded_cached, row);
    assert_eq!(
        elem_coder.decode(&mut elem_cur, Context::Nested).unwrap(),
        row_elem
    );
    assert!(elem_cur.is_empty());

    let mut with_tail = via_static;
    with_tail.push(0xAA);
    let mut cursor = with_tail.as_slice();
    RowCoder::skip_row(schema, &mut cursor).unwrap();
    assert_eq!(cursor, &[0xAA]);
    assert!(matches!(
        Row::from_row_bytes(schema, &with_tail),
        Err(CoderError::Format(_))
    ));
}

#[test]
fn compiled_row_plan_roundtrips_positioned_nulls_and_nested_fields() {
    let inner_schema = Arc::new(
        Schema::new(vec![
            Field::new("x", FieldType::int32()).with_encoding_position(1),
            Field::nullable("y", FieldType::string()).with_encoding_position(0),
        ])
        .expect("inner schema"),
    );
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()).with_encoding_position(2),
            Field::nullable("note", FieldType::string()).with_encoding_position(0),
            Field::new("inner", FieldType::row(Arc::clone(&inner_schema)))
                .with_encoding_position(1),
            Field::new(
                "at",
                FieldType::logical(URN_MILLIS_INSTANT, Vec::new(), FieldType::int64()),
            )
            .with_encoding_position(3),
        ])
        .expect("outer schema"),
    );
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
    let other_schema = Arc::new(
        Schema::builder()
            .field("a", FieldType::int64())
            .build()
            .expect("other schema"),
    );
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
    let date_ty = FieldType::logical(URN_DATE, Vec::new(), FieldType::int64());
    let micros_repr = Arc::new(
        Schema::builder()
            .field("seconds", FieldType::int64())
            .field("micros", FieldType::int64())
            .build()
            .expect("micros schema"),
    );
    let micros_ty = FieldType::logical(
        URN_MICROS_INSTANT,
        Vec::new(),
        FieldType::row(Arc::clone(&micros_repr)),
    );
    let schema = Arc::new(
        Schema::builder()
            .nullable_field("amount", decimal_ty)
            .field("day", date_ty)
            .nullable_field("ts", micros_ty)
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
                FieldType::map(
                    FieldType::string().with_nullable(true),
                    FieldType::string().with_nullable(true),
                ),
            )
            .field(
                "stream_items",
                FieldType::new(TypeInfo::Iterable(Box::new(FieldType::int64())), false),
            )
            .build()
            .expect("test schema"),
    );

    // Java BigDecimal payload: scale=2 (varint 0x02), length=2 (varint 0x02), unscaled=0x3039.
    let decimal_payload = vec![0x02, 0x02, 0x30, 0x39];
    let ts_row = Row::new(
        micros_repr,
        vec![
            Some(FieldValue::Int64(1_700_000_000)),
            Some(FieldValue::Int64(42)),
        ],
    )
    .unwrap();
    let full = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Bytes(decimal_payload)),
            Some(FieldValue::Int64(20_000)),
            Some(FieldValue::Row(ts_row)),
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
            Some(FieldValue::Array(vec![Some(FieldValue::Int64(77))])),
        ],
    )
    .unwrap();
    let with_nulls = Row::new(
        Arc::clone(&schema),
        vec![
            None,
            Some(FieldValue::Int64(0)),
            None,
            Some(FieldValue::Array(Vec::new())),
            None,
            Some(FieldValue::Map(Vec::new())),
            None,
            Some(FieldValue::Array(Vec::new())),
        ],
    )
    .unwrap();

    assert_plan_matches_static(&schema, &full);
    assert_plan_matches_static(&schema, &with_nulls);
}

#[test]
fn compiled_row_plan_handles_empty_and_wide_schemas() {
    let empty_schema = Arc::new(Schema::default());
    let empty_row = Row::new(Arc::clone(&empty_schema), Vec::new()).unwrap();
    assert_plan_matches_static(&empty_schema, &empty_row);

    // 130 fields exercise multi-byte field count varints (>= 128) and >8-byte null bitmasks.
    let wide_fields: Vec<Field> = (0..130)
        .map(|i| Field::nullable(format!("f{i}"), FieldType::int32()))
        .collect();
    let wide_schema = Arc::new(Schema::new(wide_fields).expect("wide schema"));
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

struct MultiPageReader(Vec<Vec<u8>>);

impl StateStreamReader for MultiPageReader {
    fn stream_runner_pages(&self, _token: &[u8]) -> Result<PageStream, CoderError> {
        Ok(Box::new(self.0.clone().into_iter().map(Ok)))
    }
}

#[test]
fn field_map_cache_switches_schemas_and_decodes_state_backed_row_iterables() {
    let schema_a = Arc::new(
        Schema::builder()
            .field("a", FieldType::int64())
            .build()
            .expect("schema a"),
    );
    let schema_b = Arc::new(
        Schema::builder()
            .field("b", FieldType::string())
            .build()
            .expect("schema b"),
    );
    let row_a = Row::builder(Arc::clone(&schema_a))
        .with_value(7i64)
        .build()
        .unwrap();
    let row_b = Row::builder(Arc::clone(&schema_b))
        .with_value("hi")
        .build()
        .unwrap();

    let mut cache = FieldMapCache::<Row>::new();
    assert!(cache.get(None).unwrap().is_none());
    assert!(cache.get(Some(&schema_a)).unwrap().is_none());
    assert_eq!(
        cache
            .decode(&row_a.to_row_bytes().unwrap(), Some(&schema_a), None)
            .unwrap(),
        row_a
    );
    assert_eq!(
        cache
            .decode(&row_b.to_row_bytes().unwrap(), Some(&schema_b), None)
            .unwrap(),
        row_b
    );

    // State-backed BeamIterable<Row> forwards the compiled RowPlan to the lazy suffix.
    let mut wire = Vec::new();
    wire.extend_from_slice(&(-1i32).to_be_bytes()); // chunked iterable
    wire.push(1); // inline chunk of 1
    wire.extend_from_slice(&row_a.to_row_bytes().unwrap());
    wire.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]);
    wire.extend_from_slice(&[0x01, b't']); // token len 1, "t"

    let suffix_row = Row::builder(Arc::clone(&schema_a))
        .with_value(99i64)
        .build()
        .unwrap();
    let suffix_bytes = suffix_row.to_row_bytes().unwrap();
    let (head, tail) = suffix_bytes.split_at(suffix_bytes.len() - 1);
    // Split suffix_row across two pages to exercise RowPlan::decode_row EOF retry.
    let reader: Arc<dyn StateStreamReader> =
        Arc::new(MultiPageReader(vec![head.to_vec(), tail.to_vec()]));
    let mut iter_cache = FieldMapCache::<BeamIterable<Row>>::new();
    let iterable = iter_cache
        .decode(&wire, Some(&schema_a), Some(&reader))
        .unwrap();
    assert_eq!(
        iterable.into_vec().unwrap(),
        vec![row_a.clone(), suffix_row]
    );

    // An uncompilable nested schema falls back to RowCoder::decode_row: null nested fields
    // succeed, present ones fail with Format, and the cache stays healthy for other schemas.
    let static_inner = Arc::new(
        Schema::builder()
            .field("x", FieldType::int32())
            .option(SchemaOption::new(
                "beam:option:row:static_encoding",
                TypedValue::new(FieldType::boolean(), Some(FieldValue::Boolean(true))).unwrap(),
            ))
            .build()
            .expect("static inner schema"),
    );
    let outer_with_opt_static = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .nullable_field("inner", FieldType::row(static_inner))
            .build()
            .expect("outer schema"),
    );
    let opt_row = Row::new(
        Arc::clone(&outer_with_opt_static),
        vec![Some(FieldValue::Int64(11)), None],
    )
    .unwrap();
    let opt_bytes = opt_row.to_row_bytes().unwrap();
    assert_eq!(
        cache
            .decode(&opt_bytes, Some(&outer_with_opt_static), None)
            .unwrap(),
        opt_row
    );
    assert_eq!(
        cache
            .decode(&opt_bytes, Some(&outer_with_opt_static), None)
            .unwrap(),
        opt_row
    );
    // Present inner field hits check_supported_schema and fails with Format.
    let present_static_wire = [0x02, 0x00, 0x0B, 0x01, 0x00, 0x01];
    assert!(matches!(
        cache.decode(&present_static_wire, Some(&outer_with_opt_static), None),
        Err(CoderError::Format(_))
    ));
    // Cache still decodes another valid schema after the fallback error.
    assert_eq!(
        cache
            .decode(&row_a.to_row_bytes().unwrap(), Some(&schema_a), None)
            .unwrap(),
        row_a
    );
}

static PROBE_RESOLVES: AtomicUsize = AtomicUsize::new(0);

struct ProbeCoder;

impl Coder<ProbeRow> for ProbeCoder {
    fn urn(&self) -> &'static str {
        URN_BYTES
    }
    fn encode(&self, _: &ProbeRow, _: &mut Vec<u8>, _: Context) -> Result<(), CoderError> {
        Ok(())
    }
    fn decode(&self, _: &mut &[u8], _: Context) -> Result<ProbeRow, CoderError> {
        Ok(ProbeRow(None))
    }
}

struct ProbeRow(Option<FieldMap>);

impl DefaultCoder for ProbeRow {
    type Coder = ProbeCoder;
    fn coder() -> Self::Coder {
        ProbeCoder
    }
    fn encode_element(&self, _: &mut Vec<u8>) -> Result<(), CoderError> {
        Ok(())
    }
    fn decode_element(_: &mut &[u8]) -> Result<Self, CoderError> {
        Ok(Self(None))
    }
    fn decode_in_context(
        _: &mut &[u8],
        _: Context,
        decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        Ok(Self(decode_cx.field_map.cloned()))
    }
    fn resolve_field_map(schema: &Schema) -> Result<Option<FieldMap>, SchemaError> {
        PROBE_RESOLVES.fetch_add(1, Ordering::Relaxed);
        if schema.num_fields() == 0 {
            return Err(SchemaError::FieldNotFound("id".into()));
        }
        Ok(Some(if schema.num_fields() == 1 {
            FieldMap::Same
        } else {
            FieldMap::ByName(Arc::from([Some(0)]))
        }))
    }
    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_BYTES, Vec::new())
    }
}

#[test]
fn field_map_cache_caches_hits_invalidates_on_switch_and_preserves_entry_on_error() {
    let schema_one = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .build()
            .expect("schema one"),
    );
    let schema_two = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .field("name", FieldType::string())
            .build()
            .expect("schema two"),
    );
    let schema_err = Arc::new(Schema::default());

    let mut cache = FieldMapCache::<ProbeRow>::new();
    // Debug must work without requiring T: Debug.
    assert!(format!("{cache:?}").contains("FieldMapCache"));

    let start = PROBE_RESOLVES.load(Ordering::Relaxed);
    assert_eq!(cache.get(Some(&schema_one)).unwrap(), Some(&FieldMap::Same));
    assert_eq!(PROBE_RESOLVES.load(Ordering::Relaxed), start + 1);
    // Repeated get and decode with the same Arc hit the cache without calling resolve_field_map.
    assert_eq!(cache.get(Some(&schema_one)).unwrap(), Some(&FieldMap::Same));
    assert_eq!(
        cache.decode(&[], Some(&schema_one), None).unwrap().0,
        Some(FieldMap::Same)
    );
    assert_eq!(PROBE_RESOLVES.load(Ordering::Relaxed), start + 1);

    // Resolution failure propagates without evicting the previously cached schema_one entry.
    assert!(matches!(
        cache.get(Some(&schema_err)),
        Err(SchemaError::FieldNotFound(_))
    ));
    assert_eq!(PROBE_RESOLVES.load(Ordering::Relaxed), start + 2);
    assert_eq!(cache.get(Some(&schema_one)).unwrap(), Some(&FieldMap::Same));
    assert_eq!(PROBE_RESOLVES.load(Ordering::Relaxed), start + 2);

    // Switching to a different Arc invalidates and forwards the new FieldMap.
    assert_eq!(
        cache.decode(&[], Some(&schema_two), None).unwrap().0,
        Some(FieldMap::ByName(Arc::from([Some(0)])))
    );
    assert_eq!(PROBE_RESOLVES.load(Ordering::Relaxed), start + 3);
}
