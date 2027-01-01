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

use std::cell::RefCell;
use std::io::ErrorKind;
use std::sync::Arc;

use beam_core::coders::{
    BeamIterable, Coder, CoderError, CoderRegistry, Context, DefaultCoder, FieldMapCache,
    LengthPrefixed, RowCoder, RowElementCoder, VarIntCoder, extract_row_schema,
};
use beam_core::internals::encoding_order;
use beam_core::pipeline::Pipeline;
use beam_core::schema::{
    Field, FieldType, FieldValue, Row, RowElement, Schema, SchemaOption, TypeInfo, TypedValue,
    URN_DECIMAL, URN_MILLIS_INSTANT,
};

use super::common::fn_reader;

#[test]
fn test_row_coder_all_primitive_types_roundtrip() {
    let schema = Arc::new(
        Schema::builder()
            .field("b", FieldType::byte())
            .field("i16", FieldType::int16())
            .field("i32", FieldType::int32())
            .field("i64", FieldType::int64())
            .field("f", FieldType::float())
            .field("d", FieldType::double())
            .field("s", FieldType::string())
            .field("bool", FieldType::boolean())
            .field("bytes", FieldType::bytes())
            .build()
            .expect("test schema"),
    );

    let row = Row::builder(Arc::clone(&schema))
        .with_value(12i8)
        .with_value(1000i16)
        .with_value(100_000i32)
        .with_value(10_000_000_000i64)
        .with_value(1.25f32)
        .with_value(42.5f64)
        .with_value("Apache Beam Rust")
        .with_value(true)
        .with_value(vec![0xDE, 0xAD, 0xBE, 0xEF])
        .build()
        .unwrap();

    // Built by hand from the row coder spec, not from the encoder under test.
    let mut golden = vec![
        0x09, // Field count.
        0x00, // Empty null bitmask.
        0x0C, // BYTE 12.
        0x03, 0xE8, // INT16 1000: fixed-width big-endian, not VarInt.
        0xA0, 0x8D, 0x06, // INT32 100_000 as VarInt.
        0x80, 0xC8, 0xAF, 0xA0, 0x25, // INT64 10_000_000_000 as VarInt.
        0x3F, 0xA0, 0x00, 0x00, // FLOAT 1.25 big-endian.
        0x40, 0x45, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, // DOUBLE 42.5 big-endian.
        0x10, // STRING length 16.
    ];
    golden.extend_from_slice(b"Apache Beam Rust");
    golden.extend_from_slice(&[
        0x01, // BOOLEAN true.
        0x04, 0xDE, 0xAD, 0xBE, 0xEF, // BYTES.
    ]);

    let mut buf = Vec::new();
    RowCoder::encode_row(&row, &mut buf).unwrap();
    assert_eq!(buf, golden);

    let decoded = RowCoder::decode_row(&schema, &mut golden.as_slice()).unwrap();
    assert_eq!(row, decoded);

    // Guard all 9 atomic wire widths in skip_row / skip_field_value.
    let mut with_tail = golden;
    with_tail.push(0xAA);
    let mut cursor = with_tail.as_slice();
    RowCoder::skip_row(&schema, &mut cursor).unwrap();
    assert_eq!(cursor, &[0xAA]);

    let coder = RowCoder::new(schema);
    let mut trait_buf = Vec::new();
    coder
        .encode(&row, &mut trait_buf, Context::WholeStream)
        .unwrap();
    let trait_decoded = coder
        .decode(&mut trait_buf.as_slice(), Context::WholeStream)
        .unwrap();
    assert_eq!(row, trait_decoded);
}

#[test]
fn test_row_coder_with_nulls() {
    let schema = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .nullable_field("opt_str", FieldType::string())
            .nullable_field("opt_num", FieldType::int32())
            .field("flag", FieldType::boolean())
            .build()
            .expect("test schema"),
    );

    let row = Row::builder(Arc::clone(&schema))
        .with_value(101i64)
        .with_null()
        .with_value(999i32)
        .with_value(false)
        .build()
        .unwrap();

    // Bit 1 of a one-byte bitmask marks opt_str null; its value is then omitted.
    let golden = [0x04, 0x01, 0x02, 0x65, 0xE7, 0x07, 0x00];

    let mut buf = Vec::new();
    RowCoder::encode_row(&row, &mut buf).unwrap();
    assert_eq!(buf, golden);

    let decoded = RowCoder::decode_row(&schema, &mut golden.as_slice()).unwrap();
    assert_eq!(decoded, row);
    assert_eq!(decoded.get_i64("id").unwrap(), Some(101));
    assert_eq!(decoded.get_string("opt_str").unwrap(), None);
    assert_eq!(decoded.get_i32("opt_num").unwrap(), Some(999));
    assert_eq!(decoded.get_bool("flag").unwrap(), Some(false));
}

#[test]
fn test_row_coder_nested_row_and_collections() {
    let address_schema = Schema::builder()
        .field("city", FieldType::string())
        .field("zip", FieldType::int32())
        .build()
        .expect("address schema");

    let person_schema = Arc::new(
        Schema::builder()
            .field("name", FieldType::string())
            .field("address", FieldType::row(address_schema.clone()))
            .field("tags", FieldType::array(FieldType::string()))
            .build()
            .expect("person schema"),
    );

    let address_row = Row::builder(Arc::new(address_schema))
        .with_value("Seattle")
        .with_value(98101i32)
        .build()
        .unwrap();

    let person_row = Row::builder(Arc::clone(&person_schema))
        .with_value("Alice")
        .with_value(address_row)
        .with_value(FieldValue::Array(vec![
            Some(FieldValue::String("developer".into())),
            Some(FieldValue::String("beam".into())),
        ]))
        .build()
        .unwrap();

    let mut buf = Vec::new();
    RowCoder::encode_row(&person_row, &mut buf).unwrap();

    let decoded = RowCoder::decode_row(&person_schema, &mut buf.as_slice()).unwrap();
    assert_eq!(person_row, decoded);

    let addr = decoded.get_row("address").unwrap().unwrap();
    assert_eq!(addr.get_string("city").unwrap(), Some("Seattle"));
    assert_eq!(addr.get_i32("zip").unwrap(), Some(98101));
}

#[test]
fn test_row_decode_with_schema_and_without() {
    use beam_core::coders::DefaultCoder;

    let schema = Arc::new(
        Schema::builder()
            .field("title", FieldType::string())
            .field("views", FieldType::int64())
            .build()
            .expect("test schema"),
    );

    let row = Row::builder(Arc::clone(&schema))
        .with_value("Rust")
        .with_value(42i64)
        .build()
        .unwrap();

    let bytes = row.encode().unwrap();

    // Without active schema, decoding Row directly fails with clear error
    let no_schema = |r: Result<Row, CoderError>| {
        matches!(r, Err(CoderError::Format(msg)) if msg == "Row cannot be decoded without a Schema; \
                  use decode_in_context or RowCoder::new(schema)")
    };
    assert!(no_schema(Row::decode(&bytes)));
    assert!(no_schema(Row::decode_in_context(
        &mut bytes.as_slice(),
        Context::Nested,
        &beam_core::coders::DecodeContext::new()
    )));
    assert!(matches!(
        RowCoder::default().decode(&mut bytes.as_slice(), Context::Nested),
        Err(CoderError::Format(msg)) if msg == "Cannot decode Row without an associated Schema in RowCoder"
    ));

    // With explicit schema, decoding succeeds
    let schema_cx = beam_core::coders::DecodeContext::new().with_schema(&schema);
    let decoded =
        Row::decode_in_context(&mut bytes.as_slice(), Context::Nested, &schema_cx).unwrap();
    assert_eq!(row, decoded);
    assert_eq!(decoded.get_string("title").unwrap(), Some("Rust"));
    assert_eq!(decoded.get_i64("views").unwrap(), Some(42));

    // The coder reports the schema it was built with, and none by default.
    assert_eq!(RowCoder::new(Arc::clone(&schema)).schema(), Some(&schema));
    assert_eq!(RowCoder::default().schema(), None);

    // A list of rows hands the schema down to every element.
    let rows = vec![row.clone(), row];
    let list_bytes = rows.encode().unwrap();
    assert_eq!(
        Vec::<Row>::decode_in_context(&mut list_bytes.as_slice(), Context::Nested, &schema_cx)
            .unwrap(),
        rows
    );
}

fn two_field_schema() -> Arc<Schema> {
    Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .nullable_field("name", FieldType::string())
            .build()
            .expect("two field schema"),
    )
}

#[test]
fn a_field_count_that_disagrees_with_the_schema_is_rejected() {
    // Three fields on the wire for a two-field schema.
    let err = RowCoder::decode_row(
        &two_field_schema(),
        &mut [0x03, 0x00, 0x01, 0x00, 0x00].as_slice(),
    )
    .expect_err("count mismatch");
    assert!(
        matches!(&err, CoderError::Format(msg) if msg == "Row field count mismatch: expected 2, got 3"),
        "{err:?}"
    );
}

#[test]
fn a_truncated_row_is_an_eof_error() {
    let schema = two_field_schema();
    let coder = RowCoder::new(Arc::clone(&schema));
    // Every strict prefix of a valid encoding (with and without a null bitmask) must return EOF.
    for full in [
        &[0x02u8, 0x00, 0x2A, 0x02, b'h', b'i'][..],
        &[0x02u8, 0x01, 0x02, 0x2A][..],
    ] {
        assert!(RowCoder::decode_row(&schema, &mut &full[..]).is_ok());
        assert!(coder.decode(&mut &full[..], Context::Nested).is_ok());
        for cut in 0..full.len() {
            let err = RowCoder::decode_row(&schema, &mut &full[..cut])
                .expect_err("a truncated row must not decode");
            assert!(
                matches!(&err, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof),
                "cut at {cut}: {err:?}"
            );
            let plan_err = coder
                .decode(&mut &full[..cut], Context::Nested)
                .expect_err("a truncated row must not decode via plan");
            assert!(
                matches!(&plan_err, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof),
                "cut at {cut}: {plan_err:?}"
            );
            let skip_err = RowCoder::skip_row(&schema, &mut &full[..cut])
                .expect_err("a truncated row must not skip");
            assert_eq!(skip_err.kind(), ErrorKind::UnexpectedEof, "cut at {cut}");
        }
    }
}

#[test]
fn a_bitmask_shorter_than_the_field_count_leaves_the_rest_non_null() {
    // Nine fields need two bitmask bytes, but a writer can omit trailing zero bytes.
    // Absent bits are treated as 0 (non-null).
    let schema = Arc::new(
        Schema::new(
            (0..9)
                .map(|i| Field::nullable(format!("f{i}"), FieldType::int32()))
                .collect(),
        )
        .expect("nine field schema"),
    );
    let mut wire = vec![0x09, 0x01, 0x01]; // one bitmask byte: field 0 is null
    wire.extend(1..=8u8); // fields 1..=8, including field 8 beyond the bitmask
    let row = RowCoder::decode_row(&schema, &mut wire.as_slice()).expect("short bitmask");
    let coder = RowCoder::new(Arc::clone(&schema));
    let plan_row = coder
        .decode(&mut wire.as_slice(), Context::Nested)
        .expect("short bitmask via plan");

    let mut expected = vec![None];
    expected.extend((1..=8).map(|v| Some(FieldValue::Int32(v))));
    assert_eq!(row.values(), expected.as_slice());
    assert_eq!(plan_row.values(), expected.as_slice());

    wire.push(0xAA);
    let mut cursor = wire.as_slice();
    RowCoder::skip_row(&schema, &mut cursor).expect("skip short bitmask");
    assert_eq!(cursor, &[0xAA]);
}

/// `BeamIterable` and `LengthPrefixed` pass the schema to the rows they hold, and register
/// the coder of the row value with its schema.
#[test]
fn row_wrappers_decode_and_register_with_the_row_schema() {
    let schema = Arc::new(
        Schema::builder()
            .field("n", FieldType::int64())
            .build()
            .expect("test schema"),
    );
    let row = Row::new(Arc::clone(&schema), vec![Some(FieldValue::Int64(7))]).unwrap();

    let schema_cx = beam_core::coders::DecodeContext::new().with_schema(&schema);
    let iterable = BeamIterable::from_vec(vec![row.clone()]);
    let bytes = iterable.encode().unwrap();
    assert!(BeamIterable::<Row>::decode(&bytes).is_err());
    let decoded =
        BeamIterable::<Row>::decode_in_context(&mut bytes.as_slice(), Context::Nested, &schema_cx)
            .unwrap();
    assert_eq!(decoded.into_vec().unwrap(), vec![row.clone()]);

    let prefixed = LengthPrefixed(row.clone());
    let bytes = prefixed.encode().unwrap();
    let decoded = LengthPrefixed::<Row>::decode_in_context(
        &mut bytes.as_slice(),
        Context::Nested,
        &schema_cx,
    )
    .unwrap();
    assert_eq!(decoded.0, row);

    let p = Pipeline::new();
    let coders = |id: &str| {
        let proto = p.to_proto();
        extract_row_schema(id, &proto.components.unwrap_or_default().coders)
    };
    let iterable_id = BeamIterable::from_vec(vec![row]).register_value_coder(&p);
    assert_eq!(coders(&iterable_id).as_deref(), Some(schema.as_ref()));
    let prefixed_id = prefixed.register_value_coder(&p);
    assert_eq!(coders(&prefixed_id).as_deref(), Some(schema.as_ref()));
}

#[derive(Debug, PartialEq, beam_core::schema::BeamRow)]
#[beam(crate = "beam_core")]
struct ChunkedRow {
    items: Vec<i64>,
    nullable_items: Vec<Option<String>>,
    tail: i64,
}

#[derive(Debug, PartialEq, beam_core::schema::BeamRow)]
#[beam(crate = "beam_core")]
struct TailOnly {
    tail: i64,
}

fn encode_chunked_row(
    item_chunks: &[&[i64]],
    nullable_chunks: &[&[Option<&str>]],
    tail: i64,
) -> Vec<u8> {
    let mut wire = vec![0x03, 0x00]; // 3 fields, empty null bitmask.

    wire.extend_from_slice(&(-1i32).to_be_bytes());
    for chunk in item_chunks {
        VarIntCoder::encode_varint_to_vec(chunk.len() as i64, &mut wire);
        for &value in *chunk {
            VarIntCoder::encode_varint_to_vec(value, &mut wire);
        }
    }
    VarIntCoder::encode_varint_to_vec(0, &mut wire);

    wire.extend_from_slice(&(-1i32).to_be_bytes());
    for chunk in nullable_chunks {
        VarIntCoder::encode_varint_to_vec(chunk.len() as i64, &mut wire);
        for value in *chunk {
            match value {
                Some(text) => {
                    wire.push(1);
                    VarIntCoder::encode_varint_to_vec(text.len() as i64, &mut wire);
                    wire.extend_from_slice(text.as_bytes());
                }
                None => wire.push(0),
            }
        }
    }
    VarIntCoder::encode_varint_to_vec(0, &mut wire);

    VarIntCoder::encode_varint_to_vec(tail, &mut wire);
    wire
}

#[test]
fn chunked_iterables_decode_and_skip_in_rows_and_derived_structs() {
    let nullable_str = FieldType::string().with_nullable(true);
    let array_schema = Arc::new(
        Schema::builder()
            .field("items", FieldType::array(FieldType::int64()))
            .field("nullable_items", FieldType::array(nullable_str.clone()))
            .field("tail", FieldType::int64())
            .build()
            .expect("array schema"),
    );
    let iterable_schema = Arc::new(
        Schema::builder()
            .field(
                "items",
                FieldType::new(TypeInfo::Iterable(Box::new(FieldType::int64())), false),
            )
            .field(
                "nullable_items",
                FieldType::new(TypeInfo::Iterable(Box::new(nullable_str)), false),
            )
            .field("tail", FieldType::int64())
            .build()
            .expect("iterable schema"),
    );

    let wire = encode_chunked_row(
        &[&[10, 20], &[30]],
        &[&[Some("a"), None], &[Some("bc")]],
        99,
    );
    let expected_items = FieldValue::Array(vec![
        Some(FieldValue::Int64(10)),
        Some(FieldValue::Int64(20)),
        Some(FieldValue::Int64(30)),
    ]);
    let expected_nullable = FieldValue::Array(vec![
        Some(FieldValue::String("a".to_string())),
        None,
        Some(FieldValue::String("bc".to_string())),
    ]);

    for schema in [&array_schema, &iterable_schema] {
        let mut cursor = wire.as_slice();
        let row = RowCoder::decode_row(schema, &mut cursor).expect("chunked row decodes");
        assert!(cursor.is_empty());
        assert_eq!(
            row.get_value("items").unwrap().as_ref(),
            Some(&expected_items)
        );
        assert_eq!(
            row.get_value("nullable_items").unwrap().as_ref(),
            Some(&expected_nullable)
        );
        assert_eq!(row.get_i64("tail").unwrap(), Some(99));

        let mut with_sentinel = wire.clone();
        with_sentinel.push(0xEE);
        let mut skip_cursor = with_sentinel.as_slice();
        RowCoder::skip_row(schema, &mut skip_cursor).expect("chunked row skips");
        assert_eq!(skip_cursor, &[0xEE]);
    }

    let mut cursor = wire.as_slice();
    let decoded = ChunkedRow::decode_element(&mut cursor).expect("derived struct decodes");
    assert!(cursor.is_empty());
    assert_eq!(
        decoded,
        ChunkedRow {
            items: vec![10, 20, 30],
            nullable_items: vec![Some("a".to_string()), None, Some("bc".to_string())],
            tail: 99,
        }
    );

    let mut cache = FieldMapCache::new();
    let mapped: TailOnly = cache
        .decode(&wire, Some(&array_schema), None)
        .expect("mapped decode skips chunked arrays");
    assert_eq!(mapped, TailOnly { tail: 99 });

    // Empty chunked iterables (-1 followed immediately by 0) decode and skip cleanly.
    let empty_wire = encode_chunked_row(&[], &[], 7);
    let empty_row =
        RowCoder::decode_row(&array_schema, &mut empty_wire.as_slice()).expect("empty chunked row");
    assert_eq!(
        empty_row.get_value("items").unwrap().as_ref(),
        Some(&FieldValue::Array(Vec::new()))
    );
    assert_eq!(
        empty_row.get_value("nullable_items").unwrap().as_ref(),
        Some(&FieldValue::Array(Vec::new()))
    );
    assert_eq!(empty_row.get_i64("tail").unwrap(), Some(7));
    assert_eq!(
        ChunkedRow::decode(&empty_wire).expect("empty chunked struct"),
        ChunkedRow {
            items: Vec::new(),
            nullable_items: Vec::new(),
            tail: 7,
        }
    );
    let mut skip_empty = empty_wire.as_slice();
    RowCoder::skip_row(&array_schema, &mut skip_empty).expect("empty chunked skips");
    assert!(skip_empty.is_empty());
}

#[test]
fn a_by_name_decode_skips_writer_rows_arrays_and_maps() {
    let point = Arc::new(
        Schema::builder()
            .field("x", FieldType::int32())
            .nullable_field("label", FieldType::string())
            .build()
            .expect("point schema"),
    );
    let writer = Arc::new(
        Schema::builder()
            .field("point", FieldType::row(Arc::clone(&point)))
            .field(
                "points",
                FieldType::array(FieldType::row(Arc::clone(&point)).with_nullable(true)),
            )
            .field(
                "scores",
                FieldType::map(
                    FieldType::string(),
                    FieldType::array(FieldType::int64()).with_nullable(true),
                ),
            )
            .nullable_field("absent", FieldType::row(Arc::clone(&point)))
            .field("tail", FieldType::int64())
            .build()
            .expect("writer schema"),
    );
    let point_row = |x: i32, label: Option<&str>| {
        let values = vec![
            Some(FieldValue::Int32(x)),
            label.map(|l| FieldValue::String(l.to_string())),
        ];
        Some(FieldValue::Row(
            Row::new(Arc::clone(&point), values).unwrap(),
        ))
    };
    let scores = vec![
        (
            FieldValue::String("k".to_string()),
            Some(FieldValue::Array(vec![
                Some(FieldValue::Int64(4)),
                Some(FieldValue::Int64(5)),
            ])),
        ),
        (FieldValue::String("none".to_string()), None),
    ];
    let row = Row::new(
        Arc::clone(&writer),
        vec![
            point_row(1, Some("a")),
            Some(FieldValue::Array(vec![
                point_row(2, None),
                None,
                point_row(3, Some("c")),
            ])),
            Some(FieldValue::Map(scores)),
            None,
            Some(FieldValue::Int64(99)),
        ],
    )
    .unwrap();
    let mut wire = Vec::new();
    RowCoder::encode_row(&row, &mut wire).unwrap();

    let mut cursor = wire.as_slice();
    RowCoder::skip_row(&writer, &mut cursor).expect("row skips");
    assert!(cursor.is_empty());

    let mut cache = FieldMapCache::new();
    let mapped: TailOnly = cache
        .decode(&wire, Some(&writer), None)
        .expect("mapped decode skips the nested fields");
    assert_eq!(mapped, TailOnly { tail: 99 });
}

#[test]
fn row_element_keeps_bytes_when_trailing_and_decodes_when_nested() {
    let schema = Arc::new(Schema::new(vec![Field::new("name", FieldType::string())]).unwrap());
    let vals = vec![Some(FieldValue::String("a".into()))];
    let row = Row::new(Arc::clone(&schema), vals).unwrap();
    let bytes = row.to_row_bytes().unwrap();
    let enc = || RowElement::Encoded(bytes.clone());
    let dec = || RowElement::Row(row.clone());

    // Trailing RowElement keeps raw bytes; into_row decodes and rejects trailing bytes.
    let wire = (b"k".to_vec(), enc()).encode().unwrap();
    let mut kv_cache = FieldMapCache::<(Vec<u8>, RowElement)>::new();
    let (key, elem) = kv_cache.decode(&wire, None, None).unwrap();
    assert_eq!((key, elem.clone()), (b"k".to_vec(), enc()));
    assert_eq!(elem.into_row(&schema).unwrap(), row);
    assert_eq!(dec().into_row(&schema).unwrap(), row);
    assert_eq!(dec().encode().unwrap(), bytes);
    let (ec, mut out, mut s) = (
        RowElementCoder::new(Arc::clone(&schema)),
        Vec::new(),
        bytes.as_slice(),
    );
    ec.encode(&enc(), &mut out, Context::Nested).unwrap();
    assert_eq!(
        (out, ec.decode(&mut s, Context::WholeStream).unwrap()),
        (bytes.clone(), enc())
    );
    struct LastPayload(RefCell<Vec<u8>>);
    impl CoderRegistry for LastPayload {
        fn register_coder_with_payload(&self, _: &str, _: Vec<String>, p: Vec<u8>) -> String {
            *self.0.borrow_mut() = p;
            "c0".into()
        }
    }
    let reg = LastPayload(RefCell::default());
    dec().register_value_coder(&reg);
    let non_empty = !reg.0.borrow().is_empty();
    enc().register_value_coder(&reg);
    assert!(non_empty && reg.0.borrow().is_empty());
    let bad = RowElement::Encoded([&bytes[..], &[0xFF]].concat());
    assert!(matches!(bad.into_row(&schema), Err(CoderError::Format(_))));

    // Non-trailing RowElement in KV, tuple, Vec, and state-backed BeamIterable decodes to Row.
    fn rt<T: DefaultCoder>(val: &T, s: &Arc<Schema>) -> T {
        let mut c = FieldMapCache::<T>::new();
        c.decode(&val.encode().unwrap(), Some(s), None).unwrap()
    }
    assert_eq!(rt(&(enc(), b"t".to_vec()), &schema), (dec(), b"t".to_vec()));
    assert_eq!(rt(&(enc(), 7_i64, 9_i64), &schema), (dec(), 7_i64, 9_i64));
    assert_eq!(rt(&vec![enc(), enc()], &schema), vec![dec(), dec()]);

    let state_wire = [
        &[0xff, 0xff, 0xff, 0xff, 1][..],
        &bytes,
        &[0xff; 9],
        &[1, 1, 9],
    ]
    .concat();
    let reader = fn_reader(move |_| Ok(Box::new(std::iter::once(Ok(bytes.clone())))));
    let mut ic = FieldMapCache::<BeamIterable<RowElement>>::new();
    let iter = ic
        .decode(&state_wire, Some(&schema), Some(&reader))
        .unwrap();
    let collected: Vec<RowElement> = iter.into_iter().map(Result::unwrap).collect();
    assert_eq!(collected, vec![dec(), dec()]);
}

#[test]
fn row_int32_uses_unsigned_32_bit_varint() {
    let schema = Arc::new(
        Schema::builder()
            .field("n", FieldType::int32())
            .build()
            .expect("test schema"),
    );
    for (value, expected_varint) in [
        (-1i32, &[0xFFu8, 0xFF, 0xFF, 0xFF, 0x0F][..]),
        (i32::MIN, &[0x80u8, 0x80, 0x80, 0x80, 0x08][..]),
        (0, &[0x00u8][..]),
        (9001, &[0xA9u8, 0x46][..]),
        (i32::MAX, &[0xFFu8, 0xFF, 0xFF, 0xFF, 0x07][..]),
    ] {
        let row = Row::builder(Arc::clone(&schema))
            .with_value(value)
            .build()
            .unwrap();
        let mut wire = Vec::new();
        RowCoder::encode_row(&row, &mut wire).unwrap();
        // Header: 1 field (0x01), 0 null-bitmap bytes (0x00), then the INT32 varint.
        assert_eq!(&wire[..2], &[0x01, 0x00]);
        assert_eq!(&wire[2..], expected_varint);
        let decoded = RowCoder::decode_row(&schema, &mut wire.as_slice()).unwrap();
        assert_eq!(decoded.get_i32("n").unwrap(), Some(value));
    }
}

#[test]
fn millis_instant_uses_sign_flipped_big_endian_bytes_and_row_coder_eq_checks_schema() {
    let schema = Arc::new(
        Schema::builder()
            .field(
                "at",
                FieldType::logical(URN_MILLIS_INSTANT, Vec::new(), FieldType::int64()),
            )
            .build()
            .expect("test schema"),
    );
    // Epoch 0 => 0x8000_0000_0000_0000; -1ms => 0x7FFF_FFFF_FFFF_FFFF.
    for (millis, expected) in [
        (0i64, [0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]),
        (-1i64, [0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]),
    ] {
        let row = Row::builder(Arc::clone(&schema))
            .with_value(millis)
            .build()
            .unwrap();
        let wire = row.to_row_bytes().unwrap();
        assert_eq!(&wire[..2], &[0x01, 0x00]);
        assert_eq!(&wire[2..], &expected);
        assert_eq!(Row::from_row_bytes(&schema, &wire).unwrap(), row);
    }

    let equal_schema = Arc::new((*schema).clone());
    let coder = RowCoder::new(Arc::clone(&schema));
    assert_eq!(coder, RowCoder::new(Arc::clone(&schema)));
    assert_eq!(coder, RowCoder::new(equal_schema));
    assert_ne!(coder, RowCoder::new(two_field_schema()));
    assert_ne!(coder, RowCoder::default());
    assert_eq!(RowCoder::default(), RowCoder::default());
}

#[test]
fn decode_plan_and_skip_reject_malformed_row_wire_bytes_symmetrically() {
    let bool_schema = Arc::new(
        Schema::builder()
            .field("b", FieldType::boolean())
            .build()
            .expect("bool schema"),
    );
    let int32_schema = Arc::new(
        Schema::builder()
            .field("n", FieldType::int32())
            .build()
            .expect("int32 schema"),
    );
    let arr_schema = Arc::new(
        Schema::builder()
            .field("xs", FieldType::array(FieldType::int32()))
            .build()
            .expect("arr schema"),
    );
    let reordered_schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()).with_encoding_position(1),
            Field::nullable("name", FieldType::string()).with_encoding_position(0),
        ])
        .expect("reordered schema"),
    );
    let nullable_arr_schema = Arc::new(
        Schema::builder()
            .field(
                "xs",
                FieldType::array(FieldType::int32().with_nullable(true)),
            )
            .build()
            .expect("nullable arr schema"),
    );
    let map_schema = Arc::new(
        Schema::builder()
            .field(
                "m",
                FieldType::map(FieldType::string(), FieldType::int32().with_nullable(true)),
            )
            .build()
            .expect("map schema"),
    );
    let cases: [(&str, Arc<Schema>, Vec<u8>); 10] = [
        // Bitmask length 2 exceeds 1-byte max for 2 fields.
        (
            "oversized bitmask",
            two_field_schema(),
            vec![0x02, 0x02, 0, 0],
        ),
        // Huge varint bitmask must fail with Format/InvalidData, not EOF.
        (
            "hostile bitmask",
            two_field_schema(),
            vec![0x02, 0xFF, 0xFF, 0xFF, 0x0F],
        ),
        // Non-nullable field 0 marked null in bitmask (in-order).
        (
            "null non-nullable in-order",
            two_field_schema(),
            vec![0x02, 0x01, 0x01, 0x01, b'a'],
        ),
        // Non-nullable field at wire position 1 marked null in bitmask (reordered).
        (
            "null non-nullable reordered",
            reordered_schema,
            vec![0x02, 0x01, 0x02, 0x01, b'a'],
        ),
        // Boolean byte 2 is invalid.
        ("invalid bool", bool_schema, vec![0x01, 0x00, 0x02]),
        // Int32 varint > u32::MAX (1 << 32).
        (
            "int32 overflow",
            int32_schema,
            vec![0x01, 0x00, 0x80, 0x80, 0x80, 0x80, 0x10],
        ),
        // Row array with state-backed continuation marker (-1 count, -1 varint, truncated token).
        (
            "row array continuation",
            Arc::clone(&arr_schema),
            vec![
                0x01, 0x00, // 1 field, no nulls
                0xFF, 0xFF, 0xFF, 0xFF, // -1 chunked iterable count
                0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
                0x01, // -1 varint marker
                0x05, // truncated token length
            ],
        ),
        // Negative map entry count (-1).
        (
            "negative map count",
            Arc::clone(&map_schema),
            vec![0x01, 0x00, 0xFF, 0xFF, 0xFF, 0xFF],
        ),
        // Invalid presence byte (2) in nullable array element.
        (
            "invalid array presence",
            nullable_arr_schema,
            vec![0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02],
        ),
        // Invalid presence byte (2) in nullable map value.
        (
            "invalid map value presence",
            Arc::clone(&map_schema),
            vec![0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, b'k', 0x02],
        ),
    ];
    for (label, schema, wire) in cases {
        let coder = RowCoder::new(Arc::clone(&schema));
        let dec = RowCoder::decode_row(&schema, &mut wire.as_slice()).expect_err(label);
        let plan = coder
            .decode(&mut wire.as_slice(), Context::Nested)
            .expect_err(label);
        let skip = RowCoder::skip_row(&schema, &mut wire.as_slice()).expect_err(label);
        assert!(
            !matches!(dec, CoderError::Io(_)) && !matches!(plan, CoderError::Io(_)),
            "{label}: dec={dec:?}, plan={plan:?}"
        );
        assert_eq!(skip.kind(), ErrorKind::InvalidData, "{label}: {skip:?}");
    }

    // Hostile map count (i32::MAX) on truncated bytes must fail with EOF, never OOM.
    let huge_map = [0x01, 0x00, 0x7F, 0xFF, 0xFF, 0xFF];
    let map_coder = RowCoder::new(Arc::clone(&map_schema));
    assert!(matches!(
        RowCoder::decode_row(&map_schema, &mut huge_map.as_slice()),
        Err(CoderError::Io(io)) if io.kind() == ErrorKind::UnexpectedEof
    ));
    assert!(matches!(
        map_coder.decode(&mut huge_map.as_slice(), Context::Nested),
        Err(CoderError::Io(io)) if io.kind() == ErrorKind::UnexpectedEof
    ));
    assert_eq!(
        RowCoder::skip_row(&map_schema, &mut huge_map.as_slice())
            .unwrap_err()
            .kind(),
        ErrorKind::UnexpectedEof
    );

    // Chunked inline row array (-1 count, chunk of 1, chunk of 1, 0 terminator) decodes and skips.
    let chunked = [
        0x01, 0x00, // 1 field, no nulls
        0xFF, 0xFF, 0xFF, 0xFF, // chunked iterable
        0x01, 0x07, // chunk len 1: value 7
        0x01, 0x09, // chunk len 1: value 9
        0x00, // end of iterable
    ];
    let decoded = RowCoder::decode_row(&arr_schema, &mut chunked.as_slice()).unwrap();
    assert_eq!(
        decoded.get_array("xs").unwrap(),
        Some(&[Some(FieldValue::Int32(7)), Some(FieldValue::Int32(9))][..])
    );
    let mut cursor = chunked.as_slice();
    RowCoder::skip_row(&arr_schema, &mut cursor).unwrap();
    assert!(cursor.is_empty());
}

#[test]
fn nullable_map_keys_honor_presence_bytes_and_reject_null_keys_on_decode() {
    let schema = Arc::new(
        Schema::builder()
            .field(
                "m",
                FieldType::map(FieldType::string().with_nullable(true), FieldType::int64()),
            )
            .build()
            .expect("map schema"),
    );
    let row = Row::builder(Arc::clone(&schema))
        .with_value(FieldValue::Map(vec![(
            FieldValue::String("k".into()),
            Some(FieldValue::Int64(5)),
        )]))
        .build()
        .unwrap();
    // 1 field, 0 mask, count=1 (4B BE), key present (0x01), string "k", value 5.
    let expected = [0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x01, b'k', 0x05];
    let wire = row.to_row_bytes().unwrap();
    assert_eq!(wire, expected);
    assert_eq!(Row::from_row_bytes(&schema, &wire).unwrap(), row);
    let coder = RowCoder::new(Arc::clone(&schema));
    assert_eq!(
        coder.decode(&mut wire.as_slice(), Context::Nested).unwrap(),
        row
    );

    // A wire stream with a null key (0x00) is skipped cleanly but rejected on decode.
    let null_key_wire = [0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x05];
    assert!(matches!(
        RowCoder::decode_row(&schema, &mut null_key_wire.as_slice()),
        Err(CoderError::Format(_))
    ));
    assert!(matches!(
        coder.decode(&mut null_key_wire.as_slice(), Context::Nested),
        Err(CoderError::Format(_))
    ));
    let mut cursor = null_key_wire.as_slice();
    RowCoder::skip_row(&schema, &mut cursor).unwrap();
    assert!(cursor.is_empty());
}

#[test]
fn encode_rejects_malformed_decimal_bytes() {
    let dec_schema = Arc::new(
        Schema::builder()
            .field(
                "d",
                FieldType::logical(URN_DECIMAL, Vec::new(), FieldType::bytes()),
            )
            .build()
            .expect("decimal schema"),
    );
    let dec_coder = RowCoder::new(Arc::clone(&dec_schema));
    for bad in [
        vec![],                       // empty
        vec![0x02, 0x03, 0x01],       // truncated unscaled bytes
        vec![0x02, 0x01, 0x01, 0xFF], // trailing byte
    ] {
        let row = Row::new(Arc::clone(&dec_schema), vec![Some(FieldValue::Bytes(bad))]).unwrap();
        assert!(matches!(
            RowCoder::encode_row(&row, &mut Vec::new()),
            Err(CoderError::Format(_))
        ));
        assert!(matches!(
            dec_coder.encode(&row, &mut Vec::new(), Context::Nested),
            Err(CoderError::Format(_))
        ));
    }
}

#[test]
fn unsupported_schema_options_and_invalid_encoding_positions_are_rejected() {
    // Identity encoding positions return Ok(None) so fast in-order paths stay active.
    let identity = Schema::new(vec![
        Field::new("a", FieldType::int32()).with_encoding_position(0),
        Field::new("b", FieldType::string()).with_encoding_position(1),
    ])
    .expect("identity schema");
    assert_eq!(encoding_order(&identity).unwrap(), None);
    let swapped = Schema::new(vec![
        Field::new("a", FieldType::int32()).with_encoding_position(1),
        Field::new("b", FieldType::string()).with_encoding_position(0),
    ])
    .expect("swapped schema");
    assert_eq!(encoding_order(&swapped).unwrap(), Some(vec![1, 0]));
    let dup = Schema::new(vec![
        Field::new("a", FieldType::int32()).with_encoding_position(0),
        Field::new("b", FieldType::int32()).with_encoding_position(0),
    ])
    .expect("dup position schema");
    assert!(matches!(encoding_order(&dup), Err(CoderError::Format(_))));

    let static_opt = |enabled: bool| {
        SchemaOption::new(
            "beam:option:row:static_encoding",
            TypedValue::new(FieldType::boolean(), Some(FieldValue::Boolean(enabled))).unwrap(),
        )
    };
    let disabled = Arc::new(
        Schema::builder()
            .field("a", FieldType::int32())
            .option(static_opt(false))
            .build()
            .expect("disabled option schema"),
    );
    let ok_row = Row::builder(Arc::clone(&disabled))
        .with_value(1i32)
        .build()
        .unwrap();
    assert_eq!(
        Row::from_row_bytes(&disabled, &ok_row.to_row_bytes().unwrap()).unwrap(),
        ok_row
    );

    let invalid_schemas = [
        Arc::new(
            Schema::builder()
                .field("a", FieldType::int32())
                .option(static_opt(true))
                .build()
                .expect("static encoding schema"),
        ),
        Arc::new(
            Schema::new(vec![
                Field::new("a", FieldType::int32()).with_encoding_position(0),
                Field::new("b", FieldType::int32()).with_encoding_position(0),
            ])
            .expect("dup position schema"),
        ),
        Arc::new(
            Schema::new(vec![
                Field::new("a", FieldType::int32()).with_encoding_position(-1),
            ])
            .expect("negative position schema"),
        ),
        Arc::new(
            Schema::new(vec![
                Field::new("a", FieldType::int32()).with_encoding_position(2),
            ])
            .expect("out of bounds position schema"),
        ),
        Arc::new({
            let mut schema = Schema::new(vec![Field::new("a", FieldType::int32())])
                .expect("missing position schema");
            schema.encoding_positions_set = true;
            schema
        }),
        Arc::new(
            Schema::builder()
                .field(
                    "a",
                    FieldType::logical(
                        "custom:nullable_repr",
                        Vec::new(),
                        FieldType::int32().with_nullable(true),
                    ),
                )
                .build()
                .expect("nullable logical repr schema"),
        ),
    ];
    for schema in invalid_schemas {
        let row = Row::new(
            Arc::clone(&schema),
            vec![Some(FieldValue::Int32(1)); schema.num_fields()],
        )
        .unwrap();
        let coder = RowCoder::new(Arc::clone(&schema));
        let wire = [schema.num_fields() as u8, 0x00, 0x01, 0x01];
        assert!(matches!(
            RowCoder::encode_row(&row, &mut Vec::new()),
            Err(CoderError::Format(_))
        ));
        assert!(matches!(
            coder.encode(&row, &mut Vec::new(), Context::Nested),
            Err(CoderError::Format(_))
        ));
        assert!(matches!(
            RowCoder::decode_row(&schema, &mut wire.as_slice()),
            Err(CoderError::Format(_))
        ));
        assert!(matches!(
            coder.decode(&mut wire.as_slice(), Context::Nested),
            Err(CoderError::Format(_))
        ));
        assert_eq!(
            RowCoder::skip_row(&schema, &mut wire.as_slice())
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }

    // Nullable decimal and millis_instant representations fail with Format; mismatched
    // non-nullable representations fall back to their representation codec without panicking.
    for (urn, repr, val) in [
        (
            URN_DECIMAL,
            FieldType::bytes().with_nullable(true),
            FieldValue::Bytes(vec![0, 1, 0]),
        ),
        (
            URN_MILLIS_INSTANT,
            FieldType::int64().with_nullable(true),
            FieldValue::Int64(0),
        ),
    ] {
        let s = Arc::new(
            Schema::builder()
                .field("a", FieldType::logical(urn, vec![], repr))
                .build()
                .unwrap(),
        );
        let row = Row::new(Arc::clone(&s), vec![Some(val)]).unwrap();
        assert!(matches!(
            RowCoder::encode_row(&row, &mut Vec::new()),
            Err(CoderError::Format(_))
        ));
        assert!(matches!(
            RowCoder::decode_row(&s, &mut &[1u8, 0, 0][..]),
            Err(CoderError::Format(_))
        ));
    }
    for urn in [URN_DECIMAL, URN_MILLIS_INSTANT] {
        let s = Arc::new(
            Schema::builder()
                .field("a", FieldType::logical(urn, vec![], FieldType::string()))
                .build()
                .unwrap(),
        );
        let row = Row::new(Arc::clone(&s), vec![Some(FieldValue::String("ok".into()))]).unwrap();
        let bytes = row.to_row_bytes().unwrap();
        assert_eq!(
            RowCoder::decode_row(&s, &mut bytes.as_slice()).unwrap(),
            row
        );
    }
}

#[test]
fn invalid_nullable_array_presence_byte_returns_format_error() {
    let schema = Arc::new(
        Schema::builder()
            .field(
                "items",
                FieldType::array(FieldType::int64().with_nullable(true)),
            )
            .build()
            .expect("test schema"),
    );
    // Header (1 field, 0 null-bitmap bytes), array count = 1 (BE i32), invalid presence byte 2.
    let wire = [0x01u8, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02];
    let err = RowCoder::decode_row(&schema, &mut wire.as_slice()).unwrap_err();
    assert!(
        matches!(err, CoderError::Format(ref msg) if msg.contains("Invalid nullable presence byte: 2")),
        "expected CoderError::Format, got {err:?}"
    );
}
