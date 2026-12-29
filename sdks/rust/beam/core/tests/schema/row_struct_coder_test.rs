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

//! Tests for `RowStructCoder`, `BeamRow`/`BeamField` codecs, `FieldMap`, and `FieldMapCache`.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::sync::Arc;

use beam_core::coders::{
    Coder, CoderError, CoderRegistry, Context, DefaultCoder, FieldMap, FieldMapCache,
    RowStructCoder, skip_coder_value,
};
use beam_core::schema::derive_support::decode_mapped_fields;
use beam_core::schema::{
    BeamEnum, BeamField, BeamRow, Field, FieldType as Ft, FieldValue as Fv, Row, RowElement,
    Schema, SchemaError, SchemaOption, TypedValue,
};
use beam_model::pipeline::{Coder as ProtoCoder, FunctionSpec};
use bytes::Bytes;

use super::common::{iterable, logical, single_field};

#[derive(Clone, Debug, PartialEq, BeamRow)]
#[beam(crate = "beam_core")]
struct Reader {
    id: i64,
    name: String,
    note: Option<String>,
}

/// `R` is also the name of a generic parameter of a `DefaultCoder` method.
#[derive(Clone, Debug, PartialEq, BeamRow)]
#[beam(crate = "beam_core")]
struct GenericR<R> {
    r: R,
}

#[derive(Clone, Debug, PartialEq, BeamRow)]
#[beam(crate = "beam_core")]
struct NoFields {}

#[derive(Clone, Debug, PartialEq, BeamRow)]
#[beam(crate = "beam_core")]
struct Envelope {
    #[beam(bytes)]
    payload: Vec<u8>,
    reader: Reader,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, BeamEnum)]
#[beam(crate = "beam_core")]
enum Status {
    Ok,
    Failed,
}

#[derive(Clone, Debug, PartialEq, BeamRow)]
#[beam(crate = "beam_core")]
struct AllFields {
    flag: bool,
    b: i8,
    i16_val: i16,
    i32_val: i32,
    f32_val: f32,
    f64_val: f64,
    u16_val: u16,
    u32_val: u32,
    raw: Bytes,
    items: Vec<Option<i64>>,
    hmap: HashMap<String, i32>,
    bmap: BTreeMap<i32, Option<String>>,
    status: Status,
}

fn f(name: &str, ft: Ft) -> Field {
    Field::new(name, ft)
}

fn nf(name: &str, ft: Ft) -> Field {
    Field::nullable(name, ft)
}

fn schema_of(fields: Vec<Field>) -> Arc<Schema> {
    Arc::new(Schema::new(fields).expect("test schema"))
}

fn decode_with<T: DefaultCoder + BeamRow>(bytes: &[u8], s: &Arc<Schema>) -> Result<T, CoderError> {
    let elem = RowElement::Encoded(bytes.to_vec());
    FieldMapCache::<T>::new().from_row_element(elem, Some(s))
}

fn fmt_err<T: Debug>(r: Result<T, CoderError>) {
    assert!(matches!(r.unwrap_err(), CoderError::Format(_)));
}

fn null_err<T: Debug>(r: Result<T, CoderError>) {
    let e = r.unwrap_err();
    assert!(matches!(
        e,
        CoderError::Schema(SchemaError::UnexpectedNull { .. })
    ));
}

fn row_bytes(s: &Arc<Schema>, vals: Vec<Option<Fv>>) -> Vec<u8> {
    let row = Row::new(Arc::clone(s), vals).unwrap();
    row.to_row_bytes().unwrap()
}

fn reader() -> Reader {
    Reader {
        id: 42,
        name: "alice".into(),
        note: None,
    }
}

fn reordered_writer() -> Arc<Schema> {
    let fs = vec![
        f("name", Ft::string()),
        nf("extra", Ft::int32()),
        f("id", Ft::int64()),
    ];
    schema_of(fs)
}

fn reordered_row(extra: Option<Fv>) -> Row {
    let vals = vec![Some(Fv::String("alice".into())), extra, Some(Fv::Int64(42))];
    Row::new(reordered_writer(), vals).unwrap()
}

fn round_trip<T: BeamRow + Send + Sync + 'static>(
    coder: &RowStructCoder<T>,
    v: &T,
) -> (Vec<u8>, T) {
    let mut bytes = Vec::new();
    coder.encode(v, &mut bytes, Context::WholeStream).unwrap();
    let mut cur = bytes.as_slice();
    let decoded = coder.decode(&mut cur, Context::WholeStream).unwrap();
    assert!(cur.is_empty());
    (bytes, decoded)
}

#[test]
fn generic_parameter_named_r_and_empty_struct_round_trip() {
    let v = GenericR { r: 7_i64 };
    assert_eq!(GenericR::<i64>::decode(&v.encode().unwrap()).unwrap(), v);

    assert!(NoFields::beam_schema().fields().is_empty());
    let bytes = NoFields {}.encode().unwrap();
    assert_eq!(bytes, NoFields {}.to_row().unwrap().to_row_bytes().unwrap());
    assert_eq!(NoFields::decode(&bytes).unwrap(), NoFields {});

    struct OnePayload(RefCell<Vec<u8>>);
    impl CoderRegistry for OnePayload {
        fn register_coder_with_payload(&self, _: &str, _: Vec<String>, p: Vec<u8>) -> String {
            *self.0.borrow_mut() = p;
            "c0".into()
        }
    }
    let reg = OnePayload(RefCell::default());
    let id = NoFields::register_coder(&reg);
    let spec = Some(FunctionSpec {
        urn: "beam:coder:row:v1".into(),
        payload: reg.0.into_inner(),
    });
    let mut coders = HashMap::new();
    coders.insert(
        id.clone(),
        ProtoCoder {
            spec,
            component_coder_ids: vec![],
        },
    );
    let mut cursor = bytes.as_slice();
    skip_coder_value(&mut cursor, &id, &coders, true).unwrap();
    assert!(cursor.is_empty());
    let own = RowStructCoder::<Reader>::new();
    let mut val = reader();
    val.note = Some("n".into());
    let (bytes, decoded) = round_trip(&own, &val);
    assert_eq!((decoded, bytes), (val.clone(), val.encode().unwrap()));
    let coder = RowStructCoder::<Reader>::with_writer_schema(reordered_writer()).unwrap();
    let exp = reordered_row(None).to_row_bytes().unwrap();
    assert_eq!(round_trip(&coder, &reader()), (exp, reader()));
    let missing = RowStructCoder::<Reader>::with_writer_schema(Arc::new(Schema::default()));
    assert!(matches!(missing, Err(SchemaError::FieldNotFound(_))));
    let req = schema_of(vec![
        f("id", Ft::int64()),
        f("name", Ft::string()),
        f("req", Ft::int32()),
    ]);
    let coder = RowStructCoder::<Reader>::with_writer_schema(req).unwrap();
    let err = coder.encode(&reader(), &mut Vec::new(), Context::WholeStream);
    assert!(
        matches!(&err.unwrap_err(), CoderError::Schema(SchemaError::UnexpectedNull { expected }) if expected.contains("req"))
    );
    let exp = FieldMap::ByName(Arc::from([Some(2), Some(0), None]));
    assert_eq!(Reader::field_map(&reordered_writer()).unwrap(), exp);
    let proto = Schema::from_proto_bytes(&Reader::beam_schema().to_proto_bytes()).unwrap();
    let res = Reader::resolve_field_map(&proto).unwrap();
    assert_eq!(
        (Reader::field_map(&proto).unwrap(), res),
        (FieldMap::Same, Some(FieldMap::Same))
    );
    let positioned = schema_of(vec![
        f("id", Ft::int64()).with_encoding_position(0),
        f("name", Ft::string()).with_encoding_position(1),
        nf("note", Ft::string()).with_encoding_position(2),
    ]);
    let bytes = reader().encode().unwrap();
    let row_vals = reader().to_row().unwrap().into_values();
    assert_eq!(bytes, row_bytes(&positioned, row_vals));
    assert_eq!(
        decode_with::<Reader>(&bytes, &positioned).unwrap(),
        reader()
    );
    // Nullable writer field for a required reader field succeeds when non-null and fails on null.
    let w = schema_of(vec![nf("id", Ft::int64()), f("name", Ft::string())]);
    assert!(!Reader::matches_schema(&w));
    let enc = |id: Option<i64>| {
        row_bytes(
            &w,
            vec![id.map(Fv::Int64), Some(Fv::String("alice".into()))],
        )
    };
    assert_eq!(decode_with::<Reader>(&enc(Some(42)), &w).unwrap(), reader());
    null_err(decode_with::<Reader>(&enc(None), &w));
}

#[test]
fn mapped_decode_skips_extra_writer_fields_and_reports_type_mismatch() {
    let extra_nested = single_field("ignored", Ft::string());
    let w = schema_of(vec![
        f("tags", Ft::array(Ft::string())).with_encoding_position(1),
        f("reader", Ft::row(reordered_writer())).with_encoding_position(0),
        f("counts", Ft::map(Ft::string(), Ft::int32())).with_encoding_position(3),
        f("payload", Ft::bytes()).with_encoding_position(4),
        nf("extra_row", Ft::row(Arc::clone(&extra_nested))).with_encoding_position(2),
    ]);
    let extra_row = Row::new(extra_nested, vec![Some(Fv::String("skip".into()))]).unwrap();
    let vals = vec![
        Some(Fv::Array(vec![Some(Fv::String("a".into()))])),
        Some(Fv::Row(reordered_row(Some(Fv::Int32(99))))),
        Some(Fv::Map(vec![(Fv::String("k".into()), Some(Fv::Int32(7)))])),
        Some(Fv::Bytes(vec![1, 2, 3])),
        Some(Fv::Row(extra_row)),
    ];
    let bytes = row_bytes(&w, vals);
    let exp = Envelope {
        payload: vec![1, 2, 3],
        reader: reader(),
    };
    assert_eq!(decode_with::<Envelope>(&bytes, &w).unwrap(), exp);
    assert_eq!(decode_with::<NoFields>(&bytes, &w).unwrap(), NoFields {});
    let wrong = schema_of(vec![f("name", Ft::string()), f("id", Ft::string())]);
    let bad = row_bytes(&wrong, vec![Some(Fv::String("a".into())); 2]);
    let err = decode_with::<Reader>(&bad, &wrong).unwrap_err();
    assert!(matches!(
        err,
        CoderError::Schema(SchemaError::ValueTypeMismatch { .. })
    ));
    let tv = TypedValue::new(Ft::boolean(), Some(Fv::Boolean(true))).unwrap();
    let opt = SchemaOption::new("beam:option:row:static_encoding", tv);
    let static_same = Arc::new((*Reader::beam_schema()).clone().with_option(opt));
    assert!(!Reader::matches_schema(&static_same));
    let coder = RowStructCoder::<Reader>::with_writer_schema(Arc::clone(&static_same)).unwrap();
    let wire = reader().encode().unwrap();
    fmt_err(coder.encode(&reader(), &mut Vec::new(), Context::Nested));
    fmt_err(coder.decode(&mut wire.as_slice(), Context::Nested));
    fmt_err(decode_with::<Reader>(&wire, &static_same));
    let nested_static = schema_of(vec![
        f("payload", Ft::bytes()),
        f("reader", Ft::row(static_same)),
    ]);
    assert!(!Envelope::matches_schema(&nested_static));
    let env_val = Envelope {
        payload: vec![1],
        reader: reader(),
    };
    let env_wire = env_val.encode().unwrap();
    fmt_err(decode_with::<Envelope>(&env_wire, &nested_static));
    let miss_inner = single_field("name", Ft::string());
    let miss_w = schema_of(vec![
        f("payload", Ft::bytes()),
        f("reader", Ft::row(miss_inner)),
    ]);
    let mc = RowStructCoder::<Envelope>::with_writer_schema(miss_w).unwrap();
    let miss_err = mc
        .encode(&env_val, &mut Vec::new(), Context::Nested)
        .unwrap_err();
    assert!(matches!(miss_err, CoderError::Schema(SchemaError::FieldNotFound(n)) if n == "id"));
    let strict = schema_of(vec![
        f("id", Ft::int64()),
        f("name", Ft::string()),
        f("extra", Ft::int64()),
    ]);
    null_err(decode_with::<Reader>(&[3, 1, 0x04, 1, 1, b'a'], &strict));
    let mut bad_order = (*reordered_writer()).clone();
    bad_order.encoding_positions_set = true;
    fmt_err(decode_with::<Reader>(&[], &Arc::new(bad_order)));
}

#[test]
fn adapts_nested_rows_on_encode_and_supports_from_row_element_and_non_clone_structs() {
    let mut inner = (*reordered_writer()).clone();
    inner.id = Some("inner-uuid".into());
    let inner = Arc::new(inner);

    // Nested rows directly, inside Iterable, Map, and Logical adapt on encode and evolve on decode.
    #[derive(Debug, PartialEq, BeamRow)]
    #[beam(crate = "beam_core")]
    struct Containers {
        reader: Reader,
        optional_reader: Option<Reader>,
        items: Vec<Option<Reader>>,
        by_key: HashMap<String, Reader>,
        tagged: Reader,
    }
    let ir = || Ft::row(Arc::clone(&inner));
    let cw = schema_of(vec![
        nf("extra", Ft::string()),
        f("tagged", logical("test:tag:v1", ir())),
        f("by_key", Ft::map(Ft::string(), ir())),
        f("items", iterable(ir().with_nullable(true))),
        f("reader", ir()),
    ]);
    let mk = |opt| Containers {
        reader: reader(),
        optional_reader: opt,
        items: vec![Some(reader()), None],
        by_key: HashMap::from([("k".into(), reader())]),
        tagged: reader(),
    };
    let coder = RowStructCoder::<Containers>::with_writer_schema(cw).unwrap();
    assert_eq!(round_trip(&coder, &mk(Some(reader()))).1, mk(None));

    let mut cache = FieldMapCache::<Reader>::new();
    let (reordered, row) = (reordered_writer(), reordered_row(None));
    let raw = row.to_row_bytes().unwrap();
    for (elem, s) in [
        (RowElement::Row(reader().to_row().unwrap()), None),
        (RowElement::Row(row), None),
        (RowElement::Encoded(raw.clone()), Some(&reordered)),
    ] {
        assert_eq!(cache.from_row_element(elem, s).unwrap(), reader());
    }
    let trailing = RowElement::Encoded([&raw[..], &[0xAA]].concat());
    fmt_err(cache.from_row_element(trailing, Some(&reordered)));

    // Manual BeamRow + DefaultCoder keeping default decode_in_context/resolve_field_map.
    #[derive(Debug, PartialEq)]
    struct ManualPair(i64, i64);
    impl BeamRow for ManualPair {
        fn beam_schema() -> Arc<Schema> {
            schema_of(vec![f("a", Ft::int64()), f("b", Ft::int64())])
        }
        fn to_row(&self) -> Result<Row, SchemaError> {
            unreachable!()
        }
        fn from_row(row: &Row) -> Result<Self, SchemaError> {
            Self::from_row_mapped(row, &[Some(0), Some(1)])
        }
        fn from_row_mapped(row: &Row, idx: &[Option<usize>]) -> Result<Self, SchemaError> {
            let v = |i: usize| i64::from_field_value(row.values()[idx[i].unwrap()].as_ref());
            Ok(Self(v(0)?, v(1)?))
        }
    }
    impl DefaultCoder for ManualPair {
        type Coder = RowStructCoder<Self>;
        fn coder() -> Self::Coder {
            unreachable!()
        }
        fn encode_element(&self, _: &mut Vec<u8>) -> Result<(), CoderError> {
            unreachable!()
        }
        fn decode_element(_: &mut &[u8]) -> Result<Self, CoderError> {
            unreachable!()
        }
        fn register_coder<R: CoderRegistry + ?Sized>(_: &R) -> String {
            unreachable!()
        }
    }
    let swapped = schema_of(vec![f("b", Ft::int64()), f("a", Ft::int64())]);
    let srow = Row::new(
        Arc::clone(&swapped),
        vec![Some(Fv::Int64(2)), Some(Fv::Int64(1))],
    )
    .unwrap();
    let mut mcache = FieldMapCache::<ManualPair>::new();
    let raw = srow.to_row_bytes().unwrap();
    for elem in [RowElement::Row(srow), RowElement::Encoded(raw)] {
        assert_eq!(
            mcache.from_row_element(elem, Some(&swapped)).unwrap(),
            ManualPair(1, 2)
        );
    }

    #[derive(BeamRow)]
    #[beam(crate = "beam_core")]
    struct Plain {}
    let plain = RowStructCoder::<Plain>::new();
    assert_eq!(format!("{plain:?}"), format!("{:?}", Clone::clone(&plain)));
}

#[test]
fn all_beam_field_types_and_beam_enum_round_trip_and_enforce_guards() {
    let val = AllFields {
        flag: true,
        b: -7,
        i16_val: -300,
        i32_val: -1,
        f32_val: 1.5,
        f64_val: -2.25,
        u16_val: u16::MAX,
        u32_val: u32::MAX,
        raw: Bytes::from_static(b"xyz"),
        items: vec![Some(1), None, Some(3)],
        hmap: HashMap::from([("k".into(), -5)]),
        bmap: BTreeMap::from([(1, Some("v".into())), (2, None)]),
        status: Status::Failed,
    };
    let (wire, row) = (val.encode().unwrap(), val.to_row().unwrap());
    assert_eq!(wire, row.to_row_bytes().unwrap());
    assert_eq!(AllFields::decode(&wire).unwrap(), val);
    assert_eq!(AllFields::from_row(&row).unwrap(), val);

    fn check_range<T: BeamField + Debug, W: BeamField>(bad: [W; 2], to_fv: fn(W) -> Fv) {
        for v in bad {
            let mut buf = Vec::new();
            v.encode_field(&mut buf).unwrap();
            assert!(matches!(
                T::decode_field(&mut buf.as_slice()),
                Err(CoderError::Schema(SchemaError::ValueOutOfRange { .. }))
            ));
            assert!(matches!(
                T::from_field_value(Some(&to_fv(v))),
                Err(SchemaError::ValueOutOfRange { .. })
            ));
        }
    }
    check_range::<u16, i32>([-1, i32::from(u16::MAX) + 1], Fv::Int32);
    check_range::<u32, i64>([-1, i64::from(u32::MAX) + 1], Fv::Int64);
    fmt_err(Status::decode_field(&mut &[1u8, 0xFF][..]));
    assert!(matches!(
        Status::decode_field(&mut &[3u8, b'B', b'a', b'd'][..]),
        Err(CoderError::Schema(SchemaError::ValueTypeMismatch { .. }))
    ));
    fmt_err(Vec::<i64>::decode_field(
        &mut [&[0xffu8; 13][..], &[1, 5]].concat().as_slice(),
    ));
}

#[test]
fn decode_mapped_fields_handles_wide_writers_and_duplicate_indices() {
    let make_writer = |count: usize| {
        let fields = (0..count)
            .map(|i| Field::new(format!("f{i}"), Ft::int64()))
            .collect();
        let schema = Arc::new(Schema::new(fields).expect("unique fields"));
        let values = (0..count)
            .map(|i| Some(Fv::Int64(i as i64)))
            .collect::<Vec<_>>();
        let wire = Row::new(Arc::clone(&schema), values)
            .expect("valid row")
            .to_row_bytes()
            .expect("encode row");
        (schema, wire)
    };

    // 65 writer fields exceeds the 64-field stack map and uses linear lookup.
    let (wide_schema, wide_wire) = make_writer(65);
    let mut picked = [None; 2];
    let mut cursor = wide_wire.as_slice();
    decode_mapped_fields(
        &wide_schema,
        &[Some(0), Some(64)],
        &mut cursor,
        |reader_idx, _ft, input| {
            picked[reader_idx] = Some(i64::decode_field(input)?);
            Ok(())
        },
    )
    .expect("wide writer decode");
    assert!(cursor.is_empty());
    assert_eq!(picked, [Some(0), Some(64)]);

    // Duplicate writer indices keep the first matching reader slot on both Small (> 8 reader slots)
    // and Linear (<= 8 reader slots or > 64 writer fields) paths.
    let (small_schema, small_wire) = make_writer(10);
    let small_dup_indices = [Some(0), Some(0), None, None, None, None, None, None, None];
    for (label, schema, wire, dup_indices) in [
        ("small", &small_schema, &small_wire, &small_dup_indices[..]),
        (
            "linear-small-reader",
            &small_schema,
            &small_wire,
            &[Some(0), Some(0)][..],
        ),
        (
            "linear-wide-writer",
            &wide_schema,
            &wide_wire,
            &small_dup_indices[..],
        ),
    ] {
        let mut seen = Vec::new();
        let mut cursor = wire.as_slice();
        decode_mapped_fields(
            schema,
            dup_indices,
            &mut cursor,
            |reader_idx, _ft, input| {
                seen.push((reader_idx, i64::decode_field(input)?));
                Ok(())
            },
        )
        .expect(label);
        assert!(cursor.is_empty(), "{label}");
        assert_eq!(seen, vec![(0, 0)], "{label}");
    }

    // More than 256 reader slots also falls back to Linear so index 256 is not dropped by u8.
    let (one_schema, one_wire) = make_writer(1);
    let mut wide_reader_indices = vec![None; 257];
    wide_reader_indices[256] = Some(0);
    let mut seen_reader = None;
    let mut cursor = one_wire.as_slice();
    decode_mapped_fields(
        &one_schema,
        &wide_reader_indices,
        &mut cursor,
        |reader_idx, _ft, input| {
            seen_reader = Some((reader_idx, i64::decode_field(input)?));
            Ok(())
        },
    )
    .expect("wide reader decode");
    assert!(cursor.is_empty());
    assert_eq!(seen_reader, Some((256, 0)));
}
