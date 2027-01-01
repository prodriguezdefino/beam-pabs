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

use std::io::ErrorKind;
use std::sync::Arc;

use beam_core::coders::{CoderError, RowCoder, RowOps, RowVisitor, RowWalk, WireValue};
use beam_core::schema::{
    Field, FieldType, FieldValue, Row, Schema, SchemaError, SchemaOption, TypeInfo, TypedValue,
    URN_DATE, URN_DECIMAL, URN_MICROS_INSTANT, URN_MILLIS_INSTANT,
};

/// Operation tree whose operation is the value name.
struct Node {
    name: String,
    children: Vec<Node>,
}

impl Node {
    fn of(name: &str, field_type: &FieldType) -> Self {
        let node = |children| Self {
            name: name.to_string(),
            children,
        };
        match &field_type.type_info {
            TypeInfo::Atomic(_) => node(Vec::new()),
            TypeInfo::Array(item) | TypeInfo::Iterable(item) => {
                node(vec![Self::of(&format!("{name}[]"), item)])
            }
            TypeInfo::Map(key, value) => node(vec![
                Self::of(&format!("{name}.key"), key),
                Self::of(&format!("{name}.value"), value),
            ]),
            TypeInfo::Row(schema) => node(Self::fields(schema)),
            TypeInfo::Logical { representation, .. } => Self::of(name, representation),
        }
    }

    fn fields(schema: &Schema) -> Vec<Self> {
        schema
            .fields()
            .iter()
            .map(|field| Self::of(&field.name, &field.field_type))
            .collect()
    }
}

impl RowOps for Node {
    type Op = String;

    fn op(&self) -> String {
        self.name.clone()
    }

    fn child(&self, index: usize) -> Option<&Self> {
        self.children.get(index)
    }
}

/// Visitor that records each call as one line.
#[derive(Default)]
struct Recorder(Vec<String>);

impl RowVisitor for Recorder {
    type Op = String;
    type Mark = usize;
    type Error = CoderError;

    fn null(&mut self, op: &String) -> Result<(), CoderError> {
        self.0.push(format!("{op} null"));
        Ok(())
    }

    fn present(&mut self, op: &String) {
        self.0.push(format!("{op} present"));
    }

    fn value(&mut self, op: &String, value: WireValue<'_>) -> Result<(), CoderError> {
        self.0.push(format!("{op} = {value:?}"));
        Ok(())
    }

    fn begin_container(&mut self, op: &String, count: Option<usize>) -> Result<usize, CoderError> {
        self.0.push(format!("{op} begin {count:?}"));
        Ok(self.0.len())
    }

    fn end_container(&mut self, op: &String, mark: usize, count: usize) -> Result<(), CoderError> {
        let lines = self.0.len() - mark;
        self.0.push(format!("{op} end {count} after {lines} lines"));
        Ok(())
    }
}

fn root(schema: &Schema) -> Node {
    Node {
        name: "row".into(),
        children: Node::fields(schema),
    }
}

fn one_field(name: &str, field_type: FieldType) -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(name, field_type)]).expect("test schema"))
}

fn encode_row(row: &Row) -> Vec<u8> {
    let mut bytes = Vec::new();
    RowCoder::encode_row(row, &mut bytes).expect("encode test row");
    bytes
}

fn visit(schema: &Schema, bytes: &[u8]) -> Result<Vec<String>, CoderError> {
    let walk = RowWalk::compile(schema, &root(schema))?;
    let mut recorder = Recorder::default();
    let mut input = bytes;
    walk.walk(&mut input, &mut recorder)?;
    assert!(input.is_empty(), "the walk reads the whole row");
    Ok(recorder.0)
}

fn static_encoding_option() -> SchemaOption {
    SchemaOption::new(
        "beam:option:row:static_encoding",
        TypedValue::new(FieldType::boolean(), Some(FieldValue::Boolean(true)))
            .expect("boolean typed value"),
    )
}

#[test]
fn visits_values_in_encoding_order_with_nested_rows_maps_and_logical_types() {
    let inner = one_field("x", FieldType::int32());
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("a", FieldType::int64()).with_encoding_position(1),
            Field::nullable("b", FieldType::string()).with_encoding_position(0),
            Field::new("c", FieldType::row(Arc::clone(&inner))).with_encoding_position(2),
            Field::new(
                "d",
                FieldType::logical(URN_MILLIS_INSTANT, Vec::new(), FieldType::int64()),
            )
            .with_encoding_position(3),
            Field::new(
                "e",
                FieldType::logical(URN_DECIMAL, Vec::new(), FieldType::bytes()),
            )
            .with_encoding_position(4),
            Field::new(
                "f",
                FieldType::map(FieldType::string(), FieldType::int16().with_nullable(true)),
            )
            .with_encoding_position(5),
        ])
        .expect("outer schema"),
    );
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Int64(7)),
            None,
            Some(FieldValue::Row(
                Row::new(inner, vec![Some(FieldValue::Int32(-3))]).unwrap(),
            )),
            Some(FieldValue::Int64(-1234)),
            // Scale 2, then the length-prefixed unscaled value 12345.
            Some(FieldValue::Bytes(vec![2, 2, 0x30, 0x39])),
            Some(FieldValue::Map(vec![
                (FieldValue::String("k".into()), Some(FieldValue::Int16(5))),
                (FieldValue::String("n".into()), None),
            ])),
        ],
    )
    .unwrap();

    assert_eq!(
        visit(&schema, &encode_row(&row)).unwrap(),
        [
            "b null",
            "a present",
            "a = Int64(7)",
            "c present",
            "x present",
            "x = Int32(-3)",
            "d present",
            "d = Int64(-1234)",
            "e present",
            "e = Decimal { scale: 2, unscaled: [48, 57] }",
            "f present",
            "f begin Some(2)",
            "f.key = String(\"k\")",
            "f.value present",
            "f.value = Int16(5)",
            "f.key = String(\"n\")",
            "f.value null",
            "f end 2 after 5 lines",
        ]
    );
}

#[test]
fn visits_all_atomic_types_and_unwrapped_logical_types() {
    let instant_repr = Arc::new(
        Schema::new(vec![
            Field::new("seconds", FieldType::int64()),
            Field::new("micros", FieldType::int64()),
        ])
        .expect("micros_instant schema"),
    );
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("flag", FieldType::boolean()),
            Field::new("b", FieldType::byte()),
            Field::new("i16", FieldType::int16()),
            Field::new("i32", FieldType::int32()),
            Field::new("i64", FieldType::int64()),
            Field::new("f32", FieldType::float()),
            Field::new("f64", FieldType::double()),
            Field::new("s", FieldType::string()),
            Field::new("raw", FieldType::bytes()),
            Field::new(
                "day",
                FieldType::logical(URN_DATE, Vec::new(), FieldType::int64()),
            ),
            Field::new(
                "ts",
                FieldType::logical(
                    URN_MICROS_INSTANT,
                    Vec::new(),
                    FieldType::row(Arc::clone(&instant_repr)),
                ),
            ),
        ])
        .expect("atomic schema"),
    );
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Boolean(true)),
            Some(FieldValue::Byte(-5)),
            Some(FieldValue::Int16(-300)),
            Some(FieldValue::Int32(-70_000)),
            Some(FieldValue::Int64(9_000_000_000)),
            Some(FieldValue::Float(1.5)),
            Some(FieldValue::Double(-2.25)),
            Some(FieldValue::String("beam".into())),
            Some(FieldValue::Bytes(vec![0xDE, 0xAD])),
            Some(FieldValue::Int64(19_723)),
            Some(FieldValue::Row(
                Row::new(
                    instant_repr,
                    vec![Some(FieldValue::Int64(100)), Some(FieldValue::Int64(500))],
                )
                .unwrap(),
            )),
        ],
    )
    .unwrap();

    assert_eq!(
        visit(&schema, &encode_row(&row)).unwrap(),
        [
            "flag present",
            "flag = Boolean(true)",
            "b present",
            "b = Byte(-5)",
            "i16 present",
            "i16 = Int16(-300)",
            "i32 present",
            "i32 = Int32(-70000)",
            "i64 present",
            "i64 = Int64(9000000000)",
            "f32 present",
            "f32 = Float(1.5)",
            "f64 present",
            "f64 = Double(-2.25)",
            "s present",
            "s = String(\"beam\")",
            "raw present",
            "raw = Bytes([222, 173])",
            "day present",
            "day = Int64(19723)",
            "ts present",
            "seconds present",
            "seconds = Int64(100)",
            "micros present",
            "micros = Int64(500)",
        ]
    );
}

#[test]
fn visits_empty_and_wide_rows_with_short_null_bitmask() {
    let empty_schema = Arc::new(Schema::default());
    let empty_bytes = encode_row(&Row::new(Arc::clone(&empty_schema), Vec::new()).unwrap());
    assert!(visit(&empty_schema, &empty_bytes).unwrap().is_empty());

    // 10 nullable fields with a hand-crafted 1-byte short mask: only field 0 is null.
    let fields = (0..10)
        .map(|i| Field::nullable(format!("f{i}"), FieldType::int64()))
        .collect();
    let wide_schema = Arc::new(Schema::new(fields).expect("wide schema"));
    let mut wide_bytes = vec![10u8, 1, 0x01];
    wide_bytes.extend(1u8..=9);

    let recorded = visit(&wide_schema, &wide_bytes).unwrap();
    assert_eq!(recorded.len(), 19);
    assert_eq!(recorded[0], "f0 null");
    assert_eq!(recorded[1], "f1 present");
    assert_eq!(recorded[2], "f1 = Int64(1)");
    assert_eq!(recorded.last().map(String::as_str), Some("f9 = Int64(9)"));
}

#[test]
fn handles_nullable_map_keys_and_rejects_null_or_bad_key_presence() {
    let schema = one_field(
        "m",
        FieldType::map(FieldType::string().with_nullable(true), FieldType::int64()),
    );
    let row = Row::new(
        Arc::clone(&schema),
        vec![Some(FieldValue::Map(vec![(
            FieldValue::String("k".into()),
            Some(FieldValue::Int64(5)),
        )]))],
    )
    .unwrap();
    assert_eq!(
        visit(&schema, &encode_row(&row)).unwrap(),
        [
            "m present",
            "m begin Some(1)",
            "m.key = String(\"k\")",
            "m.value present",
            "m.value = Int64(5)",
            "m end 1 after 3 lines",
        ]
    );

    // Null map key (0x00) and invalid presence byte (0x02) fail with Format.
    for bad in [
        &[1u8, 0, 0, 0, 0, 1, 0x00, 5][..],
        &[1, 0, 0, 0, 0, 1, 0x02, 1, b'k', 5][..],
    ] {
        assert!(matches!(visit(&schema, bad), Err(CoderError::Format(_))));
    }
}

#[test]
fn visits_nullable_array_and_iterable_elements_and_rejects_bad_presence() {
    let schema = one_field(
        "items",
        FieldType::array(FieldType::int64().with_nullable(true)),
    );
    let row = Row::new(
        Arc::clone(&schema),
        vec![Some(FieldValue::Array(vec![
            Some(FieldValue::Int64(10)),
            None,
            Some(FieldValue::Int64(20)),
        ]))],
    )
    .unwrap();
    assert_eq!(
        visit(&schema, &encode_row(&row)).unwrap(),
        [
            "items present",
            "items begin Some(3)",
            "items[] present",
            "items[] = Int64(10)",
            "items[] null",
            "items[] present",
            "items[] = Int64(20)",
            "items end 3 after 5 lines",
        ]
    );

    for bad in [
        &[1u8, 0, 0, 0, 0, 1, 0x02, 10][..],
        &[1, 0, 0xff, 0xff, 0xff, 0xff, 1, 0x02, 10, 0][..],
    ] {
        assert!(matches!(visit(&schema, bad), Err(CoderError::Format(_))));
    }
}

#[test]
fn rejects_null_bit_on_non_nullable_row_fields() {
    let in_order = Schema::new(vec![
        Field::new("id", FieldType::int64()),
        Field::nullable("name", FieldType::string()),
    ])
    .expect("in-order schema");
    let reordered = Schema::new(vec![
        Field::nullable("name", FieldType::string()).with_encoding_position(1),
        Field::new("id", FieldType::int64()).with_encoding_position(0),
    ])
    .expect("reordered schema");
    let null_id = [2, 1, 0x01, 1, b'a'];

    for schema in [&in_order, &reordered] {
        assert!(matches!(
            visit(schema, &null_id),
            Err(CoderError::Schema(SchemaError::UnexpectedNull { expected }))
                if expected == "INT64 (field 'id')"
        ));
    }
}

#[test]
fn rejects_static_encoding_and_nullable_logical_representation_at_compile() {
    let static_top = Schema::new(vec![Field::new("id", FieldType::int64())])
        .expect("top schema")
        .with_option(static_encoding_option());
    let static_nested = one_field("nested", FieldType::row(static_top.clone()));
    let nullable_repr = one_field(
        "bad",
        FieldType::logical(URN_DATE, Vec::new(), FieldType::int64().with_nullable(true)),
    );
    for schema in [&static_top, static_nested.as_ref(), nullable_repr.as_ref()] {
        assert!(matches!(
            RowWalk::compile(schema, &root(schema)),
            Err(CoderError::Format(_))
        ));
    }
}

#[test]
fn gives_the_count_of_counted_and_chunked_iterables() {
    let counted_schema = one_field("ids", FieldType::array(FieldType::int64()));
    assert_eq!(
        visit(&counted_schema, &[1, 0, 0, 0, 0, 2, 4, 6]).unwrap(),
        [
            "ids present",
            "ids begin Some(2)",
            "ids[] present",
            "ids[] = Int64(4)",
            "ids[] present",
            "ids[] = Int64(6)",
            "ids end 2 after 4 lines",
        ]
    );

    let chunked_schema = one_field(
        "tags",
        FieldType::new(TypeInfo::Iterable(Box::new(FieldType::string())), false),
    );
    let mut chunked = vec![1, 0, 0xff, 0xff, 0xff, 0xff];
    chunked.extend_from_slice(&[2, 1, b'a', 2, b'b', b'b', 1, 1, b'c', 0]);
    assert_eq!(
        visit(&chunked_schema, &chunked).unwrap(),
        [
            "tags present",
            "tags begin None",
            "tags[] present",
            "tags[] = String(\"a\")",
            "tags[] present",
            "tags[] = String(\"bb\")",
            "tags[] present",
            "tags[] = String(\"c\")",
            "tags end 3 after 6 lines",
        ]
    );
}

#[test]
fn rejects_continuation_headers_and_bad_chunk_headers_strictly() {
    let schema = one_field(
        "tags",
        FieldType::new(TypeInfo::Iterable(Box::new(FieldType::string())), false),
    );
    let varint_neg_one = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
    let varint_neg_two = [0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
    let mut complete = vec![1, 0, 0xff, 0xff, 0xff, 0xff];
    complete.extend_from_slice(&varint_neg_one);
    complete.extend_from_slice(&[1, 9]);
    let mut truncated = vec![1, 0, 0xff, 0xff, 0xff, 0xff];
    truncated.extend_from_slice(&varint_neg_one);
    truncated.push(5);
    let mut bad_chunk = vec![1, 0, 0xff, 0xff, 0xff, 0xff];
    bad_chunk.extend_from_slice(&varint_neg_two);

    for bytes in [&complete, &truncated, &bad_chunk] {
        let err = visit(&schema, bytes).unwrap_err();
        assert!(matches!(err, CoderError::Format(_)), "{err}");
    }
}

#[test]
fn rejects_invalid_negative_and_hostile_container_counts_before_begin_container() {
    #[derive(Default)]
    struct GuardVisitor {
        began: bool,
        elem_seen: bool,
    }
    impl RowVisitor for GuardVisitor {
        type Op = String;
        type Mark = ();
        type Error = CoderError;
        fn null(&mut self, _: &String) -> Result<(), CoderError> {
            Ok(())
        }
        fn present(&mut self, op: &String) {
            if op == "ids[]" {
                self.elem_seen = true;
            }
        }
        fn value(&mut self, _: &String, _: WireValue<'_>) -> Result<(), CoderError> {
            self.elem_seen = true;
            Ok(())
        }
        fn begin_container(&mut self, _: &String, _: Option<usize>) -> Result<(), CoderError> {
            self.began = true;
            Ok(())
        }
        fn end_container(&mut self, _: &String, (): (), _: usize) -> Result<(), CoderError> {
            Ok(())
        }
    }

    let array_schema = one_field("ids", FieldType::array(FieldType::int64()));
    let array_walk = RowWalk::compile(&array_schema, &root(&array_schema)).unwrap();
    for bytes in [
        [1u8, 0, 0xff, 0xff, 0xff, 0xfe],
        [1, 0, 0x80, 0x00, 0x00, 0x00],
    ] {
        let mut visitor = GuardVisitor::default();
        assert!(matches!(
            array_walk.walk(&mut &bytes[..], &mut visitor),
            Err(CoderError::Format(_))
        ));
        assert!(!visitor.began, "begin_container ran on invalid count");
    }

    let huge = [1u8, 0, 0x7f, 0xff, 0xff, 0xff];
    let map_schema = one_field("m", FieldType::map(FieldType::string(), FieldType::int64()));
    let map_walk = RowWalk::compile(&map_schema, &root(&map_schema)).unwrap();
    for walk in [&array_walk, &map_walk] {
        let mut visitor = GuardVisitor::default();
        let err = walk.walk(&mut &huge[..], &mut visitor).unwrap_err();
        assert!(matches!(err, CoderError::Io(ref e) if e.kind() == ErrorKind::UnexpectedEof));
        assert!(!visitor.began);
    }

    let huge_chunk = [
        1, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x07, 42,
    ];
    let mut visitor = GuardVisitor::default();
    let err = array_walk
        .walk(&mut &huge_chunk[..], &mut visitor)
        .unwrap_err();
    assert!(matches!(err, CoderError::Io(ref e) if e.kind() == ErrorKind::UnexpectedEof));
    assert!(!visitor.elem_seen);
}

#[test]
fn propagates_custom_visitor_errors_and_handles_string_bytes() {
    #[derive(Debug, PartialEq)]
    enum CustomErr {
        Stop(String),
        Wire(String),
    }
    impl From<CoderError> for CustomErr {
        fn from(err: CoderError) -> Self {
            Self::Wire(err.to_string())
        }
    }
    struct StopVisitor(&'static str);
    impl RowVisitor for StopVisitor {
        type Op = String;
        type Mark = ();
        type Error = CustomErr;
        fn null(&mut self, _: &String) -> Result<(), CustomErr> {
            Ok(())
        }
        fn present(&mut self, _: &String) {}
        fn value(&mut self, op: &String, value: WireValue<'_>) -> Result<(), CustomErr> {
            if matches!(value, WireValue::String(s) if s == self.0) {
                return Err(CustomErr::Stop(op.clone()));
            }
            Ok(())
        }
        fn begin_container(&mut self, _: &String, _: Option<usize>) -> Result<(), CustomErr> {
            Ok(())
        }
        fn end_container(&mut self, _: &String, (): (), _: usize) -> Result<(), CustomErr> {
            Ok(())
        }
    }
    #[derive(Default)]
    struct RawStrings(Vec<Vec<u8>>);
    impl RowVisitor for RawStrings {
        type Op = String;
        type Mark = ();
        type Error = CoderError;
        fn null(&mut self, _: &String) -> Result<(), CoderError> {
            Ok(())
        }
        fn present(&mut self, _: &String) {}
        fn value(&mut self, _: &String, _: WireValue<'_>) -> Result<(), CoderError> {
            Ok(())
        }
        fn string_bytes(&mut self, _: &String, bytes: &[u8]) -> Result<(), CoderError> {
            self.0.push(bytes.to_vec());
            Ok(())
        }
        fn begin_container(&mut self, _: &String, _: Option<usize>) -> Result<(), CoderError> {
            Ok(())
        }
        fn end_container(&mut self, _: &String, (): (), _: usize) -> Result<(), CoderError> {
            Ok(())
        }
    }

    let schema = one_field(
        "tags",
        FieldType::new(TypeInfo::Iterable(Box::new(FieldType::string())), false),
    );
    let walk = RowWalk::compile(&schema, &root(&schema)).unwrap();
    let mut chunked = vec![1, 0, 0xff, 0xff, 0xff, 0xff];
    chunked.extend_from_slice(&[2, 1, b'a', 4, b's', b't', b'o', b'p', 0]);
    assert_eq!(
        walk.walk(&mut &chunked[..], &mut StopVisitor("stop")),
        Err(CustomErr::Stop("tags[]".into()))
    );

    let str_schema = one_field("s", FieldType::string());
    let bad_utf8 = [1u8, 0, 2, 0xff, 0xfe];
    assert!(matches!(
        visit(&str_schema, &bad_utf8),
        Err(CoderError::Format(_))
    ));
    let str_walk = RowWalk::compile(&str_schema, &root(&str_schema)).unwrap();
    let mut raw = RawStrings::default();
    str_walk.walk(&mut &bad_utf8[..], &mut raw).unwrap();
    assert_eq!(raw.0, vec![vec![0xff, 0xfe]]);
}

#[test]
fn rejects_invalid_bool_and_returns_unexpected_eof_on_truncated_prefixes() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("flag", FieldType::boolean()),
            Field::new("s", FieldType::string()),
            Field::new("m", FieldType::map(FieldType::string(), FieldType::int64())),
        ])
        .expect("truncation schema"),
    );
    assert!(matches!(
        visit(&schema, &[3, 0, 0x02, 0, 0, 0, 0, 0]),
        Err(CoderError::Format(_))
    ));

    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Boolean(false)),
            Some(FieldValue::String("hi".into())),
            Some(FieldValue::Map(vec![(
                FieldValue::String("k".into()),
                Some(FieldValue::Int64(9)),
            )])),
        ],
    )
    .unwrap();
    let encoded = encode_row(&row);
    for cut in 0..encoded.len() {
        let err = visit(&schema, &encoded[..cut]).unwrap_err();
        assert!(
            matches!(err, CoderError::Io(ref e) if e.kind() == ErrorKind::UnexpectedEof),
            "cut {cut}: {err}"
        );
    }
}

#[test]
fn fails_on_an_int32_varint_outside_the_i32_range() {
    let schema = one_field("n", FieldType::int32());
    // 2^32 - 1 is the five-byte unsigned 32-bit varint of -1 (Java VarInt / Python VarInt32Coder).
    assert_eq!(
        visit(&schema, &[1, 0, 0xff, 0xff, 0xff, 0xff, 0x0f]).unwrap(),
        ["n present", "n = Int32(-1)"]
    );

    // 2^32 is outside the 32-bit unsigned varint range.
    let overflow = [1, 0, 0x80, 0x80, 0x80, 0x80, 0x10];
    assert!(matches!(
        visit(&schema, &overflow),
        Err(CoderError::Format(_))
    ));
    assert!(RowCoder::decode_row(&schema, &mut &overflow[..]).is_err());
}

#[test]
fn compile_fails_when_the_operations_have_no_child_for_a_value() {
    let leaf = |name: &str| Node {
        name: name.into(),
        children: Vec::new(),
    };
    let cases = [
        (one_field("n", FieldType::int64()), leaf("row")),
        (
            one_field("a", FieldType::array(FieldType::int64())),
            Node {
                name: "row".into(),
                children: vec![leaf("a")],
            },
        ),
        (
            one_field("m", FieldType::map(FieldType::string(), FieldType::int64())),
            Node {
                name: "row".into(),
                children: vec![leaf("m")],
            },
        ),
        (
            one_field("m", FieldType::map(FieldType::string(), FieldType::int64())),
            Node {
                name: "row".into(),
                children: vec![Node {
                    name: "m".into(),
                    children: vec![leaf("m.key")],
                }],
            },
        ),
        (
            one_field(
                "r",
                FieldType::row(one_field("x", FieldType::int64()).as_ref().clone()),
            ),
            Node {
                name: "row".into(),
                children: vec![leaf("r")],
            },
        ),
    ];
    for (schema, ops) in &cases {
        let err = RowWalk::compile(schema, ops).unwrap_err();
        assert!(matches!(err, CoderError::Format(_)), "{err}");
    }
}
