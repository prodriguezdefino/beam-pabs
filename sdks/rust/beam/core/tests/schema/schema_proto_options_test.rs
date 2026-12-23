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

//! Malformed `Schema` proto errors, logical type arguments, and schema/field options.

use std::sync::Arc;

use beam_core::schema::{
    Field, FieldType, FieldValue, Row, Schema, SchemaError, SchemaOption, TypeInfo, TypedValue,
    URN_MILLIS_INSTANT,
};
use beam_model::pipeline as proto;
use beam_model::pipeline::AtomicType as A;
use beam_model::pipeline::field_type::TypeInfo as ProtoTypeInfo;
use prost::Message;

use super::schema_proto_test::{
    array, assert_proto, atomic, field, iterable, logical, map, nullable, row, schema,
};

// ---------------------------------------------------------------------------
// Malformed protos
// ---------------------------------------------------------------------------

fn conversion_error(ft: proto::FieldType) -> SchemaError {
    let bytes = schema("", vec![field("f", ft)]).encode_to_vec();
    Schema::from_proto_bytes(&bytes).expect_err("malformed field type")
}

fn proto_conversion(msg: &str) -> SchemaError {
    SchemaError::ProtoConversion(msg.to_string())
}

#[test]
fn malformed_field_types_are_rejected_with_the_missing_part() {
    let empty = proto::FieldType::default();

    assert_eq!(
        conversion_error(empty.clone()),
        proto_conversion("Missing type_info in FieldType")
    );
    assert_eq!(
        conversion_error(atomic(A::Unspecified)),
        proto_conversion("Unspecified atomic type")
    );
    assert_eq!(
        conversion_error(proto::FieldType {
            nullable: false,
            type_info: Some(ProtoTypeInfo::AtomicType(99)),
        }),
        proto_conversion("Unknown atomic type: 99")
    );
    assert_eq!(
        conversion_error(proto::FieldType {
            nullable: false,
            type_info: Some(ProtoTypeInfo::ArrayType(Box::default())),
        }),
        proto_conversion("Missing array element type")
    );
    assert_eq!(
        conversion_error(proto::FieldType {
            nullable: false,
            type_info: Some(ProtoTypeInfo::IterableType(Box::default())),
        }),
        proto_conversion("Missing iterable element type")
    );
    assert_eq!(
        conversion_error(proto::FieldType {
            nullable: false,
            type_info: Some(ProtoTypeInfo::MapType(Box::new(proto::MapType {
                key_type: None,
                value_type: Some(Box::new(atomic(A::Int64))),
            }))),
        }),
        proto_conversion("Missing map key type")
    );
    assert_eq!(
        conversion_error(proto::FieldType {
            nullable: false,
            type_info: Some(ProtoTypeInfo::MapType(Box::new(proto::MapType {
                key_type: Some(Box::new(atomic(A::Int64))),
                value_type: None,
            }))),
        }),
        proto_conversion("Missing map value type")
    );
    assert_eq!(
        conversion_error(proto::FieldType {
            nullable: false,
            type_info: Some(ProtoTypeInfo::RowType(proto::RowType { schema: None })),
        }),
        proto_conversion("Missing nested row schema")
    );
    assert_eq!(
        conversion_error(proto::FieldType {
            nullable: false,
            type_info: Some(ProtoTypeInfo::LogicalType(Box::default())),
        }),
        proto_conversion("Missing logical representation type")
    );
    // Errors inside a nested element surface unchanged.
    assert_eq!(
        conversion_error(array(empty)),
        proto_conversion("Missing type_info in FieldType")
    );
}

#[test]
fn a_field_without_a_type_is_rejected() {
    let bytes = schema(
        "",
        vec![proto::Field {
            name: "untyped".to_string(),
            ..Default::default()
        }],
    )
    .encode_to_vec();
    assert_eq!(
        Schema::from_proto_bytes(&bytes),
        Err(proto_conversion("Missing type for field untyped"))
    );
}

#[test]
fn bytes_that_are_not_a_proto_are_a_decode_error() {
    // Field 1, wire type 2 (length-delimited), claiming 100 bytes that are not there.
    let err = Schema::from_proto_bytes(&[0x0A, 0x64]).expect_err("truncated");
    assert!(matches!(err, SchemaError::Decode(_)), "{err:?}");
}

// ---------------------------------------------------------------------------
// Logical type arguments and options
// ---------------------------------------------------------------------------

fn atomic_value(value: proto::atomic_type_value::Value) -> proto::FieldValue {
    proto::FieldValue {
        field_value: Some(proto::field_value::FieldValue::AtomicValue(
            proto::AtomicTypeValue { value: Some(value) },
        )),
    }
}

fn option(name: &str, ft: proto::FieldType, value: Option<proto::FieldValue>) -> proto::Option {
    proto::Option {
        name: name.to_string(),
        r#type: Some(ft),
        value,
    }
}

/// A schema from another SDK with a logical type argument, field options and schema
/// options, of atomic, iterable, map, row, logical and null values.
fn annotated_schema() -> proto::Schema {
    use proto::atomic_type_value::Value as V;
    use proto::field_value::FieldValue as FV;

    let precision_scale = schema(
        "",
        vec![
            field("precision", atomic(A::Int32)),
            field("scale", atomic(A::Int32)),
        ],
    );
    let mut fixed_decimal = logical("beam:logical_type:fixed_decimal:v1", atomic(A::Bytes));
    if let Some(ProtoTypeInfo::LogicalType(l)) = fixed_decimal.type_info.as_mut() {
        l.argument_type = Some(Box::new(row(precision_scale)));
        l.argument = Some(proto::FieldValue {
            field_value: Some(FV::RowValue(proto::Row {
                values: vec![atomic_value(V::Int32(10)), atomic_value(V::Int32(2))],
            })),
        });
    }
    let mut amount = field("amount", fixed_decimal);
    amount.options = vec![
        option(
            "sql:primary_key",
            atomic(A::Boolean),
            Some(atomic_value(V::Boolean(true))),
        ),
        option(
            "tags",
            iterable(nullable(atomic(A::String))),
            Some(proto::FieldValue {
                field_value: Some(FV::IterableValue(proto::IterableTypeValue {
                    element: vec![
                        atomic_value(V::String("money".to_string())),
                        proto::FieldValue::default(),
                    ],
                })),
            }),
        ),
        option("comment", nullable(atomic(A::String)), None),
    ];
    let mut annotated = schema("annotated", vec![amount]);
    annotated.options = vec![
        option(
            "limits",
            map(atomic(A::String), atomic(A::Int16)),
            Some(proto::FieldValue {
                field_value: Some(FV::MapValue(proto::MapTypeValue {
                    entries: vec![proto::MapTypeEntry {
                        key: Some(atomic_value(V::String("max".to_string()))),
                        value: Some(atomic_value(V::Int16(-7))),
                    }],
                })),
            }),
        ),
        option(
            "created",
            logical(URN_MILLIS_INSTANT, atomic(A::Int64)),
            Some(proto::FieldValue {
                field_value: Some(FV::LogicalTypeValue(Box::new(proto::LogicalTypeValue {
                    value: Some(Box::new(atomic_value(V::Int64(1_700_000_000_000)))),
                }))),
            }),
        ),
        option("version", atomic(A::Byte), Some(atomic_value(V::Byte(3)))),
    ];
    annotated
}

#[test]
fn logical_type_arguments_and_options_round_trip_through_the_proto() {
    let expected = annotated_schema();
    let decoded = Schema::from_proto_bytes(&expected.encode_to_vec()).unwrap();
    assert_proto(&decoded, &expected);

    let amount = decoded.field("amount").unwrap();
    let TypeInfo::Logical {
        argument: Some(argument),
        ..
    } = &amount.field_type.type_info
    else {
        panic!("amount must be a logical type with an argument");
    };
    let Ok(Some(FieldValue::Row(precision_scale))) = argument.value() else {
        panic!("the argument must be a row");
    };
    assert_eq!(precision_scale.get_i32("precision"), Ok(Some(10)));
    assert_eq!(precision_scale.get_i32("scale"), Ok(Some(2)));
    let names = |options: &[SchemaOption]| -> Vec<String> {
        options.iter().map(|o| o.name.clone()).collect()
    };
    assert_eq!(
        names(&amount.options),
        ["sql:primary_key", "tags", "comment"]
    );
    assert_eq!(names(&decoded.options), ["limits", "created", "version"]);
    assert_eq!(amount.options[2].value.value(), Ok(None));
    assert_eq!(
        amount.options[1].value.value(),
        Ok(Some(FieldValue::Array(vec![
            Some(FieldValue::from("money")),
            None
        ])))
    );
    assert_eq!(
        decoded.options[0].value.value(),
        Ok(Some(FieldValue::Map(vec![(
            FieldValue::from("max"),
            Some(FieldValue::Int16(-7))
        )])))
    );
    assert_eq!(
        decoded.options[1].value.value(),
        Ok(Some(FieldValue::Int64(1_700_000_000_000)))
    );
    assert_eq!(
        decoded.options[2].value.value(),
        Ok(Some(FieldValue::Byte(3)))
    );
}

#[test]
fn a_schema_built_with_an_argument_and_options_matches_the_proto() {
    use proto::atomic_type_value::Value as V;

    let argument_schema = Arc::new(
        Schema::builder()
            .field("precision", FieldType::int32())
            .field("scale", FieldType::int32())
            .build()
            .expect("argument schema"),
    );
    let argument_row = Row::new(
        Arc::clone(&argument_schema),
        vec![Some(FieldValue::Int32(10)), Some(FieldValue::Int32(2))],
    )
    .unwrap();
    let argument = TypedValue::new(
        FieldType::row(argument_schema),
        Some(FieldValue::Row(argument_row)),
    )
    .unwrap();
    let string_option = |name: &str, value: &str| {
        let value = TypedValue::new(FieldType::string(), Some(value.into())).unwrap();
        SchemaOption::new(name, value)
    };
    let amount = Field::new(
        "amount",
        FieldType::logical_with_argument(
            "beam:logical_type:fixed_decimal:v1",
            Vec::new(),
            FieldType::bytes(),
            argument,
        ),
    )
    .with_option(string_option("unit", "EUR"));
    let built = Schema::new(vec![amount])
        .expect("built schema")
        .with_option(string_option("owner", "finance"));

    let mut fixed_decimal = logical("beam:logical_type:fixed_decimal:v1", atomic(A::Bytes));
    if let Some(ProtoTypeInfo::LogicalType(l)) = fixed_decimal.type_info.as_mut() {
        l.argument_type = Some(Box::new(row(schema(
            "",
            vec![
                field("precision", atomic(A::Int32)),
                field("scale", atomic(A::Int32)),
            ],
        ))));
        l.argument = Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::RowValue(proto::Row {
                values: vec![atomic_value(V::Int32(10)), atomic_value(V::Int32(2))],
            })),
        });
    }
    let mut amount = field("amount", fixed_decimal);
    amount.options = vec![option(
        "unit",
        atomic(A::String),
        Some(atomic_value(V::String("EUR".to_string()))),
    )];
    let mut expected = schema("", vec![amount]);
    expected.options = vec![option(
        "owner",
        atomic(A::String),
        Some(atomic_value(V::String("finance".to_string()))),
    )];
    assert_proto(&built, &expected);
}

#[test]
fn option_values_must_match_their_type() {
    use proto::atomic_type_value::Value as V;

    assert!(matches!(
        TypedValue::new(FieldType::int32(), Some(FieldValue::Int64(1))),
        Err(SchemaError::ValueTypeMismatch { .. })
    ));
    assert!(matches!(
        TypedValue::new(FieldType::int32(), None),
        Err(SchemaError::UnexpectedNull { .. })
    ));
    assert!(matches!(
        TypedValue::new(
            FieldType::array(FieldType::string()),
            Some(FieldValue::Array(vec![Some(FieldValue::Boolean(true))]))
        ),
        Err(SchemaError::ValueTypeMismatch { .. })
    ));

    // A schema keeps an option value from the proto as it is. Reading a value that does not
    // fit its type is an error, not a truncation.
    let decode = |option: proto::Option| {
        let mut with_option = schema("", Vec::new());
        with_option.options = vec![option];
        Schema::from_proto_bytes(&with_option.encode_to_vec())
    };
    let read = |option: proto::Option| decode(option).unwrap().options[0].value.value();
    assert!(matches!(
        read(option(
            "byte",
            atomic(A::Byte),
            Some(atomic_value(V::Byte(300)))
        )),
        Err(SchemaError::ValueOutOfRange { .. })
    ));
    assert!(matches!(
        read(option(
            "wrong",
            atomic(A::Int64),
            Some(atomic_value(V::String("x".into())))
        )),
        Err(SchemaError::ValueTypeMismatch { .. })
    ));
    assert!(matches!(
        read(option("null", atomic(A::Int64), None)),
        Err(SchemaError::UnexpectedNull { .. })
    ));
    assert_eq!(
        decode(proto::Option {
            name: "untyped".to_string(),
            ..Default::default()
        }),
        Err(proto_conversion("Missing type for option untyped"))
    );
}

/// A row option value with more values than its schema has fields is an error, not a
/// truncation.
#[test]
fn a_row_option_value_must_have_one_value_per_field() {
    use proto::atomic_type_value::Value as V;

    let row_type = row(schema("", vec![field("a", atomic(A::Int64))]));
    let row_value = |count: usize| proto::FieldValue {
        field_value: Some(proto::field_value::FieldValue::RowValue(proto::Row {
            values: vec![atomic_value(V::Int64(1)); count],
        })),
    };
    let read = |count: usize| {
        let mut with_option = schema("", Vec::new());
        with_option.options = vec![option("r", row_type.clone(), Some(row_value(count)))];
        Schema::from_proto_bytes(&with_option.encode_to_vec())
            .unwrap()
            .options[0]
            .value
            .value()
    };
    assert!(read(1).is_ok());
    assert_eq!(
        read(2),
        Err(SchemaError::ValueCountMismatch {
            expected: 1,
            actual: 2
        })
    );
}
