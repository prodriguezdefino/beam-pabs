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

//! Tests for portable logical type [`BeamField`] implementations and `standard_coders.yaml`
//! wire parity.

use std::str::FromStr;
use std::sync::Arc;

use beam_core::Instant;
use beam_core::coders::{CoderError, DefaultCoder, FieldMapCache, RowCoder};
use beam_core::schema::{
    BeamField, BeamRow, Field, FieldType, FieldValue, Row, Schema, SchemaError, SchemaOption,
    TypeInfo, TypedValue, URN_DATE, URN_DECIMAL, URN_MICROS_INSTANT, URN_MILLIS_INSTANT,
};
use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;

use super::common::logical;

#[derive(Debug, PartialEq, BeamRow)]
#[beam(crate = "beam_core")]
struct LogicalRecord {
    ts: DateTime<Utc>,
    day: NaiveDate,
    amount: Decimal,
    instant: Instant,
}

fn logical_urn(ft: FieldType) -> Option<String> {
    match ft.type_info {
        TypeInfo::Logical { urn, .. } => Some(urn),
        _ => None,
    }
}

#[test]
fn logical_beam_field_types_round_trip_and_match_row_coder_bytes() {
    assert_eq!(
        logical_urn(DateTime::<Utc>::beam_field_type()).as_deref(),
        Some(URN_MICROS_INSTANT)
    );
    assert_eq!(
        logical_urn(NaiveDate::beam_field_type()).as_deref(),
        Some(URN_DATE)
    );
    assert_eq!(
        logical_urn(Decimal::beam_field_type()).as_deref(),
        Some(URN_DECIMAL)
    );
    assert_eq!(
        logical_urn(Instant::beam_field_type()).as_deref(),
        Some(URN_MILLIS_INSTANT)
    );

    let samples = [
        LogicalRecord {
            ts: DateTime::from_timestamp(1_597_328_054, 123_456_000).unwrap(),
            day: NaiveDate::from_ymd_opt(2024, 2, 29).unwrap(),
            amount: Decimal::new(12345, 2),
            instant: Instant::from_millis(1_597_328_054_123),
        },
        LogicalRecord {
            ts: DateTime::from_timestamp(-1, 500_000_000).unwrap(),
            day: NaiveDate::from_ymd_opt(1969, 12, 31).unwrap(),
            amount: Decimal::new(-9876, 3),
            instant: Instant::from_millis(-1),
        },
        LogicalRecord {
            ts: DateTime::UNIX_EPOCH,
            day: NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
            amount: Decimal::ZERO,
            instant: Instant::from_millis(0),
        },
    ];

    for record in samples {
        let row = record.to_row().unwrap();
        let struct_wire = record.encode().unwrap();
        let row_wire = row.to_row_bytes().unwrap();
        assert_eq!(struct_wire, row_wire);
        assert_eq!(LogicalRecord::decode(&struct_wire).unwrap(), record);
        assert_eq!(LogicalRecord::from_row(&row).unwrap(), record);
    }
}

#[test]
fn datetime_floors_sub_microsecond_nanos_and_rejects_leap_second_micros() {
    // Sub-microsecond nanoseconds floor toward negative infinity on both sides of the epoch.
    let pre_epoch_near_zero = DateTime::from_timestamp(-1, 999_999_999).unwrap();
    let pre_epoch_start = DateTime::from_timestamp(-1, 500).unwrap();
    let post_epoch = DateTime::from_timestamp(10, 123_999).unwrap();

    for (input, expected_sec, expected_us) in [
        (pre_epoch_near_zero, -1_i64, 999_999_i64),
        (pre_epoch_start, -1_i64, 0_i64),
        (post_epoch, 10_i64, 123_i64),
    ] {
        let fv = input.to_field_value().unwrap().unwrap();
        let FieldValue::Row(ref row) = fv else {
            panic!("expected row representation");
        };
        assert_eq!(row.get_i64("seconds").unwrap(), Some(expected_sec));
        assert_eq!(row.get_i64("micros").unwrap(), Some(expected_us));
        let mut wire = Vec::new();
        input.encode_field(&mut wire).unwrap();
        let decoded = DateTime::<Utc>::decode_field(&mut wire.as_slice()).unwrap();
        assert_eq!(
            decoded,
            DateTime::from_timestamp(expected_sec, u32::try_from(expected_us * 1_000).unwrap())
                .unwrap()
        );
    }

    // Valid upper bound 999_999 succeeds on second 59; leap-second micros >= 1_000_000 and < 0 fail.
    let repr = Arc::new(
        Schema::new(vec![
            Field::new("seconds", FieldType::int64()),
            Field::new("micros", FieldType::int64()),
        ])
        .unwrap(),
    );
    let ok_row = Row::new(
        Arc::clone(&repr),
        vec![
            Some(FieldValue::Int64(59)),
            Some(FieldValue::Int64(999_999)),
        ],
    )
    .unwrap();
    assert_eq!(
        DateTime::<Utc>::from_field_value(Some(&FieldValue::Row(ok_row))).unwrap(),
        DateTime::from_timestamp(59, 999_999_000).unwrap()
    );

    for bad_micros in [-1_i64, 1_000_000, 1_500_000] {
        let bad_row = Row::new(
            Arc::clone(&repr),
            vec![
                Some(FieldValue::Int64(59)),
                Some(FieldValue::Int64(bad_micros)),
            ],
        )
        .unwrap();
        assert!(matches!(
            DateTime::<Utc>::from_field_value(Some(&FieldValue::Row(bad_row.clone()))),
            Err(SchemaError::ValueOutOfRange { .. })
        ));
        let wire = bad_row.to_row_bytes().unwrap();
        assert!(matches!(
            DateTime::<Utc>::decode_field(&mut wire.as_slice()),
            Err(CoderError::Schema(SchemaError::ValueOutOfRange { .. }))
        ));
    }

    // Reordered micros_instant representation falls back cleanly through decode_field_with_type.
    let reordered_repr = Arc::new(
        Schema::new(vec![
            Field::new("micros", FieldType::int64()),
            Field::new("seconds", FieldType::int64()),
        ])
        .unwrap(),
    );
    let reordered_ft = logical(
        URN_MICROS_INSTANT,
        FieldType::row(Arc::clone(&reordered_repr)),
    );
    assert!(!DateTime::<Utc>::matches_type_info(&reordered_ft.type_info));
    let wire = Row::new(
        reordered_repr,
        vec![Some(FieldValue::Int64(456)), Some(FieldValue::Int64(12))],
    )
    .unwrap()
    .to_row_bytes()
    .unwrap();
    assert_eq!(
        DateTime::<Utc>::decode_field_with_type(&reordered_ft, &mut wire.as_slice()).unwrap(),
        DateTime::from_timestamp(12, 456_000).unwrap()
    );
}

#[test]
fn matches_type_info_enforces_representation_and_static_encoding_and_error_paths() {
    // Reject nullable and mismatched representations for all 4 logical types across
    // both `matches_type_info` and `decode_field_with_type`.
    let valid_repr = Arc::new(
        Schema::new(vec![
            Field::new("seconds", FieldType::int64()),
            Field::new("micros", FieldType::int64()),
        ])
        .unwrap(),
    );
    let nullable_micros = logical(
        URN_MICROS_INSTANT,
        FieldType::row(Arc::clone(&valid_repr)).with_nullable(true),
    );
    assert!(!DateTime::<Utc>::matches_type_info(
        &nullable_micros.type_info
    ));
    assert!(matches!(
        DateTime::<Utc>::decode_field_with_type(&nullable_micros, &mut &[2, 0, 0, 0][..]),
        Err(CoderError::Format(_))
    ));
    for null_wire in [[2u8, 1, 0x01, 0], [2u8, 1, 0x02, 0]] {
        assert!(matches!(
            DateTime::<Utc>::decode_field(&mut null_wire.as_slice()),
            Err(CoderError::Schema(SchemaError::UnexpectedNull { .. }))
        ));
    }

    assert!(!NaiveDate::matches_type_info(
        &logical(URN_DATE, FieldType::int64().with_nullable(true)).type_info
    ));

    let nullable_dec = logical(URN_DECIMAL, FieldType::bytes().with_nullable(true));
    let string_dec = logical(URN_DECIMAL, FieldType::string());
    assert!(!Decimal::matches_type_info(&nullable_dec.type_info));
    assert!(!Decimal::matches_type_info(&string_dec.type_info));
    assert!(matches!(
        Decimal::decode_field_with_type(&nullable_dec, &mut &[0, 1, 0][..]),
        Err(CoderError::Format(_))
    ));
    assert!(matches!(
        Decimal::decode_field_with_type(&string_dec, &mut &[2, b'o', b'k'][..]),
        Err(CoderError::Schema(SchemaError::ValueTypeMismatch { .. }))
    ));

    let nullable_inst = logical(URN_MILLIS_INSTANT, FieldType::int64().with_nullable(true));
    let string_inst = logical(URN_MILLIS_INSTANT, FieldType::string());
    assert!(!Instant::matches_type_info(&nullable_inst.type_info));
    assert!(!Instant::matches_type_info(&string_inst.type_info));
    assert!(matches!(
        Instant::decode_field_with_type(&nullable_inst, &mut &[0; 8][..]),
        Err(CoderError::Format(_))
    ));
    assert!(matches!(
        Instant::decode_field_with_type(&string_inst, &mut &[2, b'o', b'k'][..]),
        Err(CoderError::Schema(SchemaError::ValueTypeMismatch { .. }))
    ));

    let static_opt = SchemaOption::new(
        "beam:option:row:static_encoding",
        TypedValue::new(FieldType::boolean(), Some(FieldValue::Boolean(true))).unwrap(),
    );
    let static_repr = Arc::new((*valid_repr).clone().with_option(static_opt));
    assert!(!DateTime::<Utc>::matches_type_info(
        &logical(URN_MICROS_INSTANT, FieldType::row(static_repr)).type_info
    ));

    // decode_null and from_field_value(None) fail on all 4 types.
    assert!(matches!(
        DateTime::<Utc>::decode_null(),
        Err(CoderError::Schema(SchemaError::UnexpectedNull { .. }))
    ));
    assert!(matches!(
        NaiveDate::decode_null(),
        Err(CoderError::Schema(SchemaError::UnexpectedNull { .. }))
    ));
    assert!(matches!(
        Decimal::decode_null(),
        Err(CoderError::Schema(SchemaError::UnexpectedNull { .. }))
    ));
    assert!(matches!(
        Instant::decode_null(),
        Err(CoderError::Schema(SchemaError::UnexpectedNull { .. }))
    ));

    // Type mismatches, out-of-range days, empty/trailing decimal payloads.
    assert!(matches!(
        DateTime::<Utc>::from_field_value(Some(&FieldValue::Int32(42))),
        Err(SchemaError::ValueTypeMismatch { .. })
    ));
    assert!(matches!(
        NaiveDate::from_field_value(Some(&FieldValue::String("bad".into()))),
        Err(SchemaError::ValueTypeMismatch { .. })
    ));
    assert!(matches!(
        NaiveDate::from_field_value(Some(&FieldValue::Int64(i64::MAX))),
        Err(SchemaError::ValueOutOfRange { .. })
    ));
    assert!(matches!(
        Instant::from_field_value(Some(&FieldValue::Boolean(true))),
        Err(SchemaError::ValueTypeMismatch { .. })
    ));
    assert!(matches!(
        Decimal::from_field_value(Some(&FieldValue::Boolean(true))),
        Err(SchemaError::ValueTypeMismatch { .. })
    ));
    assert!(matches!(
        Decimal::from_field_value(Some(&FieldValue::Bytes(Vec::new()))),
        Err(SchemaError::LogicalTypeEncoding(_))
    ));
    // Trailing byte after valid decimal payload (scale=1, len=1, unscaled=0x0A, trailing=0xFF).
    assert!(matches!(
        Decimal::from_field_value(Some(&FieldValue::Bytes(vec![0x01, 0x01, 0x0A, 0xFF]))),
        Err(SchemaError::LogicalTypeEncoding(_))
    ));
    // Negative scale in row payload normalizes to scale 0.
    let java_neg2_row = [0xFE, 0xFF, 0xFF, 0xFF, 0x0F, 0x01, 0x01];
    assert_eq!(
        Decimal::decode_field(&mut java_neg2_row.as_slice()).unwrap(),
        Decimal::from(100)
    );
}

#[test]
fn logical_beam_row_matches_standard_coders_yaml_golden_vectors() {
    // standard_coders.yaml: micros_instant row example.
    #[derive(Debug, PartialEq, BeamRow)]
    #[beam(crate = "beam_core")]
    struct MicrosRow {
        f_timestamp: DateTime<Utc>,
        f_string: String,
        f_int: i64,
    }
    let micros_golden = b"\x03\x00\x02\x00\xb6\x95\xd5\xf9\x05\xc0\xc4\x07\x1b2020-08-13T14:14:14.123456Z\xc0\xf7\x85\xda\xae\x98\xeb\x02";
    let micros_expected = MicrosRow {
        f_timestamp: DateTime::from_timestamp(1_597_328_054, 123_456_000).unwrap(),
        f_string: "2020-08-13T14:14:14.123456Z".into(),
        f_int: 1_597_328_054_123_456,
    };
    assert_eq!(micros_expected.encode().unwrap(), micros_golden);
    assert_eq!(MicrosRow::decode(micros_golden).unwrap(), micros_expected);

    // standard_coders.yaml: millis_instant row example.
    #[derive(Debug, PartialEq, BeamRow)]
    #[beam(crate = "beam_core")]
    struct MillisRow {
        f_timestamp: Instant,
        f_string: String,
        f_int: i64,
    }
    let millis_golden =
        b"\x03\x00\x80\x00\x01s\xe8+\xd7k\x182020-08-13T14:14:14.123Z\xeb\xae\xaf\xc1\xbe.";
    let millis_expected = MillisRow {
        f_timestamp: Instant::from_millis(1_597_328_054_123),
        f_string: "2020-08-13T14:14:14.123Z".into(),
        f_int: 1_597_328_054_123,
    };
    assert_eq!(millis_expected.encode().unwrap(), millis_golden);
    assert_eq!(MillisRow::decode(millis_golden).unwrap(), millis_expected);

    // standard_coders.yaml: decimal row examples.
    #[derive(Debug, PartialEq, BeamRow)]
    #[beam(crate = "beam_core")]
    struct DecimalRow {
        f_float: f32,
        f_decimal: Decimal,
    }
    let cases: [(&[u8], &str); 4] = [
        (b"\x02\x00\x00\x00\x00\x00\x01\x01\x00", "0.0"),
        (b"\x02\x00?\x80\x00\x00\x01\x01\n", "1.0"),
        (b"\x02\x00@I\x0eV\x04\x02z\xb7", "3.1415"),
        (b"\x02\x00\xc2\xc8>\xfa\x03\x03\xfex\xe5", "-100.123"),
    ];
    let schema = DecimalRow::beam_schema();
    let mut cache = FieldMapCache::<DecimalRow>::new();
    for (wire, num_str) in cases {
        let expected = DecimalRow {
            f_float: num_str.parse().unwrap(),
            f_decimal: Decimal::from_str(num_str).unwrap(),
        };
        assert_eq!(expected.encode().unwrap(), wire);
        assert_eq!(DecimalRow::decode(wire).unwrap(), expected);
        assert_eq!(cache.decode(wire, Some(&schema), None).unwrap(), expected);
        assert_eq!(
            RowCoder::decode_row(&schema, &mut &wire[..])
                .unwrap()
                .to_row_bytes()
                .unwrap(),
            wire
        );
    }
}
