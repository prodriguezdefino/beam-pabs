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

//! Encoded row, `RowBatchBuilder`, and `SchemaRowCodec` round-trip tests.

use std::sync::Arc;

use beam::coders::RowCoder;
use beam::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema};
use beam_io_arrow::arrow_array::builder::{
    Int32Builder, LargeListBuilder, StringDictionaryBuilder,
};
use beam_io_arrow::arrow_array::cast::AsArray;
use beam_io_arrow::arrow_array::types::{Int8Type, TimestampMicrosecondType};
use beam_io_arrow::arrow_array::{
    Array, ArrayRef, Date64Array, Decimal128Array, RecordBatch, TimestampNanosecondArray,
    UInt8Array,
};
use beam_io_arrow::arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema, TimeUnit};
use beam_io_arrow::{
    ArrowBridgeError, RowBatchBuilder, RowCodec, RowOutput, SchemaRowCodec, date_type,
    decimal_type, encoded_rows_to_record_batch, micros_instant_type, millis_instant_type,
    record_batch_to_encoded_rows, record_batch_to_rows, rows_to_record_batch,
};

use super::roundtrip::{full_schema, sample_rows};

/// The row coder bytes of each row.
fn encode(rows: &[Row]) -> Vec<Vec<u8>> {
    rows.iter()
        .map(|row| {
            let mut bytes = Vec::new();
            RowCoder::encode_row(row, &mut bytes).unwrap();
            bytes
        })
        .collect()
}

#[test]
fn encoded_rows_convert_like_decoded_rows() {
    let schema = full_schema();
    let rows = sample_rows(&schema);
    let encoded = encode(&rows);
    let from_bytes =
        encoded_rows_to_record_batch(&schema, encoded.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(from_bytes, rows_to_record_batch(&schema, &rows).unwrap());
}

#[test]
fn encoded_rows_convert_decimals_positions_and_int32_micros() {
    let representation = Schema::builder()
        .field("seconds", FieldType::int64())
        .field("micros", FieldType::int32())
        .build()
        .expect("unique fields");
    let instant_type = FieldType::logical(
        beam::schema::URN_MICROS_INSTANT,
        Vec::new(),
        FieldType::row(representation.clone()),
    );
    // The encoding puts `name` first, then `ts`, then `amount`.
    let schema = Arc::new(
        Schema::builder()
            .add_field(Field::new("ts", instant_type).with_encoding_position(1))
            .add_field(Field::nullable("amount", decimal_type()).with_encoding_position(2))
            .add_field(Field::new("name", FieldType::string()).with_encoding_position(0))
            .build()
            .expect("unique fields"),
    );
    // Scale 2, then the unscaled value 12345 in 2 big-endian bytes.
    let decimal = vec![2, 2, 0x30, 0x39];
    let instant = |seconds, micros| {
        FieldValue::Row(
            Row::new(
                Arc::new(representation.clone()),
                vec![
                    Some(FieldValue::Int64(seconds)),
                    Some(FieldValue::Int32(micros)),
                ],
            )
            .unwrap(),
        )
    };
    let rows = vec![
        Row::new(
            Arc::clone(&schema),
            vec![
                Some(instant(1_714_566_600, 1)),
                Some(FieldValue::Bytes(decimal)),
                Some(FieldValue::String("a".into())),
            ],
        )
        .unwrap(),
        Row::new(
            Arc::clone(&schema),
            vec![
                Some(instant(-1, 999_999)),
                None,
                Some(FieldValue::String("b".into())),
            ],
        )
        .unwrap(),
    ];
    let encoded = encode(&rows);
    let from_bytes =
        encoded_rows_to_record_batch(&schema, encoded.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(from_bytes, rows_to_record_batch(&schema, &rows).unwrap());
    let micros = from_bytes
        .column(0)
        .as_primitive::<TimestampMicrosecondType>();
    assert_eq!(micros.value(0), 1_714_566_600_000_001);
}

#[test]
fn an_encoded_rows_builder_starts_again_after_finish() {
    let schema = full_schema();
    let rows = sample_rows(&schema);
    let encoded = encode(&rows);
    let mut builder = RowBatchBuilder::new(&schema).unwrap();
    builder.append_encoded(&encoded[0]).unwrap();
    let first = builder.finish().unwrap();
    builder.append_encoded(&encoded[1]).unwrap();
    let second = builder.finish().unwrap();
    assert!(builder.is_empty());
    assert_eq!(first, rows_to_record_batch(&schema, &rows[..1]).unwrap());
    assert_eq!(second, rows_to_record_batch(&schema, &rows[1..]).unwrap());
}

#[test]
fn a_batch_builder_takes_row_coder_bytes_and_rows_alike() {
    let schema = full_schema();
    let rows = sample_rows(&schema);
    let encoded = encode(&rows);
    let mut builder = RowBatchBuilder::new(&schema).unwrap();
    builder
        .append(&RowElement::Encoded(encoded[0].clone()))
        .unwrap();
    builder.append(&RowElement::Row(rows[1].clone())).unwrap();
    assert_eq!(
        builder.finish().unwrap(),
        rows_to_record_batch(&schema, &rows).unwrap()
    );
}

#[test]
fn a_schema_row_codec_reads_rows_in_the_form_that_it_is_set_to() {
    let schema = full_schema();
    let rows = sample_rows(&schema);
    let batch = rows_to_record_batch(&schema, &rows).unwrap();

    let values = SchemaRowCodec::new(Arc::clone(&schema));
    let expected: Vec<RowElement> = rows.iter().cloned().map(RowElement::Row).collect();
    assert_eq!(values.decode_batch(&batch).unwrap(), expected);

    let encoded = SchemaRowCodec::new(Arc::clone(&schema)).with_output(RowOutput::Encoded);
    let expected: Vec<RowElement> = encode(&rows).into_iter().map(RowElement::Encoded).collect();
    assert_eq!(encoded.decode_batch(&batch).unwrap(), expected);

    // Streaming emission matches decode_batch for both RowOutput modes, and emits borrowed bytes.
    let mut streamed_values = Vec::new();
    values
        .for_each_row(&batch, &mut |elem| {
            streamed_values.push(elem);
            Ok(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(streamed_values, values.decode_batch(&batch).unwrap());

    let mut streamed_encoded = Vec::new();
    encoded
        .for_each_row(&batch, &mut |elem| {
            streamed_encoded.push(elem);
            Ok(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(streamed_encoded, expected);

    let mut sink = Vec::<Vec<u8>>::new();
    let mut hctx = beam::internals::HandlerContext::new(&mut sink);
    let mut ctx = hctx.as_process_context::<RowElement>();
    encoded.emit_batch(&batch, &mut ctx).unwrap().unwrap();
    assert_eq!(sink, encode(&rows));

    // A downstream emit failure surfaces as Ok(Err(_)) rather than an Arrow conversion error.
    let inner_err = values
        .for_each_row(&batch, &mut |_| Err(beam::Error::msg("downstream failed")))
        .expect("conversion succeeded")
        .expect_err("emit error propagated");
    assert!(inner_err.to_string().contains("downstream failed"));
}

#[test]
fn encoded_rows_reject_nulls_in_required_fields_and_bad_bytes() {
    let required = Arc::new(
        Schema::builder()
            .field("x", FieldType::int32())
            .build()
            .expect("unique fields"),
    );
    let nullable = Arc::new(
        Schema::builder()
            .nullable_field("x", FieldType::int32())
            .build()
            .expect("unique fields"),
    );
    let null = encode(&[Row::new(Arc::clone(&nullable), vec![None]).unwrap()]);
    assert!(matches!(
        encoded_rows_to_record_batch(&required, [null[0].as_slice()]),
        Err(ArrowBridgeError::UnexpectedNull { .. })
    ));
    let text = Arc::new(
        Schema::builder()
            .field("s", FieldType::string())
            .build()
            .expect("unique fields"),
    );
    let row =
        encode(&[Row::new(Arc::clone(&text), vec![Some(FieldValue::from("hello"))]).unwrap()]);
    let truncated = &row[0][..row[0].len() - 1];
    assert!(matches!(
        encoded_rows_to_record_batch(&text, [truncated]),
        Err(ArrowBridgeError::InvalidEncoding { .. })
    ));
}

#[test]
fn a_batch_encodes_like_its_decoded_rows() {
    let schema = full_schema();
    let rows = sample_rows(&schema);
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    assert_eq!(
        record_batch_to_encoded_rows(&batch, &schema).unwrap(),
        encode(&record_batch_to_rows(&batch, &schema).unwrap())
    );
    assert_eq!(
        record_batch_to_encoded_rows(&batch, &schema).unwrap(),
        encode(&rows)
    );
}

#[test]
fn a_batch_of_lenient_arrow_types_encodes_like_its_decoded_rows() {
    let mut names = StringDictionaryBuilder::<Int8Type>::new();
    names.append_value("a");
    names.append_null();
    let mut lists = LargeListBuilder::new(Int32Builder::new());
    lists.values().append_value(1);
    lists.values().append_null();
    lists.append(true);
    lists.append(false);
    let arrow = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("name", names.finish().data_type().clone(), true),
        ArrowField::new("small", DataType::UInt8, false),
        ArrowField::new(
            "xs",
            DataType::LargeList(Arc::new(ArrowField::new("item", DataType::Int32, true))),
            true,
        ),
        ArrowField::new(
            "at",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        ArrowField::new("day", DataType::Date64, false),
        ArrowField::new("amount", DataType::Decimal128(10, 2), true),
    ]));
    let mut names = StringDictionaryBuilder::<Int8Type>::new();
    names.append_value("a");
    names.append_null();
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(names.finish()) as ArrayRef,
            Arc::new(UInt8Array::from(vec![7, 255])),
            Arc::new(lists.finish()),
            Arc::new(
                TimestampNanosecondArray::from(vec![-1_500, 1_700_000_000_000_000_123])
                    .with_timezone("UTC"),
            ),
            Arc::new(Date64Array::from(vec![86_400_000, -1])),
            Arc::new(
                Decimal128Array::from(vec![Some(-12_345), None])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    let schema = Arc::new(
        Schema::builder()
            .nullable_field("name", FieldType::string())
            .field("small", FieldType::int32())
            .nullable_field(
                "xs",
                FieldType::array(FieldType::int64().with_nullable(true)),
            )
            .field("at", micros_instant_type())
            .field("day", date_type())
            .nullable_field("amount", decimal_type())
            .build()
            .expect("unique fields"),
    );
    let rows = record_batch_to_rows(&batch, &schema).unwrap();
    assert_eq!(
        record_batch_to_encoded_rows(&batch, &schema).unwrap(),
        encode(&rows)
    );
}

#[test]
fn millis_instant_encoded_rows_use_shifted_big_endian_wire_bytes() {
    let schema = Arc::new(
        Schema::builder()
            .field("ms", millis_instant_type())
            .build()
            .expect("unique fields"),
    );
    let mut pre_epoch = vec![0x01, 0x00];
    pre_epoch.extend_from_slice(&((-1_000i64 as u64) ^ (1 << 63)).to_be_bytes());
    let mut post_epoch = vec![0x01, 0x00];
    post_epoch.extend_from_slice(&((1_700_000_000_000u64) ^ (1 << 63)).to_be_bytes());

    let batch =
        encoded_rows_to_record_batch(&schema, [pre_epoch.as_slice(), post_epoch.as_slice()])
            .unwrap();
    let rows = record_batch_to_rows(&batch, &schema).unwrap();
    assert_eq!(rows[0].values(), &[Some(FieldValue::Int64(-1_000))]);
    assert_eq!(
        rows[1].values(),
        &[Some(FieldValue::Int64(1_700_000_000_000))]
    );
    assert_eq!(
        record_batch_to_encoded_rows(&batch, &schema).unwrap(),
        vec![pre_epoch, post_epoch]
    );
}
