/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Streaming Arrow-to-Beam row emission and boundary wire-encoding tests.

use std::sync::Arc;

use beam::Instant;
use beam::coders::{Coder, Context, PaneInfo, RowCoder, VarIntCoder, WindowedHeader};
use beam::internals::{ElementSink, HandlerContext};
use beam::schema::{BeamRow, FieldType, FieldValue, Row, RowElement, Schema};
use beam_io_arrow::arrow_array::types::Int32Type;
use beam_io_arrow::arrow_array::{
    Array, ArrayRef, DictionaryArray, Int32Array, RecordBatch, StringArray,
};
use beam_io_arrow::arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use beam_io_arrow::{
    ArrowBridgeError, BeamRowCodec, RowCodec, RowOutput, SchemaRowCodec,
    encoded_rows_to_record_batch, record_batch_to_beam_rows, record_batch_to_encoded_rows,
    record_batch_to_rows,
};

#[derive(Debug, Clone, PartialEq, BeamRow)]
struct SignedSample {
    n: i32,
    tag: Option<String>,
}

#[test]
fn negative_int32_uses_zero_extended_varint_across_all_row_paths() {
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("n", DataType::Int32, false),
        ArrowField::new("tag", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int32Array::from(vec![-1, i32::MIN, 0, i32::MAX])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                Some("minus_one"),
                None,
                Some("zero"),
                Some("max"),
            ])),
        ],
    )
    .unwrap();

    let schema = Arc::new(SignedSample::beam_schema());
    let expected_rows = record_batch_to_rows(&batch, &schema).unwrap();
    let encoded_rows = record_batch_to_encoded_rows(&batch, &schema).unwrap();
    assert_eq!(encoded_rows.len(), 4);

    // Every encoded row must decode cleanly through RowCoder (which enforces 0..=u32::MAX).
    let coder = RowCoder::new(Arc::clone(&schema));
    for (bytes, expected) in encoded_rows.iter().zip(&expected_rows) {
        let mut cursor = bytes.as_slice();
        let decoded = coder.decode(&mut cursor, Context::Nested).unwrap();
        assert!(cursor.is_empty());
        assert_eq!(&decoded, expected);
    }

    // BeamRowCodec streaming and batch decoding must both handle negative INT32 values.
    let expected_typed = vec![
        SignedSample {
            n: -1,
            tag: Some("minus_one".into()),
        },
        SignedSample {
            n: i32::MIN,
            tag: None,
        },
        SignedSample {
            n: 0,
            tag: Some("zero".into()),
        },
        SignedSample {
            n: i32::MAX,
            tag: Some("max".into()),
        },
    ];
    assert_eq!(
        record_batch_to_beam_rows::<SignedSample>(&batch).unwrap(),
        expected_typed
    );

    let typed_codec = BeamRowCodec::<SignedSample>::new();
    let mut streamed = Vec::new();
    typed_codec
        .for_each_row(&batch, &mut |row| {
            streamed.push(row);
            Ok(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(streamed, expected_typed);

    let mut typed_sink = Vec::<Vec<u8>>::new();
    let mut hctx = HandlerContext::new(&mut typed_sink);
    let mut ctx = hctx.as_process_context::<SignedSample>();
    typed_codec.emit_batch(&batch, &mut ctx).unwrap().unwrap();
    assert_eq!(typed_sink, encoded_rows);

    // Roundtrip encoded bytes back into Arrow.
    let slices: Vec<&[u8]> = encoded_rows.iter().map(Vec::as_slice).collect();
    let roundtripped = encoded_rows_to_record_batch(&schema, slices).unwrap();
    assert_eq!(
        record_batch_to_rows(&roundtripped, &schema).unwrap(),
        expected_rows
    );

    // Out-of-range varints (sign-extended negative or above u32::MAX) are rejected for INT32.
    let int_only = Arc::new(
        Schema::builder()
            .field("n", FieldType::int32())
            .build()
            .expect("unique fields"),
    );
    for bad_value in [-1i64, i64::from(u32::MAX) + 1] {
        let mut bad_wire = vec![0x01, 0x00];
        VarIntCoder::encode_varint_to_vec(bad_value, &mut bad_wire);
        assert!(matches!(
            encoded_rows_to_record_batch(&int_only, [bad_wire.as_slice()]),
            Err(ArrowBridgeError::InvalidEncoding { .. })
        ));
    }
}

#[test]
fn emit_batch_handles_windowed_headers_timestamp_bounds_and_errors() {
    struct RecordingSink {
        windowed: Vec<(Vec<u8>, Vec<u8>)>,
        fail_after: Option<usize>,
    }

    impl ElementSink for RecordingSink {
        fn push(&mut self, bytes: Vec<u8>) -> Result<(), String> {
            self.push_bytes(&bytes)
        }

        fn push_bytes(&mut self, bytes: &[u8]) -> Result<(), String> {
            self.push_windowed_bytes(WindowedHeader::EMPTY, bytes)
        }

        fn push_windowed_bytes(
            &mut self,
            header: &WindowedHeader,
            bytes: &[u8],
        ) -> Result<(), String> {
            if self
                .fail_after
                .is_some_and(|limit| self.windowed.len() >= limit)
            {
                return Err("sink full".to_string());
            }
            self.windowed
                .push((header.as_bytes().to_vec(), bytes.to_vec()));
            Ok(())
        }
    }

    let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "n",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(Int32Array::from(vec![10, -20])) as ArrayRef],
    )
    .unwrap();
    let schema = Arc::new(
        Schema::builder()
            .field("n", FieldType::int32())
            .build()
            .expect("unique fields"),
    );
    let encoded_codec = SchemaRowCodec::new(Arc::clone(&schema)).with_output(RowOutput::Encoded);
    let expected = record_batch_to_encoded_rows(&batch, &schema).unwrap();

    // Non-empty WindowedHeader takes the push_windowed_bytes branch.
    let header = WindowedHeader::global(42, PaneInfo::NO_FIRING);
    let mut sink = RecordingSink {
        windowed: Vec::new(),
        fail_after: None,
    };
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(&header);
        let mut ctx = hctx.as_process_context::<RowElement>();
        encoded_codec.emit_batch(&batch, &mut ctx).unwrap().unwrap();
    }
    assert_eq!(sink.windowed.len(), 2);
    assert_eq!(
        sink.windowed[0],
        (header.as_bytes().to_vec(), expected[0].clone())
    );
    assert_eq!(
        sink.windowed[1],
        (header.as_bytes().to_vec(), expected[1].clone())
    );

    // Out-of-bounds default timestamp surfaces as inner Err.
    let bad_header = WindowedHeader::global(Instant::MAX.as_millis() + 1, PaneInfo::NO_FIRING);
    let mut sink = RecordingSink {
        windowed: Vec::new(),
        fail_after: None,
    };
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(&bad_header);
        let mut ctx = hctx.as_process_context::<RowElement>();
        let inner = encoded_codec
            .emit_batch(&batch, &mut ctx)
            .expect("conversion succeeded")
            .expect_err("out-of-bounds timestamp rejected");
        assert!(inner.to_string().contains("Cannot output with timestamp"));
    }
    assert!(sink.windowed.is_empty());

    // Downstream sink error on emit_batch surfaces as Ok(Err(_)) and stops emitting.
    let mut sink = RecordingSink {
        windowed: Vec::new(),
        fail_after: Some(1),
    };
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(&header);
        let mut ctx = hctx.as_process_context::<RowElement>();
        let inner = encoded_codec
            .emit_batch(&batch, &mut ctx)
            .expect("conversion succeeded")
            .expect_err("sink failure propagated");
        assert!(inner.to_string().contains("sink full"));
    }
    assert_eq!(sink.windowed.len(), 1);

    // Mid-batch Arrow conversion error surfaces as outer Err after earlier rows emitted.
    let nullable_arrow = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "n",
        DataType::Int32,
        true,
    )]));
    let null_mid_batch = RecordBatch::try_new(
        nullable_arrow,
        vec![Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])) as ArrayRef],
    )
    .unwrap();
    let mut sink = RecordingSink {
        windowed: Vec::new(),
        fail_after: None,
    };
    {
        let mut hctx = HandlerContext::new(&mut sink);
        let mut ctx = hctx.as_process_context::<RowElement>();
        let outer = encoded_codec.emit_batch(&null_mid_batch, &mut ctx);
        assert!(matches!(
            outer,
            Err(ArrowBridgeError::UnexpectedNull { .. })
        ));
    }
    assert_eq!(sink.windowed.len(), 1);
}

#[test]
fn dictionary_with_non_null_keys_and_null_values_preserves_nulls() {
    let keys = Int32Array::from(vec![0, 1, 0]);
    let values = Arc::new(StringArray::from(vec![Some("ok"), None])) as ArrayRef;
    let dict = DictionaryArray::<Int32Type>::try_new(keys, values).unwrap();
    let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "label",
        dict.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(arrow_schema, vec![Arc::new(dict) as ArrayRef]).unwrap();
    let schema = Arc::new(
        Schema::builder()
            .nullable_field("label", FieldType::string())
            .build()
            .expect("unique fields"),
    );

    let rows = record_batch_to_rows(&batch, &schema).unwrap();
    let expected = vec![
        Row::new(
            Arc::clone(&schema),
            vec![Some(FieldValue::String("ok".into()))],
        )
        .unwrap(),
        Row::new(Arc::clone(&schema), vec![None]).unwrap(),
        Row::new(
            Arc::clone(&schema),
            vec![Some(FieldValue::String("ok".into()))],
        )
        .unwrap(),
    ];
    assert_eq!(rows, expected);

    let encoded = record_batch_to_encoded_rows(&batch, &schema).unwrap();
    let coder = RowCoder::new(Arc::clone(&schema));
    let decoded: Vec<Row> = encoded
        .iter()
        .map(|bytes| {
            coder
                .decode(&mut bytes.as_slice(), Context::Nested)
                .unwrap()
        })
        .collect();
    assert_eq!(decoded, expected);
}
