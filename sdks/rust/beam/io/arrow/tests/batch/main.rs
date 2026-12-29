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

use beam::coders::{Coder, CoderRegistry, Context, DefaultCoder};
use beam::schema::{BeamRow, FieldType, FieldValue, Row, Schema};
use beam::transforms::BatchConverter;
use beam_io_arrow::arrow_array::types::Int32Type;
use beam_io_arrow::arrow_array::{ArrayRef, DictionaryArray, Int64Array, RecordBatch, StructArray};
use beam_io_arrow::arrow_schema::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema};
use beam_io_arrow::{
    ArrowBeamRowBatchConverter, ArrowRecordBatch, ArrowRecordBatchCoder, ArrowRowBatchConverter,
    BeamRowCodec, RowBatcher, RowCodec, decode_batch, encode_batch, schema_bytes,
};

#[derive(Clone, Debug, PartialEq, BeamRow)]
struct MetricRecord {
    id: String,
    score: f64,
    count: i64,
}

#[test]
fn test_arrow_beam_row_batch_converter_roundtrip() {
    let converter = ArrowBeamRowBatchConverter::<MetricRecord>::new();

    let records = vec![
        MetricRecord {
            id: "cpu".to_string(),
            score: 0.85,
            count: 42,
        },
        MetricRecord {
            id: "mem".to_string(),
            score: 0.62,
            count: 100,
        },
    ];

    let mut buffer = converter.create_buffer();
    for rec in records.clone() {
        converter.push(&mut buffer, rec).expect("push succeeds");
    }
    assert_eq!(converter.buffer_len(&buffer), 2);

    let batch: ArrowRecordBatch = converter.finish_batch(buffer).expect("finish succeeds");
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 3);

    let decoded: Vec<MetricRecord> = converter.explode(batch).expect("explode succeeds");
    assert_eq!(decoded, records);
}

#[test]
fn test_arrow_row_batch_converter_roundtrip() {
    let schema = Arc::new(
        Schema::builder()
            .field("tag", FieldType::string())
            .field("val", FieldType::int64())
            .build()
            .expect("unique fields"),
    );
    let converter = ArrowRowBatchConverter::new(Arc::clone(&schema));

    let rows = vec![
        Row::new(
            Arc::clone(&schema),
            vec![
                Some(FieldValue::String("alpha".into())),
                Some(FieldValue::Int64(10)),
            ],
        )
        .expect("row 1"),
        Row::new(
            schema,
            vec![
                Some(FieldValue::String("beta".into())),
                Some(FieldValue::Int64(20)),
            ],
        )
        .expect("row 2"),
    ];

    let mut buffer = converter.create_buffer();
    for row in rows.clone() {
        converter.push(&mut buffer, row).expect("push row");
    }
    assert_eq!(converter.buffer_len(&buffer), 2);

    let batch = converter.finish_batch(buffer).expect("finish batch");
    assert_eq!(batch.num_rows(), 2);

    let decoded = converter.explode(batch).expect("explode row");
    assert_eq!(decoded, rows);
}

#[test]
fn test_arrow_record_batch_coder_roundtrip() {
    let converter = ArrowBeamRowBatchConverter::<MetricRecord>::new();
    let records = vec![MetricRecord {
        id: "disk".to_string(),
        score: 0.99,
        count: 12,
    }];

    let mut buffer = converter.create_buffer();
    for rec in records {
        converter.push(&mut buffer, rec).expect("push");
    }
    let batch = converter.finish_batch(buffer).expect("finish");

    let coder = ArrowRecordBatch::coder();
    let mut bytes = Vec::new();
    coder
        .encode(&batch, &mut bytes, Context::WholeStream)
        .expect("encode succeeds");

    let mut cursor = &bytes[..];
    let decoded = coder
        .decode(&mut cursor, Context::WholeStream)
        .expect("decode succeeds");

    assert_eq!(decoded.num_rows(), batch.num_rows());
    assert_eq!(decoded.num_columns(), batch.num_columns());
    assert!(cursor.is_empty(), "decode reads the whole element");
}

/// A length prefix larger than the input fails before any buffer of that length exists.
#[test]
fn test_arrow_record_batch_coder_rejects_a_length_past_the_input() {
    let coder = ArrowRecordBatch::coder();
    // The varint of i64::MAX, then 3 bytes.
    let bytes = [
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f, 1, 2, 3,
    ];
    let err = coder
        .decode(&mut &bytes[..], Context::WholeStream)
        .expect_err("the length is past the input");
    assert!(err.to_string().contains("bytes"), "{err}");

    let negative = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
    assert!(
        coder
            .decode(&mut &negative[..], Context::WholeStream)
            .is_err()
    );
}

/// Registry that records each registration and returns its position as the id.
#[derive(Default)]
struct RecordingRegistry(std::cell::RefCell<Vec<(String, Vec<String>)>>);

impl CoderRegistry for RecordingRegistry {
    fn register_coder_with_payload(
        &self,
        urn: &str,
        component_coder_ids: Vec<String>,
        _payload: Vec<u8>,
    ) -> String {
        let mut seen = self.0.borrow_mut();
        seen.push((urn.to_string(), component_coder_ids));
        format!("c{}", seen.len())
    }
}

#[test]
fn test_arrow_record_batch_coder_urn_and_element_round_trip() {
    const URN: &str = "beam:coder:arrow_record_batch:v1";
    assert_eq!(ArrowRecordBatchCoder.urn(), URN);
    assert_eq!(ArrowRecordBatch::coder().urn(), URN);

    let registry = RecordingRegistry::default();
    assert_eq!(ArrowRecordBatch::register_coder(&registry), "c1");
    assert_eq!(*registry.0.borrow(), [(URN.to_string(), Vec::new())]);

    let converter = ArrowBeamRowBatchConverter::<MetricRecord>::new();
    let record = MetricRecord {
        id: "net".to_string(),
        score: 0.5,
        count: 3,
    };
    let mut buffer = converter.create_buffer();
    converter.push(&mut buffer, record.clone()).expect("push");
    let batch = converter.finish_batch(buffer).expect("finish");

    let mut bytes = Vec::new();
    batch.encode_element(&mut bytes).expect("encode");
    assert!(!bytes.is_empty());
    let decoded = ArrowRecordBatch::decode_element(&mut bytes.as_slice()).expect("decode");
    assert_eq!(converter.explode(decoded).expect("explode"), [record]);
}

#[test]
fn test_ipc_schema_and_batch_roundtrip_and_dictionary_columns() {
    let dict_field = Arc::new(ArrowField::new(
        "tag",
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        true,
    ));
    let nested_fields = Fields::from(vec![Arc::clone(&dict_field)]);
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int64, false),
        (*dict_field).clone(),
        ArrowField::new("nested", DataType::Struct(nested_fields.clone()), false),
    ]));
    let ids = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let tags: DictionaryArray<Int32Type> = vec![Some("a"), None, Some("a")].into_iter().collect();
    let nested_tags: DictionaryArray<Int32Type> =
        vec![Some("x"), Some("y"), Some("x")].into_iter().collect();
    let nested =
        StructArray::try_new(nested_fields, vec![Arc::new(nested_tags) as ArrayRef], None).unwrap();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![ids, Arc::new(tags), Arc::new(nested)],
    )
    .unwrap();

    let schema_ipc = schema_bytes(&schema).expect("encode schema");
    let encoded = encode_batch(&batch).expect("encode batch");
    assert_eq!(encoded.rows, 3);

    let decoded = decode_batch(&schema_ipc, encoded.bytes).expect("decode batch");
    assert_eq!(decoded, batch);

    // A 0-row batch (0-byte IPC body) also round-trips cleanly.
    let empty_batch = RecordBatch::new_empty(Arc::clone(&schema));
    let empty_encoded = encode_batch(&empty_batch).expect("encode empty batch");
    assert_eq!(empty_encoded.rows, 0);
    let empty_decoded = decode_batch(&schema_ipc, empty_encoded.bytes).expect("decode empty");
    assert_eq!(empty_decoded, empty_batch);
}

#[test]
fn test_decode_batch_rejects_malformed_and_multi_batch_inputs() {
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "n",
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![7]))],
    )
    .unwrap();
    let schema_ipc = schema_bytes(&schema).expect("schema");
    let encoded = encode_batch(&batch).expect("batch");

    // Truncated schema or batch bytes must fail instead of spinning.
    assert!(decode_batch(&[0xFF, 0xFF], encoded.bytes.clone()).is_err());
    assert!(decode_batch(&schema_ipc[..schema_ipc.len() - 3], encoded.bytes.clone()).is_err());
    assert!(decode_batch(&schema_ipc, vec![0xFF, 0xFF]).is_err());
    assert!(
        decode_batch(
            &schema_ipc,
            encoded.bytes[..encoded.bytes.len() - 4].to_vec()
        )
        .is_err()
    );

    // Trailing garbage after a valid batch or schema must fail.
    let mut trailing_schema = schema_ipc.clone();
    trailing_schema.extend_from_slice(&[1, 2]);
    assert!(decode_batch(&trailing_schema, encoded.bytes.clone()).is_err());
    let mut trailing_batch = encoded.bytes.clone();
    trailing_batch.extend_from_slice(&[1, 2]);
    assert!(decode_batch(&schema_ipc, trailing_batch).is_err());

    // Empty schema bytes or schema spliced across arguments must fail.
    let mut combined = schema_ipc.clone();
    combined.extend_from_slice(&encoded.bytes);
    assert!(decode_batch(&[], combined.clone()).is_err());
    assert!(decode_batch(&combined, encoded.bytes.clone()).is_err());

    // EOS marker followed by trailing bytes exercises the zero-progress guard.
    let eos = [0xFFu8, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];
    let mut after_eos = encoded.bytes.clone();
    after_eos.extend_from_slice(&eos);
    after_eos.extend_from_slice(&[1, 2]);
    assert!(decode_batch(&schema_ipc, after_eos).is_err());

    // Empty batch payload has no record batch.
    assert!(decode_batch(&schema_ipc, Vec::new()).is_err());

    // Concatenating two record batches must fail instead of silently dropping one.
    let mut two_batches = encoded.bytes.clone();
    two_batches.extend_from_slice(&encoded.bytes);
    assert!(decode_batch(&schema_ipc, two_batches).is_err());
}

#[test]
fn test_row_batcher_clamps_zero_flushes_batches_and_skips_empty_flush() {
    let codec: Arc<dyn RowCodec<MetricRecord>> = Arc::new(BeamRowCodec::new());
    let (mut zero_batcher, arrow_schema) = RowBatcher::new(Arc::clone(&codec), 0).unwrap();
    assert_eq!(arrow_schema.fields().len(), 3);

    // Empty flush is a no-op.
    let mut flushes = Vec::new();
    zero_batcher
        .flush(|batch| {
            flushes.push(batch.num_rows());
            Ok(())
        })
        .unwrap();
    assert!(flushes.is_empty());

    // batch_size == 0 clamps to 1, flushing on every push.
    let rec = |id: &str, count: i64| MetricRecord {
        id: id.to_string(),
        score: 1.0,
        count,
    };
    zero_batcher
        .push(&rec("a", 1), |batch| {
            flushes.push(batch.num_rows());
            Ok(())
        })
        .unwrap();
    assert_eq!(flushes, [1]);

    // Multi-row batch_size flushes full chunks on push and the remainder on flush.
    let (mut batcher, _) = RowBatcher::new(codec, 2).unwrap();
    flushes.clear();
    for (id, n) in [("a", 1), ("b", 2), ("c", 3)] {
        batcher
            .push(&rec(id, n), |batch| {
                flushes.push(batch.num_rows());
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(flushes, [2]);
    batcher
        .flush(|batch| {
            flushes.push(batch.num_rows());
            Ok(())
        })
        .unwrap();
    assert_eq!(flushes, [2, 1]);
}
