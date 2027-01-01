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

//! The RAW, UTF-8, JSON, Beam row, payload and metadata codecs.

use std::sync::Arc;

use beam::Instant;
use beam::coders::{DefaultCoder, RowCoder};
use beam::prelude::*;
use beam::schema::{Field, FieldType, FieldValue, RowElement, Schema};
use beam_io_kafka::codec::{
    Avro, BeamRow, CodecError, Decoder, Encoder, Json, KafkaRecord, Payload, Raw, RecordRef, Utf8,
    WithMetadata,
};
use beam_io_kafka::{read_failure_schema, write_failure_schema};

use super::avro::AVRO_SCHEMA;
use super::common::{bind, decode, encode, make_row, record};

#[test]
fn raw_values_are_the_bytes_and_a_tombstone_does_not_convert() {
    assert_eq!(
        decode(&Raw, &record(Some(&[0, 255]))).unwrap(),
        vec![0, 255]
    );
    let error = decode(&Raw, &record(None)).unwrap_err();
    assert!(error.message().contains("no value"), "{error}");

    let element = vec![1, 2, 3];
    let mut buffer = Vec::new();
    let outgoing = Raw.encode(&mut (), &element, &mut buffer).unwrap();
    assert_eq!(
        outgoing.value.map(<[u8]>::as_ptr),
        Some(element.as_ptr()),
        "Raw sends the element as it is"
    );
    assert_eq!(Raw.failed_type(), FieldType::bytes());
}

#[test]
fn utf8_values_are_text() {
    assert_eq!(
        decode(&Utf8, &record(Some("héllo".as_bytes()))).unwrap(),
        "héllo"
    );
    let error = decode(&Utf8, &record(Some(&[0xff]))).unwrap_err();
    assert!(error.message().contains("UTF-8"), "{error}");
    assert_eq!(
        encode(&Utf8, &"héllo".to_string()).unwrap(),
        "héllo".as_bytes()
    );
}

#[test]
fn payload_rows_hold_the_value_of_the_inner_codec() {
    let raw = Payload::raw();
    let element = decode(&raw, &record(Some(&[0, 255]))).unwrap();
    let RowElement::Row(row) = element else {
        panic!("a row")
    };
    assert_eq!(row.get_bytes("payload").unwrap(), Some(&[0, 255][..]));

    let text = Payload::string();
    let RowElement::Row(row) = decode(&text, &record(Some("hé".as_bytes()))).unwrap() else {
        panic!("a row")
    };
    assert_eq!(row.get_string("payload").unwrap(), Some("hé"));
    assert!(decode(&text, &record(Some(&[0xff]))).is_err());
}

#[test]
fn a_payload_write_lends_the_field_to_the_inner_codec() {
    let mut raw = Payload::raw();
    let schema = Arc::new(
        Schema::new(vec![Field::nullable("value", FieldType::bytes())]).expect("valid schema"),
    );
    bind(&mut raw, &schema).unwrap();
    let element = RowElement::Row(make_row(
        &schema,
        vec![Some(FieldValue::Bytes(b"v".to_vec()))],
    ));
    let mut buffer = Vec::new();
    let outgoing = raw
        .encode(&mut Default::default(), &element, &mut buffer)
        .unwrap();
    let RowElement::Row(row_ref) = &element else {
        unreachable!()
    };
    let field = row_ref.get_bytes("value").unwrap().unwrap();
    assert_eq!(
        outgoing.value.map(<[u8]>::as_ptr),
        Some(field.as_ptr()),
        "no copy"
    );
    assert!(buffer.is_empty());

    let null = RowElement::Row(make_row(&schema, vec![None]));
    let error = encode(&raw, &null).unwrap_err();
    assert!(error.message().contains("null"), "{error}");

    // A row from another SDK reaches the write still encoded.
    let encoded = RowElement::Encoded(row_ref.to_row_bytes().unwrap());
    assert_eq!(encode(&raw, &encoded).unwrap(), b"v");
}

#[test]
fn payload_writes_need_exactly_one_field_of_the_type_of_the_codec() {
    let text = Arc::new(
        Schema::new(vec![Field::new("value", FieldType::string())]).expect("valid schema"),
    );
    let error = bind(&mut Payload::raw(), &text).unwrap_err().to_string();
    assert!(error.contains("'value' is STRING"), "{error}");
    assert!(bind(&mut Payload::string(), &text).is_ok());
    let two = Arc::new(
        Schema::new(vec![
            Field::new("a", FieldType::bytes()),
            Field::new("b", FieldType::bytes()),
        ])
        .expect("valid schema"),
    );
    let error = bind(&mut Payload::raw(), &two).unwrap_err().to_string();
    assert!(error.contains("found 2 fields"), "{error}");
    assert!(bind(&mut Json::new(), &two).is_ok());
}

#[test]
fn json_reads_rows_of_the_json_schema_and_writes_objects() {
    let json = Json::schema(r#"{"properties": {"a": {"type": "integer"}}}"#).unwrap();
    let schema = json.row_schema().unwrap();
    assert_eq!(schema.fields()[0].name, "a");
    let RowElement::Row(row) = decode(&json, &record(Some(br#"{"a": 3}"#))).unwrap() else {
        panic!("a row")
    };
    assert_eq!(row.get_i64("a").unwrap(), Some(3));

    let schema = Arc::new(
        Schema::new(vec![Field::nullable("value", FieldType::bytes())]).expect("valid schema"),
    );
    let mut writer = Json::new();
    bind(&mut writer, &schema).unwrap();
    let row = make_row(&schema, vec![Some(FieldValue::Bytes(b"v".to_vec()))]);
    let encoded = RowElement::Encoded(row.to_row_bytes().unwrap());
    let element = RowElement::Row(row);
    assert_eq!(encode(&writer, &element).unwrap(), br#"{"value":"dg=="}"#);
    assert_eq!(encode(&writer, &encoded).unwrap(), br#"{"value":"dg=="}"#);
}

#[test]
fn beam_rows_pass_through_still_encoded() {
    let schema =
        Arc::new(Schema::new(vec![Field::new("n", FieldType::int64())]).expect("valid schema"));
    let bytes = make_row(&schema, vec![Some(FieldValue::Int64(7))])
        .to_row_bytes()
        .unwrap();
    let read = BeamRow::schema(Arc::clone(&schema));
    assert_eq!(
        decode(&read, &record(Some(&bytes))).unwrap(),
        RowElement::Encoded(bytes.clone())
    );

    let mut write = BeamRow::new();
    bind(&mut write, &schema).unwrap();
    let encoded = RowElement::Encoded(bytes.clone());
    let mut buffer = Vec::new();
    let outgoing = write.encode(&mut (), &encoded, &mut buffer).unwrap();
    let RowElement::Encoded(inner) = &encoded else {
        unreachable!()
    };
    assert_eq!(
        outgoing.value.map(<[u8]>::as_ptr),
        Some(inner.as_ptr()),
        "no copy"
    );
    let decoded = RowElement::Row(make_row(&schema, vec![Some(FieldValue::Int64(7))]));
    assert_eq!(encode(&write, &decoded).unwrap(), bytes);
}

#[test]
fn records_with_metadata_have_the_key_the_headers_and_the_timestamp() {
    let headers = [("trace", Some(&b"t1"[..])), ("empty", None)];
    let source = RecordRef {
        key: Some(b"k1"),
        headers: &headers,
        ..record(Some(b"v1"))
    };
    let codec = WithMetadata::new(Raw).with_key(Utf8);
    let decoded = decode(&codec, &source).unwrap();
    assert_eq!(decoded.key.as_deref(), Some("k1"));
    assert_eq!(decoded.value.as_deref(), Some(&b"v1"[..]));
    assert_eq!((decoded.partition, decoded.offset), (3, 42));
    assert_eq!(decoded.timestamp, Some(Instant::from_millis(1_000)));
    assert_eq!(
        decoded.headers,
        vec![
            ("trace".to_string(), Some(b"t1".to_vec())),
            ("empty".to_string(), None)
        ]
    );
    let tombstone = decode(&codec, &record(None)).unwrap();
    assert_eq!((tombstone.key, tombstone.value), (None, None));

    let mut state = Default::default();
    let mut buffer = Vec::new();
    let outgoing = codec.encode(&mut state, &decoded, &mut buffer).unwrap();
    assert_eq!(outgoing.key.as_deref(), Some(&b"k1"[..]));
    assert_eq!(outgoing.value, Some(&b"v1"[..]));
    assert_eq!(
        outgoing.headers,
        vec![("trace", Some(&b"t1"[..])), ("empty", None)]
    );
    assert_eq!(outgoing.timestamp, Some(Instant::from_millis(1_000)));

    // Encoding later records reuses the state without bleeding earlier key bytes.
    let second = KafkaRecord::of_value(b"v2".to_vec()).with_key("longer-key".to_string());
    let third = KafkaRecord::of_value(b"v3".to_vec()).with_key("x".to_string());
    let no_key = KafkaRecord::of_value(b"v4".to_vec());
    assert_eq!(
        codec
            .encode(&mut state, &second, &mut buffer)
            .unwrap()
            .key
            .as_deref(),
        Some(&b"longer-key"[..])
    );
    assert_eq!(
        codec
            .encode(&mut state, &third, &mut buffer)
            .unwrap()
            .key
            .as_deref(),
        Some(&b"x"[..])
    );
    assert_eq!(
        codec.encode(&mut state, &no_key, &mut buffer).unwrap().key,
        None
    );
}

#[test]
fn a_kafka_record_round_trips_through_its_coder() {
    let record = KafkaRecord::of_value(b"v".to_vec())
        .with_key("k".to_string())
        .with_header("h", None)
        .with_timestamp(Instant::from_millis(5));
    let bytes = record.encode().unwrap();
    assert_eq!(
        KafkaRecord::<String, Vec<u8>>::decode(&bytes).unwrap(),
        record
    );
}

#[test]
fn the_failure_rows_hold_the_input_and_the_reason() {
    let names = |schema: Schema| -> Vec<String> {
        schema
            .fields()
            .iter()
            .map(|f| format!("{}: {}", f.name, f.field_type))
            .collect()
    };
    assert_eq!(
        names(read_failure_schema()),
        ["failed_row: BYTES", "error_message: STRING"]
    );
    assert_eq!(
        names(write_failure_schema(FieldType::string())),
        ["failed_row: STRING", "error_message: STRING"]
    );
}

/// Raw values, decoded only in batches. The state counts the batches and their records.
struct Batched;

impl Decoder for Batched {
    type Element = Vec<u8>;
    type Output = Vec<u8>;
    type State = Vec<usize>;

    fn decode(
        &self,
        _: &mut Vec<usize>,
        _: &RecordRef<'_>,
    ) -> std::result::Result<Vec<u8>, CodecError> {
        Err(CodecError::new("Batched decodes only batches"))
    }

    fn decode_batch(
        &self,
        batches: &mut Vec<usize>,
        records: &[RecordRef<'_>],
        out: &mut Vec<std::result::Result<Vec<u8>, CodecError>>,
    ) {
        batches.push(records.len());
        out.extend(records.iter().map(|r| Ok(r.value_or_err()?.to_vec())));
    }

    fn decodes_batches(&self) -> bool {
        true
    }

    fn output(&self, elements: PCollection<Vec<u8>>) -> PCollection<Vec<u8>> {
        elements
    }
}

#[test]
fn records_with_metadata_give_the_value_codec_one_batch() {
    let keyed = RecordRef {
        key: Some(b"k"),
        ..record(Some(b"v2"))
    };
    let records = [record(Some(b"v1")), record(None), keyed];
    let codec = WithMetadata::new(Batched).with_key(Utf8);
    assert!(codec.decodes_batches());
    let mut state = Default::default();
    let mut decoded = Vec::new();
    codec.decode_batch(&mut state, &records, &mut decoded);
    let parts: Vec<(Option<String>, Option<Vec<u8>>)> = decoded
        .into_iter()
        .map(|r| r.map(|r| (r.key, r.value)).unwrap())
        .collect();
    assert_eq!(
        parts,
        [
            (None, Some(b"v1".to_vec())),
            (None, None),
            (Some("k".to_string()), Some(b"v2".to_vec())),
        ]
    );
    assert_eq!(state.1, [2]);
}

#[test]
fn payload_rows_give_the_inner_codec_one_batch() {
    let codec = Payload::new(Batched);
    assert!(codec.decodes_batches());
    assert!(!Payload::raw().decodes_batches());
    assert!(!WithMetadata::new(Raw).decodes_batches());
    assert!(Avro::schema(AVRO_SCHEMA).unwrap().decodes_batches());
    let mut state = Vec::new();
    let mut decoded = Vec::new();
    codec.decode_batch(
        &mut state,
        &[record(Some(b"a")), record(Some(b"b"))],
        &mut decoded,
    );
    let values: Vec<_> = decoded
        .into_iter()
        .map(|r| match r.unwrap() {
            RowElement::Row(row) => row.values().to_vec(),
            RowElement::Encoded(_) => panic!("a row"),
        })
        .collect();
    assert_eq!(
        values,
        [
            vec![Some(FieldValue::Bytes(b"a".to_vec()))],
            vec![Some(FieldValue::Bytes(b"b".to_vec()))],
        ]
    );
    assert_eq!(state, [2]);
}

#[test]
fn with_metadata_tombstone_failure_uses_nullable_failed_row_and_round_trips() {
    let codec = WithMetadata::new(Raw).with_key(Utf8);
    let failed_type = codec.failed_type();
    assert_eq!(failed_type, FieldType::bytes().with_nullable(true));

    let tombstone = KafkaRecord::<String, Vec<u8>> {
        topic: String::new(),
        partition: -1,
        offset: -1,
        timestamp: None,
        key: Some("k1".to_string()),
        value: None,
        headers: Vec::new(),
    };
    assert_eq!(codec.failed_value(tombstone).unwrap(), None);

    let present = KafkaRecord::of_value(b"payload".to_vec()).with_key("k1".to_string());
    assert_eq!(
        codec.failed_value(present).unwrap(),
        Some(FieldValue::Bytes(b"payload".to_vec()))
    );

    let err_schema = Arc::new(write_failure_schema(failed_type));
    assert!(err_schema.fields()[0].field_type.nullable);
    let err_row = make_row(
        &err_schema,
        vec![None, Some(FieldValue::String("message too large".into()))],
    );
    let mut bytes = Vec::new();
    RowCoder::encode_row(&err_row, &mut bytes).unwrap();
    let decoded = RowCoder::decode_row(&err_schema, &mut bytes.as_slice()).unwrap();
    assert_eq!(decoded, err_row);
    assert!(decoded.values()[0].is_none());
}
