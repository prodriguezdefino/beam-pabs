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

//! The options and the expansion of the write. No test sends a record.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam::coders::{DefaultCoder, PaneInfo, WindowedHeader};
use beam::destinations::{DestinationErrors, routed_failure_schema};
use beam::internals::{HandlerContext, PipelineInternals};
use beam::prelude::*;
use beam::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema};
use beam::transforms::WriteResult;
use beam_io_kafka::codec::{
    Avro, CodecError, Encoder, Json, Outgoing, Payload, Raw, RowEncoder, SchemaRegistry, Typed,
    Utf8, WithMetadata,
};
use beam_io_kafka::{Compression, Write, WriteOptions, write_failure_schema};

fn bytes_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("payload", FieldType::bytes())]))
}

fn rows(pipeline: &Pipeline, schema: &Arc<Schema>) -> PCollection<Row> {
    let row = Row::new(
        Arc::clone(schema),
        vec![Some(FieldValue::Bytes(b"v".to_vec()))],
    )
    .expect("one value for the one field");
    pipeline
        .apply("Create", Create::new(vec![row]))
        .with_row_schema(schema)
}

/// The composite of the write named `name`, and its `failures` output.
fn composite_failures(pipeline: &Pipeline, name: &str) -> Option<String> {
    let lock = pipeline.lock();
    let composite = lock
        .components
        .transforms
        .values()
        .find(|t| t.unique_name == name)
        .expect("the composite of the write");
    assert!(!composite.subtransforms.is_empty());
    assert_eq!(composite.outputs.len(), 1);
    composite.outputs.get("failures").cloned()
}

#[test]
fn options_need_servers_and_a_topic() {
    assert!(
        WriteOptions::new("broker:9092", "events")
            .validate()
            .is_ok()
    );
    assert!(WriteOptions::new("", "events").validate().is_err());
    assert!(WriteOptions::new("broker:9092", " ").validate().is_err());
}

#[test]
fn compression_goes_to_the_connection() {
    let options = WriteOptions::new("broker:9092", "events").with_compression(Compression::Zstd);
    assert_eq!(
        options
            .connection()
            .properties()
            .get("compression.type")
            .map(String::as_str),
        Some("zstd")
    );
    for (codec, expected) in [
        (Compression::None, "none"),
        (Compression::Gzip, "gzip"),
        (Compression::Snappy, "snappy"),
        (Compression::Lz4, "lz4"),
        (Compression::Zstd, "zstd"),
    ] {
        assert_eq!(codec.as_str(), expected);
    }
}

#[test]
fn producer_properties_go_to_the_connection() {
    let options = WriteOptions::new("broker:9092", "events")
        .with_producer_properties([("linger.ms".to_string(), "20".to_string())]);
    assert_eq!(
        options
            .connection()
            .properties()
            .get("linger.ms")
            .map(String::as_str),
        Some("20")
    );
}

#[test]
fn a_write_of_values_is_one_composite_with_a_failures_output_of_values() {
    let pipeline = Pipeline::new();
    let values = pipeline.apply("Create", Create::new(vec![b"v".to_vec()]));
    let written: WriteResult = values
        .try_apply(
            "WriteValues",
            Write::new(WriteOptions::new("broker:9092", "events")),
        )
        .unwrap();
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(&write_failure_schema(FieldType::bytes()))
    );
    assert_eq!(
        composite_failures(&pipeline, "WriteValues"),
        Some(written.failures.id().to_string())
    );
}

#[test]
fn a_write_of_rows_rejects_the_input_rows() {
    let pipeline = Pipeline::new();
    let schema = bytes_schema();
    let written = rows(&pipeline, &schema)
        .try_apply(
            "WriteEvents",
            Write::new(WriteOptions::new("broker:9092", "events")).with_encoder(Json::new()),
        )
        .unwrap();
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(&write_failure_schema(FieldType::row((*schema).clone())))
    );
    assert_eq!(
        composite_failures(&pipeline, "WriteEvents"),
        Some(written.failures.id().to_string())
    );
}

#[test]
fn a_write_with_metadata_marks_failed_row_nullable_for_tombstones() {
    use beam_io_kafka::codec::KafkaRecord;

    let pipeline = Pipeline::new();
    let tombstone: KafkaRecord<Vec<u8>, Vec<u8>> = KafkaRecord {
        topic: String::new(),
        partition: -1,
        offset: -1,
        timestamp: None,
        key: Some(b"k".to_vec()),
        value: None,
        headers: Vec::new(),
    };
    let written = pipeline
        .apply("Create", Create::new(vec![tombstone]))
        .try_apply(
            "WriteMetadata",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(WithMetadata::new(Raw)),
        )
        .unwrap();
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(&write_failure_schema(
            FieldType::bytes().with_nullable(true)
        ))
    );
}

#[test]
fn an_input_that_the_encoder_cannot_write_fails_the_expansion() {
    let pipeline = Pipeline::new();
    let text = Arc::new(Schema::new(vec![Field::new(
        "payload",
        FieldType::string(),
    )]));
    let row = Row::new(
        Arc::clone(&text),
        vec![Some(FieldValue::String("v".into()))],
    )
    .unwrap();
    let input = pipeline
        .apply("Create", Create::new(vec![row]))
        .with_row_schema(&text);
    let error = input
        .try_apply(
            "WriteEvents",
            Write::new(WriteOptions::new("broker:9092", "events")).with_encoder(Payload::raw()),
        )
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("WriteEvents") && error.contains("BYTES"),
        "{error}"
    );
}

#[test]
fn invalid_options_fail_the_expansion_with_the_transform_name() {
    let pipeline = Pipeline::new();
    let values = pipeline.apply("Create", Create::new(vec![b"v".to_vec()]));
    let error = values
        .try_apply(
            "WriteEvents",
            Write::new(WriteOptions::new("broker:9092", "")),
        )
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("WriteEvents") && error.contains("topic"),
        "{error}"
    );
}

#[test]
fn apply_records_invalid_options_and_returns_a_failures_output() {
    let pipeline = Pipeline::new();
    let values = pipeline.apply("Create", Create::new(vec![b"v".to_vec()]));
    let written = values.apply(
        "WriteEvents",
        Write::new(WriteOptions::new("broker:9092", "")),
    );
    written
        .failures
        .apply("Count", Map::new(|row: Row| row.values().len() as i64));
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(&write_failure_schema(FieldType::bytes()))
    );
    let error = pipeline.validate().unwrap_err();
    assert!(
        matches!(
            &error,
            beam::pipeline::PipelineError::InvalidConstruction { transform_id, reason }
                if transform_id == "WriteEvents" && reason.contains("topic")
        ),
        "{error}"
    );
}

#[test]
fn write_records_display_data_in_pipeline_proto() {
    use std::collections::HashMap;

    use beam::transforms::display_data::DisplayDataItem;

    let pipeline = Pipeline::new();
    pipeline
        .apply("Create", Create::new(vec![b"v".to_vec()]))
        .apply(
            "WriteEvents",
            Write::new(WriteOptions::new("broker-1:9092", "out_events")),
        );

    let components = pipeline.to_proto().components.expect("components");
    let transform = components
        .transforms
        .values()
        .find(|t| t.unique_name == "WriteEvents")
        .expect("WriteEvents composite");
    let items: HashMap<String, String> = transform
        .display_data
        .iter()
        .map(|d| {
            let item = DisplayDataItem::from_proto(d).expect("display data");
            (item.key, item.value.to_string())
        })
        .collect();
    assert_eq!(
        items.get("bootstrap_servers").map(String::as_str),
        Some("broker-1:9092")
    );
    assert_eq!(items.get("topic").map(String::as_str), Some("out_events"));
}

#[test]
fn written_records_elements_bytes_and_sink_lineage() {
    use std::collections::BTreeSet;

    use beam::internals::{MetricsContainer, MetricsScope};
    use beam::metrics::{LINEAGE_NAMESPACE, LINEAGE_SINKS, MetricResults};
    use beam_io_kafka::write::writer::Written;

    let mut written = Written::default();
    written.observe(120);
    written.observe(80);

    let container = Arc::new(MetricsContainer::new());
    {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("Write"));
        written.record("broker-1:9092", ["out.events"]);
    }

    let results = MetricResults::from_container(&container);
    assert_eq!(
        results.counter_for_transform("Write", "kafka", "elements_written"),
        Some(2)
    );
    assert_eq!(
        results.counter_for_transform("Write", "kafka", "bytes_written"),
        Some(200)
    );
    assert_eq!(
        results
            .string_set_for_transform("Write", LINEAGE_NAMESPACE, LINEAGE_SINKS)
            .expect("sink lineage")
            .values(),
        &BTreeSet::from(["kafka:`broker-1:9092`.`out.events`".to_string()])
    );
}

#[derive(Clone)]
struct RejectingStringEncoder;

impl Encoder for RejectingStringEncoder {
    type Input = String;
    type Element = String;
    type State = ();

    fn elements(&mut self, input: &PCollection<String>) -> Result<PCollection<String>> {
        Ok(input.clone())
    }

    fn encode<'a>(
        &self,
        _state: &mut (),
        element: &'a String,
        _buffer: &'a mut Vec<u8>,
    ) -> Result<Outgoing<'a>, CodecError> {
        Err(CodecError::new(format!("rejected {element}")))
    }

    fn failed_type(&self) -> FieldType {
        FieldType::string()
    }

    fn failed_value(&self, element: String) -> Result<Option<FieldValue>, CodecError> {
        Ok(Some(FieldValue::String(element)))
    }
}

#[derive(Clone, Default)]
struct EncodedRowProbe {
    schema: Option<Arc<Schema>>,
    encoded_hits: Arc<AtomicUsize>,
}

impl RowEncoder for EncodedRowProbe {
    fn bind_schema(&mut self, schema: Arc<Schema>) -> Result<()> {
        self.schema = Some(schema);
        Ok(())
    }

    fn encode_row<'a>(
        &self,
        _state: &mut (),
        _row: &Row,
        _buffer: &'a mut Vec<u8>,
    ) -> Result<Outgoing<'a>, CodecError> {
        Err(CodecError::new("probe rejection"))
    }
}

impl Encoder for EncodedRowProbe {
    type Input = Row;
    type Element = RowElement;
    type State = ();

    fn elements(&mut self, input: &PCollection<Row>) -> Result<PCollection<RowElement>> {
        let schema = input
            .row_schema()
            .ok_or_else(|| Error::msg("missing row schema"))?;
        self.schema = Some(schema);
        Ok(input.as_row_elements())
    }

    fn encode<'a>(
        &self,
        _state: &mut (),
        element: &'a RowElement,
        _buffer: &'a mut Vec<u8>,
    ) -> Result<Outgoing<'a>, CodecError> {
        if matches!(element, RowElement::Encoded(_)) {
            self.encoded_hits.fetch_add(1, Ordering::SeqCst);
        }
        Err(CodecError::new("probe rejection"))
    }

    fn failed_type(&self) -> FieldType {
        let schema = self.schema.as_ref().expect("bound schema");
        FieldType::row((**schema).clone())
    }

    fn failed_value(&self, element: RowElement) -> Result<Option<FieldValue>, CodecError> {
        let schema = self.schema.as_ref().expect("bound schema");
        element
            .into_row(schema)
            .map(|row| Some(FieldValue::Row(row)))
            .map_err(|e| CodecError::new(e.to_string()))
    }
}

fn event_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("region", FieldType::string().with_nullable(true)),
        Field::new("id", FieldType::int64()),
    ]))
}

fn string_failures() -> Arc<Schema> {
    Arc::new(routed_failure_schema(FieldType::string()))
}

/// Runs `elements` through the handler of `transform` in one global window, and returns the
/// failure rows of `schema` or the error of the first element that fails.
fn process_all(
    pipeline: &Pipeline,
    transform: &str,
    elements: &[Vec<u8>],
    schema: &Arc<Schema>,
) -> std::result::Result<Vec<Row>, String> {
    let handlers = pipeline.transform_handlers();
    let mut handler = handlers
        .get(transform)
        .expect("the handler of the write")
        .instantiate();
    handler.start_bundle()?;
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let mut emitted = Vec::new();
    for element in elements {
        handler.process(
            element,
            &mut HandlerContext::new(&mut emitted).with_header(&header),
        )?;
    }
    Ok(emitted
        .iter()
        .map(|bytes| Row::from_row_bytes(schema, bytes).unwrap())
        .collect())
}

fn encoded(lines: &[&str]) -> Vec<Vec<u8>> {
    lines
        .iter()
        .map(|line| line.to_string().encode().unwrap())
        .collect()
}

#[test]
fn with_destination_resolves_each_key_once_and_fails_elements_with_their_topic() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&calls);

    let pipeline = Pipeline::new();
    let input = pipeline.apply("Create", Create::new(vec!["us:1".to_string()]));
    let written = input
        .try_apply(
            "WriteByRegion",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(RejectingStringEncoder)
                .with_destination(
                    |line: &String| {
                        line.split_once(':')
                            .map_or_else(String::new, |(region, _)| region.to_string())
                    },
                    move |region: &String, base: &str| {
                        calls_ref.fetch_add(1, Ordering::SeqCst);
                        match region.as_str() {
                            "bad" => Err(Error::msg("unknown region")),
                            "blank" => Ok("   ".to_string()),
                            _ => Ok(format!("{base}.{region}")),
                        }
                    },
                )
                .with_destination_errors(DestinationErrors::ToFailures),
        )
        .unwrap();

    let schema = string_failures();
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(schema.as_ref())
    );
    assert_eq!(
        composite_failures(&pipeline, "WriteByRegion"),
        Some(written.failures.id().to_string())
    );
    pipeline.validate().unwrap();

    let elements = encoded(&["us:1", "us:2", "bad:3", "blank:4", "blank:5"]);
    let rows = process_all(&pipeline, "WriteByRegion/Write", &elements, &schema).unwrap();

    // `resolve` runs one time for each key that it resolves, also for a name that is not valid.
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let destinations: Vec<_> = rows
        .iter()
        .map(|row| row.get_string("destination").unwrap().unwrap())
        .collect();
    assert_eq!(destinations, ["events.us", "events.us", "", "   ", "   "]);
    let message = |i: usize| rows[i].get_string("error_message").unwrap().unwrap();
    assert!(message(0).contains("rejected us:1"), "{}", message(0));
    assert!(message(2).contains("unknown region"), "{}", message(2));
    assert!(message(3).contains("[a-zA-Z0-9._-]"), "{}", message(3));
}

#[test]
fn a_topic_name_that_is_not_valid_fails_the_bundle_by_default_or_goes_to_failures() {
    let long = "t".repeat(250);
    let names = ["events/eu", long.as_str(), ""];
    let write = || {
        Write::new(WriteOptions::new("broker:9092", "events"))
            .with_encoder(RejectingStringEncoder)
            .with_destination(
                |name: &String| name.clone(),
                |name: &String, _base: &str| Ok(name.clone()),
            )
    };
    let schema = string_failures();

    let to_failures = Pipeline::new();
    to_failures
        .apply("Create", Create::new(vec![String::new()]))
        .apply(
            "WriteNames",
            write().with_destination_errors(DestinationErrors::ToFailures),
        );
    let rows = process_all(&to_failures, "WriteNames/Write", &encoded(&names), &schema).unwrap();
    let destinations: Vec<_> = rows
        .iter()
        .map(|row| row.get_string("destination").unwrap().unwrap())
        .collect();
    assert_eq!(destinations, names);
    let messages: Vec<_> = rows
        .iter()
        .map(|row| row.get_string("error_message").unwrap().unwrap())
        .collect();
    assert!(messages[0].contains("[a-zA-Z0-9._-]"), "{}", messages[0]);
    assert!(messages[1].contains("249"), "{}", messages[1]);
    assert!(messages[2].contains("empty"), "{}", messages[2]);

    for name in names {
        let fail = Pipeline::new();
        fail.apply("Create", Create::new(vec![String::new()]))
            .apply("WriteNames", write());
        let error = process_all(&fail, "WriteNames/Write", &encoded(&[name]), &schema)
            .expect_err("a name that is not valid fails the bundle");
        assert!(error.contains("topic name"), "{error}");
    }
}

#[test]
fn with_encoder_after_a_route_or_a_template_fails_the_expansion() {
    let pipeline = Pipeline::new();
    let lines = pipeline.apply("Create", Create::new(vec!["us:1".to_string()]));
    let same_input = lines
        .try_apply(
            "SameInput",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(Utf8)
                .with_destination(
                    |line: &String| line[..2].to_string(),
                    |region: &String, base: &str| Ok(format!("{base}.{region}")),
                )
                .with_encoder(RejectingStringEncoder),
        )
        .unwrap_err()
        .to_string();
    assert!(
        same_input.contains("SameInput") && same_input.contains("call with_encoder before"),
        "{same_input}"
    );

    let other_input = lines
        .try_apply(
            "OtherInput",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_destination(
                    |value: &Vec<u8>| value.len().to_string(),
                    |len: &String, base: &str| Ok(format!("{base}.{len}")),
                )
                .with_encoder(Utf8),
        )
        .unwrap_err()
        .to_string();
    assert!(
        other_input.contains("call with_encoder before"),
        "{other_input}"
    );

    let applied = Pipeline::new();
    let written = rows(&applied, &bytes_schema()).apply(
        "TemplateThenEncoder",
        Write::new(WriteOptions::new("broker:9092", "events"))
            .with_encoder(Json::new())
            .with_destination_template("events.{payload}")
            .with_encoder(Json::new()),
    );
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::bytes()))
    );
    let error = applied.validate().unwrap_err();
    assert!(
        error.to_string().contains("call with_encoder before"),
        "{error}"
    );
}

#[test]
fn a_second_routing_call_is_a_construction_error() {
    let route = |line: &String| line.clone();
    let resolve = |key: &String, base: &str| Ok(format!("{base}.{key}"));
    let utf8 = || Write::new(WriteOptions::new("broker:9092", "events")).with_encoder(Utf8);

    let pipeline = Pipeline::new();
    let lines = pipeline.apply("Create", Create::new(vec!["v".to_string()]));
    let twice = lines
        .try_apply(
            "RouteTwice",
            utf8()
                .with_destination(route, resolve)
                .with_destination(route, resolve),
        )
        .unwrap_err()
        .to_string();
    assert!(twice.contains("routing setting"), "{twice}");

    let pairs = pipeline.apply(
        "Pairs",
        Create::new(vec![("k".to_string(), "v".to_string())]),
    );
    let keyed = pairs
        .try_apply(
            "RouteThenKey",
            utf8()
                .with_destination(route, resolve)
                .with_routed_input(resolve),
        )
        .unwrap_err()
        .to_string();
    assert!(keyed.contains("routing setting"), "{keyed}");

    let applied = Pipeline::new();
    let written = rows(&applied, &bytes_schema()).apply(
        "TemplateThenRoute",
        Write::new(WriteOptions::new("broker:9092", "events"))
            .with_encoder(Json::new())
            .with_destination_template("events.{payload}")
            .with_destination(
                |_: &Row| String::new(),
                |_: &String, base: &str| Ok(base.to_string()),
            ),
    );
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::bytes()))
    );
    let error = applied.validate().unwrap_err();
    assert!(
        matches!(
            &error,
            beam::pipeline::PipelineError::InvalidConstruction { transform_id, reason }
                if transform_id == "TemplateThenRoute" && reason.contains("routing setting")
        ),
        "{error}"
    );
}

#[test]
fn with_routed_input_accepts_pairs_and_keeps_keyed_mode_across_with_encoder() {
    let pipeline = Pipeline::new();
    let pairs = pipeline
        .apply("Create", Create::new(vec!["hello".to_string()]))
        .apply("Key", WithKeys::new(|_: &String| "eu".to_string()));

    // An empty base topic is valid when `resolve` gives full topic names.
    let write = Write::new(WriteOptions::new("broker:9092", ""))
        .with_routed_input(|region: &String, _base: &str| Ok(format!("logs.{region}")))
        .with_encoder(RejectingStringEncoder);

    let written = pairs.try_apply("WriteKeyed", write).unwrap();
    let schema = string_failures();
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(schema.as_ref())
    );
    pipeline.validate().unwrap();

    let pair = ("eu".to_string(), "hello".to_string()).encode().unwrap();
    let rows = process_all(&pipeline, "WriteKeyed/Write", &[pair], &schema).unwrap();
    assert_eq!(rows[0].get_string("failed_row").unwrap(), Some("hello"));
    assert_eq!(rows[0].get_string("destination").unwrap(), Some("logs.eu"));

    // `with_encoder` before `with_routed_input` gives the same failure schema.
    let pipeline2 = Pipeline::new();
    let keyed_utf8 = pipeline2
        .apply(
            "Create",
            Create::new(vec![("ap".to_string(), "msg".to_string())]),
        )
        .try_apply(
            "WriteUtf8Keyed",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(Utf8)
                .with_routed_input(|k: &String, base: &str| Ok(format!("{base}.{k}"))),
        )
        .unwrap();
    assert_eq!(
        keyed_utf8.failures.row_schema().as_deref(),
        Some(schema.as_ref())
    );
    pipeline2.validate().unwrap();
}

#[test]
fn with_destination_template_reads_encoded_rows_and_checks_the_schema() {
    let schema = event_schema();
    let encoded_hits = Arc::new(AtomicUsize::new(0));
    let probe = EncodedRowProbe {
        schema: None,
        encoded_hits: Arc::clone(&encoded_hits),
    };

    let pipeline = Pipeline::new();
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::String("apac".to_string())),
            Some(FieldValue::Int64(42)),
        ],
    )
    .unwrap();
    let input = pipeline
        .apply("Create", Create::new(vec![row.clone()]))
        .with_row_schema(&schema);
    let written = input
        .try_apply(
            "WriteTemplated",
            Write::new(WriteOptions::new("broker:9092", ""))
                .with_encoder(probe)
                .with_destination_template("events.{region}.{$YYYY}"),
        )
        .unwrap();
    let expected_schema = Arc::new(routed_failure_schema(FieldType::row((*schema).clone())));
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(expected_schema.as_ref())
    );
    pipeline.validate().unwrap();

    // Raw `beam:coder:row:v1` bytes reach the handler as `RowElement::Encoded`.
    let handlers = pipeline.transform_handlers();
    let mut handler = handlers
        .get("WriteTemplated/Write")
        .expect("Write handler")
        .instantiate();
    handler.start_bundle().unwrap();
    // 2026-01-01T00:00:00Z = 1_767_225_600_000 ms.
    let header = WindowedHeader::global(1_767_225_600_000, PaneInfo::NO_FIRING);
    let mut emitted = Vec::new();
    let row_bytes = row.to_row_bytes().unwrap();
    handler
        .process(
            &row_bytes,
            &mut HandlerContext::new(&mut emitted)
                .with_header(&header)
                .with_input_schema(Some(&schema)),
        )
        .unwrap();

    assert_eq!(encoded_hits.load(Ordering::SeqCst), 1);
    let failure = Row::from_row_bytes(&expected_schema, &emitted[0]).unwrap();
    assert_eq!(
        failure.get_string("destination").unwrap(),
        Some("events.apac.2026")
    );

    // A field that the schema does not have fails the expansion.
    let bad_pipeline = Pipeline::new();
    let bad_input = bad_pipeline
        .apply("Create", Create::new(vec![row]))
        .with_row_schema(&schema);
    let err = bad_input
        .try_apply(
            "BadTemplate",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(Json::new())
                .with_destination_template("events.{missing_field}"),
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("BadTemplate") && err.contains("missing_field"),
        "{err}"
    );

    let applied = bad_input.apply(
        "AppliedBadTemplate",
        Write::new(WriteOptions::new("broker:9092", "events"))
            .with_encoder(Json::new())
            .with_destination_template("events.{missing_field}"),
    );
    assert_eq!(
        applied.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::bytes()))
    );
    assert!(bad_pipeline.validate().is_err());
}

#[test]
fn avro_with_subject_is_rejected_on_routed_writes() {
    #[derive(Clone, Debug, BeamRow)]
    struct Event {
        region: String,
    }

    let schema = event_schema();
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::String("us".to_string())),
            Some(FieldValue::Int64(1)),
        ],
    )
    .unwrap();

    let avro_with_subject = || {
        Avro::new()
            .with_registry(SchemaRegistry::new("http://127.0.0.1:1"))
            .with_subject("events-value")
    };

    let p1 = Pipeline::new();
    let in1 = p1
        .apply("Create", Create::new(vec![row.clone()]))
        .with_row_schema(&schema);
    let err1 = in1
        .try_apply(
            "RoutedAvro",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(avro_with_subject())
                .with_destination(|_: &Row| "us".to_string(), |k, b| Ok(format!("{b}.{k}"))),
        )
        .unwrap_err()
        .to_string();
    assert!(err1.contains("with_subject"), "{err1}");

    let p2 = Pipeline::new();
    let in2 = p2
        .apply("Create", Create::new(vec![row]))
        .with_row_schema(&schema);
    let err2 = in2
        .try_apply(
            "TemplatedAvro",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(avro_with_subject())
                .with_destination_template("events.{region}"),
        )
        .unwrap_err()
        .to_string();
    assert!(err2.contains("with_subject"), "{err2}");

    let p3 = Pipeline::new();
    let in3 = p3.apply(
        "Create",
        Create::new(vec![(
            "us".to_string(),
            Event {
                region: "us".to_string(),
            },
        )]),
    );
    let err3 = in3
        .try_apply(
            "KeyedTypedAvro",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(Typed::<_, Event>::new(avro_with_subject()))
                .with_routed_input(|k: &String, b: &str| Ok(format!("{b}.{k}"))),
        )
        .unwrap_err()
        .to_string();
    assert!(err3.contains("with_subject"), "{err3}");
}

#[test]
fn written_reports_sink_lineage_for_each_topic() {
    use std::collections::BTreeSet;

    use beam::internals::{MetricsContainer, MetricsScope};
    use beam::metrics::{LINEAGE_NAMESPACE, LINEAGE_SINKS, MetricResults};
    use beam_io_kafka::write::writer::Written;

    let mut written = Written::default();
    written.observe(100);
    written.observe(50);
    written.observe(75);

    let container = Arc::new(MetricsContainer::new());
    {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("RoutedWrite"));
        written.record("broker-1:9092", ["events.us", "events.eu"]);
    }

    let results = MetricResults::from_container(&container);
    assert_eq!(
        results.counter_for_transform("RoutedWrite", "kafka", "elements_written"),
        Some(3)
    );
    assert_eq!(
        results.counter_for_transform("RoutedWrite", "kafka", "bytes_written"),
        Some(225)
    );
    assert_eq!(
        results
            .string_set_for_transform("RoutedWrite", LINEAGE_NAMESPACE, LINEAGE_SINKS)
            .expect("sink lineage")
            .values(),
        &BTreeSet::from([
            "kafka:`broker-1:9092`.`events.eu`".to_string(),
            "kafka:`broker-1:9092`.`events.us`".to_string(),
        ])
    );
}

#[test]
fn without_failures_fails_the_bundle_on_encode_and_routing_errors() {
    let static_schema = Arc::new(write_failure_schema(FieldType::string()));
    let pipeline = Pipeline::new();
    let written = pipeline
        .apply("Create", Create::new(vec!["bad".to_string()]))
        .try_apply(
            "WriteStrict",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(RejectingStringEncoder)
                .without_failures(),
        )
        .unwrap();
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(static_schema.as_ref())
    );
    let err = process_all(
        &pipeline,
        "WriteStrict/Write",
        &encoded(&["bad"]),
        &static_schema,
    )
    .expect_err("strict write fails on encode error");
    assert!(err.contains("rejected bad"), "{err}");

    let routed_schema = string_failures();
    let routed = Pipeline::new();
    routed
        .apply("Create", Create::new(vec!["bad".to_string()]))
        .try_apply(
            "WriteStrictRouted",
            Write::new(WriteOptions::new("broker:9092", "events"))
                .with_encoder(RejectingStringEncoder)
                .with_destination(
                    |line: &String| line.clone(),
                    |key: &String, _base: &str| match key.as_str() {
                        "err" => Err(Error::msg("route failed")),
                        _ => Ok("bad/topic".to_string()),
                    },
                )
                .with_destination_errors(DestinationErrors::ToFailures)
                .without_failures(),
        )
        .unwrap();
    let err = process_all(
        &routed,
        "WriteStrictRouted/Write",
        &encoded(&["err"]),
        &routed_schema,
    )
    .expect_err("strict routed write fails on route error");
    assert!(err.contains("route failed"), "{err}");

    let err = process_all(
        &routed,
        "WriteStrictRouted/Write",
        &encoded(&["ok"]),
        &routed_schema,
    )
    .expect_err("strict routed write fails on invalid topic name");
    assert!(err.contains("topic name"), "{err}");
}
