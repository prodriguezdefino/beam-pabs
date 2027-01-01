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

use beam::internals::PipelineInternals;
use beam::prelude::*;
use beam::schema::{Field, FieldType, FieldValue, Row, Schema};
use beam::transforms::WriteResult;
use beam_io_kafka::codec::{Json, Payload, Raw, WithMetadata};
use beam_io_kafka::{Compression, Write, WriteOptions, write_failure_schema};

pub(super) fn bytes_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("payload", FieldType::bytes())]).expect("valid schema"))
}

pub(super) fn rows(pipeline: &Pipeline, schema: &Arc<Schema>) -> PCollection<Row> {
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
pub(super) fn composite_failures(pipeline: &Pipeline, name: &str) -> Option<String> {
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
    let text = Arc::new(
        Schema::new(vec![Field::new("payload", FieldType::string())]).expect("valid schema"),
    );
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
