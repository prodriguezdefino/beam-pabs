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

//! Configuration and registration of the Storage Write provider. No test calls Google Cloud.

use std::time::Duration;

use beam::internals::PipelineInternals;
use beam::io::gcp::bigquery::{
    CreateDisposition, Semantics, WriteDisposition, WriteOptions, write_failure_schema,
};
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, FieldType, FieldValue, Row, Schema};
use beam::transforms::Create;
use beam_expansion::{
    PCollectionId, SchemaTransformProvider, SchemaTransformRegistration, TransformInputs,
};
use beam_io_gcp_expansion::{
    BigQueryStorageWriteConfig, BigQueryStorageWriteProvider, ErrorHandling,
    URN_BIGQUERY_STORAGE_WRITE,
};

fn some(value: &str) -> Option<String> {
    Some(value.to_string())
}

fn table(spec: &str) -> BigQueryStorageWriteConfig {
    BigQueryStorageWriteConfig {
        table: spec.to_string(),
        ..Default::default()
    }
}

#[test]
fn the_provider_is_registered() {
    let found = beam_expansion::inventory::iter::<SchemaTransformRegistration>
        .into_iter()
        .any(|reg| (reg.provider)().identifier() == URN_BIGQUERY_STORAGE_WRITE);
    assert!(found);
    assert_eq!(
        BigQueryStorageWriteProvider.managed_identifiers(),
        ["beam:schematransform:org.apache.beam:bigquery_write:v1"]
    );
}

#[test]
fn the_config_has_the_java_fields() {
    let provider = BigQueryStorageWriteProvider;
    let schema = provider.config_schema();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "table",
            "create_disposition",
            "write_disposition",
            "triggering_frequency_seconds",
            "use_at_least_once_semantics",
            "auto_sharding",
            "num_streams",
            "kms_key",
            "clustering_fields",
            "keep",
            "drop",
            "only",
            "ignore_unknown_values",
            "error_handling",
        ]
    );
    assert!(
        schema
            .fields()
            .iter()
            .skip(1)
            .all(|f| f.field_type.nullable)
    );
    let num_streams = schema.field("num_streams").unwrap();
    assert_eq!(
        num_streams.field_type.type_info,
        FieldType::int32().type_info
    );
    assert_eq!(provider.input_tags(), ["input"]);
}

#[test]
fn a_config_row_decodes_to_the_config() {
    let config = BigQueryStorageWriteConfig {
        num_streams: Some(4),
        clustering_fields: Some(vec!["id".to_string()]),
        error_handling: Some(ErrorHandling {
            output: "errors".to_string(),
        }),
        ..table("p.d.t")
    };
    let row = config.to_row().unwrap();
    assert_eq!(BigQueryStorageWriteConfig::from_row(&row).unwrap(), config);
}

#[test]
fn every_option_reaches_the_write() {
    let options = BigQueryStorageWriteConfig {
        create_disposition: some("create_never"),
        write_disposition: some("WRITE_EMPTY"),
        triggering_frequency_seconds: Some(10),
        num_streams: Some(8),
        kms_key: some("projects/p/locations/us/keyRings/r/cryptoKeys/k"),
        clustering_fields: Some(vec!["id".to_string(), "name".to_string()]),
        ..table("p.d.t")
    }
    .write_options(true)
    .unwrap();
    assert_eq!(
        options,
        WriteOptions::new("p.d.t")
            .with_create_disposition(CreateDisposition::CreateNever)
            .with_write_disposition(WriteDisposition::WriteEmpty)
            .with_triggering_frequency(Duration::from_secs(10))
            .with_num_streams(8)
            .with_kms_key("projects/p/locations/us/keyRings/r/cryptoKeys/k")
            .with_clustering_fields(["id", "name"])
    );
}

#[test]
fn the_field_options_reach_the_write() {
    let keep = BigQueryStorageWriteConfig {
        keep: Some(vec!["id".to_string()]),
        ignore_unknown_values: Some(true),
        ..table("p.d.t")
    };
    assert_eq!(
        keep.write_options(false).unwrap(),
        WriteOptions::new("p.d.t")
            .with_keep(["id"])
            .with_ignore_unknown_values(true)
    );
    let drop = BigQueryStorageWriteConfig {
        drop: Some(vec!["extra".to_string()]),
        only: some(""),
        ..table("p.d.t")
    };
    assert_eq!(
        drop.write_options(false).unwrap(),
        WriteOptions::new("p.d.t").with_drop(["extra"])
    );
    let only = BigQueryStorageWriteConfig {
        only: some("payload"),
        keep: Some(Vec::new()),
        ..table("p.d.t")
    };
    assert_eq!(
        only.write_options(false).unwrap(),
        WriteOptions::new("p.d.t").with_only("payload")
    );
}

#[test]
fn a_bounded_input_ignores_the_triggering_frequency() {
    let config = BigQueryStorageWriteConfig {
        triggering_frequency_seconds: Some(10),
        ..table("p.d.t")
    };
    assert_eq!(
        config.write_options(false).unwrap(),
        WriteOptions::new("p.d.t")
    );
    let invalid = BigQueryStorageWriteConfig {
        triggering_frequency_seconds: Some(0),
        ..table("p.d.t")
    }
    .write_options(false)
    .unwrap_err();
    assert!(
        invalid.contains("triggering_frequency_seconds"),
        "{invalid}"
    );
}

#[test]
fn at_least_once_semantics_select_the_default_stream() {
    let options = BigQueryStorageWriteConfig {
        use_at_least_once_semantics: Some(true),
        create_disposition: some(""),
        ..table("p.d.t")
    }
    .write_options(true)
    .unwrap();
    assert_eq!(
        options,
        WriteOptions::new("p.d.t").with_semantics(Semantics::AtLeastOnce)
    );
}

#[test]
fn invalid_configs_fail_before_any_call() {
    let cases = [
        (BigQueryStorageWriteConfig::default(), "table"),
        (table("no_dataset"), "Invalid table spec"),
        (
            BigQueryStorageWriteConfig {
                write_disposition: some("WRITE_TRUNCATE"),
                ..table("p.d.t")
            },
            "cannot replace",
        ),
        (
            BigQueryStorageWriteConfig {
                create_disposition: some("sometimes"),
                ..table("p.d.t")
            },
            "sometimes",
        ),
        (
            BigQueryStorageWriteConfig {
                triggering_frequency_seconds: Some(0),
                ..table("p.d.t")
            },
            "triggering_frequency_seconds",
        ),
        (
            BigQueryStorageWriteConfig {
                num_streams: Some(-1),
                ..table("p.d.t")
            },
            "num_streams",
        ),
        (
            BigQueryStorageWriteConfig {
                auto_sharding: Some(true),
                num_streams: Some(3),
                ..table("p.d.t")
            },
            "auto_sharding",
        ),
        (
            BigQueryStorageWriteConfig {
                auto_sharding: Some(false),
                ..table("p.d.t")
            },
            "auto_sharding false",
        ),
        (
            BigQueryStorageWriteConfig {
                keep: Some(vec!["a".to_string()]),
                only: some("b"),
                ..table("p.d.t")
            },
            "at most one of keep, drop and only",
        ),
    ];
    for (config, expected) in cases {
        let error = config.clone().write_options(true).unwrap_err();
        assert!(error.contains(expected), "{config:?}: {error}");
    }
}

fn input_with_schema(pipeline: &Pipeline) -> (TransformInputs, Schema) {
    let schema = Schema::builder()
        .field("id", FieldType::int64())
        .nullable_field("region", FieldType::string())
        .build()
        .expect("valid schema");
    let sample = Row::new(
        std::sync::Arc::new(schema.clone()),
        vec![
            Some(FieldValue::Int64(1)),
            Some(FieldValue::String("us".to_string())),
        ],
    )
    .unwrap();
    let pcoll = pipeline
        .apply("Input", Create::new([sample]))
        .with_row_schema(&schema);
    let inputs =
        TransformInputs::from_iter([("input".to_string(), PCollectionId::from(pcoll.id()))]);
    (inputs, schema)
}

#[test]
fn build_transform_with_static_table_keeps_static_write_and_two_field_errors() {
    let mut pipeline = Pipeline::new();
    let (inputs, schema) = input_with_schema(&pipeline);
    let config = BigQueryStorageWriteConfig {
        error_handling: Some(ErrorHandling {
            output: "errors".to_string(),
        }),
        ..table("p.d.events")
    };
    let outputs = BigQueryStorageWriteProvider
        .build_transform(config.to_row().unwrap(), inputs, &mut pipeline)
        .expect("static provider expands");
    let err_id = outputs.get("errors").expect("errors tag returned").as_str();
    let lock = pipeline.lock();
    let coder_id = &lock.components.pcollections[err_id].coder_id;
    let err_schema =
        beam::coders::extract_row_schema(coder_id, &lock.components.coders).expect("error schema");
    assert_eq!(err_schema.as_ref(), &write_failure_schema(&schema));
    assert!(
        lock.components
            .transforms
            .values()
            .any(|t| t.unique_name == "WriteToBigQuery/PrepareTable")
    );
}

/// The error output and the transform names of the expansion of `config` on the input of
/// `input`.
fn expand(
    config: BigQueryStorageWriteConfig,
    input: impl FnOnce(&Pipeline) -> (TransformInputs, Schema),
) -> (Schema, Schema, Vec<String>) {
    let mut pipeline = Pipeline::new();
    let (inputs, schema) = input(&pipeline);
    let config = BigQueryStorageWriteConfig {
        error_handling: Some(ErrorHandling {
            output: "errors".to_string(),
        }),
        ..config
    };
    let outputs = BigQueryStorageWriteProvider
        .build_transform(config.to_row().unwrap(), inputs, &mut pipeline)
        .expect("the provider expands");
    let err_id = outputs.get("errors").expect("errors tag returned").as_str();
    let lock = pipeline.lock();
    let coder_id = &lock.components.pcollections[err_id].coder_id;
    let err_schema =
        beam::coders::extract_row_schema(coder_id, &lock.components.coders).expect("error schema");
    let names = lock
        .components
        .transforms
        .values()
        .map(|t| t.unique_name.clone())
        .collect();
    (schema, (*err_schema).clone(), names)
}

#[test]
fn build_transform_with_template_uses_routed_write_and_java_errors() {
    for spec in ["p.d.events_{region}", "{region}"] {
        let (schema, err_schema, names) = expand(table(spec), input_with_schema);
        assert_eq!(err_schema, write_failure_schema(&schema));
        let has = |name: &str| names.iter().any(|n| n == name);
        assert!(has("WriteToBigQuery/WritePendingStreams"), "{names:?}");
        assert!(has("JavaErrors"), "{names:?}");
        assert!(!has("WriteToBigQuery/PrepareTable"), "{names:?}");
    }
}

fn dynamic_input(pipeline: &Pipeline) -> (TransformInputs, Schema) {
    let record = Schema::builder()
        .field("id", FieldType::int64())
        .nullable_field("region", FieldType::string())
        .build()
        .expect("valid record schema");
    let schema = Schema::builder()
        .field("destination", FieldType::string())
        .field("record", FieldType::row(record.clone()))
        .build()
        .expect("valid schema");
    let sample = Row::new(
        std::sync::Arc::new(schema.clone()),
        vec![
            Some(FieldValue::String("p.d.events_us".to_string())),
            Some(FieldValue::Row(
                Row::new(
                    std::sync::Arc::new(record),
                    vec![Some(FieldValue::Int64(1)), None],
                )
                .unwrap(),
            )),
        ],
    )
    .unwrap();
    let pcoll = pipeline
        .apply("Input", Create::new([sample]))
        .with_row_schema(&schema);
    let inputs =
        TransformInputs::from_iter([("input".to_string(), PCollectionId::from(pcoll.id()))]);
    (inputs, schema)
}

#[test]
fn dynamic_destinations_write_each_record_to_its_destination() {
    let (schema, err_schema, names) = expand(table("DYNAMIC_DESTINATIONS"), dynamic_input);
    assert_eq!(err_schema, write_failure_schema(&schema));
    let has = |name: &str| names.iter().any(|n| n == name);
    assert!(has("SplitDestinations"), "{names:?}");
    assert!(has("WriteToBigQuery/WritePendingStreams"), "{names:?}");
    assert!(!has("WriteToBigQuery/PrepareTable"), "{names:?}");
}

#[test]
fn dynamic_destinations_need_a_destination_and_a_record_field() {
    let mut pipeline = Pipeline::new();
    let (inputs, _) = input_with_schema(&pipeline);
    let error = BigQueryStorageWriteProvider
        .build_transform(
            table("DYNAMIC_DESTINATIONS").to_row().unwrap(),
            inputs,
            &mut pipeline,
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("\"destination\" string field"), "{error}");

    let write_empty = BigQueryStorageWriteConfig {
        write_disposition: some("WRITE_EMPTY"),
        ..table("DYNAMIC_DESTINATIONS")
    }
    .write_options(false)
    .unwrap_err();
    assert!(write_empty.contains("WRITE_EMPTY"), "{write_empty}");
}

#[test]
fn build_transform_with_template_rejects_unknown_field_and_write_empty() {
    let mut p1 = Pipeline::new();
    let (inputs1, _) = input_with_schema(&p1);
    let bad_field = BigQueryStorageWriteProvider
        .build_transform(
            table("p.d.events_{missing_col}").to_row().unwrap(),
            inputs1,
            &mut p1,
        )
        .unwrap_err()
        .to_string();
    assert!(bad_field.contains("missing_col"), "{bad_field}");

    let write_empty_err = BigQueryStorageWriteConfig {
        write_disposition: some("WRITE_EMPTY"),
        ..table("p.d.events_{region}")
    }
    .write_options(false)
    .unwrap_err();
    assert!(write_empty_err.contains("WRITE_EMPTY"), "{write_empty_err}");
}

#[test]
fn dynamic_destinations_name_each_table_in_the_destination_field() {
    let options = table("DYNAMIC_DESTINATIONS")
        .write_options(false)
        .expect("the destination field names the tables");
    assert_eq!(options, WriteOptions::new("{destination}"));
}
