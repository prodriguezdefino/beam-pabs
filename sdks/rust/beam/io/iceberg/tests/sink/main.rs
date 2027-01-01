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

//! Graph tests of the write transforms, with no runner or catalog.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use beam::coders::{DefaultCoder, PaneInfo, ShardedKey, WindowedHeader};
use beam::destinations::routed_failure_schema;
use beam::internals::{HandlerContext, PipelineInternals};
use beam::pipeline::{Pipeline, PipelineError};
use beam::schema::{BeamRow, FieldType, FieldValue, Row, Schema};
use beam::transforms::display_data::DisplayDataItem;
use beam::transforms::{Create, Map, PeriodicImpulse, WithKeys};
use beam::values::{IsBounded, PCollection};
use beam_io_arrow::EncodedBatch;
use beam_io_iceberg::write::encode::IcebergBatch;
use beam_io_iceberg::{
    Catalog, DEFAULT_NUM_SHARDS, SnapshotInfo, Write, WriteOptions, WriteRows, write_failure_schema,
};

#[derive(Clone, Debug, BeamRow)]
struct Item {
    id: i64,
}

#[derive(BeamRow)]
struct NonCloneItem {
    id: i64,
}

fn schema() -> Schema {
    Schema::builder()
        .field("id", FieldType::int64())
        .build()
        .expect("valid schema")
}

fn row(schema: &Schema) -> Row {
    Row::new(Arc::new(schema.clone()), vec![Some(FieldValue::Int64(1))]).unwrap()
}

fn bounded_rows(pipeline: &Pipeline) -> PCollection<Row> {
    let schema = schema();
    pipeline
        .apply("Create", Create::new([row(&schema)]))
        .with_row_schema(&schema)
}

/// An unbounded input: one row for each tick.
fn unbounded_rows(pipeline: &Pipeline) -> PCollection<Row> {
    let schema = schema();
    let row = row(&schema);
    let rows = pipeline
        .apply("Ticks", PeriodicImpulse::new(Duration::from_secs(1)))
        .apply("Rows", Map::new(move |_: i64| row.clone()))
        .with_row_schema(&schema);
    assert_eq!(rows.is_bounded(), IsBounded::Unbounded);
    rows
}

fn options() -> WriteOptions {
    WriteOptions::new(Catalog::rest("http://unused"), "ns.t")
}

#[test]
fn a_write_of_rows_without_a_schema_records_an_error_and_returns_outputs() {
    let pipeline = Pipeline::new();
    // An empty `Create` of rows has a row coder with no schema.
    let result = pipeline
        .apply("Create", Create::new(Vec::<Row>::new()))
        .apply(
            "Write",
            WriteRows::new(WriteOptions::new(Catalog::rest("http://unused"), "ns.t")),
        );
    result
        .failures
        .apply("Failures", Map::new(|row: Row| row.values().len() as i64));
    result
        .snapshots
        .apply("Snapshots", Map::new(|_: SnapshotInfo| 1i64));
    assert_eq!(
        result.failures.row_schema().as_deref(),
        Some(&write_failure_schema(&Schema::default()))
    );
    assert_eq!(
        pipeline.validate(),
        Err(PipelineError::InvalidConstruction {
            transform_id: "Write".to_string(),
            reason: "The input of the write has no row schema".to_string(),
        })
    );
}

fn assert_clone<C: Clone>(_: &C) {}

#[test]
fn try_apply_and_clone_work_for_write_and_write_rows() {
    let non_clone = Write::<NonCloneItem>::new(options());
    assert_clone(&non_clone);

    let pipeline = Pipeline::new();
    let write_typed = Write::<Item>::new(options());
    assert_clone(&write_typed);
    let typed_out = pipeline
        .apply("Items", Create::new([Item { id: 1 }]))
        .try_apply("WriteTyped", write_typed)
        .expect("typed write expands");
    assert_eq!(
        typed_out.failures.row_schema().as_deref(),
        Some(&write_failure_schema(&Item::beam_schema()))
    );

    let rows_input = bounded_rows(&pipeline);
    let write_rows = WriteRows::new(options());
    let rows_out = rows_input
        .try_apply("WriteRows", write_rows.clone())
        .expect("row write expands");
    assert_eq!(
        rows_out.failures.row_schema().as_deref(),
        Some(&write_failure_schema(&schema()))
    );

    let bad_typed = pipeline
        .apply("MoreItems", Create::new([Item { id: 2 }]))
        .try_apply(
            "BadWriteTyped",
            Write::<Item>::new(options().with_triggering_frequency(Duration::from_secs(1))),
        );
    assert!(bad_typed.is_err());

    let bad_rows = rows_input.try_apply(
        "BadWriteRows",
        WriteRows::new(options().with_triggering_frequency(Duration::from_secs(1))),
    );
    assert!(bad_rows.is_err());

    // Failed `try_apply` calls leave the pipeline valid.
    assert_eq!(pipeline.validate(), Ok(()));

    let unschematized_pipeline = Pipeline::new();
    let missing_schema = unschematized_pipeline
        .apply("UnschematizedRows", Create::new(Vec::<Row>::new()))
        .try_apply("MissingSchemaWriteRows", write_rows);
    assert!(missing_schema.is_err());
}

#[test]
fn a_bounded_input_with_a_triggering_frequency_records_an_error() {
    let pipeline = Pipeline::new();
    bounded_rows(&pipeline).apply(
        "Write",
        WriteRows::new(options().with_triggering_frequency(Duration::from_secs(1))),
    );
    assert_eq!(
        pipeline.validate(),
        Err(PipelineError::InvalidConstruction {
            transform_id: "Write".to_string(),
            reason: "A triggering frequency applies only to an unbounded input".to_string(),
        })
    );
}

#[test]
fn a_bounded_input_without_a_triggering_frequency_is_valid() {
    let pipeline = Pipeline::new();
    bounded_rows(&pipeline).apply("Write", WriteRows::new(options()));
    assert_eq!(pipeline.validate(), Ok(()));
}

#[test]
fn an_unbounded_input_takes_a_triggering_frequency() {
    for options in [
        options(),
        options().with_triggering_frequency(Duration::from_secs(1)),
    ] {
        let pipeline = Pipeline::new();
        unbounded_rows(&pipeline).apply("Write", WriteRows::new(options));
        assert_eq!(pipeline.validate(), Ok(()));
    }
}

#[test]
fn write_and_write_rows_record_display_data_in_pipeline_proto() {
    let pipeline = Pipeline::new();
    pipeline
        .apply("Items", Create::new([Item { id: 1 }]))
        .apply("WriteTyped", Write::<Item>::new(options()));
    unbounded_rows(&pipeline).apply(
        "WriteDynamic",
        WriteRows::new(
            WriteOptions::new(
                Catalog::rest("https://catalog.example/iceberg")
                    .with_warehouse("bl://projects/p/catalogs/c"),
                "db.events",
            )
            .with_triggering_frequency(Duration::from_secs(30))
            .with_target_file_bytes(1048576)
            .with_num_shards(4),
        ),
    );

    let proto = pipeline.to_proto();
    let components = proto.components.unwrap();
    let display_map = |name: &str| -> HashMap<String, String> {
        let transform = components
            .transforms
            .values()
            .find(|t| t.unique_name == name)
            .unwrap();
        transform
            .display_data
            .iter()
            .map(|d| {
                let item = DisplayDataItem::from_proto(d).unwrap();
                (item.key, item.value.to_string())
            })
            .collect()
    };

    let typed = display_map("WriteTyped");
    assert_eq!(
        typed.get("catalog_uri").map(String::as_str),
        Some("http://unused")
    );
    assert_eq!(typed.get("table").map(String::as_str), Some("ns.t"));
    assert!(!typed.contains_key("warehouse"));
    assert!(!typed.contains_key("triggering_frequency"));
    assert!(!typed.contains_key("target_file_bytes"));
    assert!(!typed.contains_key("num_shards"));

    let dynamic = display_map("WriteDynamic");
    assert_eq!(
        dynamic.get("catalog_uri").map(String::as_str),
        Some("https://catalog.example/iceberg")
    );
    assert_eq!(
        dynamic.get("warehouse").map(String::as_str),
        Some("bl://projects/p/catalogs/c")
    );
    assert_eq!(dynamic.get("table").map(String::as_str), Some("db.events"));
    assert_eq!(
        dynamic.get("triggering_frequency").map(String::as_str),
        Some("30s")
    );
    assert_eq!(
        dynamic.get("target_file_bytes").map(String::as_str),
        Some("1048576")
    );
    assert_eq!(dynamic.get("num_shards").map(String::as_str), Some("4"));
}

#[test]
fn routed_writes_set_routed_failure_schema_and_skip_static_prepare_step() {
    let pipeline = Pipeline::new();
    let base = WriteOptions::new(Catalog::rest("http://unused"), "db");

    let by_dest = pipeline
        .apply("Items", Create::new([Item { id: 1 }]))
        .try_apply(
            "WriteByDest",
            Write::<Item>::new(base.clone()).with_destination(
                |item: &Item| item.id,
                |id: &i64, ns: &str| Ok(format!("{ns}.items_{id}")),
            ),
        )
        .expect("with_destination expands");
    assert_eq!(
        by_dest.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::row(Item::beam_schema())))
    );

    let keyed_items = pipeline.apply(
        "KeyedItems",
        Create::new([("us".to_string(), Item { id: 2 })]),
    );
    let by_keyed = keyed_items
        .try_apply(
            "WriteKeyed",
            Write::<Item>::new(base.clone())
                .with_routed_input(|region: &String, ns: &str| Ok(format!("{ns}.items_{region}"))),
        )
        .expect("with_routed_input expands");
    assert_eq!(
        by_keyed.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::row(Item::beam_schema())))
    );

    let rows = bounded_rows(&pipeline);
    let rows_dest = rows
        .try_apply(
            "WriteRowsDest",
            WriteRows::new(base.clone()).with_destination(
                |row: &Row| row.get_i64("id").unwrap_or(Some(0)).unwrap_or(0),
                |id: &i64, ns: &str| Ok(format!("{ns}.rows_{id}")),
            ),
        )
        .expect("WriteRows::with_destination expands");
    assert_eq!(
        rows_dest.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::row(schema())))
    );

    let keyed_rows = rows.apply("KeyRows", WithKeys::new(|_: &Row| "eu".to_string()));
    let rows_keyed = keyed_rows
        .try_apply(
            "WriteRowsKeyed",
            WriteRows::new(base.clone())
                .with_routed_input(|region: &String, ns: &str| Ok(format!("{ns}.rows_{region}"))),
        )
        .expect("WriteRows::with_routed_input expands");
    assert_eq!(
        rows_keyed.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::row(schema())))
    );

    let rows_template = rows
        .try_apply(
            "WriteRowsTemplate",
            WriteRows::new(base).with_destination_template("db.rows_{id}"),
        )
        .expect("WriteRows::with_destination_template expands");
    assert_eq!(
        rows_template.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::row(schema())))
    );

    assert_eq!(pipeline.validate(), Ok(()));
    let proto = pipeline.to_proto();
    let components = proto.components.unwrap();
    let has_prepare = components
        .transforms
        .values()
        .any(|t| t.unique_name.contains("PrepareTable"));
    assert!(!has_prepare, "routed writes do not add PrepareTable");
}

#[test]
fn invalid_destination_template_fails_construction_with_routed_failure_schema() {
    let pipeline = Pipeline::new();
    let rows = bounded_rows(&pipeline);
    let err = rows
        .try_apply(
            "BadTemplate",
            WriteRows::new(options()).with_destination_template("db.rows_{missing}"),
        )
        .err()
        .expect("missing template field fails");
    assert!(err.to_string().contains("missing"), "{err}");
    assert_eq!(pipeline.validate(), Ok(()));

    let out = rows.apply(
        "ApplyBadTemplate",
        WriteRows::new(options()).with_destination_template("db.rows_{}"),
    );
    assert_eq!(
        out.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::row(schema())))
    );
    assert!(pipeline.validate().is_err());
}

#[test]
fn a_second_routing_setting_records_a_construction_error() {
    let pipeline = Pipeline::new();
    let items = pipeline.apply("Items", Create::new([Item { id: 1 }]));
    let twice = Write::<Item>::new(options())
        .with_destination(
            |item: &Item| item.id,
            |id: &i64, ns: &str| Ok(format!("{ns}_{id}")),
        )
        .with_destination(
            |item: &Item| item.id,
            |id: &i64, ns: &str| Ok(format!("{ns}{id}")),
        );
    let error = items
        .try_apply("Twice", twice)
        .err()
        .expect("a second routing fails");
    assert!(error.to_string().contains("routing setting"), "{error}");

    let keyed = pipeline.apply("Keyed", Create::new([(1i64, Item { id: 1 })]));
    let then_keyed = Write::<Item>::new(options())
        .with_destination(
            |item: &Item| item.id,
            |id: &i64, ns: &str| Ok(format!("{ns}_{id}")),
        )
        .with_routed_input(|id: &i64, ns: &str| Ok(format!("{ns}_{id}")));
    let error = keyed
        .try_apply("ThenKeyed", then_keyed)
        .err()
        .expect("a routed input after a destination fails");
    assert!(error.to_string().contains("routing setting"), "{error}");

    let rows = bounded_rows(&pipeline);
    let out = rows.apply(
        "TemplateThenDestination",
        WriteRows::new(options())
            .with_destination_template("ns.t_{id}")
            .with_destination(
                |_: &Row| 0i64,
                |id: &i64, ns: &str| Ok(format!("{ns}_{id}")),
            ),
    );
    assert_eq!(
        out.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::row(schema())))
    );
    assert!(pipeline.validate().is_err());
}

#[test]
fn the_batches_of_a_table_spread_evenly_over_the_default_shards() {
    let pipeline = Pipeline::new();
    let _ = pipeline
        .apply("Items", Create::new([Item { id: 1 }]))
        .apply("Write", Write::<Item>::new(options()));
    let handlers = pipeline.transform_handlers();
    let mut assign = handlers
        .get("Write/AssignShard")
        .expect("the write assigns shards")
        .instantiate();
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let batch: (String, IcebergBatch) = (
        "ns.t".to_string(),
        (
            0,
            0,
            EncodedBatch {
                bytes: Vec::new(),
                rows: 0,
            },
        ),
    );
    let input = batch.encode().expect("a batch encodes");
    let mut raw: Vec<Vec<u8>> = Vec::new();
    assign.setup().expect("setup");
    assign.start_bundle().expect("start_bundle");
    for _ in 0..DEFAULT_NUM_SHARDS * 3 {
        let mut ctx = HandlerContext::new(&mut raw).with_header(&header);
        assign.process(&input, &mut ctx).expect("a shard");
    }

    let mut per_shard: HashMap<Vec<u8>, usize> = HashMap::new();
    for bytes in &raw {
        let (key, _) = <(ShardedKey<String>, IcebergBatch)>::decode(bytes).expect("a keyed batch");
        assert_eq!(key.key, "ns.t");
        *per_shard.entry(key.shard_id.to_vec()).or_default() += 1;
    }
    assert_eq!(per_shard.len(), DEFAULT_NUM_SHARDS);
    assert!(per_shard.values().all(|count| *count == 3), "{per_shard:?}");
}
