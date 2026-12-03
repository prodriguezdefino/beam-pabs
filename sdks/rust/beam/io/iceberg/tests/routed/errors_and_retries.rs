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

//! Failure routing, destination errors, commit retries, and high-fanout tests for routed writes.

use std::collections::BTreeSet;
use std::sync::Arc;

use beam::Instant;
use beam::destinations::DestinationErrors;
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, Field, FieldType, FieldValue, Row, Schema, URN_MILLIS_INSTANT};
use beam::transforms::Create;
use beam_io_iceberg::WriteRows;
use beam_io_iceberg::write::table::prepare;
use iceberg::{Catalog as _, TableIdent};
use tempfile::TempDir;

use crate::common::{
    Encoded, execute_routed_write, memory_catalog, options, read_table_rows, run_commit, run_encode,
};
use crate::{Event, TestCatalog, encoded, events, global_at, tenant_write};

#[test]
fn routed_failures_set_destination_for_row_errors_and_empty_for_routing_errors() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let memory = runtime.block_on(memory_catalog(&warehouse));
    let catalog: Arc<dyn iceberg::Catalog> = Arc::clone(&memory) as Arc<dyn iceberg::Catalog>;

    let schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::new("bucket", FieldType::string()),
            Field::new(
                "timestamp_ms",
                FieldType::logical(URN_MILLIS_INSTANT, Vec::new(), FieldType::int64()),
            ),
        ])
        .expect("valid schema"),
    );
    let make_row = |id: i64, bucket: &str, ts: i64| {
        Row::new(
            Arc::clone(&schema),
            vec![
                Some(FieldValue::Int64(id)),
                Some(FieldValue::String(bucket.to_string())),
                Some(FieldValue::Int64(ts)),
            ],
        )
        .expect("row")
    };

    // Rows 2 and 3 fail to resolve, so they have no destination. The timestamp of row 4 does
    // not fit the microseconds of the table, so the table rejects it.
    let rows = vec![
        make_row(1, "good", 1_000),
        make_row(2, "reject_resolve", 2_000),
        make_row(3, "bad_ident", 3_000),
        make_row(4, "good", i64::MAX),
    ];
    let raw_inputs: Vec<_> = rows
        .iter()
        .map(|r| (global_at(0), r.to_row_bytes().expect("row bytes")))
        .collect();

    let p = Pipeline::new();
    p.apply("Rows", Create::new(rows))
        .with_row_schema(&schema)
        .apply(
            "Write",
            WriteRows::new(options("db"))
                .with_client(Arc::clone(&catalog))
                .with_destination(
                    |row: &Row| {
                        row.get_string("bucket")
                            .unwrap()
                            .unwrap_or_default()
                            .to_string()
                    },
                    |bucket: &String, ns: &str| match bucket.as_str() {
                        "reject_resolve" => Err(beam::Error::msg("unknown bucket")),
                        "bad_ident" => Ok("table_without_namespace".to_string()),
                        other => Ok(format!("{ns}.events_{other}")),
                    },
                ),
        );

    let out = execute_routed_write(&p, "Write", &schema, &raw_inputs)
        .expect("bundle completes with dead-letter failures");
    assert_eq!(out.snapshots.len(), 1);
    assert_eq!(out.failures.len(), 3, "{:?}", out.failures);

    let mut by_id: Vec<(i64, String, String)> = out
        .failures
        .iter()
        .map(|err_row| {
            let Some(Some(FieldValue::Row(failed))) = err_row.get_value("failed_row") else {
                panic!("missing failed_row: {err_row:?}");
            };
            let id = failed.get_i64("id").unwrap().unwrap();
            let msg = err_row
                .get_string("error_message")
                .unwrap()
                .unwrap()
                .to_string();
            let dest = err_row
                .get_string("destination")
                .unwrap()
                .unwrap()
                .to_string();
            (id, dest, msg)
        })
        .collect();
    by_id.sort_by_key(|(id, _, _)| *id);

    assert_eq!(by_id[0].0, 2);
    assert_eq!(by_id[0].1, "");
    assert!(by_id[0].2.contains("unknown bucket"), "{}", by_id[0].2);

    assert_eq!(by_id[1].0, 3);
    assert_eq!(by_id[1].1, "");
    assert!(by_id[1].2.contains("namespace.name"), "{}", by_id[1].2);

    assert_eq!(by_id[2].0, 4);
    assert_eq!(by_id[2].1, "db.events_good");
    assert!(by_id[2].2.contains("out of the range"), "{}", by_id[2].2);

    // A template error and a template name that is not a table also have no destination.
    let p_tmpl = Pipeline::new();
    p_tmpl
        .apply("Seed", Create::new([make_row(10, "only_one_part", 0)]))
        .with_row_schema(&schema)
        .apply(
            "WriteTmpl",
            WriteRows::new(options("db"))
                .with_client(catalog)
                .with_destination_template("{bucket}_{$YYYY}"),
        );
    let tmpl_inputs = vec![
        // `Instant::MAX` is a Beam timestamp that has no UTC year, so `{$YYYY}` fails.
        (
            global_at(Instant::MAX.as_millis()),
            make_row(10, "ns.tbl", 0).to_row_bytes().unwrap(),
        ),
        // The template gives `no_dot_1970`, which has no namespace.
        (
            global_at(0),
            make_row(11, "no_dot", 0).to_row_bytes().unwrap(),
        ),
    ];
    let tmpl_out = execute_routed_write(&p_tmpl, "WriteTmpl", &schema, &tmpl_inputs)
        .expect("template failures go to dead-letter output");
    assert!(tmpl_out.snapshots.is_empty());
    assert_eq!(tmpl_out.failures.len(), 2);
    for failure in &tmpl_out.failures {
        assert_eq!(failure.get_string("destination").unwrap(), Some(""));
    }

    runtime.block_on(async {
        let good = read_table_rows(&memory, "db.events_good", &schema).await;
        assert_eq!(good.len(), 1);
        assert_eq!(good[0].get_i64("id").unwrap(), Some(1));
    });
}

#[test]
fn a_table_that_does_not_accept_the_rows_fails_the_bundle_or_goes_to_failures() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let memory = runtime.block_on(memory_catalog(&warehouse));
    runtime.block_on(async {
        let wrong = Schema::new(vec![Field::new("id", FieldType::string())]).expect("valid schema");
        prepare(memory.as_ref(), &options("schemas.bad"), &wrong)
            .await
            .expect("a table with id: STRING");
    });
    let catalog: Arc<dyn iceberg::Catalog> = memory;
    let items = events(&["bad", "good"]);
    let schema = Event::beam_schema();

    let p = tenant_write(&catalog, "schemas", items.clone(), DestinationErrors::Fail);
    let err = execute_routed_write(&p, "Write", &schema, &encoded(&items))
        .err()
        .expect("the table fails the bundle");
    assert!(err.contains("schemas.bad"), "{err}");

    let p = tenant_write(
        &catalog,
        "schemas",
        items.clone(),
        DestinationErrors::ToFailures,
    );
    let out = execute_routed_write(&p, "Write", &schema, &encoded(&items))
        .expect("the rows of the table go to the failures");
    let [failure] = out.failures.as_slice() else {
        panic!("one failure row: {:?}", out.failures);
    };
    assert_eq!(
        failure.get_string("destination").unwrap(),
        Some("schemas.bad")
    );
    let tables: Vec<_> = out
        .snapshots
        .iter()
        .filter_map(|s| s.table_identifier_string.as_deref())
        .collect();
    assert_eq!(tables, ["schemas.good"]);
}

#[test]
fn a_table_that_does_not_load_fails_the_bundle_or_goes_to_failures() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let memory = runtime.block_on(memory_catalog(&warehouse));
    let denied = TableIdent::from_strs(["loads", "denied"]).expect("an ident");
    let catalog: Arc<dyn iceberg::Catalog> = Arc::new(TestCatalog::new(memory).with_denied(denied));
    let items = events(&["denied", "allowed", "denied"]);
    let schema = Event::beam_schema();

    let p = tenant_write(&catalog, "loads", items.clone(), DestinationErrors::Fail);
    let err = execute_routed_write(&p, "Write", &schema, &encoded(&items))
        .err()
        .expect("the table fails the bundle");
    assert!(err.contains("loads.denied"), "{err}");

    let p = tenant_write(
        &catalog,
        "loads",
        items.clone(),
        DestinationErrors::ToFailures,
    );
    let out = execute_routed_write(&p, "Write", &schema, &encoded(&items))
        .expect("the rows of the table go to the failures");
    assert_eq!(out.failures.len(), 2, "{:?}", out.failures);
    for failure in &out.failures {
        assert_eq!(
            failure.get_string("destination").unwrap(),
            Some("loads.denied")
        );
        let message = failure
            .get_string("error_message")
            .unwrap()
            .unwrap_or_default();
        assert!(message.contains("access denied"), "{message}");
    }
    assert_eq!(out.snapshots.len(), 1);
}

#[test]
fn a_retried_commit_finds_the_snapshot_of_each_table() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let memory = runtime.block_on(memory_catalog(&warehouse));
    let catalog: Arc<dyn iceberg::Catalog> = Arc::clone(&memory) as Arc<dyn iceberg::Catalog>;
    let items = events(&["a", "b", "a"]);
    let p = tenant_write(&catalog, "retries", items.clone(), DestinationErrors::Fail);

    let first = execute_routed_write(&p, "Write", &Event::beam_schema(), &encoded(&items))
        .expect("the write commits");
    let again = run_commit(&p, "Write", &first.panes).expect("the retry finds the snapshots");

    let ids = |snapshots: &[beam_io_iceberg::SnapshotInfo]| -> BTreeSet<(String, i64)> {
        snapshots
            .iter()
            .map(|s| {
                (
                    s.table_identifier_string.clone().unwrap_or_default(),
                    s.snapshot_id,
                )
            })
            .collect()
    };
    assert_eq!(first.snapshots.len(), 2);
    assert_eq!(ids(&again), ids(&first.snapshots));
    runtime.block_on(async {
        for table in [["retries", "a"], ["retries", "b"]] {
            let ident = TableIdent::from_strs(table).expect("an ident");
            let loaded = memory.load_table(&ident).await.expect("the table");
            assert_eq!(loaded.metadata().snapshots().count(), 1);
        }
    });
}

#[test]
fn a_thousand_tables_in_one_bundle_give_one_batch_for_each_table() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let catalog: Arc<dyn iceberg::Catalog> = runtime.block_on(memory_catalog(&warehouse));
    let tenants: Vec<String> = (0..1_000).map(|t| format!("t{t}")).collect();
    // Each table gets one row in turn, so every builder stays open to the end of the bundle.
    let items: Vec<Event> = (0..8)
        .flat_map(|round| {
            tenants.iter().map(move |tenant| Event {
                id: round,
                tenant: tenant.clone(),
                value: 1.0,
            })
        })
        .collect();
    let raw = encoded(&items);
    let p = tenant_write(&catalog, "wide", items, DestinationErrors::Fail);

    let Encoded { batches, failures } =
        run_encode(&p, "Write", &Event::beam_schema(), &raw).expect("the rows encode");

    assert!(failures.is_empty(), "{failures:?}");
    assert_eq!(batches.len(), 1_000);
    for (table, (_, _, batch)) in &batches {
        assert_eq!(batch.rows, 8, "table {table}");
    }
}
