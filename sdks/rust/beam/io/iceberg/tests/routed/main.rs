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

//! Routed Iceberg writes to many tables of a memory catalog. The tests run the steps by hand
//! and skip the shuffles; the Prism tests in `runner-tests` run the full graph.

mod common;

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam::Instant;
use beam::coders::{DefaultCoder, PaneInfo, WindowedHeader};
use beam::destinations::{DestinationErrors, routed_failure_schema};
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, Field, FieldType, FieldValue, Row, Schema, URN_MILLIS_INSTANT};
use beam::transforms::Create;
use beam::windowing::{BoundedWindow, IntervalWindow};
use beam_io_iceberg::write::table::prepare;
use beam_io_iceberg::{PartitionField, PartitionTransform, Write, WriteRows};
use iceberg::memory::MemoryCatalog;
use iceberg::{
    Catalog as _, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation,
    TableIdent,
};
use tempfile::TempDir;

use common::{
    Encoded, execute_routed_write, memory_catalog, options, read_table_rows, run_commit, run_encode,
};

#[derive(Clone, Debug, PartialEq, BeamRow)]
struct Event {
    id: i64,
    tenant: String,
    value: f64,
}

fn global_at(millis: i64) -> WindowedHeader {
    WindowedHeader::global(millis, PaneInfo::NO_FIRING)
}

#[test]
fn with_destination_creates_multiple_tables_via_cache_and_commits_one_snapshot_each() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let memory = runtime.block_on(memory_catalog(&warehouse));
    let counting = Arc::new(TestCatalog::new(Arc::clone(&memory)));

    let items = vec![
        Event {
            id: 1,
            tenant: "us".to_string(),
            value: 10.0,
        },
        Event {
            id: 2,
            tenant: "eu".to_string(),
            value: 20.0,
        },
        Event {
            id: 3,
            tenant: "us".to_string(),
            value: 30.0,
        },
        Event {
            id: 4,
            tenant: "apac".to_string(),
            value: 40.0,
        },
        Event {
            id: 5,
            tenant: "eu".to_string(),
            value: 50.0,
        },
    ];
    let raw_inputs: Vec<_> = items
        .iter()
        .map(|e| (global_at(1_700_000_000_000), e.encode().expect("encodes")))
        .collect();

    let p = Pipeline::new();
    let written = p.apply("Items", Create::new(items)).apply(
        "Write",
        Write::<Event>::new(
            options("sales")
                .with_partition_fields([PartitionField::new(
                    "tenant",
                    PartitionTransform::Identity,
                )])
                .with_num_shards(2),
        )
        .with_client(Arc::clone(&counting) as Arc<dyn iceberg::Catalog>)
        .with_destination(
            |event: &Event| event.tenant.clone(),
            |tenant: &String, ns: &str| Ok(format!("{ns}.events_{tenant}")),
        ),
    );
    assert_eq!(
        written.failures.row_schema().as_deref(),
        Some(&routed_failure_schema(FieldType::row(Event::beam_schema())))
    );

    let result = execute_routed_write(&p, "Write", &Event::beam_schema(), &raw_inputs)
        .expect("routed write succeeds");
    assert!(result.failures.is_empty(), "{:?}", result.failures);
    assert_eq!(result.snapshots.len(), 3);

    let tables: BTreeSet<&str> = result
        .snapshots
        .iter()
        .filter_map(|s| s.table_identifier_string.as_deref())
        .collect();
    assert_eq!(
        tables,
        BTreeSet::from(["sales.events_apac", "sales.events_eu", "sales.events_us"])
    );
    // The cache creates each missing table once for the encode, write and commit steps.
    assert_eq!(counting.create_table_calls.load(Ordering::SeqCst), 3);

    let schema = Event::beam_schema();
    runtime.block_on(async {
        for (tbl, expected_ids) in [
            ("sales.events_us", vec![1i64, 3]),
            ("sales.events_eu", vec![2i64, 5]),
            ("sales.events_apac", vec![4i64]),
        ] {
            let ident = TableIdent::from_strs(tbl.split('.')).expect("ident");
            let loaded = memory.load_table(&ident).await.expect("table exists");
            assert_eq!(loaded.metadata().snapshots().count(), 1);
            let rows = read_table_rows(&memory, tbl, &schema).await;
            let ids: Vec<i64> = rows
                .iter()
                .map(|r| r.get_i64("id").unwrap().unwrap())
                .collect();
            assert_eq!(ids, expected_ids, "table {tbl}");
        }
    });
}

#[test]
fn with_routed_input_writes_typed_and_row_pairs_to_separate_tables() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let memory = runtime.block_on(memory_catalog(&warehouse));
    let catalog: Arc<dyn iceberg::Catalog> = Arc::clone(&memory) as Arc<dyn iceberg::Catalog>;

    // Typed Write<Event, Keyed<(String, i32)>>.
    let typed_pairs = vec![
        (
            ("ns_a".to_string(), 2026i32),
            Event {
                id: 10,
                tenant: "t1".to_string(),
                value: 1.5,
            },
        ),
        (
            ("ns_b".to_string(), 2027i32),
            Event {
                id: 20,
                tenant: "t2".to_string(),
                value: 2.5,
            },
        ),
    ];
    let raw_typed: Vec<_> = typed_pairs
        .iter()
        .map(|pair| (global_at(0), pair.encode().expect("pair encodes")))
        .collect();
    let p_typed = Pipeline::new();
    p_typed.apply("Pairs", Create::new(typed_pairs)).apply(
        "WriteTyped",
        Write::<Event>::new(options("ignored"))
            .with_client(Arc::clone(&catalog))
            .with_routed_input(|(ns, year): &(String, i32), _base: &str| {
                Ok(format!("{ns}.events_{year}"))
            }),
    );
    let typed_out = execute_routed_write(&p_typed, "WriteTyped", &Event::beam_schema(), &raw_typed)
        .expect("keyed typed write succeeds");
    assert!(typed_out.failures.is_empty());
    assert_eq!(typed_out.snapshots.len(), 2);

    // Row WriteRows<Keyed<String>>.
    let row_schema = Arc::new(Schema::new(vec![
        Field::new("id", FieldType::int64()),
        Field::new("label", FieldType::string()),
    ]));
    let make_row = |id: i64, label: &str| {
        Row::new(
            Arc::clone(&row_schema),
            vec![
                Some(FieldValue::Int64(id)),
                Some(FieldValue::String(label.to_string())),
            ],
        )
        .expect("row")
    };
    let row_pairs = vec![
        ("alpha".to_string(), make_row(100, "x")),
        ("beta".to_string(), make_row(200, "y")),
        ("alpha".to_string(), make_row(300, "z")),
    ];
    let raw_rows: Vec<_> = row_pairs
        .iter()
        .map(|pair| (global_at(0), pair.encode().expect("row pair encodes")))
        .collect();
    let p_rows = Pipeline::new();
    p_rows.apply("RowPairs", Create::new(row_pairs)).apply(
        "WriteRows",
        WriteRows::new(options("rows_db"))
            .with_client(Arc::clone(&catalog))
            .with_routed_input(|bucket: &String, ns: &str| Ok(format!("{ns}.bucket_{bucket}"))),
    );
    let rows_out = execute_routed_write(&p_rows, "WriteRows", &row_schema, &raw_rows)
        .expect("keyed row write succeeds");
    assert!(rows_out.failures.is_empty());
    assert_eq!(rows_out.snapshots.len(), 2);

    let event_schema = Event::beam_schema();
    runtime.block_on(async {
        assert_eq!(
            read_table_rows(&memory, "ns_a.events_2026", &event_schema)
                .await
                .len(),
            1
        );
        assert_eq!(
            read_table_rows(&memory, "ns_b.events_2027", &event_schema)
                .await
                .len(),
            1
        );
        let alpha = read_table_rows(&memory, "rows_db.bucket_alpha", &row_schema).await;
        let alpha_ids: Vec<i64> = alpha
            .iter()
            .map(|r| r.get_i64("id").unwrap().unwrap())
            .collect();
        assert_eq!(alpha_ids, vec![100, 300]);
        let beta = read_table_rows(&memory, "rows_db.bucket_beta", &row_schema).await;
        assert_eq!(beta.len(), 1);
    });
}

#[test]
fn with_destination_template_interpolates_encoded_row_bytes_and_window_tokens() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let memory = runtime.block_on(memory_catalog(&warehouse));
    let catalog: Arc<dyn iceberg::Catalog> = Arc::clone(&memory) as Arc<dyn iceberg::Catalog>;

    let nested = Arc::new(Schema::new(vec![Field::new("env", FieldType::string())]));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", FieldType::int64()),
        Field::nullable("region", FieldType::string()),
        Field::new("meta", FieldType::row(Arc::clone(&nested))),
    ]));
    let row_bytes = |id: i64, region: Option<&str>, env: &str| {
        let meta = Row::new(
            Arc::clone(&nested),
            vec![Some(FieldValue::String(env.to_string()))],
        )
        .expect("nested row");
        Row::new(
            Arc::clone(&schema),
            vec![
                Some(FieldValue::Int64(id)),
                region.map(|r| FieldValue::String(r.to_string())),
                Some(FieldValue::Row(meta)),
            ],
        )
        .expect("row")
        .to_row_bytes()
        .expect("encoded row bytes")
    };

    // 2026-03-05T00:00:00Z = 1_772_668_800_000 ms; month=3, day=5 (unpadded).
    let ts_mar_5 = 1_772_668_800_000i64;
    let win = BoundedWindow::Interval(IntervalWindow::new(
        Instant::from_millis(ts_mar_5),
        Instant::from_millis(ts_mar_5 + 60_000),
    ));
    let hdr = global_at(ts_mar_5)
        .with_windows(&[win])
        .expect("interval window header");

    let raw_inputs = vec![
        (hdr.clone(), row_bytes(1, Some("us"), "prod")),
        (hdr.clone(), row_bytes(2, Some("eu"), "staging")),
        (hdr, row_bytes(3, Some("us"), "prod")),
    ];

    let sample_row = Row::from_row_bytes(&schema, &raw_inputs[0].1).expect("sample row");
    let p = Pipeline::new();
    p.apply("Seed", Create::new([sample_row]))
        .with_row_schema(&schema)
        .apply(
            "WriteTemplate",
            WriteRows::new(options("analytics.events"))
                .with_client(catalog)
                .with_destination_template(
                    "analytics_{meta.env}.events_{region}_{$YYYY}_{$MM}_{$DD}",
                ),
        );

    let out = execute_routed_write(&p, "WriteTemplate", &schema, &raw_inputs)
        .expect("template write succeeds");
    assert!(out.failures.is_empty(), "{:?}", out.failures);
    assert_eq!(out.snapshots.len(), 2);

    runtime.block_on(async {
        let us = read_table_rows(&memory, "analytics_prod.events_us_2026_3_5", &schema).await;
        let us_ids: Vec<i64> = us
            .iter()
            .map(|r| r.get_i64("id").unwrap().unwrap())
            .collect();
        assert_eq!(us_ids, vec![1, 3]);

        let eu = read_table_rows(&memory, "analytics_staging.events_eu_2026_3_5", &schema).await;
        assert_eq!(eu.len(), 1);
        assert_eq!(eu[0].get_i64("id").unwrap(), Some(2));
    });
}

#[test]
fn routed_failures_set_destination_for_row_errors_and_empty_for_routing_errors() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let warehouse = TempDir::new().expect("a temp dir");
    let memory = runtime.block_on(memory_catalog(&warehouse));
    let catalog: Arc<dyn iceberg::Catalog> = Arc::clone(&memory) as Arc<dyn iceberg::Catalog>;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", FieldType::int64()),
        Field::new("bucket", FieldType::string()),
        Field::new(
            "timestamp_ms",
            FieldType::logical(URN_MILLIS_INSTANT, Vec::new(), FieldType::int64()),
        ),
    ]));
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

fn events(tenants: &[&str]) -> Vec<Event> {
    tenants
        .iter()
        .zip(1..)
        .map(|(tenant, id)| Event {
            id,
            tenant: (*tenant).to_string(),
            value: 1.0,
        })
        .collect()
}

fn encoded(events: &[Event]) -> Vec<(WindowedHeader, Vec<u8>)> {
    events
        .iter()
        .map(|event| (global_at(0), event.encode().expect("an event encodes")))
        .collect()
}

/// A write of `events` to the table `<namespace>.<tenant>` of each event.
fn tenant_write(
    catalog: &Arc<dyn iceberg::Catalog>,
    namespace: &str,
    events: Vec<Event>,
    errors: DestinationErrors,
) -> Pipeline {
    let p = Pipeline::new();
    p.apply("Events", Create::new(events)).apply(
        "Write",
        Write::<Event>::new(options(namespace))
            .with_client(Arc::clone(catalog))
            .with_destination(
                |event: &Event| event.tenant.clone(),
                |tenant: &String, ns: &str| Ok(format!("{ns}.{tenant}")),
            )
            .with_destination_errors(errors),
    );
    p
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
        let wrong = Schema::new(vec![Field::new("id", FieldType::string())]);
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

/// A memory catalog that counts its table creations, and denies the calls on one table.
#[derive(Debug)]
struct TestCatalog {
    inner: Arc<MemoryCatalog>,
    create_table_calls: AtomicUsize,
    denied: Option<TableIdent>,
}

impl TestCatalog {
    fn new(inner: Arc<MemoryCatalog>) -> Self {
        Self {
            inner,
            create_table_calls: AtomicUsize::new(0),
            denied: None,
        }
    }

    fn with_denied(self, denied: TableIdent) -> Self {
        Self {
            denied: Some(denied),
            ..self
        }
    }

    fn check(&self, ident: &TableIdent) -> iceberg::Result<()> {
        if self.denied.as_ref() == Some(ident) {
            Err(Error::new(ErrorKind::FeatureUnsupported, "access denied"))
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl iceberg::Catalog for TestCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.create_table_calls.fetch_add(1, Ordering::SeqCst);
        self.check(&TableIdent::new(namespace.clone(), creation.name.clone()))?;
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<iceberg::table::Table> {
        self.check(ident)?;
        self.inner.load_table(ident).await
    }

    async fn drop_table(&self, ident: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(ident).await
    }

    async fn purge_table(&self, ident: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(ident).await
    }

    async fn table_exists(&self, ident: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(ident).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        ident: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.register_table(ident, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<iceberg::table::Table> {
        self.inner.update_table(commit).await
    }
}
