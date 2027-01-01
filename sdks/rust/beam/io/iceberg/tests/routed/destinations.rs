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

//! Routing tests for `with_destination`, `with_routed_input`, and `with_destination_template`.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use beam::Instant;
use beam::coders::DefaultCoder;
use beam::destinations::routed_failure_schema;
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, Field, FieldType, FieldValue, Row, Schema};
use beam::transforms::Create;
use beam::windowing::{BoundedWindow, IntervalWindow};
use beam_io_iceberg::{PartitionField, PartitionTransform, Write, WriteRows};
use iceberg::{Catalog as _, TableIdent};
use tempfile::TempDir;

use crate::common::{execute_routed_write, memory_catalog, options, read_table_rows};
use crate::{Event, TestCatalog, global_at};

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
    let row_schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::new("label", FieldType::string()),
        ])
        .expect("valid schema"),
    );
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

    let nested =
        Arc::new(Schema::new(vec![Field::new("env", FieldType::string())]).expect("valid schema"));
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::nullable("region", FieldType::string()),
            Field::new("meta", FieldType::row(Arc::clone(&nested))),
        ])
        .expect("valid schema"),
    );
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
