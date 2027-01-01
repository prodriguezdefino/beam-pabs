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

//! Tests of REST catalog commit metrics reporting against a local HTTP server.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use beam::coders::{BeamIterable, DefaultCoder, PaneInfo, WindowedHeader};
use beam::internals::{
    HandlerContext, MetricsContainer, MetricsScope, SideInputElements, SideInputError,
    SideInputReader,
};
use beam::metrics::{MetricResults, RETRY_WAIT_COUNTER_NAME};
use beam::pipeline::Pipeline;
use beam::runtime::block_on_io;
use beam::schema::{Field, FieldType, Schema};
use beam::transforms::{Create, DoFn};
use beam::values::SideInputWindowing;
use beam_io_iceberg::catalog::CatalogClient;
use beam_io_iceberg::storage::FileSystemStorageFactory;
use beam_io_iceberg::write::commit::{CommitFn, SnapshotInfo, commit};
use beam_io_iceberg::write::files::TableWriter;
use beam_io_iceberg::write::table::{TableInfo, prepare};
use beam_io_iceberg::{Catalog, WriteOptions};
use beam_test_utils::request_counts;
use bytes::Bytes;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat};
use iceberg::{Catalog as _, CatalogBuilder, TableIdent};
use tempfile::TempDir;

use super::serve_requests;

#[test]
fn report_metrics_retries_transient_5xx_and_sends_commit_report() {
    let seen = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let seen_for_server = Arc::clone(&seen);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_server = Arc::clone(&calls);
    let uri = serve_requests(move |method, path, body| {
        if path.starts_with("/v1/config") {
            (200, r#"{"defaults":{},"overrides":{}}"#.to_string())
        } else if method == "POST" && path == "/v1/namespaces/db/tables/t/metrics" {
            let payload: serde_json::Value =
                serde_json::from_slice(body).expect("valid commit report JSON");
            seen_for_server
                .lock()
                .expect("no test thread panics")
                .push(payload);
            match calls_for_server.fetch_add(1, Ordering::SeqCst) {
                0 => (503, r#"{"error":"unavailable"}"#.to_string()),
                1 => (500, r#"{"error":"internal"}"#.to_string()),
                _ => (204, String::new()),
            }
        } else {
            (404, "{}".to_string())
        }
    });

    let client = CatalogClient::Rest(Catalog::rest(&uri).with_metrics_reporting());
    let table = TableIdent::from_strs(["db", "t"]).expect("an identifier");
    let report = serde_json::json!({
        "report-type": "commit-report",
        "table-name": "db.t",
    });
    let container = Arc::new(MetricsContainer::new());
    {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("Commit"));
        block_on_io(client.report_metrics(&table, &report)).expect("the I/O runtime runs");
    }

    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let payloads = seen.lock().expect("no test thread panics");
    assert_eq!(
        payloads.as_slice(),
        &[report.clone(), report.clone(), report]
    );

    let metrics = MetricResults::from_container(&container);
    assert!(
        metrics
            .counter_for_transform("Commit", "iceberg", RETRY_WAIT_COUNTER_NAME)
            .unwrap_or(0)
            > 0
    );
    assert_eq!(
        metrics.counter_for_transform("Commit", "iceberg", "metrics_report_failures"),
        None
    );
    assert_eq!(
        request_counts(&format!("{uri}/v1/namespaces/db/tables/t/metrics")),
        vec![
            ("internal".to_string(), 1),
            ("ok".to_string(), 1),
            ("unavailable".to_string(), 1),
        ]
    );
}

#[test]
fn report_metrics_counts_failures_when_retries_exhaust_or_4xx_rejects() {
    let transient_calls = Arc::new(AtomicUsize::new(0));
    let bad_calls = Arc::new(AtomicUsize::new(0));
    let transient_for_server = Arc::clone(&transient_calls);
    let bad_for_server = Arc::clone(&bad_calls);
    let uri = serve_requests(move |method, path, _| {
        if path.starts_with("/v1/config") {
            (200, r#"{"defaults":{},"overrides":{}}"#.to_string())
        } else if method == "POST" && path == "/v1/namespaces/db/tables/t/metrics" {
            transient_for_server.fetch_add(1, Ordering::SeqCst);
            (503, r#"{"error":"unavailable"}"#.to_string())
        } else if method == "POST" && path == "/v1/namespaces/db/tables/bad/metrics" {
            bad_for_server.fetch_add(1, Ordering::SeqCst);
            (400, r#"{"error":"bad report"}"#.to_string())
        } else {
            (404, "{}".to_string())
        }
    });

    let enabled = CatalogClient::Rest(Catalog::rest(&uri).with_metrics_reporting());
    let disabled = CatalogClient::Rest(Catalog::rest(&uri));
    let table = TableIdent::from_strs(["db", "t"]).expect("an identifier");
    let bad = TableIdent::from_strs(["db", "bad"]).expect("an identifier");
    let report = serde_json::json!({ "report-type": "commit-report" });
    let container = Arc::new(MetricsContainer::new());
    {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("Commit"));
        block_on_io(async {
            enabled.report_metrics(&table, &report).await;
            enabled.report_metrics(&bad, &report).await;
            // Reporting is off, so this call sends no request and counts no failure.
            disabled.report_metrics(&table, &report).await;
        })
        .expect("the I/O runtime runs");
    }

    assert_eq!(transient_calls.load(Ordering::SeqCst), 5);
    assert_eq!(bad_calls.load(Ordering::SeqCst), 1);

    let metrics = MetricResults::from_container(&container);
    assert!(
        metrics
            .counter_for_transform("Commit", "iceberg", RETRY_WAIT_COUNTER_NAME)
            .unwrap_or(0)
            > 0
    );
    assert_eq!(
        metrics.counter_for_transform("Commit", "iceberg", "metrics_report_failures"),
        Some(2)
    );
}

#[test]
fn commit_fn_succeeds_and_counts_failure_when_metrics_endpoint_fails() {
    struct SingleSideInput {
        tag: String,
        encoded: Bytes,
    }

    impl SideInputReader for SingleSideInput {
        fn get_iterable<'a>(
            &'a self,
            tag: &str,
            _window: &[u8],
        ) -> Result<SideInputElements<'a>, SideInputError> {
            let items = if tag == self.tag {
                vec![Ok(self.encoded.clone())]
            } else {
                Vec::new()
            };
            Ok(Box::new(items.into_iter()))
        }

        fn get_multimap<'a>(
            &'a self,
            tag: &str,
            _window: &[u8],
            _key: &[u8],
        ) -> Result<SideInputElements<'a>, SideInputError> {
            Err(SideInputError::MissingReader {
                tag: tag.to_string(),
            })
        }

        fn get_multimap_keys<'a>(
            &'a self,
            tag: &str,
            _window: &[u8],
        ) -> Result<SideInputElements<'a>, SideInputError> {
            Err(SideInputError::MissingReader {
                tag: tag.to_string(),
            })
        }

        fn window_mapping(&self, tag: &str) -> Result<&SideInputWindowing, SideInputError> {
            Err(SideInputError::MissingReader {
                tag: tag.to_string(),
            })
        }
    }

    let warehouse = TempDir::new().expect("a temp dir");
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path("file:///data/a.parquet".to_string())
        .file_format(DataFileFormat::Parquet)
        .record_count(10)
        .file_size_in_bytes(1000)
        .build()
        .expect("a data file");
    let (v1_info, metas, v1_body, v2_body, expected_snapshot_id) = block_on_io(async {
        let memory = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(FileSystemStorageFactory))
            .load(
                "test",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    format!("file://{}", warehouse.path().display()),
                )]),
            )
            .await
            .expect("a memory catalog");
        let schema = Schema::new(vec![Field::new("id", FieldType::int64())]).expect("valid schema");
        let base_opts = WriteOptions::new(Catalog::rest("http://unused"), "db.t");
        let v1_info = prepare(&memory, &base_opts, &schema)
            .await
            .expect("table prepared");
        let writer = TableWriter::new(&v1_info, None).expect("a table writer");
        let metas = writer.metas(vec![file.clone()]).expect("data file metas");
        let ident = base_opts.table_ident().expect("a table ident");
        commit(&memory, &ident, vec![file], &[writer.partition_spec_id()])
            .await
            .expect("reference commit");
        let committed_table = memory.load_table(&ident).await.expect("committed table");
        let snapshot_id = committed_table
            .metadata()
            .current_snapshot()
            .expect("current snapshot")
            .snapshot_id();
        let v2_info = TableInfo::try_from(&committed_table).expect("v2 table info");
        let v1_meta: serde_json::Value =
            serde_json::from_slice(&v1_info.metadata).expect("v1 metadata json");
        let v2_meta: serde_json::Value =
            serde_json::from_slice(&v2_info.metadata).expect("v2 metadata json");
        let v1_body = serde_json::json!({
            "metadata-location": v1_info.metadata_location,
            "metadata": v1_meta,
        })
        .to_string();
        let v2_body = serde_json::json!({
            "metadata-location": v2_info.metadata_location,
            "metadata": v2_meta,
        })
        .to_string();
        (v1_info, metas, v1_body, v2_body, snapshot_id)
    })
    .expect("the I/O runtime runs");

    let seen_reports = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let seen_for_server = Arc::clone(&seen_reports);
    let metrics_calls = Arc::new(AtomicUsize::new(0));
    let calls_for_server = Arc::clone(&metrics_calls);
    let uri = serve_requests(move |method, path, body| match (method, path) {
        (_, p) if p.starts_with("/v1/config") => {
            (200, r#"{"defaults":{},"overrides":{}}"#.to_string())
        }
        ("GET", "/v1/namespaces/db/tables/t") => (200, v1_body.clone()),
        ("POST", "/v1/namespaces/db/tables/t") => (200, v2_body.clone()),
        ("POST", "/v1/namespaces/db/tables/t/metrics") => {
            let report: serde_json::Value =
                serde_json::from_slice(body).expect("commit report JSON");
            seen_for_server
                .lock()
                .expect("no test thread panics")
                .push(report);
            if calls_for_server.fetch_add(1, Ordering::SeqCst) == 0 {
                (503, r#"{"error":"unavailable"}"#.to_string())
            } else {
                (400, r#"{"error":"bad report"}"#.to_string())
            }
        }
        _ => (404, "{}".to_string()),
    });

    let rest_catalog = Catalog::rest(&uri).with_metrics_reporting();
    let opts = WriteOptions::new(rest_catalog.clone(), "db.t");
    let pipeline = Pipeline::new();
    let view = pipeline
        .apply("Info", Create::new([v1_info.clone()]))
        .as_singleton();
    let reader = SingleSideInput {
        tag: view.tag().to_string(),
        encoded: Bytes::from(v1_info.encode().expect("table info encodes")),
    };
    let mut step =
        CommitFn::new(view, CatalogClient::Rest(rest_catalog), &opts).expect("a commit fn");

    let mut raw: Vec<Vec<u8>> = Vec::new();
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let container = Arc::new(MetricsContainer::new());
    {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("Commit"));
        let mut handler_ctx = HandlerContext::new(&mut raw)
            .with_side_inputs(Some(&reader))
            .with_header(&header);
        let mut ctx = handler_ctx.as_process_context::<SnapshotInfo>();
        let input = ("db.t".to_string(), BeamIterable::from_vec(metas));
        step.process_element(input, &mut ctx)
            .expect("commit succeeds even when metrics endpoint fails");
    }

    assert_eq!(raw.len(), 1);
    let emitted = SnapshotInfo::decode(&raw[0]).expect("snapshot info decodes");
    assert_eq!(emitted.snapshot_id, expected_snapshot_id);
    assert_eq!(metrics_calls.load(Ordering::SeqCst), 2);

    let reports = seen_reports.lock().expect("no test thread panics");
    assert_eq!(reports.len(), 2);
    let report = &reports[0];
    assert_eq!(report["report-type"], "commit-report");
    assert_eq!(report["table-name"], "db.t");
    assert_eq!(report["snapshot-id"], expected_snapshot_id);
    assert_eq!(
        report["metrics"]["attempts"],
        serde_json::json!({ "unit": "count", "value": 1 })
    );
    assert_eq!(
        report["metrics"]["added-data-files"],
        serde_json::json!({ "unit": "count", "value": 1 })
    );
    assert_eq!(
        report["metrics"]["added-records"],
        serde_json::json!({ "unit": "count", "value": 10 })
    );
    assert_eq!(
        report["metrics"]["added-files-size-bytes"],
        serde_json::json!({ "unit": "bytes", "value": 1000 })
    );
    assert_eq!(
        report["metrics"]["total-data-files"],
        serde_json::json!({ "unit": "count", "value": 1 })
    );
    assert_eq!(
        report["metrics"]["total-records"],
        serde_json::json!({ "unit": "count", "value": 10 })
    );
    assert_eq!(
        report["metrics"]["total-files-size-bytes"],
        serde_json::json!({ "unit": "bytes", "value": 1000 })
    );

    let results = MetricResults::from_container(&container);
    assert_eq!(
        results.counter_for_transform("Commit", "iceberg", "snapshots_committed"),
        Some(1)
    );
    assert_eq!(
        results.counter_for_transform("Commit", "iceberg", "metrics_report_failures"),
        Some(1)
    );
    assert!(
        results
            .counter_for_transform("Commit", "iceberg", RETRY_WAIT_COUNTER_NAME)
            .unwrap_or(0)
            > 0
    );
}
