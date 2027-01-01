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

//! Planning and reading the data files of a table of the `iceberg` memory catalog.

mod common;
mod delete_test;
mod retry_test;

use std::sync::Arc;

use beam::pipeline::Pipeline;
use beam::schema::BeamRow;
use beam::transforms::sdf::{OffsetRange, OffsetRangeTracker, RestrictionTracker};
use beam_io_arrow::FieldSelection;
use beam_io_iceberg::catalog::file_io;
use beam_io_iceberg::read::plan::{plan_tasks, row_schema};
use beam_io_iceberg::read::reader::{read_task_with_tracker, row_groups};
use beam_io_iceberg::{
    Catalog, PartitionField, PartitionTransform, Read, ReadRows, WriteOptions, read_failure_schema,
};
use iceberg::expr::Reference;
use iceberg::spec::Datum;

use common::{Fixture, TABLE, options, row_count};

#[derive(Clone, Debug, BeamRow)]
struct EventRow {
    id: i64,
    name: String,
    score: f64,
}

#[derive(BeamRow)]
struct NonCloneEvent {
    id: i64,
}

fn names(schema: &beam::schema::Schema) -> Vec<&str> {
    schema.fields().iter().map(|f| f.name.as_str()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_returns_every_row_of_the_current_snapshot() {
    let fixture = Fixture::new().await;
    fixture.append(0..100).await;
    fixture.append(100..150).await;

    let batches = fixture
        .read(&options(), &FieldSelection::All)
        .await
        .unwrap();

    assert_eq!(row_count(&batches), 150);
    let schema = batches[0].schema();
    let columns: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(columns, ["id", "name", "score"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn keep_and_drop_select_the_columns() {
    let fixture = Fixture::new().await;
    fixture.append(0..10).await;
    let catalog = &fixture.catalog;

    let keep = FieldSelection::Keep(vec!["score".into(), "id".into()]);
    let drop = FieldSelection::Drop(vec!["name".into()]);
    for columns in [keep, drop] {
        let schema = row_schema(catalog, &options(), &columns).await.unwrap();
        assert_eq!(names(&schema), ["id", "score"]);
        let batches = fixture.read(&options(), &columns).await.unwrap();
        assert_eq!(batches[0].num_columns(), 2);
        assert_eq!(row_count(&batches), 10);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_filter_returns_only_the_matching_rows() {
    let fixture = Fixture::new().await;
    fixture.append(0..100).await;
    let filter = Reference::new("id").less_than(Datum::long(25));

    let batches = fixture
        .read(&options().with_filter(filter), &FieldSelection::All)
        .await
        .unwrap();

    assert_eq!(row_count(&batches), 25);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_id_reads_an_older_snapshot() {
    let fixture = Fixture::new().await;
    let first = fixture.append(0..40).await;
    fixture.append(40..100).await;

    let older = fixture
        .read(&options().with_snapshot_id(first), &FieldSelection::All)
        .await
        .unwrap();
    let missing = fixture
        .read(&options().with_snapshot_id(7), &FieldSelection::All)
        .await
        .unwrap_err();

    assert_eq!(row_count(&older), 40);
    assert!(
        missing.to_string().contains("no snapshot with id 7"),
        "{missing}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_no_snapshot_has_no_tasks() {
    let fixture = Fixture::new().await;
    let tasks = plan_tasks(&fixture.catalog, &options(), &FieldSelection::All)
        .await
        .unwrap();
    assert!(tasks.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_column_selections_fail() {
    let fixture = Fixture::new().await;
    fixture.append(0..1).await;
    let cases = [
        (
            FieldSelection::Keep(vec!["nope".into()]),
            "keep: the input has no field 'nope'",
        ),
        (
            FieldSelection::Only("name".into()),
            "only applies to a write",
        ),
        (
            FieldSelection::Drop(vec!["id".into(), "name".into(), "score".into()]),
            "leaves no columns to read",
        ),
    ];
    for (columns, expected) in cases {
        let error = row_schema(&fixture.catalog, &options(), &columns)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
    assert!(options().with_batch_size(0).check().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn row_groups_lie_inside_the_data_file() {
    let fixture = Fixture::new().await;
    fixture.append(0..100).await;
    let table = iceberg::Catalog::load_table(&fixture.catalog, &options().table_ident().unwrap())
        .await
        .unwrap();
    let manifests = table.scan().build().unwrap().plan_files().await.unwrap();
    let tasks: Vec<_> = futures::TryStreamExt::try_collect(manifests).await.unwrap();
    let task = &tasks[0];

    let groups = row_groups(
        &file_io([]),
        task.data_file_path(),
        task.file_size_in_bytes(),
    )
    .await
    .unwrap();

    assert!(!groups.is_empty());
    assert!(groups.iter().all(|(start, end)| 4 <= *start && start < end));
    assert!(
        groups
            .iter()
            .all(|(_, end)| *end < task.file_size_in_bytes())
    );
}

fn assert_clone<C: Clone>(_: &C) {}

#[tokio::test(flavor = "multi_thread")]
async fn try_apply_with_failures_and_clone_work_for_read_and_read_rows() {
    let non_clone = Read::<NonCloneEvent>::new(options());
    assert_clone(&non_clone);
    assert_clone(&non_clone.with_failures());

    let fixture = Fixture::new().await;
    fixture.append(0..5).await;
    let (_warehouse, client) = fixture.into_client();

    let pipeline = Pipeline::new();
    let read_typed = Read::<EventRow>::new(options()).with_client(Arc::clone(&client));
    let _ = pipeline
        .try_apply("ReadTyped", read_typed.clone())
        .expect("typed read expands");
    let typed_with_failures = pipeline
        .try_apply("ReadTypedWithFailures", read_typed.with_failures())
        .expect("typed read with failures expands");
    assert_eq!(
        typed_with_failures.failures.row_schema().as_deref(),
        Some(read_failure_schema().as_ref())
    );

    let read_rows = ReadRows::new(options()).with_client(Arc::clone(&client));
    let rows = pipeline
        .try_apply("ReadRows", read_rows.clone())
        .expect("row read expands");
    assert_eq!(
        names(rows.row_schema().expect("table schema").as_ref()),
        ["id", "name", "score"]
    );
    let rows_with_failures = pipeline
        .try_apply("ReadRowsWithFailures", read_rows.with_failures())
        .expect("row read with failures expands");
    assert_eq!(
        rows_with_failures.failures.row_schema().as_deref(),
        Some(read_failure_schema().as_ref())
    );

    let bad = options().with_batch_size(0);
    assert!(
        pipeline
            .try_apply("BadTyped", Read::<EventRow>::new(bad.clone()))
            .is_err()
    );
    assert!(
        pipeline
            .try_apply(
                "BadTypedFailures",
                Read::<EventRow>::new(bad.clone()).with_failures()
            )
            .is_err()
    );
    assert!(
        pipeline
            .try_apply(
                "BadRows",
                ReadRows::new(bad.clone()).with_client(Arc::clone(&client))
            )
            .is_err()
    );
    assert!(
        pipeline
            .try_apply(
                "BadRowsFailures",
                ReadRows::new(bad.clone())
                    .with_client(Arc::clone(&client))
                    .with_failures()
            )
            .is_err()
    );
    assert_eq!(pipeline.validate(), Ok(()));

    let invalid_pipeline = Pipeline::new();
    let invalid_out = invalid_pipeline.apply("Invalid", Read::<EventRow>::new(bad).with_failures());
    assert_eq!(
        invalid_out.failures.row_schema().as_deref(),
        Some(read_failure_schema().as_ref())
    );
    assert!(invalid_pipeline.validate().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn prefetch_propagates_emit_and_storage_errors() {
    let fixture = Fixture::new().await;
    fixture.append(0..200).await;
    let tasks = plan_tasks(&fixture.catalog, &options(), &FieldSelection::All)
        .await
        .unwrap();
    let [task] = tasks.as_slice() else {
        panic!("expected one task, got {}", tasks.len());
    };
    let parsed: serde_json::Value = serde_json::from_slice(task).unwrap();
    let file_size = parsed["file_size_in_bytes"].as_i64().unwrap();
    let data_file_path = parsed["data_file_path"].as_str().unwrap().to_string();

    // Consumer error stops prefetch and returns the exact emit error.
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, file_size));
    let mut batches = 0usize;
    let err = read_task_with_tracker(&file_io([]), task, &tracker, 16, |_| {
        batches += 1;
        if batches == 2 {
            return Err(beam::Error::msg("stop at batch 2"));
        }
        Ok(())
    })
    .await
    .expect_err("emit error must propagate");
    assert!(err.to_string().contains("stop at batch 2"), "{err}");
    assert_eq!(batches, 2);

    // Storage error inside the background prefetch task propagates cleanly.
    let mut missing = parsed;
    missing["data_file_path"] = serde_json::Value::String(format!("{data_file_path}.missing"));
    let missing_task = serde_json::to_vec(&missing).unwrap();
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, file_size));
    let err = read_task_with_tracker(&file_io([]), &missing_task, &tracker, 16, |_| Ok(()))
        .await
        .expect_err("missing file must fail");
    assert!(
        err.to_string().contains("missing") || err.to_string().contains("File system call"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn tracker_handles_empty_restrictions_mid_file_split_and_partitioned_tasks() {
    // 1. Empty restrictions (start == end and start > end) succeed without touching storage.
    let empty_zero = OffsetRangeTracker::new(OffsetRange::new(0, 0));
    let (rows, bytes) =
        read_task_with_tracker(&file_io([]), b"not-even-json", &empty_zero, 16, |_| {
            panic!("empty restriction must emit no batches");
        })
        .await
        .unwrap();
    assert_eq!((rows, bytes), (0, 0));
    empty_zero.check_done().unwrap();

    let inverted = OffsetRangeTracker::new(OffsetRange::new(200, 100));
    let (rows, bytes) =
        read_task_with_tracker(&file_io([]), b"not-even-json", &inverted, 16, |_| {
            panic!("inverted restriction must emit no batches");
        })
        .await
        .unwrap();
    assert_eq!((rows, bytes), (0, 0));
    inverted.check_done().unwrap();

    // 2. Partitioned multi-row-group file: PreparedScanTask parses partition metadata once and
    // per-row-group prefetch preserves mid-file dynamic splitting.
    let write_opts = WriteOptions::new(Catalog::rest("http://unused"), TABLE)
        .with_table_property("write.parquet.compression-codec", "uncompressed")
        .with_table_property("write.parquet.row-group-size-bytes", "8192")
        .with_partition_fields([PartitionField::new("id", PartitionTransform::Bucket(1))]);
    let fixture = Fixture::with_options(write_opts).await;
    fixture
        .append_batches([0..600, 600..1200, 1200..1800, 1800..2400])
        .await;
    let tasks = plan_tasks(&fixture.catalog, &options(), &FieldSelection::All)
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    let parsed: serde_json::Value = serde_json::from_slice(&tasks[0]).unwrap();
    assert!(
        parsed["partition"].is_object(),
        "partitioned table task must carry partition JSON"
    );
    let file_size = parsed["file_size_in_bytes"].as_i64().unwrap();
    let path = parsed["data_file_path"].as_str().unwrap();
    let groups = row_groups(&file_io([]), path, file_size as u64)
        .await
        .unwrap();
    assert!(
        groups.len() >= 2,
        "expected >= 2 row groups for split test, got {}",
        groups.len()
    );

    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, file_size));
    let mut residual = None;
    let (primary_rows, _) = read_task_with_tracker(&file_io([]), &tasks[0], &tracker, 128, |_| {
        if residual.is_none() {
            residual = tracker.try_split(0.5).map(|(_, rem)| rem);
        }
        Ok(())
    })
    .await
    .unwrap();
    tracker.check_done().unwrap();
    let rem = residual.expect("mid-file split must succeed while reading first row group");
    let rem_tracker = OffsetRangeTracker::new(rem);
    let (residual_rows, _) =
        read_task_with_tracker(&file_io([]), &tasks[0], &rem_tracker, 128, |_| Ok(()))
            .await
            .unwrap();
    rem_tracker.check_done().unwrap();
    assert!(primary_rows > 0 && residual_rows > 0);
    assert_eq!(primary_rows + residual_rows, 2_400);
}
