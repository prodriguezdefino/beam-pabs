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

//! Merge-on-read tests with position deletes and equality deletes across row-group splits,
//! column projection, filters, and Beam read transforms.

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, FieldValue};
use beam::transforms::sdf::{OffsetRange, OffsetRangeTracker, RestrictionTracker};
use beam_io_arrow::FieldSelection;
use beam_io_iceberg::catalog::file_io;
use beam_io_iceberg::read::plan::plan_tasks;
use beam_io_iceberg::read::reader::{read_task_with_tracker, row_groups};
use beam_io_iceberg::{Read, ReadRows};
use iceberg::expr::Reference;
use iceberg::spec::{DataFile, Datum};

use crate::common::{Fixture, batch_ids, decode_rows, options, row_count, run_read_pipeline};

#[derive(Clone, Debug, PartialEq, BeamRow)]
struct ProjectedEvent {
    name: String,
    score: f64,
}

#[derive(Clone, Debug, PartialEq, BeamRow)]
struct FullEvent {
    id: i64,
    name: String,
    score: f64,
}

/// Writes one multi-row-group data file with 300 rows (`id` 0..300 across multiple row groups).
async fn multi_row_group_fixture() -> (Fixture, DataFile) {
    let fixture = Fixture::with_properties([
        ("write.parquet.row-group-size-bytes", "2048"),
        ("write.parquet.compression-codec", "uncompressed"),
    ])
    .await;
    let (_, files) = fixture.append_batches([0..100, 100..200, 200..300]).await;
    assert_eq!(files.len(), 1, "expected one multi-row-group data file");
    let data_file = files.into_iter().next().expect("a data file");
    let groups = row_groups(
        &file_io([]),
        data_file.file_path(),
        data_file.file_size_in_bytes(),
    )
    .await
    .expect("row groups");
    assert!(
        groups.len() >= 3,
        "expected at least 3 row groups, got {}",
        groups.len()
    );
    (fixture, data_file)
}

#[tokio::test(flavor = "multi_thread")]
async fn position_deletes_apply_across_row_group_splits_projection_and_filters() {
    let (fixture, data_file) = multi_row_group_fixture().await;
    // Delete rows in early, middle, and final row groups (0-indexed positions match `id`).
    let deleted = [0_i64, 1, 99, 100, 150, 298, 299];
    let entries: Vec<(&str, i64)> = deleted
        .iter()
        .map(|&pos| (data_file.file_path(), pos))
        .collect();
    let delete_file = fixture.write_position_deletes(&entries);
    fixture.commit_deletes(vec![delete_file]).await;

    let expected_ids: Vec<i64> = (0..300).filter(|id| !deleted.contains(id)).collect();

    // Split across 4 byte ranges and read each split with `read_task_with_tracker`.
    let tasks = plan_tasks(&fixture.catalog, &options(), &FieldSelection::All)
        .await
        .expect("tasks plan");
    assert_eq!(tasks.len(), 1);
    let end = i64::try_from(data_file.file_size_in_bytes()).expect("file size fits i64");
    let step = end / 4 + 1;
    let mut split_ids = Vec::new();
    for i in 0..4 {
        let start = i * step;
        let split_end = ((i + 1) * step).min(end);
        let tracker = OffsetRangeTracker::new(OffsetRange::new(start, split_end));
        read_task_with_tracker(&file_io([]), &tasks[0], &tracker, 64, |batch| {
            split_ids.extend(batch_ids(&[batch]));
            Ok(())
        })
        .await
        .expect("split reads");
        tracker.check_done().expect("tracker done");
    }
    split_ids.sort_unstable();
    assert_eq!(split_ids, expected_ids);

    // Column projection drops `name`.
    let projected = fixture
        .read(
            &options(),
            &FieldSelection::Keep(vec!["id".into(), "score".into()]),
        )
        .await
        .expect("projected read");
    assert_eq!(projected[0].num_columns(), 2);
    let mut projected_ids = batch_ids(&projected);
    projected_ids.sort_unstable();
    assert_eq!(projected_ids, expected_ids);

    // Filter combined with position deletes.
    let filter = Reference::new("id").greater_than_or_equal_to(Datum::long(95));
    let filtered = fixture
        .read(&options().with_filter(filter), &FieldSelection::All)
        .await
        .expect("filtered read");
    let mut filtered_ids = batch_ids(&filtered);
    filtered_ids.sort_unstable();
    let expected_filtered: Vec<i64> = expected_ids
        .iter()
        .copied()
        .filter(|&id| id >= 95)
        .collect();
    assert_eq!(filtered_ids, expected_filtered);

    // Full Beam pipeline path (`ReadRows` and `Read<T>` with SDF stages).
    let (_warehouse, client) = fixture.into_client();
    let pipeline = Pipeline::new();
    let read_rows = pipeline
        .try_apply(
            "ReadRows",
            ReadRows::new(options()).with_client(Arc::clone(&client)),
        )
        .expect("ReadRows expands");
    let row_schema = read_rows.row_schema().expect("row schema");
    let _read_typed = pipeline
        .try_apply(
            "ReadTyped",
            Read::<FullEvent>::new(options()).with_client(Arc::clone(&client)),
        )
        .expect("Read<T> expands");

    let raw_rows = run_read_pipeline(&pipeline, "ReadRows");
    let mut row_ids: Vec<i64> = decode_rows(&row_schema, &raw_rows)
        .into_iter()
        .map(|row| match row.values()[0] {
            Some(FieldValue::Int64(id)) => id,
            ref other => panic!("expected Int64 id, got {other:?}"),
        })
        .collect();
    row_ids.sort_unstable();
    assert_eq!(row_ids, expected_ids);

    let raw_typed = run_read_pipeline(&pipeline, "ReadTyped");
    let mut typed_ids: Vec<i64> = raw_typed
        .iter()
        .map(|bytes| FullEvent::decode(bytes).expect("event decodes").id)
        .collect();
    typed_ids.sort_unstable();
    assert_eq!(typed_ids, expected_ids);
}

#[tokio::test(flavor = "multi_thread")]
async fn equality_deletes_apply_with_projection_filters_splits_and_sequence_scoping() {
    let (fixture, data_file) = multi_row_group_fixture().await;
    // Delete specific ids by single-column equality delete and one row by composite (id, name).
    let eq_id_deleted = [0_i64, 50, 100, 199, 250, 299];
    let id_delete = fixture.write_id_equality_deletes(&eq_id_deleted);
    let pair_delete = fixture.write_id_name_equality_deletes(&[
        (42, "name-42"),
        // Wrong name for id=43, so id=43 must stay.
        (43, "wrong-name"),
    ]);
    fixture.commit_deletes(vec![id_delete, pair_delete]).await;

    // Append a newer snapshot (higher sequence number) re-inserting id=50 and id=300.
    // The earlier equality delete must not delete id=50 from this newer snapshot.
    fixture.append(50..51).await;
    fixture.append(300..305).await;

    let mut expected_ids: Vec<i64> = (0..300)
        .filter(|id| !eq_id_deleted.contains(id) && *id != 42)
        .collect();
    expected_ids.push(50);
    expected_ids.extend(300..305);
    expected_ids.sort_unstable();

    // Split the original multi-row-group file across byte ranges with `read_task_with_tracker`.
    let tasks = plan_tasks(&fixture.catalog, &options(), &FieldSelection::All)
        .await
        .expect("tasks plan");
    assert_eq!(tasks.len(), 3);
    let end = i64::try_from(data_file.file_size_in_bytes()).expect("file size fits i64");
    let step = end / 3 + 1;
    let mut all_split_ids = Vec::new();
    for task in &tasks {
        let parsed: serde_json::Value = serde_json::from_slice(task).expect("task json");
        let task_size = parsed["file_size_in_bytes"]
            .as_i64()
            .expect("file size in task");
        if parsed["data_file_path"].as_str() == Some(data_file.file_path()) {
            for i in 0..3 {
                let start = i * step;
                let split_end = ((i + 1) * step).min(task_size);
                let tracker = OffsetRangeTracker::new(OffsetRange::new(start, split_end));
                read_task_with_tracker(&file_io([]), task, &tracker, 64, |batch| {
                    all_split_ids.extend(batch_ids(&[batch]));
                    Ok(())
                })
                .await
                .expect("split reads");
                tracker.check_done().expect("tracker done");
            }
        } else {
            let tracker = OffsetRangeTracker::new(OffsetRange::new(0, task_size));
            read_task_with_tracker(&file_io([]), task, &tracker, 64, |batch| {
                all_split_ids.extend(batch_ids(&[batch]));
                Ok(())
            })
            .await
            .expect("small task reads");
            tracker.check_done().expect("tracker done");
        }
    }
    all_split_ids.sort_unstable();
    assert_eq!(all_split_ids, expected_ids);

    // Project out the equality-delete key column (`id`), reading only `name` and `score`.
    let drop_id = FieldSelection::Drop(vec!["id".into()]);
    let projected = fixture
        .read(&options(), &drop_id)
        .await
        .expect("projected read without delete key column");
    assert_eq!(projected[0].num_columns(), 2);
    assert_eq!(row_count(&projected), expected_ids.len());

    // Combine filter on `score` with equality deletes.
    let filter = Reference::new("score").less_than(Datum::double(60.0));
    let filtered = fixture
        .read(&options().with_filter(filter.clone()), &FieldSelection::All)
        .await
        .expect("filtered read");
    let mut filtered_ids = batch_ids(&filtered);
    filtered_ids.sort_unstable();
    let expected_filtered: Vec<i64> = expected_ids.iter().copied().filter(|&id| id < 60).collect();
    assert_eq!(filtered_ids, expected_filtered);

    // Full Beam pipeline with `Read<ProjectedEvent>` (drops `id`) and `ReadRows` (with filter).
    let (_warehouse, client) = fixture.into_client();
    let pipeline = Pipeline::new();
    let _typed = pipeline
        .try_apply(
            "ReadProjected",
            Read::<ProjectedEvent>::new(options()).with_client(Arc::clone(&client)),
        )
        .expect("Read<ProjectedEvent> expands");
    let read_rows = pipeline
        .try_apply(
            "ReadFilteredRows",
            ReadRows::new(options().with_filter(filter)).with_client(Arc::clone(&client)),
        )
        .expect("ReadRows expands");
    let row_schema = read_rows.row_schema().expect("row schema");

    let raw_projected = run_read_pipeline(&pipeline, "ReadProjected");
    let mut names: Vec<String> = raw_projected
        .iter()
        .map(|bytes| ProjectedEvent::decode(bytes).expect("event decodes").name)
        .collect();
    names.sort_unstable();
    let mut expected_names: Vec<String> =
        expected_ids.iter().map(|id| format!("name-{id}")).collect();
    expected_names.sort_unstable();
    assert_eq!(names, expected_names);

    let raw_rows = run_read_pipeline(&pipeline, "ReadFilteredRows");
    let mut row_ids: Vec<i64> = decode_rows(&row_schema, &raw_rows)
        .into_iter()
        .map(|row| match row.values()[0] {
            Some(FieldValue::Int64(id)) => id,
            ref other => panic!("expected Int64 id, got {other:?}"),
        })
        .collect();
    row_ids.sort_unstable();
    assert_eq!(row_ids, expected_filtered);
}

#[tokio::test(flavor = "multi_thread")]
async fn position_and_equality_deletes_combine_cleanly() {
    let (fixture, data_file) = multi_row_group_fixture().await;
    let pos_deleted = [5_i64, 105, 205];
    let eq_deleted = [10_i64, 105, 210];
    let pos_entries: Vec<(&str, i64)> = pos_deleted
        .iter()
        .map(|&pos| (data_file.file_path(), pos))
        .collect();
    let pos_file = fixture.write_position_deletes(&pos_entries);
    let eq_file = fixture.write_id_equality_deletes(&eq_deleted);
    fixture.commit_deletes(vec![pos_file, eq_file]).await;

    let expected_ids: Vec<i64> = (0..300)
        .filter(|id| !pos_deleted.contains(id) && !eq_deleted.contains(id))
        .collect();

    let (_warehouse, client) = fixture.into_client();
    let pipeline = Pipeline::new();
    let read_rows = pipeline
        .try_apply("ReadBoth", ReadRows::new(options()).with_client(client))
        .expect("ReadRows expands");
    let schema = read_rows.row_schema().expect("schema");
    let raw = run_read_pipeline(&pipeline, "ReadBoth");
    let mut ids: Vec<i64> = decode_rows(&schema, &raw)
        .into_iter()
        .map(|row| match row.values()[0] {
            Some(FieldValue::Int64(id)) => id,
            ref other => panic!("expected Int64 id, got {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, expected_ids);
}
