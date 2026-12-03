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

//! BigQuery Storage reads on PrismRunner against fake Storage Read and BigQuery clients.
//! No test calls Google Cloud; `bigquery_storage_it` reads real tables.

mod fakes;

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use beam::io::gcp::bigquery::{ArrowCompression, QueryPriority, Read, ReadOptions, ReadRows};
use beam::io::gcp::options::GcpOptions;
use beam::metrics::{LINEAGE_NAMESPACE, LINEAGE_SOURCES};
use beam::options::PipelineOptions;
use beam::pipeline::Pipeline;
use beam::schema::BeamRow;
use beam_fluent::prelude::PCollectionExt;
use beam_runner_prism::PrismRunner;
use google_cloud_bigquery::model::ArrowSerializationOptions;
use google_cloud_bigquery::model::arrow_serialization_options::CompressionCodec;
use google_cloud_bigquery::model::read_session::TableReadOptions;

use fakes::*;

#[tokio::test(flavor = "multi_thread")]
async fn every_row_of_every_stream_is_read_once() {
    let rows = vec![
        (0..10).collect(),
        (100..103).collect(),
        (200..217).collect(),
    ];
    let expected: Vec<i64> = rows.iter().flatten().copied().collect();
    let fake = FakeRead::new(rows, &[]);

    let read = read_all(&fake, ReadOptions::new("p.d.t")).await;
    assert_eq!(ids(&read), expected);
    let civil = read
        .iter()
        .find(|r| r.get_i64("id").unwrap() == Some(201))
        .unwrap();
    assert_eq!(
        civil.get_string("civil").unwrap(),
        Some("1970-01-01T00:03:21.000000")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_session_carries_the_read_options() {
    let fake = FakeRead::new(vec![vec![1]], &[]);
    let options = ReadOptions::new("bigquery-public-data:samples.wikipedia")
        .with_billing_project("billing")
        .with_selected_fields(["id", "civil"])
        .with_row_restriction("id > 0")
        .with_max_stream_count(8)
        .with_compression(ArrowCompression::Zstd);
    read_all(&fake, options).await;

    let sessions = fake.sessions.lock().unwrap();
    assert_eq!(sessions.len(), 1);
    let request = &sessions[0];
    assert_eq!(request.parent, "projects/billing");
    assert_eq!(request.max_stream_count, 8);
    let session = request.read_session.as_ref().unwrap();
    assert_eq!(
        session.table,
        "projects/bigquery-public-data/datasets/samples/tables/wikipedia"
    );
    assert_eq!(
        session.read_options,
        Some(
            TableReadOptions::new()
                .set_selected_fields(["id", "civil"])
                .set_row_restriction("id > 0")
                .set_arrow_serialization_options(
                    ArrowSerializationOptions::new().set_buffer_compression(CompressionCodec::Zstd)
                )
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_resumes_after_the_rows_it_sent() {
    let rows: Vec<Vec<i64>> = vec![(0..10).collect(), (100..113).collect()];
    let expected: Vec<i64> = rows.iter().flatten().copied().collect();
    let failing = FakeRead::stream_name(1);
    let fake = FakeRead::new(rows, &[&failing]);

    let read = read_all(&fake, ReadOptions::new("p.d.t")).await;
    assert_eq!(ids(&read), expected, "no row is lost or read twice");

    let reads = fake.reads.lock().unwrap();
    let offsets: HashMap<&str, Vec<i64>> = reads.iter().fold(HashMap::new(), |mut acc, (s, o)| {
        acc.entry(s.as_str()).or_default().push(*o);
        acc
    });
    assert_eq!(offsets[failing.as_str()], vec![0, BATCH_ROWS]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_without_streams_reads_nothing() {
    let fake = FakeRead::new(Vec::new(), &[]);
    let read = read_all(&fake, ReadOptions::new("p.d.t")).await;
    assert!(read.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_stream_is_split_and_every_row_is_read_once() {
    let rows: Vec<Vec<i64>> = vec![(0..40).collect(), (100..104).collect()];
    let expected: Vec<i64> = rows.iter().flatten().copied().collect();
    let stalled = FakeRead::stream_name(0);
    let fake = Arc::new(FakeRead::with_rows(rows, &[], Some(stalled.clone())));

    let read = read_all(&fake, ReadOptions::new("p.d.t")).await;
    assert_eq!(ids(&read), expected, "no row is lost or read twice");

    let splits = fake.splits.lock().unwrap();
    assert!(
        splits.iter().any(|(stream, _)| *stream == stalled),
        "the runner did not split the stalled stream: {splits:?}"
    );
    let reads = fake.reads.lock().unwrap();
    let streams: Vec<&str> = reads.iter().map(|(s, _)| s.as_str()).collect();
    assert!(
        streams.contains(&format!("{stalled}/p").as_str()),
        "{streams:?}"
    );
    assert!(
        streams.contains(&format!("{stalled}/r").as_str()),
        "{streams:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn compressed_responses_decode_to_the_same_rows() {
    let rows: Vec<Vec<i64>> = vec![(0..10).collect(), (100..117).collect()];
    let expected: Vec<i64> = rows.iter().flatten().copied().collect();
    for compression in [ArrowCompression::Lz4Frame, ArrowCompression::Zstd] {
        let fake = FakeRead::new(rows.clone(), &[]);
        let options = ReadOptions::new("p.d.t").with_compression(compression);
        let read = read_all(&fake, options).await;
        assert_eq!(ids(&read), expected, "{compression:?}");
        assert!(fake.codec.lock().unwrap().is_some(), "{compression:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_schema_is_looked_up_when_none_is_given() {
    let fake = FakeRead::new(vec![(0..6).collect()], &[]);
    let read = run_read(
        Pipeline::new(),
        ReadRows::new(ReadOptions::new("p.d.t")).with_client(client(&fake)),
    )
    .await;
    assert_eq!(ids(&read), (0..6).collect::<Vec<_>>());
    let sessions = fake.sessions.lock().unwrap();
    assert_eq!(
        sessions.len(),
        2,
        "one session for the schema and one for the read"
    );
    assert_eq!(sessions[0].max_stream_count, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_pipeline_project_pays_when_no_billing_project_is_set() {
    let fake = FakeRead::new(vec![vec![1]], &[]);
    let options = PipelineOptions::default();
    options
        .set(GcpOptions {
            project: Some("from-options".to_string()),
            ..GcpOptions::default()
        })
        .unwrap();
    run_read(
        Pipeline::create(&options),
        ReadRows::new(ReadOptions::new("samples.wikipedia")).with_client(client(&fake)),
    )
    .await;

    let sessions = fake.sessions.lock().unwrap();
    for request in sessions.iter() {
        assert_eq!(request.parent, "projects/from-options");
        assert_eq!(
            request.read_session.as_ref().unwrap().table,
            "projects/from-options/datasets/samples/tables/wikipedia"
        );
    }
}

#[derive(Debug, Clone, PartialEq, BeamRow)]
struct Event {
    id: i64,
    civil: Option<String>,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_typed_read_selects_the_fields_of_the_type() {
    let fake = FakeRead::new(vec![(0..3).collect()], &[]);
    let captured = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&captured);
    let p = Pipeline::new();
    p.try_apply(
        "Read",
        Read::<Event>::new(ReadOptions::new("p.d.t")).with_client(client(&fake)),
    )
    .expect("typed read expands")
    .inspect("Capture", move |event: &Event| {
        sink.lock().unwrap().push(event.clone());
    });
    let result = p.run_with_runner(&PrismRunner::new()).await;
    assert!(result.is_ok(), "read pipeline failed: {result:?}");

    let mut events = captured.lock().unwrap().clone();
    events.sort_by_key(|e| e.id);
    assert_eq!(
        events,
        (0..3)
            .map(|id| Event {
                id,
                civil: Some(format!("1970-01-01T00:00:0{id}.000000")),
            })
            .collect::<Vec<_>>()
    );
    let sessions = fake.sessions.lock().unwrap();
    assert_eq!(sessions.len(), 1, "a typed read needs no schema lookup");
    let selected = &sessions[0]
        .read_session
        .as_ref()
        .unwrap()
        .read_options
        .as_ref()
        .unwrap()
        .selected_fields;
    assert_eq!(selected, &["id", "civil"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_read_reads_a_temp_dataset_in_the_source_location_and_deletes_it() {
    let rows: Vec<Vec<i64>> = vec![(0..8).collect(), (100..105).collect()];
    let expected: Vec<i64> = rows.iter().flatten().copied().collect();
    let fake_read = FakeRead::new(rows, &[]);
    let fake = FakeBigQuery::new("asia-northeast1");
    let sql = "SELECT id, civil FROM `src-proj.src_ds.src_tbl`";
    let kms_key = "projects/p/locations/asia-northeast1/keyRings/r/cryptoKeys/k";
    let options = ReadOptions::from_query(sql)
        .with_billing_project("billing-proj")
        .with_query_priority(QueryPriority::Interactive)
        .with_kms_key(kms_key)
        .with_use_legacy_sql(true)
        .with_flatten_results(false);

    let (read, metrics) =
        run_read_with_metrics(Pipeline::new(), query_read(&fake_read, &fake, options)).await;
    assert_eq!(ids(&read), expected);
    let sources = metrics
        .string_set(LINEAGE_NAMESPACE, LINEAGE_SOURCES)
        .expect("query read records source lineage");
    assert_eq!(
        sources.values(),
        &BTreeSet::from(["bigquery:src-proj.src_ds.src_tbl".to_string()])
    );

    // The schema lookup and the location lookup each run a dry run.
    let dry_runs = fake.dry_runs();
    assert_eq!(dry_runs.len(), 2);
    let dry_run = dry_runs[0].configuration.clone().unwrap().query.unwrap();
    assert_eq!(dry_run.query, sql);
    assert_eq!(
        (dry_run.use_legacy_sql, dry_run.flatten_results),
        (Some(true), Some(false))
    );

    let datasets = fake.datasets.lock().unwrap();
    let [dataset] = &datasets[..] else {
        panic!("not one dataset: {datasets:?}");
    };
    let dataset_ref = dataset.dataset_reference.clone().unwrap();
    assert_eq!(dataset_ref.project_id, "billing-proj");
    assert!(
        dataset_ref
            .dataset_id
            .starts_with("temp_dataset_beam_bq_job_QUERY_")
    );
    assert_eq!(dataset.location, "asia-northeast1");
    assert_eq!(dataset.default_table_expiration_ms, Some(86_400_000));

    let (reference, query) = fake.query_job();
    assert_eq!(reference.project_id, "billing-proj");
    assert_eq!(reference.location.as_deref(), Some("asia-northeast1"));
    assert_eq!(query.priority, "INTERACTIVE");
    assert_eq!(
        (query.use_legacy_sql, query.flatten_results),
        (Some(true), Some(false))
    );
    assert_eq!(
        query
            .destination_encryption_configuration
            .unwrap()
            .kms_key_name
            .as_deref(),
        Some(kms_key)
    );
    let destination = query.destination_table.unwrap();
    assert_eq!(destination.project_id, "billing-proj");
    assert_eq!(destination.dataset_id, dataset_ref.dataset_id);

    let sessions = fake_read.sessions.lock().unwrap();
    assert_eq!(
        sessions[0].read_session.as_ref().unwrap().table,
        format!(
            "projects/billing-proj/datasets/{}/tables/{}",
            destination.dataset_id, destination.table_id
        )
    );

    // Deleting the temporary dataset deletes the temporary table in it.
    let deleted = fake.deleted_datasets.lock().unwrap();
    let [deleted] = &deleted[..] else {
        panic!("not one deleted dataset: {deleted:?}");
    };
    assert_eq!(deleted.dataset_id, dataset_ref.dataset_id);
    assert!(deleted.delete_contents);
    assert!(fake.deleted_tables.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_read_with_a_temp_dataset_deletes_only_its_table() {
    let fake_read = FakeRead::new(vec![vec![1, 2]], &[]);
    let fake = FakeBigQuery::new("unused");
    let options = ReadOptions::from_query("SELECT 1")
        .with_billing_project("billing-proj")
        .with_query_location("EU")
        .with_temp_dataset("dest-proj:existing_dataset");

    let read = run_read(Pipeline::new(), query_read(&fake_read, &fake, options)).await;
    assert_eq!(ids(&read), vec![1, 2]);

    // A location in the options needs no location lookup: one dry run, for the schema.
    assert_eq!(fake.dry_runs().len(), 1);
    assert!(fake.datasets.lock().unwrap().is_empty());
    assert!(fake.deleted_datasets.lock().unwrap().is_empty());

    let (reference, query) = fake.query_job();
    assert_eq!(reference.location.as_deref(), Some("EU"));
    let destination = query.destination_table.unwrap();
    assert_eq!(
        (
            destination.project_id.as_str(),
            destination.dataset_id.as_str()
        ),
        ("dest-proj", "existing_dataset")
    );
    let deleted = fake.deleted_tables.lock().unwrap();
    let [deleted] = &deleted[..] else {
        panic!("not one deleted table: {deleted:?}");
    };
    assert_eq!(deleted.table_id, destination.table_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_query_result_deletes_its_temp_dataset() {
    let fake_read = FakeRead::new(Vec::new(), &[]);
    let fake = FakeBigQuery::new("US");
    let options = ReadOptions::from_query("SELECT 1 WHERE FALSE").with_billing_project("p");

    let read = run_read(Pipeline::new(), query_read(&fake_read, &fake, options)).await;
    assert!(read.is_empty());
    assert_eq!(fake.deleted_datasets.lock().unwrap().len(), 1);
}

#[test]
fn invalid_query_reads_fail_at_expansion() {
    let p = Pipeline::new();
    let invalid = [
        ReadOptions::from_query(""),
        ReadOptions::from_query("SELECT 1")
            .with_billing_project("p")
            .with_row_restriction("id > 0"),
        ReadOptions::from_query("SELECT 1")
            .with_billing_project("p")
            .with_selected_fields(["id"]),
        // A query read has no table project to bill.
        ReadOptions::from_query("SELECT 1"),
    ];
    for options in invalid {
        let read = p.try_apply("Read", ReadRows::new(options.clone()));
        assert!(read.is_err(), "{options:?}");
    }
    for options in [
        ReadOptions::from_query(""),
        ReadOptions::from_query("SELECT 1").with_row_restriction("id > 0"),
        ReadOptions::from_query("SELECT 1").with_selected_fields(["id"]),
    ] {
        let read = p.try_apply("ReadTyped", Read::<Event>::new(options.clone()));
        assert!(read.is_err(), "{options:?}");
    }
}
