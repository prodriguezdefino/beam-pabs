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

//! The session request that the read options make, against a fake Storage Read service.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use beam::internals::{MetricsContainer, MetricsScope};
use beam::metrics::{
    MetricResults, RETRY_WAIT_COUNTER_NAME, THROTTLE_TIME_COUNTER_NAME, THROTTLE_TIME_NAMESPACE,
};
use beam::pipeline::Pipeline;
use beam_io_arrow::arrow_schema::{DataType, Field, Schema as ArrowSchema};
use beam_io_gcp::bigquery::METRICS;
use beam_io_gcp::bigquery::write::encode::schema_bytes;
use beam_io_gcp::bigquery::{ReadOptions, ReadRows};
use bytes::Bytes;
use google_cloud_bigquery::client::Read;
use google_cloud_bigquery::model::{
    ArrowSchema as SessionSchema, CreateReadSessionRequest, ReadSession, ReadStream,
};
use google_cloud_bigquery_v2::client::{DatasetService, JobService, TableService};
use google_cloud_bigquery_v2::model::{
    InsertJobRequest, Job, JobStatistics, JobStatistics2, TableFieldSchema, TableSchema,
};
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::response::Response;

use crate::common::{bq_api_request_count, rpc_error};

/// A Storage Read service that keeps the session requests, returns any scripted errors first,
/// and then answers with one stream.
#[derive(Debug, Default)]
struct FakeSessions {
    requests: Mutex<Vec<CreateReadSessionRequest>>,
    errors: Mutex<VecDeque<Code>>,
}

impl google_cloud_bigquery::stub::Read for FakeSessions {
    async fn create_read_session(
        &self,
        req: CreateReadSessionRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<ReadSession>> {
        self.requests.lock().unwrap().push(req);
        if let Some(code) = self.errors.lock().unwrap().pop_front() {
            return Err(rpc_error(code));
        }
        let arrow = ArrowSchema::new(vec![Field::new("id", DataType::Int64, false)]);
        let schema =
            SessionSchema::new().set_serialized_schema(Bytes::from(schema_bytes(&arrow).unwrap()));
        let session = ReadSession::new()
            .set_arrow_schema(schema)
            .set_streams(vec![ReadStream::new().set_name("streams/0")]);
        Ok(Response::from(session))
    }
}

#[test]
fn the_session_request_holds_the_sample_percentage() {
    let fake = Arc::new(FakeSessions::default());
    let client = Read::from_stub::<FakeSessions>(Arc::clone(&fake));
    let read =
        ReadRows::new(ReadOptions::new("p.d.t").with_sample_percentage(37.5)).with_client(client);

    Pipeline::new().try_apply("ReadRows", read).unwrap();

    let requests = fake.requests.lock().unwrap();
    let percentages: Vec<_> = requests
        .iter()
        .map(|req| {
            req.read_session
                .as_ref()
                .and_then(|session| session.read_options.as_ref())
                .and_then(|options| options.sample_percentage)
        })
        .collect();
    assert_eq!(percentages, [Some(37.5)], "the schema lookup session");
}

#[test]
fn create_read_session_retries_throttling_and_records_metrics() {
    let fake = Arc::new(FakeSessions {
        errors: Mutex::new(VecDeque::from([Code::ResourceExhausted])),
        ..FakeSessions::default()
    });
    let client = Read::from_stub::<FakeSessions>(Arc::clone(&fake));
    let read = ReadRows::new(ReadOptions::new("session-p.session_d.session_t")).with_client(client);

    let container = Arc::new(MetricsContainer::new());
    {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("CreateSessionStep"));
        Pipeline::new().try_apply("ReadRows", read).unwrap();
    }

    assert_eq!(fake.requests.lock().unwrap().len(), 2);
    let metrics = MetricResults::from_container(&container);
    let throttled = metrics
        .counter_for_transform(
            "CreateSessionStep",
            THROTTLE_TIME_NAMESPACE,
            THROTTLE_TIME_COUNTER_NAME,
        )
        .unwrap_or(0);
    assert!(throttled >= 500, "throttling-msecs was {throttled}");
    assert_eq!(
        metrics.counter_for_transform("CreateSessionStep", METRICS, RETRY_WAIT_COUNTER_NAME),
        None
    );

    let resource =
        "//bigquery.googleapis.com/projects/session-p/datasets/session_d/tables/session_t";
    assert_eq!(
        bq_api_request_count(resource, "CreateReadSession", "resource_exhausted"),
        Some(1)
    );
    assert_eq!(
        bq_api_request_count(resource, "CreateReadSession", "ok"),
        Some(1)
    );
}

#[derive(Debug, Default)]
struct FakeJobs {
    errors: Mutex<VecDeque<Code>>,
    calls: Mutex<usize>,
}

impl google_cloud_bigquery_v2::stub::JobService for FakeJobs {
    async fn insert_job(
        &self,
        _req: InsertJobRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<Job>> {
        *self.calls.lock().unwrap() += 1;
        if let Some(code) = self.errors.lock().unwrap().pop_front() {
            return Err(rpc_error(code));
        }
        let field = TableFieldSchema::new()
            .set_name("id")
            .set_type("INT64")
            .set_mode("REQUIRED");
        let job =
            Job::new().set_statistics(JobStatistics::new().set_query(
                JobStatistics2::new().set_schema(TableSchema::new().set_fields([field])),
            ));
        Ok(Response::from(job))
    }
}

#[derive(Debug, Default)]
struct StubDatasets;
impl google_cloud_bigquery_v2::stub::DatasetService for StubDatasets {}

#[derive(Debug, Default)]
struct StubTables;
impl google_cloud_bigquery_v2::stub::TableService for StubTables {}

#[test]
fn query_dry_run_retries_throttling_and_records_api_request_metrics() {
    let jobs = Arc::new(FakeJobs {
        errors: Mutex::new(VecDeque::from([Code::ResourceExhausted])),
        calls: Mutex::new(0),
    });
    let read = ReadRows::new(
        ReadOptions::from_query("SELECT 1 AS id").with_billing_project("query-metrics-proj"),
    )
    .with_query_clients(
        JobService::from_stub::<FakeJobs>(Arc::clone(&jobs)),
        DatasetService::from_stub::<StubDatasets>(Arc::new(StubDatasets)),
        TableService::from_stub::<StubTables>(Arc::new(StubTables)),
    );

    let container = Arc::new(MetricsContainer::new());
    {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("QueryDryRunStep"));
        Pipeline::new().try_apply("ReadQuery", read).unwrap();
    }

    assert_eq!(*jobs.calls.lock().unwrap(), 2);
    let metrics = MetricResults::from_container(&container);
    let throttled = metrics
        .counter_for_transform(
            "QueryDryRunStep",
            THROTTLE_TIME_NAMESPACE,
            THROTTLE_TIME_COUNTER_NAME,
        )
        .unwrap_or(0);
    assert!(throttled >= 500, "throttling-msecs was {throttled}");

    let resource = "//bigquery.googleapis.com/projects/query-metrics-proj";
    assert_eq!(
        bq_api_request_count(resource, "InsertJob", "resource_exhausted"),
        Some(1)
    );
    assert_eq!(bq_api_request_count(resource, "InsertJob", "ok"), Some(1));
}
