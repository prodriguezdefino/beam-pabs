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

//! Retries and `api_request` metrics for BigQuery v2 `TableService` calls.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use beam::internals::{MetricsContainer, MetricsScope};
use beam::metrics::{MetricResults, THROTTLE_TIME_COUNTER_NAME, THROTTLE_TIME_NAMESPACE};
use beam::schema::{Field, FieldType, Schema};
use beam_io_arrow::FieldSelection;
use beam_io_gcp::bigquery::write::projection::Selection;
use beam_io_gcp::bigquery::write::table::{ResolvedTable, TableClientId, TableLoader};
use beam_io_gcp::bigquery::{CreateDisposition, WriteOptions, write_failure_schema};
use google_cloud_bigquery_v2::client::TableService;
use google_cloud_bigquery_v2::model::{GetTableRequest, InsertTableRequest, Table};
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::response::Response;

use crate::common::{bq_api_request_count, rpc_error};

#[derive(Debug, Default)]
struct ScriptedTables {
    get_errors: Mutex<VecDeque<Code>>,
    insert_errors: Mutex<VecDeque<Code>>,
    get_calls: Mutex<usize>,
    insert_calls: Mutex<usize>,
}

impl google_cloud_bigquery_v2::stub::TableService for ScriptedTables {
    async fn get_table(
        &self,
        _req: GetTableRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<Table>> {
        *self.get_calls.lock().unwrap() += 1;
        let code = self
            .get_errors
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Code::NotFound);
        Err(rpc_error(code))
    }

    async fn insert_table(
        &self,
        req: InsertTableRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<Table>> {
        *self.insert_calls.lock().unwrap() += 1;
        if let Some(code) = self.insert_errors.lock().unwrap().pop_front() {
            return Err(rpc_error(code));
        }
        Ok(Response::from(req.table.unwrap_or_default()))
    }
}

#[test]
fn table_service_calls_retry_throttling_and_record_api_request_metrics() {
    let fake = Arc::new(ScriptedTables {
        get_errors: Mutex::new(VecDeque::from([Code::ResourceExhausted, Code::NotFound])),
        insert_errors: Mutex::new(VecDeque::from([Code::ResourceExhausted])),
        ..ScriptedTables::default()
    });
    let service = TableService::from_stub::<ScriptedTables>(Arc::clone(&fake));
    let schema =
        Arc::new(Schema::new(vec![Field::new("id", FieldType::int64())]).expect("valid schema"));
    let options = WriteOptions::new("table-p.table_d.table_t")
        .with_create_disposition(CreateDisposition::CreateIfNeeded);
    let selection =
        Arc::new(Selection::new(Arc::clone(&schema), &FieldSelection::All, false).unwrap());
    let loader = TableLoader::new(
        &options,
        Some((TableClientId::unique(), service)),
        Some("table-p".to_string()),
        selection,
        Arc::new(write_failure_schema(&schema)),
    );
    let resolved = ResolvedTable::parse("table-p.table_d.table_t".to_string(), None).unwrap();

    let container = Arc::new(MetricsContainer::new());
    {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("PrepareTableStep"));
        loader.load(&resolved).expect("table created after retries");
    }

    assert_eq!(*fake.get_calls.lock().unwrap(), 2);
    assert_eq!(*fake.insert_calls.lock().unwrap(), 2);
    let metrics = MetricResults::from_container(&container);
    let throttled = metrics
        .counter_for_transform(
            "PrepareTableStep",
            THROTTLE_TIME_NAMESPACE,
            THROTTLE_TIME_COUNTER_NAME,
        )
        .unwrap_or(0);
    assert!(throttled >= 1_000, "throttling-msecs was {throttled}");

    let resource = "//bigquery.googleapis.com/projects/table-p/datasets/table_d/tables/table_t";
    assert_eq!(
        bq_api_request_count(resource, "GetTable", "resource_exhausted"),
        Some(1)
    );
    assert_eq!(
        bq_api_request_count(resource, "GetTable", "not_found"),
        Some(1)
    );
    assert_eq!(
        bq_api_request_count(resource, "InsertTable", "resource_exhausted"),
        Some(1)
    );
    assert_eq!(bq_api_request_count(resource, "InsertTable", "ok"), Some(1));
}
