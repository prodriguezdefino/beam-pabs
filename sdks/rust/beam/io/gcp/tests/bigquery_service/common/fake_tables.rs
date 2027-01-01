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

//! A fake table service for the writes that create or check their tables.

use std::collections::HashMap;
use std::sync::Mutex;

use google_cloud_bigquery_v2::model::{GetTableRequest, InsertTableRequest, Table, TableReference};
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::error::rpc::{Code as RpcCode, Status as RpcStatus};
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::response::Response as GaxResponse;

/// A fake table service that creates each table that a write asks for.
#[derive(Debug, Default)]
pub(crate) struct FakeTables {
    pub(crate) tables: Mutex<HashMap<String, Table>>,
    pub(crate) gets: Mutex<Vec<String>>,
    pub(crate) inserts: Mutex<Vec<String>>,
}

impl FakeTables {
    fn resource(project: &str, dataset: &str, table: &str) -> String {
        format!("projects/{project}/datasets/{dataset}/tables/{table}")
    }
}

impl google_cloud_bigquery_v2::stub::TableService for FakeTables {
    async fn get_table(
        &self,
        req: GetTableRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<GaxResponse<Table>> {
        let key = Self::resource(&req.project_id, &req.dataset_id, &req.table_id);
        self.gets
            .lock()
            .expect("no test thread panics")
            .push(key.clone());
        let table = self
            .tables
            .lock()
            .expect("no test thread panics")
            .get(&key)
            .cloned();
        table.map(GaxResponse::from).ok_or_else(|| {
            GaxError::service(
                RpcStatus::default()
                    .set_code(RpcCode::NotFound)
                    .set_message("table not found"),
            )
        })
    }

    async fn insert_table(
        &self,
        req: InsertTableRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<GaxResponse<Table>> {
        let table = req.table.unwrap_or_default();
        let reference = table.table_reference.clone().unwrap_or_else(|| {
            TableReference::new()
                .set_project_id(&req.project_id)
                .set_dataset_id(&req.dataset_id)
        });
        let key = Self::resource(
            &reference.project_id,
            &reference.dataset_id,
            &reference.table_id,
        );
        self.inserts
            .lock()
            .expect("no test thread panics")
            .push(key.clone());
        let table = table.set_table_reference(reference);
        self.tables
            .lock()
            .expect("no test thread panics")
            .insert(key, table.clone());
        Ok(GaxResponse::from(table))
    }
}
