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

//! Retry and throttling metrics on catalog table loads during read planning.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam::internals::{MetricsContainer, MetricsScope};
use beam::metrics::{
    MetricResults, RETRY_WAIT_COUNTER_NAME, THROTTLE_TIME_COUNTER_NAME, THROTTLE_TIME_NAMESPACE,
};
use beam::runtime::block_on_io;
use beam_io_arrow::FieldSelection;
use beam_io_iceberg::METRICS;
use beam_io_iceberg::read::plan::{plan_tasks, row_schema};
use iceberg::memory::MemoryCatalog;
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
};

use crate::common::{Fixture, options};

#[derive(Clone, Copy, Debug)]
enum LoadFault {
    ThrottledOnce,
    TransientOnce,
    NotFound,
}

#[derive(Debug)]
struct FaultyLoadCatalog {
    inner: MemoryCatalog,
    fault: LoadFault,
    loads: AtomicUsize,
}

impl FaultyLoadCatalog {
    fn new(inner: MemoryCatalog, fault: LoadFault) -> Self {
        Self {
            inner,
            fault,
            loads: AtomicUsize::new(0),
        }
    }

    fn load_calls(&self) -> usize {
        self.loads.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl Catalog for FaultyLoadCatalog {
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
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        let attempt = self.loads.fetch_add(1, Ordering::SeqCst);
        match self.fault {
            LoadFault::ThrottledOnce if attempt == 0 => {
                Err(Error::new(ErrorKind::Unexpected, "rate limited")
                    .with_context("status", "429 Too Many Requests"))
            }
            LoadFault::TransientOnce if attempt == 0 => {
                Err(Error::new(ErrorKind::Unexpected, "service unavailable")
                    .with_context("status", "503 Service Unavailable"))
            }
            LoadFault::NotFound => Err(Error::new(ErrorKind::TableNotFound, "table not found")),
            LoadFault::ThrottledOnce | LoadFault::TransientOnce => {
                self.inner.load_table(ident).await
            }
        }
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
    ) -> iceberg::Result<Table> {
        self.inner.register_table(ident, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.inner.update_table(commit).await
    }
}

#[test]
fn throttled_plan_tasks_retries_and_records_throttling_msecs() {
    let container = Arc::new(MetricsContainer::new());
    let (tasks, calls) = {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("IcebergPlan"));
        block_on_io(async {
            let fixture = Fixture::new().await;
            fixture.append(0..10).await;
            let catalog = FaultyLoadCatalog::new(fixture.catalog, LoadFault::ThrottledOnce);
            let tasks = plan_tasks(&catalog, &options(), &FieldSelection::All)
                .await
                .expect("plan_tasks succeeds after 429 retry");
            (tasks, catalog.load_calls())
        })
        .expect("I/O runtime runs")
    };

    assert_eq!(tasks.len(), 1);
    assert_eq!(calls, 2);

    let metrics = MetricResults::from_container(&container);
    assert!(
        metrics
            .counter_for_transform(
                "IcebergPlan",
                THROTTLE_TIME_NAMESPACE,
                THROTTLE_TIME_COUNTER_NAME,
            )
            .unwrap_or(0)
            > 0
    );
    assert_eq!(
        metrics.counter_for_transform("IcebergPlan", METRICS, RETRY_WAIT_COUNTER_NAME),
        None
    );
}

#[test]
fn transient_row_schema_retries_and_records_retry_wait_msecs() {
    let container = Arc::new(MetricsContainer::new());
    let (schema, calls) = {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("IcebergSchema"));
        block_on_io(async {
            let fixture = Fixture::new().await;
            fixture.append(0..5).await;
            let catalog = FaultyLoadCatalog::new(fixture.catalog, LoadFault::TransientOnce);
            let schema = row_schema(&catalog, &options(), &FieldSelection::All)
                .await
                .expect("row_schema succeeds after 503 retry");
            (schema, catalog.load_calls())
        })
        .expect("I/O runtime runs")
    };

    assert_eq!(schema.fields.len(), 3);
    assert_eq!(calls, 2);

    let metrics = MetricResults::from_container(&container);
    assert_eq!(
        metrics.counter_for_transform(
            "IcebergSchema",
            THROTTLE_TIME_NAMESPACE,
            THROTTLE_TIME_COUNTER_NAME,
        ),
        None
    );
    assert!(
        metrics
            .counter_for_transform("IcebergSchema", METRICS, RETRY_WAIT_COUNTER_NAME)
            .unwrap_or(0)
            > 0
    );
}

#[test]
fn throttled_row_schema_retries_and_records_throttling_msecs() {
    let container = Arc::new(MetricsContainer::new());
    let (schema, calls) = {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("IcebergSchema429"));
        block_on_io(async {
            let fixture = Fixture::new().await;
            fixture.append(0..5).await;
            let catalog = FaultyLoadCatalog::new(fixture.catalog, LoadFault::ThrottledOnce);
            let schema = row_schema(&catalog, &options(), &FieldSelection::All)
                .await
                .expect("row_schema succeeds after 429 retry");
            (schema, catalog.load_calls())
        })
        .expect("I/O runtime runs")
    };

    assert_eq!(schema.fields.len(), 3);
    assert_eq!(calls, 2);

    let metrics = MetricResults::from_container(&container);
    assert!(
        metrics
            .counter_for_transform(
                "IcebergSchema429",
                THROTTLE_TIME_NAMESPACE,
                THROTTLE_TIME_COUNTER_NAME,
            )
            .unwrap_or(0)
            > 0
    );
    assert_eq!(
        metrics.counter_for_transform("IcebergSchema429", METRICS, RETRY_WAIT_COUNTER_NAME),
        None
    );
}

#[test]
fn permanent_load_failure_does_not_retry() {
    let container = Arc::new(MetricsContainer::new());
    let (error, calls) = {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("IcebergNotFound"));
        block_on_io(async {
            let fixture = Fixture::new().await;
            let catalog = FaultyLoadCatalog::new(fixture.catalog, LoadFault::NotFound);
            let error = plan_tasks(&catalog, &options(), &FieldSelection::All)
                .await
                .expect_err("table not found fails");
            (error, catalog.load_calls())
        })
        .expect("I/O runtime runs")
    };

    assert!(error.to_string().contains("not found"), "{error}");
    assert_eq!(calls, 1);

    let metrics = MetricResults::from_container(&container);
    assert_eq!(
        metrics.counter_for_transform(
            "IcebergNotFound",
            THROTTLE_TIME_NAMESPACE,
            THROTTLE_TIME_COUNTER_NAME,
        ),
        None
    );
    assert_eq!(
        metrics.counter_for_transform("IcebergNotFound", METRICS, RETRY_WAIT_COUNTER_NAME),
        None
    );
}
