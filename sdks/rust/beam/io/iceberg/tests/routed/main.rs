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
mod destinations;
mod errors_and_retries;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam::coders::{DefaultCoder, PaneInfo, WindowedHeader};
use beam::destinations::DestinationErrors;
use beam::pipeline::Pipeline;
use beam::schema::BeamRow;
use beam::transforms::Create;
use beam_io_iceberg::Write;
use iceberg::memory::MemoryCatalog;
use iceberg::{
    Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
};

use common::options;

#[derive(Clone, Debug, PartialEq, BeamRow)]
struct Event {
    id: i64,
    tenant: String,
    value: f64,
}

fn global_at(millis: i64) -> WindowedHeader {
    WindowedHeader::global(millis, PaneInfo::NO_FIRING)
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
