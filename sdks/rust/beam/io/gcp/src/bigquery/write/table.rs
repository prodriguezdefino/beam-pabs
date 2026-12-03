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

//! Table preparation for static writes and worker-side metadata caching for routed writes.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use beam::destinations::{DestinationError, MetadataCache};
use beam::retry::with_throttled_retries;
use beam::schema::{BeamRow, Schema};
use beam::transforms::{DoFn, ProcessContext};
use beam_gcp_core::retry::status_name;
use beam_io_arrow::schema_bytes;
use bytes::Bytes;
use google_cloud_bigquery_v2::client::TableService;
use google_cloud_bigquery_v2::model::{
    Clustering, EncryptionConfiguration, Table, TableReference, TableSchema,
};
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::options::RequestOptionsBuilder as _;
use google_cloud_gax::retry_policy::NeverRetry;

use super::WriteOptions;
use super::client::{CALL_RETRY, table_client, transient_decision};
use super::disposition::{CreateDisposition, WriteDisposition};
use super::encode::Encoder;
use super::projection::Selection;
use crate::bigquery::METRICS;
use crate::bigquery::schema::{table_arrow_schema, table_fields};
use crate::bigquery::table::{TableRef, api_request};
use crate::runtime::block_on_async;

static TABLE_CACHE: LazyLock<MetadataCache<TableCacheKey, Arc<(Encoder, String)>>> =
    LazyLock::new(MetadataCache::new);

/// The identity of a custom [`TableService`] in the keys of the table cache. The default
/// identity stands for the client with Application Default Credentials.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct TableClientId(u64);

impl TableClientId {
    /// An identity that no other call in the process gets.
    pub fn unique() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// The table that the writers write to: its resource name, and the Arrow schema that a read
/// session gives for its columns, in IPC format.
#[derive(Clone, Debug, PartialEq, Eq, BeamRow)]
pub struct Destination {
    pub table: String,
    pub arrow_schema: Bytes,
}

/// A destination table of a routed write, with the project filled in.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedTable {
    /// The table spec that `resolve` or the template gave. Failure rows show it.
    pub spec: String,
    /// The project, dataset and table that the table calls take.
    pub table_reference: TableReference,
    /// `projects/{project}/datasets/{dataset}/tables/{table}`, for the write streams.
    pub resource: String,
}

impl ResolvedTable {
    /// Parses `spec` and takes `default_project` for a spec without a project. A spec that is
    /// not valid is a [`DestinationError`].
    pub fn parse(spec: String, default_project: Option<&str>) -> beam::Result<Self> {
        let table = TableRef::parse(&spec).map_err(DestinationError::new)?;
        let table_reference = table
            .table_reference(default_project)
            .map_err(DestinationError::new)?;
        let resource = table
            .resource_name(default_project)
            .map_err(DestinationError::new)?;
        Ok(Self {
            spec,
            table_reference,
            resource,
        })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TableConfigKey {
    client_id: TableClientId,
    default_project: Option<String>,
    schema_proto: Bytes,
    create_disposition: CreateDisposition,
    keep: Option<Vec<String>>,
    drop: Option<Vec<String>>,
    only: Option<String>,
    ignore_unknown_values: bool,
    kms_key: Option<String>,
    clustering_fields: Vec<String>,
}

/// A key of the table cache. The hash of the configuration is computed once for each loader,
/// so a lookup hashes only the resource name.
#[derive(Clone, Debug)]
struct TableCacheKey {
    config: Arc<TableConfigKey>,
    fingerprint: u64,
    resource: String,
}

impl PartialEq for TableCacheKey {
    fn eq(&self, other: &Self) -> bool {
        self.fingerprint == other.fingerprint
            && self.resource == other.resource
            && (Arc::ptr_eq(&self.config, &other.config) || self.config == other.config)
    }
}

impl Eq for TableCacheKey {}

impl Hash for TableCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.fingerprint);
        self.resource.hash(state);
    }
}

/// Loads or creates destination tables through the process-wide [`MetadataCache`].
#[derive(Clone)]
pub struct TableLoader {
    config: Arc<TableConfigKey>,
    fingerprint: u64,
    selection: Arc<Selection>,
    static_errors: Arc<Schema>,
    options: WriteOptions,
    tables: Option<TableService>,
}

impl TableLoader {
    /// Creates a table loader for one routed write configuration.
    pub fn new(
        options: &WriteOptions,
        tables: Option<(TableClientId, TableService)>,
        default_project: Option<String>,
        selection: Arc<Selection>,
        static_errors: Arc<Schema>,
    ) -> Self {
        let (client_id, tables) = match tables {
            Some((id, service)) => (id, Some(service)),
            None => (TableClientId::default(), None),
        };
        let config = Arc::new(TableConfigKey {
            client_id,
            default_project,
            schema_proto: Bytes::from(selection.input().to_proto_bytes()),
            create_disposition: options.create_disposition,
            keep: options.keep.clone(),
            drop: options.drop.clone(),
            only: options.only.clone(),
            ignore_unknown_values: options.ignore_unknown_values,
            kms_key: options.kms_key.clone(),
            clustering_fields: options.clustering_fields.clone(),
        });
        let mut hasher = DefaultHasher::new();
        config.hash(&mut hasher);
        Self {
            config,
            fingerprint: hasher.finish(),
            selection,
            static_errors,
            options: options.clone(),
            tables,
        }
    }

    /// Loads or creates `resolved` and returns its cached `(Encoder, table_resource)` pair.
    ///
    /// A missing table under [`CreateDisposition::CreateNever`], a denied permission, a table
    /// name that is not valid and a table whose columns do not fit the input are
    /// [`DestinationError`]s. Other errors are transient.
    pub fn load(&self, resolved: &ResolvedTable) -> beam::Result<Arc<(Encoder, String)>> {
        let key = TableCacheKey {
            config: Arc::clone(&self.config),
            fingerprint: self.fingerprint,
            resource: resolved.resource.clone(),
        };
        TABLE_CACHE.get_or_try_init(&key, |_| {
            let destination = block_on_async(async {
                let tables = table_client(self.tables.clone()).await?;
                prepare(
                    &tables,
                    &resolved.table_reference,
                    &resolved.resource,
                    self.selection.written(),
                    &self.options,
                )
                .await
            })
            .map_err(|e| {
                let message = format!(
                    "Cannot prepare the BigQuery table '{}': {e}",
                    resolved.resource
                );
                if is_permanent(&e) {
                    beam::Error::from(DestinationError::new(message))
                } else {
                    beam::Error::msg(message)
                }
            })?;
            let encoder = Encoder::new(
                &self.selection,
                Arc::clone(&self.static_errors),
                &destination,
            )
            .map_err(|e| {
                DestinationError::new(format!(
                    "The BigQuery table '{}' does not fit the input: {e}",
                    resolved.resource
                ))
            })?;
            Ok(Arc::new((encoder, destination.table)))
        })
    }
}

/// Whether a retry of a failed table preparation fails again.
fn is_permanent(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidInput
    )
}

/// Creates the table if needed, checks the write disposition, and emits the [`Destination`].
/// It runs once for each write, so a table that the write fills is not checked again.
#[derive(Clone)]
pub(super) struct PrepareTableFn {
    pub(super) reference: TableReference,
    /// `projects/{project}/datasets/{dataset}/tables/{table}`.
    pub(super) table: String,
    pub(super) schema: Arc<Schema>,
    pub(super) options: WriteOptions,
    pub(super) tables: Option<TableService>,
}

impl DoFn for PrepareTableFn {
    type In = Vec<u8>;
    type Out = Destination;

    fn process_element(
        &mut self,
        _impulse: Vec<u8>,
        ctx: &mut ProcessContext<'_, Destination>,
    ) -> beam::Result {
        let destination = block_on_async(async {
            let tables = table_client(self.tables.clone()).await?;
            prepare(
                &tables,
                &self.reference,
                &self.table,
                &self.schema,
                &self.options,
            )
            .await
        })
        .map_err(|e| {
            beam::Error::from(e).context(format!(
                "Cannot prepare the BigQuery table '{}'",
                self.table
            ))
        })?;
        ctx.emit(destination)
    }
}

fn is_not_found(error: &GaxError) -> bool {
    error.http_status_code() == Some(404)
        || error
            .status()
            .is_some_and(|status| status.code == Code::NotFound)
}

fn is_already_exists(error: &GaxError) -> bool {
    error.http_status_code() == Some(409)
        || error
            .status()
            .is_some_and(|status| status.code == Code::AlreadyExists)
}

/// Converts a table call error into an [`io::Error`] whose kind tells a denied permission or
/// a request that is not valid, which a retry does not fix.
fn call_error(error: GaxError) -> io::Error {
    let code = error.status().map(|status| status.code);
    let kind = match (error.http_status_code(), code) {
        (Some(403), _) | (_, Some(Code::PermissionDenied)) => io::ErrorKind::PermissionDenied,
        (Some(400), _) | (_, Some(Code::InvalidArgument)) => io::ErrorKind::InvalidInput,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, error)
}

async fn prepare(
    tables: &TableService,
    reference: &TableReference,
    resource: &str,
    schema: &Schema,
    options: &WriteOptions,
) -> io::Result<Destination> {
    let table = match get(tables, reference, resource).await {
        Ok(table) => table,
        Err(e) if is_not_found(&e) => match options.create_disposition {
            CreateDisposition::CreateIfNeeded => {
                create(tables, reference, resource, schema, options).await?
            }
            CreateDisposition::CreateNever => {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "The table does not exist and the create disposition is CREATE_NEVER",
                ));
            }
        },
        Err(e) => return Err(call_error(e)),
    };
    let rows = table.num_rows.unwrap_or_default();
    match options.write_disposition {
        WriteDisposition::WriteEmpty if rows > 0 => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("The table has {rows} rows and the write disposition is WRITE_EMPTY"),
            ));
        }
        WriteDisposition::WriteEmpty | WriteDisposition::WriteAppend => {}
    }
    let fields = table.schema.map(|schema| schema.fields).unwrap_or_default();
    let arrow_schema = table_arrow_schema(&fields)
        .and_then(|schema| schema_bytes(&schema))
        .map(Bytes::from)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    Ok(Destination {
        table: resource.to_string(),
        arrow_schema,
    })
}

async fn get(
    tables: &TableService,
    reference: &TableReference,
    resource: &str,
) -> google_cloud_bigquery_v2::Result<Table> {
    let request = api_request(resource, "GetTable");
    let call = tables
        .get_table()
        .set_project_id(&reference.project_id)
        .set_dataset_id(&reference.dataset_id)
        .set_table_id(&reference.table_id)
        .with_retry_policy(NeverRetry);
    with_throttled_retries(CALL_RETRY, METRICS, transient_decision, || {
        request.time(call.clone().send(), status_name)
    })
    .await
}

/// Creates the table. If another job creates it first, returns that table.
async fn create(
    tables: &TableService,
    reference: &TableReference,
    resource: &str,
    schema: &Schema,
    options: &WriteOptions,
) -> io::Result<Table> {
    let fields = table_fields(schema)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    let mut table = Table::new()
        .set_table_reference(reference.clone())
        .set_schema(TableSchema::new().set_fields(fields));
    if !options.clustering_fields.is_empty() {
        table = table.set_clustering(
            Clustering::new().set_fields(options.clustering_fields.iter().map(String::as_str)),
        );
    }
    if let Some(key) = &options.kms_key {
        table = table
            .set_encryption_configuration(EncryptionConfiguration::new().set_kms_key_name(key));
    }
    let request = api_request(resource, "InsertTable");
    let call = tables
        .insert_table()
        .set_project_id(&reference.project_id)
        .set_dataset_id(&reference.dataset_id)
        .set_table(table)
        .with_retry_policy(NeverRetry);
    let created = with_throttled_retries(CALL_RETRY, METRICS, transient_decision, || {
        request.time(call.clone().send(), status_name)
    })
    .await;
    match created {
        Err(e) if is_already_exists(&e) => {
            get(tables, reference, resource).await.map_err(call_error)
        }
        created => created.map_err(call_error),
    }
}
