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

//! Table preparation for static writes and cached worker-side loading for routed writes.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock};

use beam::destinations::{DestinationError, MetadataCache};
use beam::retry::Decision;
use beam::runtime::block_on_io;
use beam::schema::{BeamRow, Schema};
use beam::transforms::{DoFn, ProcessContext};
use bytes::Bytes;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Catalog, ErrorKind, TableCreation, TableIdent};

use super::options::WriteOptions;
use super::schema::{check_compatible, iceberg_schema, partition_spec};
use crate::catalog::{Catalog as CatalogOptions, CatalogClient, catalog_decision};

/// The table that the writers write to: its name, the location of its metadata file, and
/// the metadata as Iceberg table metadata JSON.
#[derive(Clone, Debug, PartialEq, Eq, BeamRow)]
pub struct TableInfo {
    pub table: String,
    pub metadata_location: String,
    pub metadata: Bytes,
}

impl TryFrom<&Table> for TableInfo {
    type Error = beam::Error;

    fn try_from(table: &Table) -> beam::Result<Self> {
        let ident = table.identifier();
        Ok(Self {
            table: ident
                .namespace()
                .iter()
                .map(String::as_str)
                .chain([ident.name()])
                .collect::<Vec<_>>()
                .join("."),
            metadata_location: table.metadata_location().unwrap_or_default().to_string(),
            metadata: Bytes::from(serde_json::to_vec(table.metadata())?),
        })
    }
}

/// Loads or creates the table, checks the input schema against it, and emits the
/// [`TableInfo`]. It runs once for each write.
#[derive(Clone)]
pub struct PrepareTableFn {
    client: CatalogClient,
    options: WriteOptions,
    schema: Arc<Schema>,
}

impl PrepareTableFn {
    pub fn new(client: CatalogClient, options: WriteOptions, schema: Arc<Schema>) -> Self {
        Self {
            client,
            options,
            schema,
        }
    }
}

impl DoFn for PrepareTableFn {
    type In = Vec<u8>;
    type Out = TableInfo;

    fn process_element(
        &mut self,
        _impulse: Vec<u8>,
        ctx: &mut ProcessContext<'_, TableInfo>,
    ) -> beam::Result {
        let (client, options, schema) = (&self.client, &self.options, &self.schema);
        let info = block_on_io(async {
            prepare(client.catalog().await?.as_ref(), options, schema).await
        })?
        .map_err(|e| {
            e.context(format!(
                "Cannot prepare the Iceberg table '{}'",
                options.table
            ))
        })?;
        ctx.emit(info)
    }
}

/// Loads the table of `options`, or creates it, and checks that it can take rows of `schema`.
///
/// # Errors
///
/// Fails if the catalog call fails, or if the table schema does not match `schema`.
pub async fn prepare(
    catalog: &dyn Catalog,
    options: &WriteOptions,
    schema: &Schema,
) -> beam::Result<TableInfo> {
    let ident = options.table_ident()?;
    let table = load_or_create(catalog, &ident, options, schema).await?;
    check_compatible(schema, table.metadata().current_schema())?;
    TableInfo::try_from(&table)
}

async fn load_or_create(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    options: &WriteOptions,
    schema: &Schema,
) -> beam::Result<Table> {
    match catalog.load_table(ident).await {
        Ok(table) => Ok(table),
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound
            ) =>
        {
            create(catalog, ident, options, schema).await
        }
        Err(e) => Err(table_error(e)),
    }
}

/// Marks a catalog error that a retry does not fix, such as a denied call, as a
/// [`DestinationError`] of the table.
fn table_error(error: iceberg::Error) -> beam::Error {
    match catalog_decision(&error) {
        Decision::Stop => DestinationError::new(error).into(),
        Decision::Backoff | Decision::Throttled | Decision::Wait(_) => error.into(),
    }
}

/// Creates the namespace if needed, then the table. The table has no location, so the catalog
/// picks it. If another worker creates the table first, loads that table.
async fn create(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    options: &WriteOptions,
    schema: &Schema,
) -> beam::Result<Table> {
    let namespace = ident.namespace();
    if !catalog
        .namespace_exists(namespace)
        .await
        .map_err(table_error)?
    {
        match catalog.create_namespace(namespace, HashMap::new()).await {
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NamespaceAlreadyExists => {}
            Err(e) => return Err(table_error(e)),
        }
    }
    let table_schema = iceberg_schema(schema)?;
    let spec = partition_spec(&options.partition_fields, &table_schema)?;
    let creation = TableCreation::builder()
        .name(ident.name().to_string())
        .schema(table_schema)
        .partition_spec(spec)
        .properties(options.table_properties.clone())
        .build();
    match catalog.create_table(namespace, creation).await {
        Ok(table) => Ok(table),
        Err(e) if e.kind() == ErrorKind::TableAlreadyExists => {
            catalog.load_table(ident).await.map_err(table_error)
        }
        Err(e) => Err(table_error(e)),
    }
}

#[derive(Clone)]
enum CatalogKey {
    Rest(CatalogOptions),
    Given(Arc<dyn Catalog>),
}

impl From<&CatalogClient> for CatalogKey {
    fn from(client: &CatalogClient) -> Self {
        match client {
            CatalogClient::Rest(catalog) => Self::Rest(catalog.clone()),
            CatalogClient::Given(catalog) => Self::Given(Arc::clone(catalog)),
        }
    }
}

impl PartialEq for CatalogKey {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Rest(a), Self::Rest(b)) => a == b,
            (Self::Given(a), Self::Given(b)) => std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b)),
            (Self::Rest(_), Self::Given(_)) | (Self::Given(_), Self::Rest(_)) => false,
        }
    }
}

impl Eq for CatalogKey {}

impl Hash for CatalogKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Rest(catalog) => {
                0u8.hash(state);
                catalog.hash(state);
            }
            Self::Given(catalog) => {
                1u8.hash(state);
                (Arc::as_ptr(catalog).cast::<()>() as usize).hash(state);
            }
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct TableCacheKey {
    catalog: CatalogKey,
    ident: TableIdent,
}

/// The metadata of each loaded or created table of a routed write. The key holds no create
/// option, so the first write that loads a name creates its table with its own options.
static TABLE_CACHE: LazyLock<MetadataCache<TableCacheKey, Arc<TableMetadata>>> =
    LazyLock::new(MetadataCache::new);

/// Table metadata that holds a schema id and a partition spec id that [`TABLE_CACHE`] did not
/// hold. A failed reload waits for the backoff of this cache.
static SPEC_CACHE: LazyLock<MetadataCache<(TableCacheKey, i32, i32), Arc<TableMetadata>>> =
    LazyLock::new(MetadataCache::new);

fn has_spec(metadata: &TableMetadata, schema_id: i32, partition_spec_id: i32) -> bool {
    metadata.schema_by_id(schema_id).is_some()
        && metadata.partition_spec_by_id(partition_spec_id).is_some()
}

/// Loads or creates destination tables on a worker through [`MetadataCache`].
#[derive(Clone, Debug)]
pub struct TableResolver {
    client: CatalogClient,
    options: WriteOptions,
    written_schema: Arc<Schema>,
}

impl TableResolver {
    /// Creates a resolver for destination tables of `client` and `options`.
    pub fn new(client: CatalogClient, options: WriteOptions, written_schema: Arc<Schema>) -> Self {
        Self {
            client,
            options,
            written_schema,
        }
    }

    fn key(&self, ident: &TableIdent) -> TableCacheKey {
        TableCacheKey {
            catalog: CatalogKey::from(&self.client),
            ident: ident.clone(),
        }
    }

    fn load_cached(&self, ident: &TableIdent) -> beam::Result<Arc<TableMetadata>> {
        let key = self.key(ident);
        let (client, options, schema) = (&self.client, &self.options, &self.written_schema);
        TABLE_CACHE
            .get_or_try_init(&key, |cache_key| {
                block_on_io(async {
                    let catalog = client.catalog().await?;
                    let table =
                        load_or_create(catalog.as_ref(), &cache_key.ident, options, schema).await?;
                    Ok::<_, beam::Error>(table.metadata_ref())
                })?
            })
            .map_err(|e| e.context(format!("Cannot prepare the Iceberg table '{ident}'")))
    }

    /// Loads or creates `ident` and checks that its current schema accepts `written_schema`.
    /// A table that does not accept it gives a [`DestinationError`].
    pub fn resolve_for_encode(&self, ident: &TableIdent) -> beam::Result<Arc<TableMetadata>> {
        let metadata = self.load_cached(ident)?;
        check_compatible(&self.written_schema, metadata.current_schema()).map_err(|e| {
            DestinationError::new(format!("Cannot prepare the Iceberg table '{ident}': {e}"))
        })?;
        Ok(metadata)
    }

    /// Loads `ident`, and loads it again if the cached metadata lacks `schema_id` or
    /// `partition_spec_id`.
    pub fn resolve_for_spec(
        &self,
        ident: &TableIdent,
        schema_id: i32,
        partition_spec_id: i32,
    ) -> beam::Result<Arc<TableMetadata>> {
        let metadata = self.load_cached(ident)?;
        if has_spec(&metadata, schema_id, partition_spec_id) {
            return Ok(metadata);
        }
        let key = (self.key(ident), schema_id, partition_spec_id);
        SPEC_CACHE.get_or_try_init(&key, |(table_key, ..)| {
            TABLE_CACHE.invalidate(table_key);
            let metadata = self.load_cached(ident)?;
            if has_spec(&metadata, schema_id, partition_spec_id) {
                Ok(metadata)
            } else {
                Err(beam::Error::msg(format!(
                    "The Iceberg table '{ident}' has no schema {schema_id} or no partition spec \
                     {partition_spec_id}"
                )))
            }
        })
    }
}
