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

//! The step after the shuffle: it writes each batch of a shard to Parquet data files and emits
//! one [`DataFileMeta`] for each file, which the commit step adds to the table.

use std::collections::HashMap;
use std::iter::repeat_n;
use std::sync::Arc;

use beam::coders::ShardedKey;
use beam::destinations::MetadataCache;
use beam::metrics::{Lineage, Metrics};
use beam::runtime::block_on_io;
use beam::schema::BeamRow;
use beam::transforms::{DoFn, ProcessContext};
use beam::values::{AnySideInput, SingletonView};
use beam_io_arrow::EncodedBatch;
use beam_io_arrow::arrow_array::RecordBatch;
use bytes::Bytes;
use iceberg::TableIdent;
use iceberg::arrow::RecordBatchPartitionSplitter;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, DataFileFormat, PartitionKey, Schema as TableSchema, Struct, StructType,
    TableMetadata, read_data_files_from_avro, write_data_files_to_avro,
};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::DefaultFileNameGenerator;
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use parquet::file::properties::WriterProperties;

use super::encode::IcebergBatch;
use super::location::TableLocations;
use super::options::WriteOptions;
use super::parquet::{target_file_size, writer_properties};
use super::table::{TableInfo, TableResolver};
use crate::METRICS;
use crate::arrow::{decode_batch, schema_bytes, table_arrow_schema};
use crate::catalog::{Catalog, TableFileIo, table_ident};

/// The most tables whose file IO one routed step keeps. A full map starts again empty.
const MAX_CACHED_FILE_IOS: usize = 1_024;

/// How a writer assigns partition keys to its output data files.
enum Partitioning {
    /// Unpartitioned spec, or an all-void spec with a constant null partition key.
    Single(Option<PartitionKey>),
    /// Partitioned spec whose values come from input batches.
    Split(Box<RecordBatchPartitionSplitter>),
}

/// Writes batches of one table version to data files. The parts come from the table
/// metadata once, so each batch only decodes and writes.
pub struct TableWriter {
    table: String,
    metadata: TableMetadata,
    schema: Arc<TableSchema>,
    schema_id: i32,
    partition_spec_id: i32,
    schema_bytes: Vec<u8>,
    partitioning: Partitioning,
    properties: WriterProperties,
    target_file_size: usize,
    locations: TableLocations,
}

impl TableWriter {
    /// A writer for the current schema and default partition spec of `info`.
    ///
    /// # Errors
    ///
    /// Fails if the metadata does not parse, or if a writer property is not valid.
    pub fn new(info: &TableInfo, target_file_bytes: Option<usize>) -> beam::Result<Self> {
        let metadata: TableMetadata = serde_json::from_slice(&info.metadata)?;
        let schema_id = metadata.current_schema_id();
        let partition_spec_id = metadata.default_partition_spec_id();
        Self::from_metadata(
            info.table.clone(),
            metadata,
            schema_id,
            partition_spec_id,
            target_file_bytes,
        )
    }

    /// A writer for `schema_id` and `partition_spec_id` of `info`.
    ///
    /// # Errors
    ///
    /// Fails if the metadata does not parse, lacks one of the ids, or has a writer property
    /// that is not valid.
    pub fn for_spec(
        info: &TableInfo,
        schema_id: i32,
        partition_spec_id: i32,
        target_file_bytes: Option<usize>,
    ) -> beam::Result<Self> {
        let metadata: TableMetadata = serde_json::from_slice(&info.metadata)?;
        Self::from_metadata(
            info.table.clone(),
            metadata,
            schema_id,
            partition_spec_id,
            target_file_bytes,
        )
    }

    /// A writer for `schema_id` and `partition_spec_id` of `metadata`.
    pub fn from_metadata(
        table: String,
        metadata: TableMetadata,
        schema_id: i32,
        partition_spec_id: i32,
        target_file_bytes: Option<usize>,
    ) -> beam::Result<Self> {
        let schema = metadata.schema_by_id(schema_id).cloned().ok_or_else(|| {
            beam::Error::msg(format!(
                "The table '{table}' has no schema with id {schema_id}"
            ))
        })?;
        let spec = metadata
            .partition_spec_by_id(partition_spec_id)
            .cloned()
            .ok_or_else(|| {
                beam::Error::msg(format!(
                    "The table '{table}' has no partition spec with id {partition_spec_id}"
                ))
            })?;
        let partitioning = if spec.is_unpartitioned() {
            let key = (!spec.fields().is_empty() || spec.spec_id() != 0).then(|| {
                PartitionKey::new(
                    (*spec).clone(),
                    Arc::clone(&schema),
                    Struct::from_iter(repeat_n(None, spec.fields().len())),
                )
            });
            Partitioning::Single(key)
        } else {
            Partitioning::Split(Box::new(
                RecordBatchPartitionSplitter::try_new_with_computed_values(
                    Arc::clone(&schema),
                    spec,
                )?,
            ))
        };
        Ok(Self {
            table,
            schema_bytes: schema_bytes(table_arrow_schema(&schema)?.as_ref())?,
            schema,
            schema_id,
            partition_spec_id,
            partitioning,
            properties: writer_properties(metadata.properties())?,
            target_file_size: match target_file_bytes {
                Some(bytes) => bytes,
                None => target_file_size(metadata.properties())?,
            },
            locations: TableLocations::new(&metadata),
            metadata,
        })
    }

    pub fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    pub fn schema_id(&self) -> i32 {
        self.schema_id
    }

    pub fn partition_spec_id(&self) -> i32 {
        self.partition_spec_id
    }

    /// The record batch of `batch`, an IPC message of the Arrow schema of the table.
    ///
    /// # Errors
    ///
    /// Fails if the bytes do not decode.
    pub fn decode(&self, batch: EncodedBatch) -> beam::Result<RecordBatch> {
        decode_batch(&self.schema_bytes, batch.bytes)
    }

    /// Decodes and writes `batches` one at a time to new data files whose names start with
    /// `prefix`, then closes them. The files of a partitioned table split by partition value.
    ///
    /// # Errors
    ///
    /// Fails if a batch does not decode, or if a file cannot be written or closed.
    pub async fn write(
        &self,
        file_io: FileIO,
        prefix: String,
        batches: impl IntoIterator<Item = EncodedBatch>,
    ) -> beam::Result<Vec<DataFile>> {
        let parquet = ParquetWriterBuilder::new(self.properties.clone(), Arc::clone(&self.schema));
        let rolling = RollingFileWriterBuilder::new(
            parquet,
            self.target_file_size,
            file_io,
            self.locations.clone(),
            DefaultFileNameGenerator::new(prefix, None, DataFileFormat::Parquet),
        );
        let builder = DataFileWriterBuilder::new(rolling);
        match &self.partitioning {
            Partitioning::Split(splitter) => {
                let mut writer = FanoutWriter::new(builder);
                for encoded in batches {
                    let batch = self.decode(encoded)?;
                    for (key, part) in splitter.split(&batch)? {
                        writer.write(key, part).await?;
                    }
                }
                Ok(writer.close().await?)
            }
            Partitioning::Single(key) => {
                let mut writer = builder.build(key.clone()).await?;
                for encoded in batches {
                    writer.write(self.decode(encoded)?).await?;
                }
                Ok(writer.close().await?)
            }
        }
    }

    /// One meta for each file, carrying the schema and partition spec IDs of this writer.
    ///
    /// # Errors
    ///
    /// Fails if a file does not encode.
    pub fn metas(&self, files: Vec<DataFile>) -> beam::Result<Vec<DataFileMeta>> {
        files
            .into_iter()
            .map(|file| {
                DataFileMeta::for_spec(
                    &self.table,
                    file,
                    &self.metadata,
                    self.schema_id,
                    self.partition_spec_id,
                )
            })
            .collect()
    }
}

enum WriterSource {
    Static {
        table: SingletonView<TableInfo>,
        ident: TableIdent,
        writer: Option<Arc<TableWriter>>,
        file_io: TableFileIo,
    },
    Routed {
        tables: TableResolver,
        writers: Arc<MetadataCache<(TableIdent, i32, i32), Arc<TableWriter>>>,
        file_ios: HashMap<TableIdent, TableFileIo>,
    },
}

impl Clone for WriterSource {
    fn clone(&self) -> Self {
        match self {
            Self::Static {
                table,
                ident,
                file_io,
                ..
            } => Self::Static {
                table: table.clone(),
                ident: ident.clone(),
                writer: None,
                file_io: file_io.clone(),
            },
            Self::Routed {
                tables, writers, ..
            } => Self::Routed {
                tables: tables.clone(),
                writers: Arc::clone(writers),
                file_ios: HashMap::new(),
            },
        }
    }
}

/// Writes each batch of a shard to Parquet data files, and emits one [`DataFileMeta`] for each
/// file. A retried batch writes new file names, so the files of a failed attempt are orphans
/// that no snapshot lists.
#[derive(Clone)]
pub struct WriteDataFilesFn {
    source: WriterSource,
    catalog: Catalog,
    /// The first part of the names of the files of this write.
    write_id: String,
    target_file_bytes: Option<usize>,
}

impl WriteDataFilesFn {
    /// Creates a static file-writing step that reads table metadata from `table`.
    ///
    /// # Errors
    ///
    /// Fails if the table name is not valid.
    pub fn new(table: SingletonView<TableInfo>, options: &WriteOptions) -> beam::Result<Self> {
        let ident = options.table_ident()?;
        Ok(Self {
            source: WriterSource::Static {
                table,
                file_io: TableFileIo::new(options.catalog.clone(), ident.clone()),
                ident,
                writer: None,
            },
            catalog: options.catalog.clone(),
            write_id: uuid::Uuid::new_v4().to_string(),
            target_file_bytes: options.target_file_bytes,
        })
    }

    /// Creates a routed file-writing step that resolves table metadata through `tables`.
    pub fn new_routed(tables: TableResolver, options: &WriteOptions) -> Self {
        Self {
            source: WriterSource::Routed {
                tables,
                writers: Arc::new(MetadataCache::new()),
                file_ios: HashMap::new(),
            },
            catalog: options.catalog.clone(),
            write_id: uuid::Uuid::new_v4().to_string(),
            target_file_bytes: options.target_file_bytes,
        }
    }

    fn writer_and_io(
        &mut self,
        table_name: &str,
        schema_id: i32,
        partition_spec_id: i32,
        ctx: &ProcessContext<'_, DataFileMeta>,
    ) -> beam::Result<(Arc<TableWriter>, FileIO)> {
        let target_file_bytes = self.target_file_bytes;
        match &mut self.source {
            WriterSource::Static {
                table,
                ident,
                writer,
                file_io,
            } => {
                let resolved = match writer {
                    Some(cached)
                        if cached.schema_id() == schema_id
                            && cached.partition_spec_id() == partition_spec_id =>
                    {
                        Arc::clone(cached)
                    }
                    Some(_) | None => {
                        let info = ctx.side_input(table)?;
                        let built = Arc::new(TableWriter::for_spec(
                            &info,
                            schema_id,
                            partition_spec_id,
                            target_file_bytes,
                        )?);
                        Lineage::sinks().add(METRICS, self.catalog.lineage_segments(ident));
                        *writer = Some(Arc::clone(&built));
                        built
                    }
                };
                let io = file_io.get(resolved.metadata().location())?;
                Ok((resolved, io))
            }
            WriterSource::Routed {
                tables,
                writers,
                file_ios,
            } => {
                let ident = table_ident(table_name)?;
                let resolved = writers.get_or_try_init(
                    &(ident.clone(), schema_id, partition_spec_id),
                    |(id, s_id, p_id)| {
                        let metadata = tables.resolve_for_spec(id, *s_id, *p_id)?;
                        Ok(Arc::new(TableWriter::from_metadata(
                            table_name.to_string(),
                            (*metadata).clone(),
                            *s_id,
                            *p_id,
                            target_file_bytes,
                        )?))
                    },
                )?;
                if file_ios.len() >= MAX_CACHED_FILE_IOS && !file_ios.contains_key(&ident) {
                    file_ios.clear();
                }
                let table_io = file_ios
                    .entry(ident.clone())
                    .or_insert_with(|| TableFileIo::new(self.catalog.clone(), ident));
                let io = table_io.get(resolved.metadata().location())?;
                Ok((resolved, io))
            }
        }
    }
}

impl DoFn for WriteDataFilesFn {
    type In = (ShardedKey<String>, Vec<IcebergBatch>);
    type Out = DataFileMeta;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        match &self.source {
            WriterSource::Static { table, .. } => vec![table],
            WriterSource::Routed { .. } => Vec::new(),
        }
    }

    fn process_element(
        &mut self,
        (shard, batches): (ShardedKey<String>, Vec<IcebergBatch>),
        ctx: &mut ProcessContext<'_, DataFileMeta>,
    ) -> beam::Result {
        if batches.is_empty() {
            return Ok(());
        }
        let mut groups: Vec<((i32, i32), Vec<EncodedBatch>)> = Vec::new();
        for (schema_id, partition_spec_id, batch) in batches {
            let spec_key = (schema_id, partition_spec_id);
            if let Some((_, existing)) = groups.iter_mut().find(|(k, _)| *k == spec_key) {
                existing.push(batch);
            } else {
                groups.push((spec_key, vec![batch]));
            }
        }
        let (bytes, rows) = (
            Metrics::distribution(METRICS, "data_file_bytes"),
            Metrics::distribution(METRICS, "data_file_rows"),
        );
        for ((schema_id, partition_spec_id), spec_batches) in groups {
            let (writer, file_io) =
                self.writer_and_io(&shard.key, schema_id, partition_spec_id, ctx)?;
            let prefix = format!("{}-{}", self.write_id, uuid::Uuid::new_v4());
            let files = block_on_io(writer.write(file_io, prefix, spec_batches))??;
            for file in &files {
                bytes.update(i64::try_from(file.file_size_in_bytes()).unwrap_or(i64::MAX));
                rows.update(i64::try_from(file.record_count()).unwrap_or(i64::MAX));
            }
            Metrics::counter(METRICS, "data_files_written")
                .inc_by(i64::try_from(files.len()).unwrap_or(i64::MAX));
            writer
                .metas(files)?
                .into_iter()
                .try_for_each(|meta| ctx.emit(meta))?;
        }
        Ok(())
    }
}

fn schema_and_partition_type<'a>(
    table: &str,
    metadata: &'a TableMetadata,
    schema_id: i32,
    partition_spec_id: i32,
) -> beam::Result<(&'a Arc<TableSchema>, StructType)> {
    let schema = metadata.schema_by_id(schema_id).ok_or_else(|| {
        beam::Error::msg(format!(
            "The table '{table}' has no schema with id {schema_id}"
        ))
    })?;
    let spec = metadata
        .partition_spec_by_id(partition_spec_id)
        .ok_or_else(|| {
            beam::Error::msg(format!(
                "The table '{table}' has no partition spec with id {partition_spec_id}"
            ))
        })?;
    let partition_type = spec.partition_type(schema)?;
    Ok((schema, partition_type))
}

/// One data file of a table, as the Avro `data_file` struct of an Iceberg manifest entry.
#[derive(Clone, Debug, PartialEq, Eq, BeamRow)]
pub struct DataFileMeta {
    pub table: String,
    pub schema_id: i32,
    pub partition_spec_id: i32,
    pub data_file: Bytes,
}

impl DataFileMeta {
    /// The meta of `file`, written under `schema_id` and `partition_spec_id` of `metadata`.
    ///
    /// # Errors
    ///
    /// Fails if `metadata` lacks `schema_id` or `partition_spec_id`, or if the file does not
    /// encode.
    pub fn for_spec(
        table: &str,
        file: DataFile,
        metadata: &TableMetadata,
        schema_id: i32,
        partition_spec_id: i32,
    ) -> beam::Result<Self> {
        let (_, partition_type) =
            schema_and_partition_type(table, metadata, schema_id, partition_spec_id)?;
        let mut bytes = Vec::new();
        write_data_files_to_avro(
            &mut bytes,
            [file],
            &partition_type,
            metadata.format_version(),
        )?;
        Ok(Self {
            table: table.to_string(),
            schema_id,
            partition_spec_id,
            data_file: Bytes::from(bytes),
        })
    }

    /// Decodes the data file under the `schema_id` and `partition_spec_id` of this meta.
    ///
    /// # Errors
    ///
    /// Fails if `metadata` lacks the schema or the partition spec, or if the bytes do not hold
    /// one file.
    pub fn data_file(&self, metadata: &TableMetadata) -> beam::Result<DataFile> {
        let (schema, partition_type) = schema_and_partition_type(
            &self.table,
            metadata,
            self.schema_id,
            self.partition_spec_id,
        )?;
        let files = read_data_files_from_avro(
            &mut self.data_file.as_ref(),
            schema,
            self.partition_spec_id,
            &partition_type,
            metadata.format_version(),
        )?;
        match <[DataFile; 1]>::try_from(files) {
            Ok([file]) => Ok(file),
            Err(files) => Err(beam::Error::msg(format!(
                "A data file meta of '{}' holds {} files, not 1",
                self.table,
                files.len()
            ))),
        }
    }
}
