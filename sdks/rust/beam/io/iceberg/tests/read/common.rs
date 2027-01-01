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

//! A table of the memory catalog with committed data files, for the read tests.

use std::collections::HashMap;
use std::fs::{self, File};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use beam::coders::{DefaultCoder, PaneInfo, RowCoder, WindowedHeader};
use beam::internals::{BundleHandler, ElementSink, HandlerContext, PipelineInternals, TransformFn};
use beam::pipeline::{
    Pipeline, URN_SDF_PAIR_WITH_RESTRICTION, URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS,
    URN_SDF_SPLIT_AND_SIZE_RESTRICTIONS,
};
use beam::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema};
use beam_io_arrow::arrow_array::cast::AsArray;
use beam_io_arrow::arrow_array::types::Int64Type;
use beam_io_arrow::arrow_array::{Int64Array, RecordBatch, StringArray};
use beam_io_arrow::arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use beam_io_arrow::{FieldSelection, SchemaRowCodec};
use beam_io_iceberg::catalog::file_io;
use beam_io_iceberg::read::plan::plan_tasks;
use beam_io_iceberg::read::reader::read_task;
use beam_io_iceberg::storage::FileSystemStorageFactory;
use beam_io_iceberg::write::commit::{Commit, commit};
use beam_io_iceberg::write::encode::Encoder;
use beam_io_iceberg::write::files::TableWriter;
use beam_io_iceberg::write::table::{TableInfo, prepare};
use beam_io_iceberg::{Catalog, ReadOptions, WriteOptions};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, MAIN_BRANCH, ManifestListWriter,
    ManifestWriterBuilder, Operation, Snapshot, Struct, Summary,
};
use iceberg::{Catalog as _, CatalogBuilder};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use tempfile::TempDir;
use uuid::Uuid;

pub(crate) const TABLE: &str = "ns.events";

/// Field IDs of Iceberg positional delete files.
const POS_DELETE_FILE_PATH_ID: &str = "2147483546";
const POS_DELETE_POS_ID: &str = "2147483545";

/// `{id: INT64, name: STRING, score: DOUBLE}`.
pub(crate) fn schema() -> Arc<Schema> {
    Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::new("name", FieldType::string()),
            Field::new("score", FieldType::double()),
        ])
        .expect("valid schema"),
    )
}

/// A table of the memory catalog on a temp warehouse.
pub(crate) struct Fixture {
    _warehouse: TempDir,
    pub(crate) catalog: MemoryCatalog,
    info: TableInfo,
}

impl Fixture {
    pub(crate) async fn new() -> Self {
        Self::with_properties([]).await
    }

    pub(crate) async fn with_properties(
        properties: impl IntoIterator<Item = (&'static str, &'static str)>,
    ) -> Self {
        let options = properties.into_iter().fold(
            WriteOptions::new(Catalog::rest("http://unused"), TABLE),
            |opts, (key, value)| opts.with_table_property(key, value),
        );
        Self::with_options(options).await
    }

    pub(crate) async fn with_options(options: WriteOptions) -> Self {
        let warehouse = TempDir::new().expect("a temp dir");
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(FileSystemStorageFactory))
            .load(
                "test",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    format!("file://{}", warehouse.path().display()),
                )]),
            )
            .await
            .expect("a memory catalog");
        let info = prepare(&catalog, &options, &schema())
            .await
            .expect("the table is created");
        Self {
            _warehouse: warehouse,
            catalog,
            info,
        }
    }

    pub(crate) fn into_client(self) -> (TempDir, Arc<dyn iceberg::Catalog>) {
        (self._warehouse, Arc::new(self.catalog))
    }

    pub(crate) fn warehouse_path(&self) -> &Path {
        self._warehouse.path()
    }

    /// Writes the rows with the ids `ids` to one data file, commits it, and returns the id of
    /// the new snapshot.
    pub(crate) async fn append(&self, ids: Range<i64>) -> i64 {
        let (snapshot_id, _) = self.append_batches([ids]).await;
        snapshot_id
    }

    /// Writes one batch for each range in `ranges` to data files, commits them, and returns
    /// `(snapshot_id, data_files)`.
    pub(crate) async fn append_batches(
        &self,
        ranges: impl IntoIterator<Item = Range<i64>>,
    ) -> (i64, Vec<DataFile>) {
        let prefix = format!("test-{}", Uuid::new_v4());
        let schema = schema();
        let writer = TableWriter::new(&self.info, None).expect("a writer");
        let encoder = Encoder::new(
            Arc::clone(&schema),
            &FieldSelection::All,
            writer.metadata().current_schema(),
        )
        .expect("an encoder");
        let codec = SchemaRowCodec::new(Arc::clone(&schema));
        let batches: Vec<_> = ranges
            .into_iter()
            .map(|ids| {
                let rows: Vec<RowElement> = ids
                    .map(|id| {
                        let values = vec![
                            Some(FieldValue::Int64(id)),
                            Some(FieldValue::String(format!("name-{id}"))),
                            Some(FieldValue::Double(id as f64)),
                        ];
                        RowElement::Row(Row::new(Arc::clone(&schema), values).expect("a row"))
                    })
                    .collect();
                let (_, batch) = encoder
                    .encode(&codec, &rows)
                    .expect("the rows encode")
                    .batch
                    .expect("a batch");
                batch
            })
            .collect();
        let files = writer
            .write(file_io([]), prefix, batches)
            .await
            .expect("the file is written");
        let ident = options().table_ident().expect("a table name");
        let snapshot_id = match commit(
            &self.catalog,
            &ident,
            files.clone(),
            &vec![writer.partition_spec_id(); files.len()],
        )
        .await
        .expect("a commit")
        {
            Commit::New(committed) => committed.snapshot.snapshot_id(),
            Commit::Found(_) => panic!("a new snapshot"),
        };
        (snapshot_id, files)
    }

    /// Writes a Parquet position delete file for `(data_file_path, pos)` entries and returns
    /// its `DataFile` metadata.
    pub(crate) fn write_position_deletes(&self, entries: &[(&str, i64)]) -> DataFile {
        let delete_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("file_path", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POS_DELETE_FILE_PATH_ID.to_string(),
            )])),
            ArrowField::new("pos", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POS_DELETE_POS_ID.to_string(),
            )])),
        ]));
        let paths: Vec<&str> = entries.iter().map(|(path, _)| *path).collect();
        let positions: Vec<i64> = entries.iter().map(|(_, pos)| *pos).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&delete_schema),
            vec![
                Arc::new(StringArray::from(paths)),
                Arc::new(Int64Array::from(positions)),
            ],
        )
        .expect("a position delete batch");
        let local_path = self
            .warehouse_path()
            .join(format!("pos-delete-{}.parquet", Uuid::new_v4()));
        write_parquet(&local_path, delete_schema, &batch);
        let size = fs::metadata(&local_path)
            .expect("delete file metadata")
            .len();
        DataFileBuilder::default()
            .partition_spec_id(0)
            .content(DataContentType::PositionDeletes)
            .file_path(format!("file://{}", local_path.display()))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(size)
            .record_count(entries.len() as u64)
            .partition(Struct::empty())
            .build()
            .expect("a position delete data file")
    }

    /// Writes a Parquet equality delete file on `id` (field id 1) and returns its `DataFile`.
    pub(crate) fn write_id_equality_deletes(&self, ids: &[i64]) -> DataFile {
        let delete_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&delete_schema),
            vec![Arc::new(Int64Array::from(ids.to_vec()))],
        )
        .expect("an equality delete batch");
        let local_path = self
            .warehouse_path()
            .join(format!("eq-delete-id-{}.parquet", Uuid::new_v4()));
        write_parquet(&local_path, delete_schema, &batch);
        let size = fs::metadata(&local_path)
            .expect("delete file metadata")
            .len();
        DataFileBuilder::default()
            .partition_spec_id(0)
            .content(DataContentType::EqualityDeletes)
            .file_path(format!("file://{}", local_path.display()))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(size)
            .record_count(ids.len() as u64)
            .equality_ids(Some(vec![1]))
            .partition(Struct::empty())
            .build()
            .expect("an equality delete data file")
    }

    /// Writes a Parquet equality delete file on `(id, name)` (field ids 1 and 2) and returns
    /// its `DataFile`.
    pub(crate) fn write_id_name_equality_deletes(&self, pairs: &[(i64, &str)]) -> DataFile {
        let delete_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
            ArrowField::new("name", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2".to_string(),
            )])),
        ]));
        let ids: Vec<i64> = pairs.iter().map(|(id, _)| *id).collect();
        let names: Vec<&str> = pairs.iter().map(|(_, name)| *name).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&delete_schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .expect("a composite equality delete batch");
        let local_path = self
            .warehouse_path()
            .join(format!("eq-delete-pair-{}.parquet", Uuid::new_v4()));
        write_parquet(&local_path, delete_schema, &batch);
        let size = fs::metadata(&local_path)
            .expect("delete file metadata")
            .len();
        DataFileBuilder::default()
            .partition_spec_id(0)
            .content(DataContentType::EqualityDeletes)
            .file_path(format!("file://{}", local_path.display()))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(size)
            .record_count(pairs.len() as u64)
            .equality_ids(Some(vec![1, 2]))
            .partition(Struct::empty())
            .build()
            .expect("a composite equality delete data file")
    }

    /// Commits `delete_files` in a new v2 delete manifest snapshot on top of the current
    /// snapshot, carrying forward all existing manifests, and returns the new snapshot id.
    pub(crate) async fn commit_deletes(&self, delete_files: Vec<DataFile>) -> i64 {
        let ident = options().table_ident().expect("a table name");
        let table = self.catalog.load_table(&ident).await.expect("the table");
        let metadata = table.metadata();
        let current = metadata.current_snapshot().expect("a current snapshot");
        let parent_id = current.snapshot_id();
        let next_seq = metadata.last_sequence_number() + 1;
        let snapshot_id = parent_id + 1;
        let existing = table
            .manifest_list_reader(current)
            .load()
            .await
            .expect("existing manifest list")
            .consume_entries();

        let io = table.file_io();
        let delete_manifest_path = format!(
            "file://{}/delete-manifest-{}.avro",
            self.warehouse_path().display(),
            Uuid::new_v4()
        );
        let mut manifest_writer = ManifestWriterBuilder::new(
            io.new_output(delete_manifest_path)
                .expect("manifest output"),
            Some(snapshot_id),
            Arc::clone(metadata.current_schema()),
            (**metadata.default_partition_spec()).clone(),
        )
        .build_v2_deletes();
        for file in delete_files {
            manifest_writer
                .add_file(file, next_seq)
                .expect("delete manifest entry");
        }
        let delete_manifest = manifest_writer
            .write_manifest_file()
            .await
            .expect("delete manifest file");

        let manifest_list_path = format!(
            "file://{}/snap-{snapshot_id}.avro",
            self.warehouse_path().display()
        );
        let list_output = io
            .new_output(&manifest_list_path)
            .expect("manifest list output");
        let mut list_writer = ManifestListWriter::v2(
            list_output.writer().await.expect("manifest list writer"),
            snapshot_id,
            Some(parent_id),
            next_seq,
        );
        list_writer
            .add_manifests(existing.into_iter().chain([delete_manifest]))
            .expect("manifests added");
        list_writer.close().await.expect("manifest list closed");

        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(Some(parent_id))
            .with_sequence_number(next_seq)
            .with_timestamp_ms(current.timestamp_ms() + 1)
            .with_manifest_list(manifest_list_path)
            .with_summary(Summary {
                operation: Operation::Delete,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(metadata.current_schema_id())
            .build();
        let next_meta = metadata
            .clone()
            .into_builder(table.metadata_location().map(str::to_string))
            .set_branch_snapshot(snapshot, MAIN_BRANCH)
            .expect("snapshot added")
            .build()
            .expect("metadata built")
            .metadata;
        let meta_path = self
            .warehouse_path()
            .join(format!("{next_seq:05}-{}.metadata.json", Uuid::new_v4()));
        fs::write(
            &meta_path,
            serde_json::to_vec(&next_meta).expect("metadata json"),
        )
        .expect("metadata written");
        self.catalog
            .drop_table(&ident)
            .await
            .expect("table dropped");
        self.catalog
            .register_table(&ident, format!("file://{}", meta_path.display()))
            .await
            .expect("table registered");
        snapshot_id
    }

    /// The batches that `options` read, with `columns` as the column selection.
    pub(crate) async fn read(
        &self,
        options: &ReadOptions,
        columns: &FieldSelection,
    ) -> beam::Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        for task in plan_tasks(&self.catalog, options, columns).await? {
            batches.extend(read_task(&file_io([]), &task, 1024).await?);
        }
        Ok(batches)
    }
}

fn write_parquet(path: &Path, schema: Arc<ArrowSchema>, batch: &RecordBatch) {
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let file = File::create(path).expect("parquet file created");
    let mut writer = ArrowWriter::try_new(file, schema, Some(props)).expect("parquet writer");
    writer.write(batch).expect("parquet batch written");
    writer.close().expect("parquet file closed");
}

/// Collects emitted raw bytes of one handler stage.
#[derive(Default)]
struct OutputCollector {
    elements: Vec<Vec<u8>>,
}

impl ElementSink for OutputCollector {
    fn push(&mut self, element: Vec<u8>) -> Result<(), String> {
        self.elements.push(element);
        Ok(())
    }

    fn push_windowed(&mut self, _header: &WindowedHeader, element: Vec<u8>) -> Result<(), String> {
        self.elements.push(element);
        Ok(())
    }

    fn push_tagged(&mut self, _tag: &str, element: Vec<u8>) -> Result<(), String> {
        self.elements.push(element);
        Ok(())
    }

    fn push_tagged_windowed(
        &mut self,
        _tag: &str,
        _header: &WindowedHeader,
        element: Vec<u8>,
    ) -> Result<(), String> {
        self.elements.push(element);
        Ok(())
    }
}

fn run_bundle(mut instance: Box<dyn BundleHandler>, inputs: &[Vec<u8>]) -> Vec<Vec<u8>> {
    instance.setup().expect("setup");
    instance.start_bundle().expect("start_bundle");
    let mut out = OutputCollector::default();
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    for bytes in inputs {
        let mut ctx = HandlerContext::new(&mut out).with_header(&header);
        instance.process(bytes, &mut ctx).expect("process");
    }
    let mut finish_ctx = HandlerContext::new(&mut out).with_header(&header);
    instance
        .finish_bundle(&mut finish_ctx)
        .expect("finish_bundle");
    instance.teardown().expect("teardown");
    out.elements
}

fn run_handler(handler: &TransformFn, inputs: &[Vec<u8>]) -> Vec<Vec<u8>> {
    run_bundle(handler.instantiate(), inputs)
}

fn run_sdf_stage(handler: &TransformFn, stage_urn: &str, inputs: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let stage = handler
        .stage_handler(stage_urn)
        .expect("read step is a SplittableDoFn");
    run_bundle(stage.instantiate(), inputs)
}

/// Runs `PlanTasks` and the `ReadTasks` SDF stages of `pipeline` under `scope`, returning
/// the raw encoded output elements.
pub(crate) fn run_read_pipeline(pipeline: &Pipeline, scope: &str) -> Vec<Vec<u8>> {
    let handlers = pipeline.transform_handlers();
    let plan = handlers
        .get(&format!("{scope}/PlanTasks"))
        .expect("PlanTasks handler");
    let read = handlers
        .get(&format!("{scope}/ReadTasks"))
        .expect("ReadTasks handler");
    let impulse = Vec::<u8>::new().encode().expect("impulse encodes");
    let tasks = run_handler(plan, &[impulse]);
    let paired = run_sdf_stage(read, URN_SDF_PAIR_WITH_RESTRICTION, &tasks);
    let split = run_sdf_stage(read, URN_SDF_SPLIT_AND_SIZE_RESTRICTIONS, &paired);
    run_sdf_stage(read, URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS, &split)
}

/// Decodes raw row bytes of a `ReadRows` pipeline into [`Row`]s using `schema`.
pub(crate) fn decode_rows(schema: &Arc<Schema>, raw: &[Vec<u8>]) -> Vec<Row> {
    raw.iter()
        .map(|bytes| RowCoder::decode_row(schema, &mut bytes.as_slice()).expect("a row"))
        .collect()
}

/// Extracts all `id` values from `batches` assuming column 0 is `Int64`.
pub(crate) fn batch_ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .copied()
        })
        .collect()
}

/// Read options for the table of [`Fixture`].
pub(crate) fn options() -> ReadOptions {
    ReadOptions::new(Catalog::rest("http://unused"), TABLE)
}

/// The number of rows of `batches`.
pub(crate) fn row_count(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}
