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

//! A driver that runs the steps of an expanded routed Iceberg write in this process, and
//! reads the tables back.

use std::collections::HashMap;
use std::sync::Arc;

use beam::coders::{BeamIterable, DefaultCoder, PaneInfo, RowCoder, ShardedKey, WindowedHeader};
use beam::destinations::routed_failure_schema;
use beam::internals::{ElementSink, HandlerContext, PipelineInternals, TransformFn};
use beam::pipeline::Pipeline;
use beam::schema::{FieldType, Row, Schema};
use beam_io_arrow::arrow_array::RecordBatch;
use beam_io_arrow::{FieldSelection, record_batch_to_rows};
use beam_io_iceberg::catalog::file_io;
use beam_io_iceberg::read::plan::plan_tasks;
use beam_io_iceberg::read::reader::read_task;
use beam_io_iceberg::storage::FileSystemStorageFactory;
use beam_io_iceberg::write::commit::SnapshotInfo;
use beam_io_iceberg::write::encode::IcebergBatch;
use beam_io_iceberg::write::files::DataFileMeta;
use beam_io_iceberg::{Catalog, ReadOptions, WriteOptions};
use iceberg::CatalogBuilder;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use tempfile::TempDir;

pub(crate) async fn memory_catalog(warehouse: &TempDir) -> Arc<MemoryCatalog> {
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
    Arc::new(catalog)
}

pub(crate) fn options(table: &str) -> WriteOptions {
    WriteOptions::new(Catalog::rest("http://unused"), table)
}

#[derive(Default)]
struct TaggedOutputs {
    main: Vec<(WindowedHeader, Vec<u8>)>,
    tagged: HashMap<String, Vec<(WindowedHeader, Vec<u8>)>>,
}

impl ElementSink for TaggedOutputs {
    fn push(&mut self, element: Vec<u8>) -> Result<(), String> {
        self.main
            .push((WindowedHeader::global(0, PaneInfo::NO_FIRING), element));
        Ok(())
    }

    fn push_windowed(&mut self, header: &WindowedHeader, element: Vec<u8>) -> Result<(), String> {
        self.main.push((header.clone(), element));
        Ok(())
    }

    fn push_tagged(&mut self, tag: &str, element: Vec<u8>) -> Result<(), String> {
        self.tagged
            .entry(tag.to_string())
            .or_default()
            .push((WindowedHeader::global(0, PaneInfo::NO_FIRING), element));
        Ok(())
    }

    fn push_tagged_windowed(
        &mut self,
        tag: &str,
        header: &WindowedHeader,
        element: Vec<u8>,
    ) -> Result<(), String> {
        self.tagged
            .entry(tag.to_string())
            .or_default()
            .push((header.clone(), element));
        Ok(())
    }
}

fn run_bundle(
    proto: &TransformFn,
    inputs: &[(WindowedHeader, Vec<u8>)],
    input_schema: Option<&Arc<Schema>>,
) -> Result<TaggedOutputs, String> {
    let mut instance = proto.instantiate();
    instance.setup()?;
    instance.start_bundle()?;
    let mut out = TaggedOutputs::default();
    for (header, bytes) in inputs {
        let mut ctx = HandlerContext::new(&mut out)
            .with_header(header)
            .with_input_schema(input_schema);
        instance.process(bytes, &mut ctx)?;
    }
    let finish_header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let mut finish_ctx = HandlerContext::new(&mut out)
        .with_header(&finish_header)
        .with_input_schema(input_schema);
    instance.finish_bundle(&mut finish_ctx)?;
    instance.teardown()?;
    Ok(out)
}

/// The outputs of the encode step: the batch of each table, and the failure rows.
pub(crate) struct Encoded {
    pub(crate) batches: Vec<(String, IcebergBatch)>,
    pub(crate) failures: Vec<Row>,
}

pub(crate) struct RunOutput {
    pub(crate) snapshots: Vec<SnapshotInfo>,
    pub(crate) failures: Vec<Row>,
    /// The panes of the commit step, to run it again.
    pub(crate) panes: Vec<(WindowedHeader, Vec<u8>)>,
}

fn handler<'a>(
    handlers: &'a HashMap<String, TransformFn>,
    scope: &str,
    step: &str,
) -> Result<&'a TransformFn, String> {
    handlers
        .get(&format!("{scope}/{step}"))
        .ok_or_else(|| format!("the write has no step {scope}/{step}"))
}

fn global(bytes: Vec<u8>) -> (WindowedHeader, Vec<u8>) {
    (WindowedHeader::global(0, PaneInfo::NO_FIRING), bytes)
}

/// Runs the encode step of the routed write under `scope` on `raw_inputs` in one bundle.
pub(crate) fn run_encode(
    pipeline: &Pipeline,
    scope: &str,
    input_schema: &Schema,
    raw_inputs: &[(WindowedHeader, Vec<u8>)],
) -> Result<Encoded, String> {
    let handlers = pipeline.transform_handlers();
    let schema = Arc::new(input_schema.clone());
    let encoded = run_bundle(
        handler(&handlers, scope, "Encode")?,
        raw_inputs,
        Some(&schema),
    )?;
    let failure_schema = Arc::new(routed_failure_schema(FieldType::row(schema)));
    let failures = encoded
        .tagged
        .get("errors")
        .into_iter()
        .flatten()
        .map(|(_, bytes)| {
            RowCoder::decode_row(&failure_schema, &mut bytes.as_slice()).expect("a failure row")
        })
        .collect();
    let batches = encoded
        .tagged
        .get("output")
        .into_iter()
        .flatten()
        .map(|(_, bytes)| <(String, IcebergBatch)>::decode(bytes).expect("a table batch"))
        .collect();
    Ok(Encoded { batches, failures })
}

/// Runs the commit step of the routed write under `scope` on `panes` in one bundle.
pub(crate) fn run_commit(
    pipeline: &Pipeline,
    scope: &str,
    panes: &[(WindowedHeader, Vec<u8>)],
) -> Result<Vec<SnapshotInfo>, String> {
    let handlers = pipeline.transform_handlers();
    Ok(
        run_bundle(handler(&handlers, scope, "Commit")?, panes, None)?
            .main
            .into_iter()
            .map(|(_, bytes)| SnapshotInfo::decode(&bytes).expect("a snapshot info"))
            .collect(),
    )
}

/// Runs the steps of the routed write under `scope` (e.g. `"Write"`) on `raw_inputs`. It
/// groups by hand where the write has a shuffle.
pub(crate) fn execute_routed_write(
    pipeline: &Pipeline,
    scope: &str,
    input_schema: &Schema,
    raw_inputs: &[(WindowedHeader, Vec<u8>)],
) -> Result<RunOutput, String> {
    let handlers = pipeline.transform_handlers();
    let Encoded { batches, failures } = run_encode(pipeline, scope, input_schema, raw_inputs)?;
    let batch_inputs: Vec<_> = batches
        .into_iter()
        .map(|batch| global(batch.encode().expect("a table batch encodes")))
        .collect();
    let sharded = run_bundle(
        handler(&handlers, scope, "AssignShard")?,
        &batch_inputs,
        None,
    )?
    .main
    .into_iter()
    .map(|(_, bytes)| <(ShardedKey<String>, IcebergBatch)>::decode(&bytes).expect("a batch"));

    let mut by_shard: Vec<(ShardedKey<String>, Vec<IcebergBatch>)> = Vec::new();
    for (key, batch) in sharded {
        if let Some((_, list)) = by_shard
            .iter_mut()
            .find(|(k, _)| k.key == key.key && k.shard_id == key.shard_id)
        {
            list.push(batch);
        } else {
            by_shard.push((key, vec![batch]));
        }
    }
    let shard_inputs: Vec<_> = by_shard
        .into_iter()
        .map(|group| global(group.encode().expect("a shard group encodes")))
        .collect();

    let metas = run_bundle(
        handler(&handlers, scope, "WriteDataFiles")?,
        &shard_inputs,
        None,
    )?
    .main
    .into_iter()
    .map(|(_, bytes)| DataFileMeta::decode(&bytes).expect("a data file meta"));
    let mut by_table: Vec<(String, Vec<DataFileMeta>)> = Vec::new();
    for meta in metas {
        if let Some((_, list)) = by_table.iter_mut().find(|(t, _)| *t == meta.table) {
            list.push(meta);
        } else {
            by_table.push((meta.table.clone(), vec![meta]));
        }
    }
    let panes: Vec<_> = by_table
        .into_iter()
        .map(|(table, list)| {
            global(
                (table, BeamIterable::from_vec(list))
                    .encode()
                    .expect("a commit pane encodes"),
            )
        })
        .collect();

    let snapshots = run_commit(pipeline, scope, &panes)?;
    Ok(RunOutput {
        snapshots,
        failures,
        panes,
    })
}

/// Reads all committed rows of `table` from `catalog`, sorted by integer `id` column 0.
pub(crate) async fn read_table_rows(
    catalog: &MemoryCatalog,
    table: &str,
    row_schema: &Arc<Schema>,
) -> Vec<Row> {
    let read_opts = ReadOptions::new(Catalog::rest("http://unused"), table);
    let tasks = plan_tasks(catalog, &read_opts, &FieldSelection::All)
        .await
        .expect("tasks plan");
    let mut batches: Vec<RecordBatch> = Vec::new();
    for task in tasks {
        batches.extend(
            read_task(&file_io([]), &task, 1024)
                .await
                .expect("task reads"),
        );
    }
    let mut rows: Vec<Row> = batches
        .iter()
        .flat_map(|batch| record_batch_to_rows(batch, row_schema).expect("batch converts"))
        .collect();
    rows.sort_by_key(|r| r.get_i64("id").expect("id field").expect("non-null id"));
    rows
}
