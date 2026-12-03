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

//! The last step of a write: it groups the data files of each table into panes, and adds the
//! files of each pane to the table in one snapshot.
//!
//! A pane gets a commit id from its file paths. The snapshot summary holds the id, so a retry
//! of a committed pane finds its snapshot and commits nothing.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use beam::coders::BeamIterable;
use beam::metrics::{HistogramBuckets, Lineage, Metrics};
use beam::retry::{Backoff, Decision, RetryWaits, with_retry_waits};
use beam::schema::BeamRow;
use beam::transforms::{DoFn, GroupByKey, PTransform, ProcessContext, WithKeys};
use beam::values::{AnySideInput, IsBounded, PCollection, SingletonView};
use beam::windowing::{AccumulationMode, GlobalWindows, Trigger, WindowInto};
use iceberg::spec::{DataFile, Snapshot, SnapshotRef, TableMetadata};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, TableIdent};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::files::DataFileMeta;
use super::options::WriteOptions;
use super::table::{TableInfo, TableResolver};
use crate::METRICS;
use crate::catalog::{Catalog as CatalogOptions, CatalogClient, catalog_decision, table_ident};

/// The snapshot summary property that holds the commit id of a pane.
pub const COMMIT_ID: &str = "beam.commit-id";

/// Retries for table loads and snapshot commits (5 retries, 0.25 s to 10 s).
const COMMIT_RETRY: Backoff = Backoff {
    attempts: 6,
    initial: Duration::from_millis(250),
    max: Duration::from_secs(10),
};

/// The id of the commit of a set of data files, and the commit uuid of its snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitId {
    pub id: String,
    pub uuid: Uuid,
}

/// The SHA-256 of the sorted paths of `files`. The same files give the same id in any order.
pub fn commit_id(files: &[DataFile]) -> CommitId {
    let mut paths: Vec<&str> = files.iter().map(DataFile::file_path).collect();
    paths.sort_unstable();
    let digest = paths
        .iter()
        .fold(Sha256::new(), |hasher, path| {
            hasher.chain_update(path.as_bytes()).chain_update(b"\n")
        })
        .finalize();
    let mut uuid = [0; 16];
    uuid.copy_from_slice(&digest[..16]);
    CommitId {
        id: digest.iter().map(|byte| format!("{byte:02x}")).collect(),
        uuid: uuid::Builder::from_custom_bytes(uuid).into_uuid(),
    }
}

/// The snapshot with the commit id `id`, from the current snapshot back through its parents.
/// The walk reads only the table metadata. It passes over the snapshots of other writers.
pub fn find_commit<'a>(metadata: &'a TableMetadata, id: &str) -> Option<&'a SnapshotRef> {
    std::iter::successors(metadata.current_snapshot(), |snapshot| {
        snapshot
            .parent_snapshot_id()
            .and_then(|parent| metadata.snapshot_by_id(parent))
    })
    .find(|snapshot| {
        snapshot
            .summary()
            .additional_properties
            .get(COMMIT_ID)
            .is_some_and(|found| found == id)
    })
}

/// A snapshot that [`commit`] created, and how many commit attempts it took.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Committed {
    pub snapshot: SnapshotRef,
    pub attempts: u64,
}

/// The result of [`commit`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Commit {
    /// This call made the snapshot.
    New(Committed),
    /// The table had the snapshot already: an earlier attempt made it.
    Found(SnapshotRef),
}

/// Adds `files`, written under the partition specs `spec_ids`, to the table `ident` in one
/// snapshot, unless the table has a snapshot with their commit id already.
///
/// The append does not scan the manifests for duplicate files: the commit id makes a retry
/// safe. After a failed commit, the table loads again. If the commit id is there, the commit
/// happened and its reply was lost.
///
/// # Errors
///
/// Fails if the table does not load, if the default partition spec of the table is not the
/// spec of each file, or if the commit fails and the table has no snapshot with the commit id.
pub async fn commit(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    files: Vec<DataFile>,
    spec_ids: &[i32],
) -> beam::Result<Commit> {
    let waits = RetryWaits::default();
    let result = commit_with_retry(catalog, ident, &files, spec_ids, &waits).await;
    waits.record(METRICS);
    result
}

/// Loads `ident` and retries transient or throttled catalog failures.
async fn load_table_with_retry(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    waits: &RetryWaits,
) -> iceberg::Result<Table> {
    with_retry_waits(COMMIT_RETRY, waits, catalog_decision, || {
        catalog.load_table(ident)
    })
    .await
}

/// Why one commit attempt failed.
enum CommitError {
    /// The catalog rejected the commit, and the table has no snapshot with the commit id.
    Rejected(iceberg::Error),
    /// The attempt failed in a way that a retry does not fix.
    Failed(beam::Error),
}

async fn commit_with_retry(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    files: &[DataFile],
    spec_ids: &[i32],
    waits: &RetryWaits,
) -> beam::Result<Commit> {
    let CommitId { id, uuid } = commit_id(files);
    let id = id.as_str();
    let decide = |error: &CommitError| match error {
        CommitError::Rejected(error) => catalog_decision(error),
        CommitError::Failed(_) => Decision::Stop,
    };
    let mut attempts = 0u64;
    let attempt = || {
        attempts += 1;
        let current_attempts = attempts;
        async move {
            let table = load_table_with_retry(catalog, ident, waits)
                .await
                .map_err(|error| CommitError::Failed(error.into()))?;
            if let Some(snapshot) = find_commit(table.metadata(), id) {
                return Ok(Commit::Found(Arc::clone(snapshot)));
            }
            // A file of another spec would get partition values of the wrong layout.
            let default_spec = table.metadata().default_partition_spec_id();
            if spec_ids.iter().any(|spec_id| *spec_id != default_spec) {
                return Err(CommitError::Failed(beam::Error::msg(format!(
                    "The partition spec of the Iceberg table '{ident}' changed during the \
                     write; restart the write"
                ))));
            }
            let transaction = Transaction::new(&table);
            let append = transaction
                .fast_append()
                .with_check_duplicate(false)
                .set_commit_uuid(uuid)
                .set_snapshot_properties(HashMap::from([(COMMIT_ID.to_string(), id.to_string())]))
                // Retries rebuild the transaction with the same data files.
                .add_data_files(files.iter().cloned());
            let transaction = append
                .apply(transaction)
                .map_err(|error| CommitError::Failed(error.into()))?;
            let error = match transaction.commit(catalog).await {
                Ok(committed) => {
                    return find_commit(committed.metadata(), id)
                        .map(|snapshot| {
                            Commit::New(Committed {
                                snapshot: Arc::clone(snapshot),
                                attempts: current_attempts,
                            })
                        })
                        .ok_or_else(|| {
                            CommitError::Failed(beam::Error::msg(format!(
                                "The commit to '{ident}' returned a table with no snapshot of \
                                 commit id {id}"
                            )))
                        });
                }
                Err(error) => error,
            };
            // The commit can succeed after its response is lost, so look for its snapshot.
            let table = load_table_with_retry(catalog, ident, waits)
                .await
                .map_err(|reload| {
                    CommitError::Failed(beam::Error::msg(format!(
                        "The commit to '{ident}' failed: {error}. The table did not load after \
                         it: {reload}"
                    )))
                })?;
            match find_commit(table.metadata(), id) {
                Some(snapshot) => Ok(Commit::Found(Arc::clone(snapshot))),
                None => Err(CommitError::Rejected(error)),
            }
        }
    };
    with_retry_waits(COMMIT_RETRY, waits, decide, attempt)
        .await
        .map_err(|error| match error {
            CommitError::Rejected(error) => error.into(),
            CommitError::Failed(error) => error,
        })
}

/// A snapshot that a write committed. The fields match the snapshot row of the Java SDK.
#[derive(Clone, Debug, PartialEq, Eq, BeamRow)]
pub struct SnapshotInfo {
    #[beam(rename = "sequenceNumber")]
    pub sequence_number: i64,
    #[beam(rename = "snapshotId")]
    pub snapshot_id: i64,
    #[beam(rename = "parentId")]
    pub parent_id: Option<i64>,
    #[beam(rename = "timestampMillis")]
    pub timestamp_millis: i64,
    pub operation: Option<String>,
    pub summary: Option<HashMap<String, String>>,
    #[beam(rename = "manifestListLocation")]
    pub manifest_list_location: Option<String>,
    #[beam(rename = "schemaId")]
    pub schema_id: Option<i32>,
    #[beam(rename = "tableIdentifierString")]
    pub table_identifier_string: Option<String>,
}

impl SnapshotInfo {
    /// The info of `snapshot` of the table `table`.
    pub fn new(table: &str, snapshot: &Snapshot) -> Self {
        let summary = snapshot.summary();
        Self {
            sequence_number: snapshot.sequence_number(),
            snapshot_id: snapshot.snapshot_id(),
            parent_id: snapshot.parent_snapshot_id(),
            timestamp_millis: snapshot.timestamp_ms(),
            operation: Some(summary.operation.as_str().to_string()),
            summary: Some(summary.additional_properties.clone()),
            manifest_list_location: Some(snapshot.manifest_list().to_string()),
            schema_id: snapshot.schema_id(),
            table_identifier_string: Some(table.to_string()),
        }
    }
}

/// The counts of the data files of a commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Added {
    pub files: usize,
    pub records: u64,
    pub bytes: u64,
}

impl Added {
    pub fn of(files: &[DataFile]) -> Self {
        Self {
            files: files.len(),
            records: files.iter().map(DataFile::record_count).sum(),
            bytes: files.iter().map(DataFile::file_size_in_bytes).sum(),
        }
    }
}

/// Snapshot summary keys and their `CommitReport` metric names and units.
const SUMMARY_TOTALS: &[(&str, &str, &str)] = &[
    ("total-data-files", "total-data-files", "count"),
    ("total-delete-files", "total-delete-files", "count"),
    ("total-records", "total-records", "count"),
    ("total-files-size", "total-files-size-bytes", "bytes"),
    (
        "total-position-deletes",
        "total-positional-deletes",
        "count",
    ),
    ("total-equality-deletes", "total-equality-deletes", "count"),
];

/// The `commit-report` of the REST catalog spec for `snapshot`, which added `added` in
/// `attempts` commit attempts.
pub fn commit_report(
    table: &str,
    snapshot: &Snapshot,
    added: Added,
    attempts: u64,
    duration: Duration,
) -> serde_json::Value {
    let Added {
        files,
        records,
        bytes,
    } = added;
    let summary = &snapshot.summary().additional_properties;
    let mut report = serde_json::json!({
        "report-type": "commit-report",
        "table-name": table,
        "snapshot-id": snapshot.snapshot_id(),
        "sequence-number": snapshot.sequence_number(),
        "operation": snapshot.summary().operation.as_str(),
        "metrics": {
            "attempts": { "unit": "count", "value": attempts },
            "added-data-files": { "unit": "count", "value": files },
            "added-records": { "unit": "count", "value": records },
            "added-files-size-bytes": { "unit": "bytes", "value": bytes },
            "total-duration": {
                "time-unit": "nanoseconds",
                "count": 1,
                "total-duration": u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX),
            },
        },
    });
    if let Some(metrics) = report["metrics"].as_object_mut() {
        for &(source, target, unit) in SUMMARY_TOTALS {
            if let Some(value) = summary.get(source).and_then(|raw| raw.parse::<u64>().ok()) {
                let counter = serde_json::json!({ "unit": unit, "value": value });
                metrics.insert(target.to_string(), counter);
            }
        }
    }
    report
}

/// Groups the data files of each table into panes. An unbounded input fires a pane each
/// `frequency` of processing time. A bounded input fires one pane at its end.
pub struct CommitTrigger {
    frequency: Duration,
}

impl CommitTrigger {
    pub fn new(frequency: Duration) -> Self {
        Self { frequency }
    }
}

impl PTransform<PCollection<DataFileMeta>> for CommitTrigger {
    type Output = PCollection<(String, BeamIterable<DataFileMeta>)>;

    fn expand(self, input: &PCollection<DataFileMeta>) -> Self::Output {
        let trigger = match input.is_bounded() {
            IsBounded::Bounded => Trigger::Default,
            IsBounded::Unbounded => {
                Trigger::repeatedly(Trigger::after_processing_time(self.frequency))
            }
        };
        input
            .apply(
                "KeyByTable",
                WithKeys::new(|meta: &DataFileMeta| meta.table.clone()),
            )
            .apply(
                "CommitWindow",
                WindowInto::new(GlobalWindows)
                    .with_trigger(trigger)
                    .with_accumulation_mode(AccumulationMode::Discarding),
            )
            .apply("GroupByTable", GroupByKey::new())
    }
}

enum CommitSource {
    Static {
        table: SingletonView<TableInfo>,
        ident: TableIdent,
        catalog: CatalogOptions,
        metadata: Option<Arc<TableMetadata>>,
    },
    Routed {
        tables: TableResolver,
    },
}

impl Clone for CommitSource {
    fn clone(&self) -> Self {
        match self {
            Self::Static {
                table,
                ident,
                catalog,
                ..
            } => Self::Static {
                table: table.clone(),
                ident: ident.clone(),
                catalog: catalog.clone(),
                metadata: None,
            },
            Self::Routed { tables } => Self::Routed {
                tables: tables.clone(),
            },
        }
    }
}

/// Commits the data files of each pane to the table in one snapshot, and emits a
/// [`SnapshotInfo`] for it. A retried pane emits the snapshot of its first commit.
#[derive(Clone)]
pub struct CommitFn {
    source: CommitSource,
    client: CatalogClient,
}

impl CommitFn {
    /// Creates the commit step of a static write, which reads the table metadata from `table`.
    ///
    /// # Errors
    ///
    /// Fails if the table name is not valid.
    pub fn new(
        table: SingletonView<TableInfo>,
        client: CatalogClient,
        options: &WriteOptions,
    ) -> beam::Result<Self> {
        Ok(Self {
            source: CommitSource::Static {
                table,
                ident: options.table_ident()?,
                catalog: options.catalog.clone(),
                metadata: None,
            },
            client,
        })
    }

    /// Creates the commit step of a routed write, which takes the table from the pane key.
    pub fn new_routed(tables: TableResolver, client: CatalogClient) -> Self {
        Self {
            source: CommitSource::Routed { tables },
            client,
        }
    }

    /// The identifier of `table` and the data files of `metas`, each read under the schema
    /// and partition spec that wrote it.
    fn data_files(
        &mut self,
        table: &str,
        metas: &[DataFileMeta],
        ctx: &ProcessContext<'_, SnapshotInfo>,
    ) -> beam::Result<(TableIdent, Vec<DataFile>)> {
        match &mut self.source {
            // The metas of a static write come from the metadata of the side input.
            CommitSource::Static {
                table: view,
                ident,
                metadata,
                ..
            } => {
                let metadata = match metadata {
                    Some(cached) => Arc::clone(cached),
                    None => {
                        let info = ctx.side_input(view)?;
                        let parsed: Arc<TableMetadata> =
                            Arc::new(serde_json::from_slice(&info.metadata)?);
                        *metadata = Some(Arc::clone(&parsed));
                        parsed
                    }
                };
                let files = metas
                    .iter()
                    .map(|meta| meta.data_file(&metadata))
                    .collect::<beam::Result<_>>()?;
                Ok((ident.clone(), files))
            }
            CommitSource::Routed { tables } => {
                let ident = table_ident(table)?;
                let files = metas
                    .iter()
                    .map(|meta| {
                        let metadata = tables.resolve_for_spec(
                            &ident,
                            meta.schema_id,
                            meta.partition_spec_id,
                        )?;
                        meta.data_file(&metadata)
                    })
                    .collect::<beam::Result<_>>()?;
                Ok((ident, files))
            }
        }
    }
}

impl DoFn for CommitFn {
    type In = (String, BeamIterable<DataFileMeta>);
    type Out = SnapshotInfo;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        match &self.source {
            CommitSource::Static { table, .. } => vec![table],
            CommitSource::Routed { .. } => Vec::new(),
        }
    }

    fn process_element(
        &mut self,
        (table, metas): (String, BeamIterable<DataFileMeta>),
        ctx: &mut ProcessContext<'_, SnapshotInfo>,
    ) -> beam::Result {
        let metas = metas.into_vec()?;
        if metas.is_empty() {
            return Ok(());
        }
        let (ident, files) = self.data_files(&table, &metas, ctx)?;
        let spec_ids: Vec<i32> = metas.iter().map(|meta| meta.partition_spec_id).collect();
        let client = &self.client;
        let started = Instant::now();
        let added = Added::of(&files);
        let (committed, duration) = beam::internals::block_on_io(async {
            let catalog = client.catalog().await?;
            let committed = commit(catalog.as_ref(), &ident, files, &spec_ids).await?;
            Ok::<_, beam::Error>((committed, started.elapsed()))
        })?
        .map_err(|e| e.context(format!("Cannot commit to the Iceberg table '{table}'")))?;
        // The encode step of a routed write reports its lineage.
        if let CommitSource::Static { catalog, .. } = &self.source {
            Lineage::sinks().add(METRICS, catalog.lineage_segments(&ident));
        }
        let (snapshot, report) = match committed {
            Commit::New(committed) => {
                Metrics::counter(METRICS, "snapshots_committed").inc();
                let latency = HistogramBuckets::exponential(0, 20)?;
                Metrics::histogram(METRICS, "commit_latency_ms", latency)
                    .update(duration.as_secs_f64() * 1000.0);
                let report = commit_report(
                    &table,
                    &committed.snapshot,
                    added,
                    committed.attempts,
                    duration,
                );
                (committed.snapshot, Some(report))
            }
            Commit::Found(snapshot) => {
                Metrics::counter(METRICS, "commits_found").inc();
                (snapshot, None)
            }
        };
        ctx.emit(SnapshotInfo::new(&table, &snapshot))?;
        // The report retries, so it goes after the emit and does not delay the snapshot.
        if let Some(report) = report {
            beam::internals::block_on_io(client.report_metrics(&ident, &report))?;
        }
        Ok(())
    }
}
