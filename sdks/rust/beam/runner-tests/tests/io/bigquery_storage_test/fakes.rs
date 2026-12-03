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

//! BigQuery Storage reads on PrismRunner against fake Storage Read and BigQuery clients.
//! No test calls Google Cloud; `bigquery_storage_it` reads real tables.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use beam::io::arrow::arrow_array::{ArrayRef, Int64Array, RecordBatch, TimestampMicrosecondArray};
use beam::io::arrow::arrow_ipc::CompressionType;
use beam::io::arrow::arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use beam::io::arrow::arrow_schema::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use beam::io::gcp::bigquery::schema::beam_schema;
use beam::io::gcp::bigquery::{ReadOptions, ReadRows};
use beam::metrics::MetricResults;
use beam::pipeline::Pipeline;
use beam::schema::Row;
use beam_fluent::prelude::PCollectionExt;
use beam_runner_prism::PrismRunner;
use google_cloud_bigquery::client::Read as StorageReadClient;
use google_cloud_bigquery::model::arrow_serialization_options::CompressionCodec;
use google_cloud_bigquery::model::stream_stats::Progress;
use google_cloud_bigquery::model::{
    ArrowRecordBatch, ArrowSchema as SessionSchema, CreateReadSessionRequest, ReadRowsRequest,
    ReadRowsResponse, ReadSession, ReadStream, SplitReadStreamRequest, SplitReadStreamResponse,
    StreamStats,
};
use google_cloud_bigquery_v2 as bigquery_v2;
use google_cloud_bigquery_v2::client::{DatasetService, JobService, TableService};
use google_cloud_bigquery_v2::model::{
    Dataset, DeleteDatasetRequest, DeleteTableRequest, GetDatasetRequest, InsertDatasetRequest,
    InsertJobRequest, Job, JobConfigurationQuery, JobReference, JobStatistics, JobStatistics2,
    JobStatus, TableFieldSchema, TableReference, TableSchema,
};
use google_cloud_gax::error::Error;
use google_cloud_gax::error::rpc::{Code, Status};
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::response::Response;
use google_cloud_gax::streaming::ResponseStream;
use tokio::sync::{Notify, mpsc};

/// Rows in each response of the fake.
pub(super) const BATCH_ROWS: i64 = 4;

pub(super) fn arrow_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "civil",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
    ]))
}

/// The schema message, as the session holds it: what a stream writer writes first.
fn ipc_schema() -> Vec<u8> {
    StreamWriter::try_new(Vec::new(), &arrow_schema())
        .unwrap()
        .get_ref()
        .clone()
}

/// A record batch message, with its buffers compressed with `codec` as the session asked.
fn ipc_batch(ids: &[i64], codec: Option<CompressionType>) -> Vec<u8> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(TimestampMicrosecondArray::from(
            ids.iter().map(|id| id * 1_000_000).collect::<Vec<_>>(),
        )),
    ];
    let batch = RecordBatch::try_new(arrow_schema(), columns).unwrap();
    let options = IpcWriteOptions::default()
        .try_with_compression(codec)
        .unwrap();
    let mut writer =
        StreamWriter::try_new_with_options(Vec::new(), &arrow_schema(), options).unwrap();
    let schema_len = writer.get_ref().len();
    writer.write(&batch).unwrap();
    writer.get_ref()[schema_len..].to_vec()
}

/// A Storage Read service with one stream for each entry of `rows`. The first `ReadRows`
/// call on a stream in `fail_once` fails after its first response. A read of the `stall`
/// stream stops after its first response until the stream is split, so the runner asks for a
/// split. `SplitReadStream` splits a stream into `<stream>/p` and `<stream>/r`.
#[derive(Debug, Default)]
pub(super) struct FakeRead {
    streams: Mutex<HashMap<String, Vec<i64>>>,
    session_streams: usize,
    estimated_rows: usize,
    fail_once: Mutex<Vec<String>>,
    stall: Option<String>,
    split_done: Arc<Notify>,
    pub(super) sessions: Mutex<Vec<CreateReadSessionRequest>>,
    /// The buffer compression of the last session.
    pub(super) codec: Mutex<Option<CompressionType>>,
    pub(super) reads: Mutex<Vec<(String, i64)>>,
    pub(super) splits: Mutex<Vec<(String, f64)>>,
}

impl FakeRead {
    pub(super) fn new(rows: Vec<Vec<i64>>, fail_once: &[&str]) -> Arc<Self> {
        Arc::new(Self::with_rows(rows, fail_once, None))
    }

    pub(super) fn with_rows(
        rows: Vec<Vec<i64>>,
        fail_once: &[&str],
        stall: Option<String>,
    ) -> Self {
        Self {
            session_streams: rows.len(),
            estimated_rows: rows.iter().map(Vec::len).sum(),
            streams: Mutex::new(
                rows.into_iter()
                    .enumerate()
                    .map(|(i, rows)| (Self::stream_name(i), rows))
                    .collect(),
            ),
            fail_once: Mutex::new(fail_once.iter().map(|s| s.to_string()).collect()),
            stall,
            ..Self::default()
        }
    }

    pub(super) fn stream_name(index: usize) -> String {
        format!("projects/p/locations/us/sessions/s/streams/{index}")
    }
}

impl google_cloud_bigquery::stub::Read for FakeRead {
    async fn create_read_session(
        &self,
        req: CreateReadSessionRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<ReadSession>> {
        let codec = req
            .read_session
            .as_ref()
            .and_then(|s| s.read_options.as_ref())
            .and_then(|o| o.arrow_serialization_options())
            .and_then(|o| match o.buffer_compression {
                CompressionCodec::Lz4Frame => Some(CompressionType::LZ4_FRAME),
                CompressionCodec::Zstd => Some(CompressionType::ZSTD),
                _ => None,
            });
        *self.codec.lock().unwrap() = codec;
        self.sessions.lock().unwrap().push(req);
        let streams = (0..self.session_streams)
            .map(|i| ReadStream::new().set_name(Self::stream_name(i)))
            .collect::<Vec<_>>();
        Ok(Response::from(
            ReadSession::new()
                .set_estimated_row_count(self.estimated_rows as i64)
                .set_estimated_total_bytes_scanned(self.estimated_rows as i64 * 16)
                .set_streams(streams)
                .set_arrow_schema(SessionSchema::new().set_serialized_schema(ipc_schema())),
        ))
    }

    async fn read_rows(
        &self,
        req: ReadRowsRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<ResponseStream<ReadRowsResponse>> {
        self.reads
            .lock()
            .unwrap()
            .push((req.read_stream.clone(), req.offset));
        let rows = self.streams.lock().unwrap()[&req.read_stream].clone();
        let codec = *self.codec.lock().unwrap();
        let fail = {
            let mut fail_once = self.fail_once.lock().unwrap();
            let found = fail_once.iter().position(|s| *s == req.read_stream);
            found.map(|i| fail_once.remove(i)).is_some()
        };
        let start = usize::try_from(req.offset).unwrap();
        let (sender, receiver) = mpsc::channel(rows.len() + 2);
        if start > rows.len() {
            let status = Status::default()
                .set_code(Code::OutOfRange)
                .set_message("past the end");
            sender.try_send(Err(Error::service(status))).unwrap();
            return Ok(ResponseStream::from(receiver));
        }
        let chunks: Vec<Vec<i64>> = rows[start..]
            .chunks(BATCH_ROWS as usize)
            .map(<[i64]>::to_vec)
            .collect();
        if self.stall.as_deref() == Some(req.read_stream.as_str()) {
            let split_done = Arc::clone(&self.split_done);
            let total = rows.len();
            tokio::spawn(async move {
                let mut read = start;
                for (n, chunk) in chunks.into_iter().enumerate() {
                    if n == 1 {
                        let _ =
                            tokio::time::timeout(Duration::from_secs(20), split_done.notified())
                                .await;
                    }
                    read += chunk.len();
                    if sender
                        .send(Ok(response(&chunk, read, total, codec)))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            });
            return Ok(ResponseStream::from(receiver));
        }
        let mut read = start;
        for (n, chunk) in chunks.iter().map(Vec::as_slice).enumerate() {
            read += chunk.len();
            sender
                .try_send(Ok(response(chunk, read, rows.len(), codec)))
                .unwrap();
            if fail && n == 0 {
                let status = Status::default()
                    .set_code(Code::Unavailable)
                    .set_message("connection reset");
                sender.try_send(Err(Error::service(status))).unwrap();
                break;
            }
        }
        Ok(ResponseStream::from(receiver))
    }

    async fn split_read_stream(
        &self,
        req: SplitReadStreamRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<SplitReadStreamResponse>> {
        self.splits
            .lock()
            .unwrap()
            .push((req.name.clone(), req.fraction));
        let mut streams = self.streams.lock().unwrap();
        let rows = streams[&req.name].clone();
        let at = (rows.len() as f64 * req.fraction).ceil() as usize;
        if at == 0 || at >= rows.len() {
            return Ok(Response::from(SplitReadStreamResponse::new()));
        }
        let (primary, remainder) = (format!("{}/p", req.name), format!("{}/r", req.name));
        streams.insert(primary.clone(), rows[..at].to_vec());
        streams.insert(remainder.clone(), rows[at..].to_vec());
        self.split_done.notify_waiters();
        Ok(Response::from(
            SplitReadStreamResponse::new()
                .set_primary_stream(ReadStream::new().set_name(primary))
                .set_remainder_stream(ReadStream::new().set_name(remainder)),
        ))
    }
}

fn response(
    chunk: &[i64],
    read: usize,
    total: usize,
    codec: Option<CompressionType>,
) -> ReadRowsResponse {
    ReadRowsResponse::new()
        .set_row_count(chunk.len() as i64)
        .set_arrow_record_batch(
            ArrowRecordBatch::new().set_serialized_record_batch(ipc_batch(chunk, codec)),
        )
        .set_stats(
            StreamStats::new()
                .set_progress(Progress::new().set_at_response_end(read as f64 / total as f64)),
        )
}

pub(super) fn client(fake: &Arc<FakeRead>) -> StorageReadClient {
    StorageReadClient::from_stub::<FakeRead>(Arc::clone(fake))
}

pub(super) async fn read_all(fake: &Arc<FakeRead>, options: ReadOptions) -> Vec<Row> {
    let schema = beam_schema(&arrow_schema()).unwrap();
    run_read(
        Pipeline::new(),
        ReadRows::new(options)
            .with_schema(schema)
            .with_client(client(fake)),
    )
    .await
}

pub(super) async fn run_read_with_metrics(
    p: Pipeline,
    read: ReadRows,
) -> (Vec<Row>, MetricResults) {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&captured);
    p.apply("Read", read).inspect("Capture", move |row: &Row| {
        sink.lock().unwrap().push(row.clone());
    });
    let result = p
        .run_with_runner(&PrismRunner::new())
        .await
        .expect("read pipeline succeeds");
    let metrics = result.metrics().expect("prism reports metrics").clone();
    (captured.lock().unwrap().clone(), metrics)
}

pub(super) async fn run_read(p: Pipeline, read: ReadRows) -> Vec<Row> {
    run_read_with_metrics(p, read).await.0
}

pub(super) fn ids(rows: &[Row]) -> Vec<i64> {
    let mut ids: Vec<i64> = rows
        .iter()
        .map(|r| r.get_i64("id").unwrap().unwrap())
        .collect();
    ids.sort_unstable();
    ids
}

/// A BigQuery service for query reads: jobs, datasets and tables. It records each request. A
/// dry-run job returns the schema of [`arrow_schema`] and reads one table in `source_location`.
/// Other jobs are done at once.
#[derive(Debug, Default)]
pub(super) struct FakeBigQuery {
    source_location: String,
    pub(super) jobs: Mutex<Vec<Job>>,
    pub(super) datasets: Mutex<Vec<Dataset>>,
    pub(super) deleted_datasets: Mutex<Vec<DeleteDatasetRequest>>,
    pub(super) deleted_tables: Mutex<Vec<DeleteTableRequest>>,
}

impl FakeBigQuery {
    pub(super) fn new(source_location: &str) -> Arc<Self> {
        Arc::new(Self {
            source_location: source_location.to_string(),
            ..Self::default()
        })
    }

    pub(super) fn dry_runs(&self) -> Vec<Job> {
        let jobs = self.jobs.lock().unwrap();
        jobs.iter().filter(|job| is_dry_run(job)).cloned().collect()
    }

    /// The configuration of the one query job that is not a dry run.
    pub(super) fn query_job(&self) -> (JobReference, JobConfigurationQuery) {
        let jobs = self.jobs.lock().unwrap();
        let [job] = jobs
            .iter()
            .filter(|job| !is_dry_run(job))
            .collect::<Vec<_>>()[..]
        else {
            panic!("not one query job: {jobs:?}");
        };
        let config = job.configuration.clone().unwrap().query.unwrap();
        (job.job_reference.clone().unwrap(), config)
    }
}

fn is_dry_run(job: &Job) -> bool {
    job.configuration
        .as_ref()
        .and_then(|c| c.dry_run)
        .unwrap_or(false)
}

impl bigquery_v2::stub::JobService for FakeBigQuery {
    async fn insert_job(
        &self,
        req: InsertJobRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<Job>> {
        let job = req.job.unwrap();
        self.jobs.lock().unwrap().push(job.clone());
        let source = TableReference::new()
            .set_project_id("src-proj")
            .set_dataset_id("src_ds")
            .set_table_id("src_tbl");
        if !is_dry_run(&job) {
            let incomplete = TableReference::new()
                .set_project_id("src-proj")
                .set_dataset_id("src_ds");
            return Ok(Response::from(
                job.set_status(JobStatus::new().set_state("DONE"))
                    .set_statistics(JobStatistics::new().set_query(
                        JobStatistics2::new().set_referenced_tables([source, incomplete]),
                    )),
            ));
        }
        let schema = TableSchema::new().set_fields([
            TableFieldSchema::new()
                .set_name("id")
                .set_type("INTEGER")
                .set_mode("REQUIRED"),
            TableFieldSchema::new()
                .set_name("civil")
                .set_type("DATETIME")
                .set_mode("NULLABLE"),
        ]);
        Ok(Response::from(
            job.set_statistics(
                JobStatistics::new().set_query(
                    JobStatistics2::new()
                        .set_schema(schema)
                        .set_referenced_tables([source]),
                ),
            ),
        ))
    }
}

impl bigquery_v2::stub::DatasetService for FakeBigQuery {
    async fn get_dataset(
        &self,
        req: GetDatasetRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<Dataset>> {
        assert_eq!(
            (req.project_id.as_str(), req.dataset_id.as_str()),
            ("src-proj", "src_ds")
        );
        Ok(Response::from(
            Dataset::new().set_location(&self.source_location),
        ))
    }

    async fn insert_dataset(
        &self,
        req: InsertDatasetRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<Dataset>> {
        let dataset = req.dataset.unwrap();
        self.datasets.lock().unwrap().push(dataset.clone());
        Ok(Response::from(dataset))
    }

    async fn delete_dataset(
        &self,
        req: DeleteDatasetRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<()>> {
        self.deleted_datasets.lock().unwrap().push(req);
        Ok(Response::from(()))
    }
}

impl bigquery_v2::stub::TableService for FakeBigQuery {
    async fn delete_table(
        &self,
        req: DeleteTableRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<()>> {
        self.deleted_tables.lock().unwrap().push(req);
        Ok(Response::from(()))
    }
}

pub(super) fn query_read(
    fake_read: &Arc<FakeRead>,
    fake: &Arc<FakeBigQuery>,
    options: ReadOptions,
) -> ReadRows {
    ReadRows::new(options)
        .with_client(client(fake_read))
        .with_query_clients(
            JobService::from_stub::<FakeBigQuery>(Arc::clone(fake)),
            DatasetService::from_stub::<FakeBigQuery>(Arc::clone(fake)),
            TableService::from_stub::<FakeBigQuery>(Arc::clone(fake)),
        )
}
