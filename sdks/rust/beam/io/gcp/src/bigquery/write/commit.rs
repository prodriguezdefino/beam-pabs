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

//! Batch stream commits through `BatchCommitWriteStreams`.
//!
//! The `google-cloud-bigquery` Write client commits one stream per call. This module calls
//! `BatchCommitWriteStreams` on the shared gRPC transport with the vendored protos.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;

use beam::coders::BeamIterable;
use beam::retry::with_throttled_retries;
use beam::transforms::{DoFn, ProcessContext};
use beam_gcp_core::grpc::{API_CLIENT, connect};
use beam_gcp_core::retry::status_name;
use google_cloud_bigquery::write::PendingWriter;
use google_cloud_bigquery::write::format::Arrow;
use google_cloud_gax::error::Error;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax_internal::grpc::Client;
use google_cloud_gax_internal::routing_parameter;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::{Extensions, GrpcMethod};

use super::client::{CALL_RETRY, transient_decision};
use crate::bigquery::METRICS;
use crate::bigquery::clients::commit_client;
use crate::bigquery::table::api_request;
use crate::runtime::block_on_async;
use beam_io_gcp_googleapis::google::cloud::bigquery::storage::v1::{
    BatchCommitWriteStreamsRequest, BatchCommitWriteStreamsResponse,
    storage_error::StorageErrorCode,
};

const ENDPOINT: &str = "https://bigquerystorage.googleapis.com";
const SERVICE: &str = "google.cloud.bigquery.storage.v1.BigQueryWrite";
const METHOD: &str = "BatchCommitWriteStreams";
const PATH: &str = "/google.cloud.bigquery.storage.v1.BigQueryWrite/BatchCommitWriteStreams";

/// Maximum streams in one `BatchCommitWriteStreams` call.
pub const MAX_STREAMS_PER_COMMIT: usize = 10_000;

/// Finalizes a pending write stream, verifies that its finalized row count matches `written`,
/// and returns `(table, write_stream)` ready for [`CommitFn`].
pub(super) fn finalize_stream(
    stream: &Arc<PendingWriter<Arrow>>,
    written: i64,
    table: &str,
) -> beam::Result<(String, String)> {
    let stream_handle = Arc::clone(stream);
    let finalizes = api_request(table, "FinalizeWriteStream");
    let finalized = block_on_async(async move {
        with_throttled_retries(CALL_RETRY, METRICS, transient_decision, || {
            finalizes.time(stream_handle.finalize(), status_name)
        })
        .await
        .map_err(io::Error::other)
    })
    .map_err(|e| beam::Error::from(e).context("Cannot finalize a pending stream"))?;
    if finalized.row_count != written {
        return Err(beam::Error::msg(format!(
            "The pending stream has {} rows after finalize, but the bundle wrote {written}",
            finalized.row_count
        )));
    }
    Ok((table.to_string(), stream.write_stream().to_string()))
}

/// Commits `streams` of `table` with the commit client of the process. Call this on the client
/// runtime only.
pub(super) async fn commit_streams(table: &str, streams: Vec<String>) -> io::Result<()> {
    commit_client().await?.commit_streams(table, streams).await
}

/// Client for `BatchCommitWriteStreams`. Cloning shares the connection.
#[derive(Clone, Debug)]
pub struct CommitClient {
    inner: Client,
}

impl CommitClient {
    /// Connects to `endpoint`, or to the BigQuery Storage endpoint when `None`. An `http://`
    /// endpoint gets no credentials. Call this on the client runtime only.
    pub async fn connect(endpoint: Option<&str>) -> io::Result<Self> {
        let inner = connect(endpoint.unwrap_or(ENDPOINT), ENDPOINT, 1).await?;
        Ok(Self { inner })
    }

    /// Commits `streams` of `table` (`projects/{p}/datasets/{d}/tables/{t}`).
    ///
    /// A commit of up to 10,000 streams ([`MAX_STREAMS_PER_COMMIT`]) runs in one atomic call. A
    /// commit above 10,000 streams runs in chunks of 10,000 and is not atomic. Streams that an
    /// earlier call committed count as committed. Call this on the client runtime only.
    pub async fn commit_streams(&self, table: &str, mut streams: Vec<String>) -> io::Result<()> {
        // A retry can read the streams in another order. Sorted streams give the same chunks.
        streams.sort_unstable();
        streams.dedup();
        let routing = routing_parameter::format(&[Some(("parent", table))]);
        let mut streams = streams.into_iter();
        loop {
            // BigQuery takes at most 10,000 streams in one call.
            let chunk: Vec<String> = streams.by_ref().take(MAX_STREAMS_PER_COMMIT).collect();
            if chunk.is_empty() {
                return Ok(());
            }
            self.commit_batch(table, chunk, &routing).await?;
        }
    }

    /// Commits `streams` in one call. BigQuery commits nothing when one stream fails, so the
    /// streams that an earlier call committed leave the request and the rest commit again.
    async fn commit_batch(
        &self,
        table: &str,
        streams: Vec<String>,
        routing: &str,
    ) -> io::Result<()> {
        let mut request = BatchCommitWriteStreamsRequest {
            parent: table.to_string(),
            write_streams: streams,
        };
        let commits = api_request(table, METHOD);
        loop {
            let response = with_throttled_retries(CALL_RETRY, METRICS, transient_decision, || {
                commits.time(self.call(&request, routing), status_name)
            })
            .await
            .map_err(io::Error::other)?;
            let stream_errors = match response {
                BatchCommitWriteStreamsResponse {
                    commit_time: Some(_),
                    ..
                } => return Ok(()),
                BatchCommitWriteStreamsResponse { stream_errors, .. } => stream_errors,
            };
            let committed = stream_errors
                .iter()
                .filter(|error| error.code() == StorageErrorCode::StreamAlreadyCommitted)
                .map(|error| error.entity.as_str())
                .collect::<HashSet<_>>();
            let before = request.write_streams.len();
            request
                .write_streams
                .retain(|stream| !committed.contains(stream.as_str()));
            let progress = request.write_streams.len() < before;
            if committed.len() < stream_errors.len() || !progress {
                return Err(io::Error::other(format!(
                    "BigQuery committed no stream: {}",
                    stream_errors
                        .iter()
                        .map(|error| format!("{}: {}", error.entity, error.error_message))
                        .collect::<Vec<_>>()
                        .join("; ")
                )));
            }
            if request.write_streams.is_empty() {
                return Ok(());
            }
        }
    }

    async fn call(
        &self,
        request: &BatchCommitWriteStreamsRequest,
        routing: &str,
    ) -> Result<BatchCommitWriteStreamsResponse, Error> {
        let mut extensions = Extensions::new();
        extensions.insert(GrpcMethod::new(SERVICE, METHOD));
        // The transport takes the message of each attempt, so each retry sends a copy.
        let message = request.clone();
        self.inner
            .execute(
                extensions,
                PathAndQuery::from_static(PATH),
                message,
                RequestOptions::default(),
                &API_CLIENT,
                routing,
            )
            .await
            .map(tonic::Response::into_inner)
    }
}

/// Commits the finalized pending streams of one table: one atomic call up to 10,000 streams,
/// and chunks of 10,000 above that. A retry finds committed streams and succeeds.
#[derive(Clone)]
pub(super) struct CommitFn;

impl DoFn for CommitFn {
    type In = (String, BeamIterable<String>);
    type Out = i32;

    fn process_element(
        &mut self,
        (table, streams): (String, BeamIterable<String>),
        _ctx: &mut ProcessContext<'_, i32>,
    ) -> beam::Result {
        let streams = streams
            .try_into_iter()
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| beam::Error::msg(format!("Cannot read the streams of '{table}': {e}")))?;
        let count = streams.len();
        let parent = table.clone();
        block_on_async(async move { commit_streams(&parent, streams).await }).map_err(|e| {
            beam::Error::from(e).context(format!("Cannot commit {count} streams to '{table}'"))
        })
    }
}
