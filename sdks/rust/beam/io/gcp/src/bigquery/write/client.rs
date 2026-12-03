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

//! Retry policies and client helpers shared across BigQuery Storage Write streams.
//!
//! The module is public only for the open tests: they check `open_decision` against the
//! errors of a fake Write service, and no transform opens a stream without a real table.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use beam::retry::{Backoff, Decision, with_throttled_retries};
pub(super) use beam_gcp_core::retry::transient_decision;
use google_cloud_bigquery::client::Write;
use google_cloud_bigquery::error::WriterBuilderError;
use google_cloud_gax::error::rpc::Code;

use crate::bigquery::METRICS;
pub(super) use crate::bigquery::clients::{CALL_RETRY, table_client, write_client};
use crate::runtime::block_on_async;

/// Appends and the opening of a stream: 500 retries, with waits of at most 20 seconds. A new
/// table can answer `NOT_FOUND` for a while, and quota errors pass with time.
pub(super) const APPEND_RETRY: Backoff = Backoff {
    attempts: 501,
    initial: Duration::from_secs(1),
    max: Duration::from_secs(20),
};

/// Opens or reattaches to a Storage Write stream using `build`, retrying transient and
/// `NOT_FOUND` errors with [`APPEND_RETRY`].
pub(super) fn open_stream<W, F>(
    client: Option<Arc<Write>>,
    context: &str,
    build: F,
) -> beam::Result<W>
where
    W: Send,
    F: AsyncFn(&Write) -> Result<W, WriterBuilderError> + Send,
{
    block_on_async(async move {
        let client = write_client(client).await?;
        with_throttled_retries(APPEND_RETRY, METRICS, open_decision, || build(&client))
            .await
            .map_err(io::Error::other)
    })
    .map_err(|e| beam::Error::from(e).context(context))
}

/// Retries the open of a stream after a transient error or `NOT_FOUND`. A new table can
/// answer `NOT_FOUND` for a short time, which is not throttling.
pub fn open_decision(error: &WriterBuilderError) -> Decision {
    match error {
        WriterBuilderError::Rpc { source, .. } => match transient_decision(source) {
            Decision::Stop if is_not_found(error) => Decision::Backoff,
            decision => decision,
        },
        _ => Decision::Stop,
    }
}

/// Whether the open of a stream failed with `NOT_FOUND`, as for a table that is new.
pub fn is_not_found(error: &WriterBuilderError) -> bool {
    match error {
        // A gRPC error carries the code in its status and has no HTTP status.
        WriterBuilderError::Rpc { source, .. } => {
            source.http_status_code() == Some(404)
                || matches!(
                    source.status().map(|status| status.code),
                    Some(Code::NotFound)
                )
        }
        _ => false,
    }
}
