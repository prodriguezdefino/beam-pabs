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

//! Shared dialing rules for Beam's gRPC services.

use std::borrow::Cow;
use std::time::Duration;

use thiserror::Error;
use tonic::transport::Channel;

/// Errors from gRPC channel creation or connection.
#[derive(Error, Debug)]
pub enum ChannelError {
    #[error("Invalid endpoint URI '{endpoint}': {source}")]
    Uri {
        endpoint: String,
        source: tonic::codegen::http::uri::InvalidUri,
    },
    #[error("Failed to connect to '{endpoint}': {source}")]
    Connect {
        endpoint: String,
        source: tonic::transport::Error,
    },
}

/// Prefixes a bare `host:port` endpoint with `http://`, borrowing when a scheme is present.
pub(crate) fn with_scheme_cow(endpoint: &str) -> Cow<'_, str> {
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        Cow::Borrowed(endpoint)
    } else {
        Cow::Owned(format!("http://{endpoint}"))
    }
}

/// Prefixes a bare `host:port` endpoint with the scheme gRPC needs; runners send both forms.
pub fn with_scheme(endpoint: &str) -> String {
    with_scheme_cow(endpoint).into_owned()
}

/// Maximum duration allowed for establishing a gRPC connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);

/// HTTP/2 ping interval while calls are open. A half-open connection then fails and does
/// not hang. Stays above the 20s minimum enforced by Fn API gRPC servers.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Timeout before closing a connection that does not acknowledge a keepalive ping.
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(300);

/// Initial HTTP/2 flow-control window per stream (8 MiB).
const STREAM_WINDOW_BYTES: u32 = 8 << 20;

/// Initial HTTP/2 flow-control window across all streams on one connection (16 MiB).
const CONNECTION_WINDOW_BYTES: u32 = 16 << 20;

/// Opens a channel to `endpoint`, which may be given with or without a scheme.
pub async fn channel(endpoint: &str) -> Result<Channel, ChannelError> {
    let uri = with_scheme(endpoint);
    Channel::from_shared(uri.clone())
        .map_err(|source| ChannelError::Uri {
            endpoint: uri.clone(),
            source,
        })?
        .connect_timeout(CONNECT_TIMEOUT)
        .tcp_nodelay(true)
        .tcp_keepalive(Some(KEEPALIVE_INTERVAL))
        .initial_stream_window_size(Some(STREAM_WINDOW_BYTES))
        .initial_connection_window_size(Some(CONNECTION_WINDOW_BYTES))
        .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
        .keep_alive_timeout(KEEPALIVE_TIMEOUT)
        .connect()
        .await
        .map_err(|source| ChannelError::Connect {
            endpoint: uri,
            source,
        })
}

/// Tags an outbound gRPC request with the given metadata key and value.
pub fn attach_header<T>(request: &mut tonic::Request<T>, key: &'static str, value: &str) {
    match value.parse() {
        Ok(val) => {
            request.metadata_mut().insert(key, val);
        }
        Err(e) => tracing::warn!("Header '{key}' value '{value}' is not valid gRPC metadata: {e}"),
    }
}

/// Tags an outbound gRPC request with the `worker_id` metadata the runner expects.
pub fn attach_worker_id<T>(request: &mut tonic::Request<T>, worker_id: &str) {
    attach_header(request, "worker_id", worker_id);
}
