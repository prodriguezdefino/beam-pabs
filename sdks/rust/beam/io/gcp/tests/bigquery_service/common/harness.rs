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

//! A local fake Write service and a fake table service on the client runtime.

use std::sync::Arc;

use beam_io_gcp::runtime::{block_on_async, client_runtime};
use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
use google_cloud_bigquery::client::Write as StorageWriteClient;
use google_cloud_bigquery_v2::client::TableService;

use super::fake_tables::FakeTables;
use super::fake_write::{FakeWriteServer, FakeWriteState};

/// A local fake Write service and a fake table service, for writes that run their steps
/// in the test.
pub(crate) struct HarnessEnv {
    pub(crate) endpoint: String,
    pub(crate) tables: Arc<FakeTables>,
    pub(crate) write_state: Arc<FakeWriteState>,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl HarnessEnv {
    pub(crate) fn start() -> Self {
        let write_state = Arc::new(FakeWriteState::default());
        let tables = Arc::new(FakeTables::default());
        let runtime = client_runtime().expect("starts the client runtime");
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .expect("binds a local port");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().expect("the listener has an address")
        );
        let server = runtime.spawn(
            tonic::transport::Server::builder()
                .add_service(FakeWriteServer(Arc::clone(&write_state)))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        Self {
            endpoint,
            tables,
            write_state,
            server,
        }
    }

    pub(crate) fn write_client(&self) -> StorageWriteClient {
        let endpoint = self.endpoint.clone();
        block_on_async(async move {
            StorageWriteClient::builder()
                .with_endpoint(endpoint)
                .with_credentials(Anonymous::new().build())
                .build()
                .await
                .map_err(std::io::Error::other)
        })
        .expect("builds a Write client")
    }

    pub(crate) fn table_service(&self) -> TableService {
        TableService::from_stub::<FakeTables>(Arc::clone(&self.tables))
    }
}

impl Drop for HarnessEnv {
    fn drop(&mut self) {
        self.server.abort();
    }
}
