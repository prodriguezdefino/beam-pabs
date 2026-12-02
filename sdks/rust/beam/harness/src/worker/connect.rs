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

//! Provisioning, control stream, and data stream gRPC connections for the worker.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use beam::internals::MAX_MESSAGE_BYTES;
use beam_model::fn_execution::beam_fn_control_client::BeamFnControlClient;
use beam_model::fn_execution::beam_fn_data_client::BeamFnDataClient;
use beam_model::fn_execution::provision_service_client::ProvisionServiceClient;
use beam_model::fn_execution::{
    Elements, GetProvisionInfoRequest, InstructionRequest, InstructionResponse,
};
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{ReceiverStream, UnboundedReceiverStream};
use tonic::transport::Channel;
use tonic::{Code, Request, Status, Streaming};
use tracing::{debug, error, info, warn};

use super::WorkerError;
use crate::control::ControlClient;
use crate::data::{
    DataError, DataManager, DataStreamConnector, FlushLimits, NamedStream, OUTBOUND_QUEUE_MESSAGES,
};
use crate::grpc::{self, attach_header, attach_worker_id};
use crate::provisioning::RunnerCapabilities;

/// Maximum retry attempts when opening a `BeamFnData` stream while the runner starts up.
const DATA_CONNECT_RETRIES: u32 = 20;

/// Delay between `BeamFnData` connection retries.
const DATA_CONNECT_RETRY_DELAY: Duration = Duration::from_millis(250);

/// Where the runner's services are, and the protocols that the runner declares.
pub(super) struct Endpoints {
    pub(super) control: String,
    pub(super) logging: Option<String>,
    pub(super) status: Option<String>,
    pub(super) capabilities: RunnerCapabilities,
}

/// Asks the ProvisionService for the endpoints and the runner capabilities.
pub(super) async fn provision_endpoints(
    provision_endpoint: &str,
    worker_id: &str,
) -> Result<Endpoints, WorkerError> {
    info!("Connecting to ProvisionService at '{provision_endpoint}'...");
    let mut client = ProvisionServiceClient::new(grpc::channel(provision_endpoint).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES);
    let mut request = Request::new(GetProvisionInfoRequest {});
    attach_worker_id(&mut request, worker_id);
    let info = client
        .get_provision_info(request)
        .await?
        .into_inner()
        .info
        .ok_or(WorkerError::IncompleteProvisionInfo("empty provision info"))?;
    let capabilities = RunnerCapabilities::from(&info);
    let control = info
        .control_endpoint
        .ok_or(WorkerError::IncompleteProvisionInfo(
            "no control endpoint in provision info",
        ))?;
    let logging = info.logging_endpoint.map(|e| grpc::with_scheme(&e.url));
    let status = info.status_endpoint.map(|e| grpc::with_scheme(&e.url));
    info!(
        "Resolved from ProvisionService: control='{}', logging={:?}, status={:?}",
        control.url, logging, status
    );
    Ok(Endpoints {
        control: grpc::with_scheme(&control.url),
        logging,
        status,
        capabilities,
    })
}

/// The control stream: the client, the runner's instructions, and where responses go.
pub(super) struct Control {
    pub(super) client: BeamFnControlClient<Channel>,
    pub(super) requests: Streaming<InstructionRequest>,
    pub(super) responses: mpsc::UnboundedSender<InstructionResponse>,
}

/// Opens the `BeamFnControl` stream, retrying for up to 30s while the runner comes up.
pub(super) async fn connect_control(
    endpoint: &str,
    worker_id: &str,
) -> Result<Control, WorkerError> {
    let mut retries = 0;
    let channel = loop {
        match grpc::channel(endpoint).await {
            Ok(channel) => break channel,
            Err(e) if retries < 60 => {
                retries += 1;
                warn!("Retrying connection to control endpoint '{endpoint}' ({retries}/60): {e}");
                sleep(Duration::from_millis(500)).await;
            }
            Err(e) => return Err(WorkerError::Dial(e)),
        }
    };
    let (responses, responses_rx) = mpsc::unbounded_channel::<InstructionResponse>();
    let mut client = BeamFnControlClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    let mut request = Request::new(UnboundedReceiverStream::new(responses_rx));
    attach_worker_id(&mut request, worker_id);
    let requests = client.control(request).await?.into_inner();
    info!("Connected to BeamFnControl at '{endpoint}' (worker_id: '{worker_id}')");
    Ok(Control {
        client,
        requests,
        responses,
    })
}

/// Builds a lazy `DataManager` that opens each `BeamFnData` stream on demand from the
/// bundle descriptor's `RemoteGrpcPort` endpoint (falling back to `control_endpoint`).
pub(super) fn connect_data(
    control_endpoint: &str,
    worker_id: &str,
    flush: FlushLimits,
) -> DataManager {
    let connector = Arc::new(GrpcDataStreamConnector::new(
        control_endpoint,
        worker_id.to_string(),
    ));
    DataManager::lazy(control_endpoint, connector).with_flush_limits(flush)
}

/// Handles each instruction on its own task until the control stream ends.
pub(super) async fn serve_control(
    mut requests: Streaming<InstructionRequest>,
    responses: mpsc::UnboundedSender<InstructionResponse>,
    control_client: ControlClient,
) -> Result<(), WorkerError> {
    loop {
        match requests.message().await {
            Ok(Some(request)) => {
                let client = control_client.clone();
                let responses = responses.clone();
                tokio::spawn(async move {
                    let _ = responses.send(client.handle_instruction_isolated(request).await);
                });
            }
            Ok(None) => return Ok(()),
            Err(e) => {
                error!("Control stream failed: {e}");
                return Err(WorkerError::Status(Box::new(e)));
            }
        }
    }
}

/// gRPC connector establishing `BeamFnData` streams lazily per `(endpoint, data_stream_id)`.
struct GrpcDataStreamConnector {
    default_endpoint: String,
    worker_id: String,
    clients: Mutex<HashMap<String, Arc<BeamFnDataClient<Channel>>>>,
}

impl GrpcDataStreamConnector {
    fn new(default_endpoint: &str, worker_id: String) -> Self {
        Self {
            default_endpoint: grpc::with_scheme(default_endpoint.trim()),
            worker_id,
            clients: Mutex::new(HashMap::new()),
        }
    }

    fn lock_clients(&self) -> MutexGuard<'_, HashMap<String, Arc<BeamFnDataClient<Channel>>>> {
        self.clients.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn resolve_target(&self, endpoint: Option<&str>) -> String {
        endpoint
            .map(str::trim)
            .filter(|ep| !ep.is_empty())
            .map(grpc::with_scheme)
            .unwrap_or_else(|| self.default_endpoint.clone())
    }

    async fn client_for(
        &self,
        target: &str,
    ) -> Result<(Arc<BeamFnDataClient<Channel>>, bool), DataError> {
        if let Some(existing) = self.lock_clients().get(target).cloned() {
            return Ok((existing, true));
        }
        let channel = grpc::channel(target).await.map_err(|e| {
            let status = match &e {
                grpc::ChannelError::Uri { .. } => Status::invalid_argument(e.to_string()),
                grpc::ChannelError::Connect { .. } => Status::unavailable(e.to_string()),
            };
            DataError::Connection(status)
        })?;
        let client = Arc::new(
            BeamFnDataClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES),
        );
        self.lock_clients()
            .insert(target.to_string(), Arc::clone(&client));
        Ok((client, false))
    }

    fn evict_client(&self, target: &str, expected: &Arc<BeamFnDataClient<Channel>>) {
        let mut clients = self.lock_clients();
        if clients
            .get(target)
            .is_some_and(|current| Arc::ptr_eq(current, expected))
        {
            clients.remove(target);
        }
    }

    async fn open_stream(
        &self,
        target: &str,
        data_stream_id: &str,
    ) -> Result<NamedStream, (DataError, bool)> {
        let (cached, from_cache) = self.client_for(target).await.map_err(|err| (err, false))?;
        let mut client = (*cached).clone();
        let (tx, rx) = mpsc::channel::<Elements>(OUTBOUND_QUEUE_MESSAGES);
        let mut req = Request::new(ReceiverStream::new(rx));
        attach_worker_id(&mut req, &self.worker_id);
        if !data_stream_id.is_empty() {
            attach_header(&mut req, "data_stream_id", data_stream_id);
        }
        let response = match client.data(req).await {
            Ok(response) => response,
            Err(status) => {
                let err = DataError::Connection(status);
                if is_stale_channel_error(&err) {
                    self.evict_client(target, &cached);
                }
                return Err((err, from_cache));
            }
        };
        debug!("Connected BeamFnData stream (endpoint: '{target}', stream_id: '{data_stream_id}')");
        let inbound = response
            .into_inner()
            .map(|message| message.map_err(|e| e.to_string()));
        Ok(NamedStream {
            outbound: tx,
            inbound: Box::pin(inbound),
        })
    }
}

fn is_unavailable(err: &DataError) -> bool {
    matches!(err, DataError::Connection(status) if status.code() == Code::Unavailable)
}

fn is_stale_channel_error(err: &DataError) -> bool {
    matches!(
        err,
        DataError::Connection(status)
            if matches!(
                status.code(),
                Code::Unavailable | Code::Unknown | Code::Internal | Code::Cancelled
            )
    )
}

#[async_trait]
impl DataStreamConnector for GrpcDataStreamConnector {
    async fn connect(
        &self,
        data_stream_id: &str,
        endpoint: Option<&str>,
    ) -> Result<NamedStream, DataError> {
        let target = self.resolve_target(endpoint);
        let mut retries = 0;
        let mut retried_stale = false;
        loop {
            match self.open_stream(&target, data_stream_id).await {
                Ok(stream) => return Ok(stream),
                Err((err, true)) if !retried_stale && is_stale_channel_error(&err) => {
                    retried_stale = true;
                    warn!(
                        "Cached BeamFnData channel to '{target}' failed ({err}); reconnecting once"
                    );
                }
                Err((err, _)) if is_unavailable(&err) && retries < DATA_CONNECT_RETRIES => {
                    retries += 1;
                    warn!(
                        "Retrying BeamFnData connection to '{target}' ({retries}/{DATA_CONNECT_RETRIES}): {err}"
                    );
                    sleep(DATA_CONNECT_RETRY_DELAY).await;
                }
                Err((err, _)) => return Err(err),
            }
        }
    }
}
