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

//! Worker logging stream connection and graceful shutdown.

use std::time::{Duration, Instant};

use beam::internals::MAX_MESSAGE_BYTES;
use beam_model::fn_execution::beam_fn_logging_client::BeamFnLoggingClient;
use tokio::sync::mpsc;
use tokio::sync::oneshot::{self, error::TryRecvError};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tracing::{info, warn};

use crate::grpc::{self, attach_worker_id};
use crate::logging::{
    FLUSH_TIMEOUT, LOG_QUEUE_BATCHES, LogCommand, LoggingClient, clear_global_client,
    set_global_client,
};

/// First wait before reconnecting a failed logging stream; it doubles up to
/// [`LOG_RECONNECT_MAX`].
const LOG_RECONNECT_MIN: Duration = Duration::from_millis(500);
const LOG_RECONNECT_MAX: Duration = Duration::from_secs(10);

/// The worker's client on the global logging handle and its streaming task. Drop removes
/// the client from the handle, unless a later worker replaced it, so the next worker in the
/// process can log.
pub(super) struct GlobalLoggingClient {
    client: Option<LoggingClient>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl GlobalLoggingClient {
    /// Opens the `BeamFnLogging` stream, installs the client globally, and reopens the stream
    /// whenever it fails.
    ///
    /// The stream opens on a background task and returns at once. Awaiting the stream would
    /// deadlock: the server never sends on `BeamFnLogging`, so it never flushes its response
    /// headers and the call never resolves. The outbound half still sends log entries.
    ///
    /// Logging is best-effort: a worker that cannot log can still process bundles, so failures
    /// are logged locally and never propagate. Entries logged while disconnected wait in the
    /// client's bounded queue.
    pub(super) fn connect(endpoint: &str, worker_id: &str) -> Self {
        let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
        let endpoint = endpoint.to_string();
        let worker_id = worker_id.to_string();

        let task = tokio::spawn(async move {
            let mut backoff = LOG_RECONNECT_MIN;
            loop {
                let started = Instant::now();
                let Err(e) = stream_logs(&endpoint, &worker_id, &mut rx).await else {
                    return;
                };
                if rx.is_closed() || !matches!(shutdown_rx.try_recv(), Err(TryRecvError::Empty)) {
                    return;
                }
                // A stream that stayed up a while starts the backoff over.
                if started.elapsed() > LOG_RECONNECT_MAX {
                    backoff = LOG_RECONNECT_MIN;
                }
                warn!(
                    "BeamFnLogging stream to '{endpoint}' failed: {e}; reconnecting in {backoff:?}"
                );
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => return,
                    () = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(LOG_RECONNECT_MAX);
            }
        });

        let client = LoggingClient::with_commands(tx);
        set_global_client(client.clone());
        Self {
            client: Some(client),
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        }
    }

    pub(super) fn client(&self) -> Option<&LoggingClient> {
        self.client.as_ref()
    }

    /// Removes the global handle, drops the client so queued entries drain, and waits for
    /// the streaming task up to [`FLUSH_TIMEOUT`].
    pub(super) async fn shutdown(mut self) {
        if let Some(client) = self.client.take() {
            clear_global_client(&client);
            drop(client);
        }
        // Wake the reconnect loop if the stream is already down so shutdown does not sleep.
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        // Keep `task` in `self` across the `.await` so `Drop` aborts it on timeout or cancel.
        if let Some(task) = self.task.as_mut()
            && tokio::time::timeout(FLUSH_TIMEOUT, task).await.is_ok()
        {
            self.task = None;
        }
    }
}

impl Drop for GlobalLoggingClient {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            clear_global_client(&client);
        }
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Forwards `commands` over one `BeamFnLogging` stream: `Ok` once the client is gone and the
/// stream has drained, `Err` when the stream fails. Unsent commands stay in `commands` for
/// the next stream.
async fn stream_logs(
    endpoint: &str,
    worker_id: &str,
    commands: &mut mpsc::Receiver<LogCommand>,
) -> Result<(), String> {
    let channel = grpc::channel(endpoint).await.map_err(|e| e.to_string())?;
    let mut client = BeamFnLoggingClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    let (stream_tx, stream_rx) = mpsc::channel(1);
    let mut request = Request::new(ReceiverStream::new(stream_rx));
    attach_worker_id(&mut request, worker_id);

    info!("Streaming worker logs to BeamFnLogging at '{endpoint}'");
    let call = async {
        let mut inbound = client
            .logging(request)
            .await
            .map_err(|e| format!("rejected by runner: {e}"))?
            .into_inner();
        // The runner may push back on the log stream; draining keeps it healthy.
        while inbound
            .message()
            .await
            .map_err(|e| e.to_string())?
            .is_some()
        {}
        Err::<(), String>("closed by runner".to_string())
    };
    tokio::pin!(call);
    loop {
        tokio::select! {
            ended = &mut call => return ended,
            next = async {
                let permit = stream_tx
                    .reserve()
                    .await
                    .map_err(|_| "request stream closed".to_string())?;
                Ok::<_, String>(commands.recv().await.map(|cmd| (permit, cmd)))
            } => match next? {
                Some((permit, LogCommand::Batch(batch))) => permit.send(batch),
                Some((_permit, LogCommand::Flush(ack))) => {
                    let _ = ack.send(());
                }
                None => break,
            },
        }
    }
    // Close the outbound stream to send HTTP/2 END_STREAM after every queued batch, then
    // wait for the server to drain the wire, bounded by FLUSH_TIMEOUT.
    drop(stream_tx);
    let _ = tokio::time::timeout(FLUSH_TIMEOUT, call).await;
    Ok(())
}
