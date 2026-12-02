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

//! Beam Fn Data stream multiplexer and channel router.
//!
//! Manages the bidirectional gRPC `Elements` streams between the runner and the worker:
//! `inbound` demultiplexes by `instruction_id`, `outbound` buffers and sends end markers.

mod inbound;
mod outbound;
mod registry;
mod stream_key;

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock, Weak};

use async_trait::async_trait;
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tokio_stream::{Stream, StreamExt};
use tonic::Status;
use tracing::{debug, error};

use beam_model::fn_execution::{
    Elements, elements::Data as ElementData, elements::Timers as ElementTimers,
};

use crate::grpc;
pub use inbound::{
    DataChannelState, INBOUND_BASE_BYTES, INBOUND_QUEUE_CHUNKS, InboundReceiver,
    UNREGISTERED_DATA_TIMEOUT, lock_state,
};
use inbound::{InboundLimit, deliver};
use outbound::Senders;
pub use outbound::{FlushLimits, OUTBOUND_FLUSH_BYTES, OUTBOUND_QUEUE_MESSAGES, Outbound};
pub(crate) use registry::ReservedStreams;
use registry::{ManagedStream, StreamRegistry};
use stream_key::{StreamKey, StreamKeyRef, resolve_endpoint};

#[derive(Error, Debug)]
pub enum DataError {
    #[error("Outbound data channel closed")]
    ChannelClosed,
    #[error("Data stream connection error: {0}")]
    Connection(#[source] Status),
    #[error("IO error: {0}")]
    Io(#[from] io::Error),
    #[error("No outbound data sink at index {0}")]
    UnknownSink(usize),
    #[error("No outbound timer family at index {0}")]
    UnknownTimerFamily(usize),
    #[error("Inbound data stream ended before the runner finished instruction '{0}'")]
    StreamEnded(String),
}

/// Opens named data streams on demand.
#[async_trait]
pub trait DataStreamConnector: Send + Sync {
    /// Opens stream `data_stream_id` at `endpoint`, or at the connector's own endpoint for
    /// `None`.
    async fn connect(
        &self,
        data_stream_id: &str,
        endpoint: Option<&str>,
    ) -> Result<NamedStream, DataError>;
}

/// The runner's messages on one data stream. An error ends the stream.
pub type InboundStream = Pin<Box<dyn Stream<Item = Result<Elements, String>> + Send>>;

/// One open named data stream.
pub struct NamedStream {
    /// Takes the bundles' output.
    pub outbound: mpsc::Sender<Elements>,
    /// The runner's data for the bundles.
    pub inbound: InboundStream,
}

/// The inbound queues of one bundle. `timers` is `None` when the bundle reads no timers.
pub struct BundleInbound {
    pub data: InboundReceiver<Vec<u8>>,
    pub timers: Option<InboundReceiver<ElementTimers>>,
    pub registration: Registration,
}

/// Unregisters a bundle's inbound data and timers when dropped, also when the bundle fails or
/// panics. Later data for the instruction is dropped.
pub struct Registration {
    state: Arc<Mutex<DataChannelState>>,
    instruction_id: String,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut state = lock_state(&self.state);
        state.unregister_data(&self.instruction_id);
        state.unregister_timers(&self.instruction_id);
    }
}

/// Manages data streams over the Beam Fn Data service.
#[derive(Clone)]
pub struct DataManager {
    state: Arc<Mutex<DataChannelState>>,
    /// The inbound limit of `state`, raised while output waits on the runner.
    inbound_limit: Arc<InboundLimit>,
    /// Sends `Elements` to a pre-opened default stream, when one is supplied directly.
    default_outbound: Option<mpsc::Sender<Elements>>,
    /// Normalized fallback endpoint when a descriptor port omits its URL.
    default_endpoint: Option<String>,
    /// Open managed streams, keyed by normalized endpoint and optional stream id.
    streams: Arc<StreamRegistry>,
    /// Opens data streams on demand; without it, data uses `default_outbound`.
    connector: Arc<RwLock<Option<Arc<dyn DataStreamConnector>>>>,
    /// When the bundles send their buffered output.
    flush: FlushLimits,
}

impl DataManager {
    /// Uses a pre-opened `outbound_tx` as the default stream; bound it to about
    /// [`OUTBOUND_QUEUE_MESSAGES`].
    pub fn new(outbound_tx: mpsc::Sender<Elements>) -> Self {
        let inbound_limit = Arc::new(InboundLimit::default());
        let state = Arc::new(Mutex::new(DataChannelState::new(
            Arc::clone(&inbound_limit),
            true,
        )));
        Self {
            state,
            inbound_limit,
            default_outbound: Some(outbound_tx),
            default_endpoint: None,
            streams: Arc::default(),
            connector: Arc::new(RwLock::new(None)),
            flush: FlushLimits::default(),
        }
    }

    /// Creates a lazy data manager that opens each `BeamFnData` stream on first bundle use
    /// through `connector`. `default_endpoint` is used when a port descriptor leaves its URL
    /// empty.
    pub fn lazy(
        default_endpoint: impl Into<String>,
        connector: Arc<dyn DataStreamConnector>,
    ) -> Self {
        let inbound_limit = Arc::new(InboundLimit::default());
        let state = Arc::new(Mutex::new(DataChannelState::new(
            Arc::clone(&inbound_limit),
            false,
        )));
        let default = default_endpoint.into();
        let default_endpoint =
            (!default.trim().is_empty()).then(|| grpc::with_scheme(default.trim()));
        Self {
            state,
            inbound_limit,
            default_outbound: None,
            default_endpoint,
            streams: Arc::default(),
            connector: Arc::new(RwLock::new(Some(connector))),
            flush: FlushLimits::default(),
        }
    }

    /// Sets when the bundles send their buffered output.
    pub fn with_flush_limits(self, flush: FlushLimits) -> Self {
        Self { flush, ..self }
    }

    /// Returns a shared handle to the channel state for inbound routing.
    pub fn channel_state(&self) -> Arc<Mutex<DataChannelState>> {
        Arc::clone(&self.state)
    }

    /// Returns the stream IDs of all open named data streams.
    pub fn open_named_streams(&self) -> Vec<String> {
        self.streams.open_named_streams()
    }

    /// Stops all managed stream reader tasks, drops outbound channels, and fails waiting bundles.
    pub fn shutdown(&self) {
        let ids = self.streams.clear_and_shutdown();
        if !ids.is_empty() {
            let mut state = lock_state(&self.state);
            for id in ids {
                state.fail_stream(id, "DataManager shut down");
            }
        }
    }

    /// Sets the connector that opens data streams on demand.
    pub fn set_connector(&self, connector: Arc<dyn DataStreamConnector>) {
        if let Ok(mut guard) = self.connector.write() {
            *guard = Some(connector);
        }
    }

    fn has_connector(&self) -> bool {
        self.connector
            .read()
            .ok()
            .is_some_and(|guard| guard.is_some())
    }

    fn uses_default_outbound(&self, data_stream_id: &str, endpoint: Option<&str>) -> bool {
        self.default_outbound.is_some()
            && data_stream_id.is_empty()
            && endpoint.is_none_or(|ep| ep.trim().is_empty())
    }

    /// Opens the stream for `(endpoint, data_stream_id)` if it is not open. When the stream
    /// ends, the next call opens it again. Concurrent callers for one key share one connection.
    pub async fn ensure_stream_endpoint(
        &self,
        data_stream_id: &str,
        endpoint: Option<&str>,
    ) -> Result<(), DataError> {
        if self.uses_default_outbound(data_stream_id, endpoint) {
            return Ok(());
        }
        let resolved = resolve_endpoint(endpoint, self.default_endpoint.as_deref());
        let probe: StreamKeyRef<'_> = (resolved.as_ref(), data_stream_id);
        if self
            .streams
            .with_entry(probe, |entry| entry.cell.initialized())
            .unwrap_or(false)
        {
            return Ok(());
        }

        let Some(conn) = self.connector.read().ok().and_then(|guard| guard.clone()) else {
            return self.missing_connector_fallback(resolved.as_ref(), data_stream_id);
        };

        let entry = self
            .streams
            .get_or_insert(resolved.as_ref(), data_stream_id)
            .ok_or(DataError::ChannelClosed)?;
        self.open_managed_stream(entry, conn).await
    }

    /// Opens every stream entry reserved by [`Self::reserve_bundle_inbound`].
    pub(crate) async fn open_reserved_streams(
        &self,
        reserved: &ReservedStreams,
    ) -> Result<(), DataError> {
        for entry in reserved.as_slice() {
            if self.streams.is_shut_down() {
                return Err(DataError::ChannelClosed);
            }
            if entry.cell.initialized() {
                continue;
            }
            let conn = self
                .connector
                .read()
                .ok()
                .and_then(|guard| guard.clone())
                .ok_or(DataError::ChannelClosed)?;
            self.open_managed_stream(Arc::clone(entry), conn).await?;
        }
        Ok(())
    }

    fn missing_connector_fallback(
        &self,
        endpoint: &str,
        data_stream_id: &str,
    ) -> Result<(), DataError> {
        if self.default_outbound.is_some() {
            let key = StreamKey::new(endpoint, data_stream_id);
            debug!(
                "No dynamic stream connector registered; falling back to default stream for '{key}'"
            );
            Ok(())
        } else {
            Err(DataError::ChannelClosed)
        }
    }

    async fn open_managed_stream(
        &self,
        entry: Arc<ManagedStream>,
        connector: Arc<dyn DataStreamConnector>,
    ) -> Result<(), DataError> {
        entry
            .cell
            .get_or_try_init(|| async {
                if self.streams.is_shut_down() || !self.streams.has_id(&entry.key, entry.id) {
                    return Err(DataError::ChannelClosed);
                }
                let connected = connector
                    .connect(entry.key.data_stream_id(), entry.key.endpoint())
                    .await;
                let NamedStream { outbound, inbound } = match connected {
                    Ok(stream) => stream,
                    Err(err) => {
                        self.streams.remove_if_id(&entry.key, entry.id);
                        let reason = format!("Data stream '{}' failed to open: {err}", entry.key);
                        lock_state(&self.state).fail_stream(entry.id, &reason);
                        return Err(err);
                    }
                };
                if self.streams.is_shut_down() || !self.streams.has_id(&entry.key, entry.id) {
                    let reason = format!("Data stream '{}' closed before opening", entry.key);
                    lock_state(&self.state).fail_stream(entry.id, &reason);
                    return Err(DataError::ChannelClosed);
                }
                tokio::spawn(read_managed_stream(
                    Arc::clone(&self.state),
                    Arc::downgrade(&self.streams),
                    Arc::clone(&entry.key),
                    entry.id,
                    inbound,
                    self.streams.subscribe_shutdown(),
                ));
                Ok::<_, DataError>(outbound)
            })
            .await
            .map(|_| ())
    }

    /// Opens stream `data_stream_id` if needed. An empty id uses the default stream when one
    /// was supplied to [`DataManager::new`].
    pub async fn ensure_stream(&self, data_stream_id: &str) -> Result<(), DataError> {
        self.ensure_stream_endpoint(data_stream_id, None).await
    }

    /// Registers an instruction's inbound data, including any that arrived early.
    pub fn register_inbound(&self, instruction_id: &str) -> InboundReceiver<Vec<u8>> {
        lock_state(&self.state).register_data(instruction_id)
    }

    /// Registers an instruction's inbound timers, including any that arrived early.
    pub fn register_inbound_timers(&self, instruction_id: &str) -> InboundReceiver<ElementTimers> {
        lock_state(&self.state).register_timers(instruction_id)
    }

    /// Unregisters an instruction's inbound timers when its bundle completes.
    pub fn unregister_inbound_timers(&self, instruction_id: &str) {
        lock_state(&self.state).unregister_timers(instruction_id);
    }

    /// Unregisters an instruction's inbound data when its bundle completes; later data for
    /// it is dropped.
    pub fn unregister_inbound(&self, instruction_id: &str) {
        lock_state(&self.state).unregister_data(instruction_id);
    }

    /// Registers the inbound data of a bundle on stream `data_stream_id`, and its timers if it
    /// reads timers, under one lock. Call [`Self::ensure_stream`] afterward to open the reserved
    /// stream if it is not open yet. Dropping the returned registration unregisters both.
    pub fn register_bundle_inbound(
        &self,
        instruction_id: &str,
        data_stream_id: &str,
        timers: bool,
    ) -> BundleInbound {
        match self.reserve_bundle_inbound(instruction_id, data_stream_id, &[None::<&str>], timers) {
            Ok((inbound, _)) => inbound,
            Err(_) => {
                let mut state = lock_state(&self.state);
                let (data, timer_rx) = state.register_bundle(instruction_id, &[], timers);
                state.unregister_data(instruction_id);
                state.unregister_timers(instruction_id);
                BundleInbound {
                    data,
                    timers: timer_rx,
                    registration: Registration {
                        state: Arc::clone(&self.state),
                        instruction_id: instruction_id.to_string(),
                    },
                }
            }
        }
    }

    /// Reserves managed stream entries for `endpoints` and registers the bundle's inbound data
    /// and timers under one lock before dialing, so closing any bound stream fails the bundle.
    pub(crate) fn reserve_bundle_inbound<S: AsRef<str>>(
        &self,
        instruction_id: &str,
        data_stream_id: &str,
        endpoints: &[Option<S>],
        timers: bool,
    ) -> Result<(BundleInbound, ReservedStreams), DataError> {
        const MAX_RESERVE_ATTEMPTS: usize = 3;
        for _ in 0..MAX_RESERVE_ATTEMPTS {
            let mut reserved = ReservedStreams::Empty;
            if self.has_connector() {
                for endpoint in endpoints {
                    let endpoint = endpoint.as_ref().map(AsRef::as_ref);
                    if self.uses_default_outbound(data_stream_id, endpoint) {
                        continue;
                    }
                    let resolved = resolve_endpoint(endpoint, self.default_endpoint.as_deref());
                    let entry = self
                        .streams
                        .get_or_insert(resolved.as_ref(), data_stream_id)
                        .ok_or(DataError::ChannelClosed)?;
                    reserved.push(entry);
                }
            }
            let mut state = lock_state(&self.state);
            // Check liveness under `state` before mutating routes so retries never poison
            // `ended_set` or drop early chunks, and any later teardown sees this registration.
            let all_live = reserved
                .as_slice()
                .iter()
                .all(|entry| self.streams.has_id(&entry.key, entry.id));
            if all_live {
                let (data, timer_rx) = match &reserved {
                    ReservedStreams::Empty => state.register_bundle(instruction_id, &[], timers),
                    ReservedStreams::One(entry) => {
                        state.register_bundle(instruction_id, &[entry.id], timers)
                    }
                    ReservedStreams::Many(entries) => {
                        let ids: Vec<u64> = entries.iter().map(|entry| entry.id).collect();
                        state.register_bundle(instruction_id, &ids, timers)
                    }
                };
                let inbound = BundleInbound {
                    data,
                    timers: timer_rx,
                    registration: Registration {
                        state: Arc::clone(&self.state),
                        instruction_id: instruction_id.to_string(),
                    },
                };
                return Ok((inbound, reserved));
            }
            drop(state);
            if self.streams.is_shut_down() {
                return Err(DataError::ChannelClosed);
            }
        }
        Err(DataError::ChannelClosed)
    }

    /// Describes the data stream state and `instruction_id`'s queue, for stall reports.
    pub fn describe_inbound(&self, instruction_id: &str) -> String {
        lock_state(&self.state).describe(instruction_id)
    }

    /// Routes inbound `Elements` from the runner to their bundles.
    pub async fn handle_inbound_elements(&self, elements: Elements) {
        deliver(&self.state, elements, None).await;
    }

    /// Sends a data chunk for a given instruction and transform to the runner.
    ///
    /// Bundles write through [`DataManager::outbound`], which batches; this sends one chunk
    /// alone.
    pub async fn send_data(
        &self,
        data_stream_id: &str,
        instruction_id: &str,
        transform_id: &str,
        data: Vec<u8>,
    ) -> Result<(), DataError> {
        let elements = Elements {
            data: vec![ElementData {
                instruction_id: instruction_id.to_string(),
                transform_id: transform_id.to_string(),
                data,
                is_last: false,
            }],
            timers: Vec::new(),
        };
        let sender = self.outbound_sender_for(data_stream_id, None)?;
        outbound::send_reporting_stall(&sender, elements, &self.inbound_limit, instruction_id).await
    }

    /// Opens one bundle's outbound data on the default endpoint, buffered per sink.
    pub fn outbound<'a>(
        &self,
        data_stream_id: &str,
        instruction_id: &str,
        sink_ids: impl IntoIterator<Item = &'a str>,
        timer_families: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Outbound {
        let sender = self
            .outbound_sender_for(data_stream_id, None)
            .unwrap_or_else(|_| mpsc::channel(1).0);
        Outbound::new(
            sender,
            Arc::clone(&self.inbound_limit),
            instruction_id,
            sink_ids,
            timer_families,
            self.flush,
        )
    }

    /// Opens one bundle's outbound data, routing each sink and timer family to its pre-indexed
    /// endpoint stream. Sinks and timers that share an endpoint share one `Elements` batch.
    pub(crate) fn outbound_routed<'a>(
        &self,
        data_stream_id: &str,
        instruction_id: &str,
        endpoints: &[Option<String>],
        sinks: impl IntoIterator<Item = (&'a str, usize)>,
        timers: impl IntoIterator<Item = (&'a str, &'a str, usize)>,
    ) -> Result<Outbound, DataError> {
        let senders = self.resolve_senders(data_stream_id, endpoints)?;
        Ok(Outbound::with_senders(
            senders,
            Arc::clone(&self.inbound_limit),
            instruction_id,
            sinks,
            timers,
            self.flush,
        ))
    }

    fn resolve_senders(
        &self,
        data_stream_id: &str,
        endpoints: &[Option<String>],
    ) -> Result<Senders, DataError> {
        match endpoints {
            [] => Ok(Senders::Empty),
            [only] => Ok(Senders::One(
                self.outbound_sender_for(data_stream_id, only.as_deref())?,
            )),
            many => many
                .iter()
                .map(|ep| self.outbound_sender_for(data_stream_id, ep.as_deref()))
                .collect::<Result<Vec<_>, _>>()
                .map(Senders::Many),
        }
    }

    /// The managed stream's channel if open, else the default channel when no connector owns
    /// dynamic streams.
    fn outbound_sender_for(
        &self,
        data_stream_id: &str,
        endpoint: Option<&str>,
    ) -> Result<mpsc::Sender<Elements>, DataError> {
        if !self.uses_default_outbound(data_stream_id, endpoint) {
            let resolved = resolve_endpoint(endpoint, self.default_endpoint.as_deref());
            let probe: StreamKeyRef<'_> = (resolved.as_ref(), data_stream_id);
            if let Some(sender) = self
                .streams
                .with_entry(probe, |entry| entry.cell.get().cloned())
                .flatten()
            {
                return Ok(sender);
            }
            if self.has_connector() {
                return Err(DataError::ChannelClosed);
            }
        }
        self.default_outbound
            .clone()
            .ok_or(DataError::ChannelClosed)
    }
}

enum StreamEnd {
    Closed(String),
    Failed(String),
}

/// Delivers the messages of `inbound` to the bundles until it ends, and returns why it ended.
/// `stream_id` identifies a managed stream instance; `None` is the default stream.
async fn read_stream(
    state: &Arc<Mutex<DataChannelState>>,
    mut inbound: impl Stream<Item = Result<Elements, String>> + Unpin,
    name: &str,
    stream_id: Option<u64>,
) -> StreamEnd {
    loop {
        match inbound.next().await {
            Some(Ok(elements)) => deliver(state, elements, stream_id).await,
            Some(Err(e)) => break StreamEnd::Failed(format!("{name} failed: {e}")),
            None => break StreamEnd::Closed(format!("{name} closed by runner")),
        }
    }
}

async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    let _ = shutdown_rx.wait_for(|&closed| closed).await;
}

/// Reads managed stream instance `stream_id` until it ends or the manager shuts down.
/// Holds only a weak registry handle so reader tasks never keep outbound channels alive.
async fn read_managed_stream(
    state: Arc<Mutex<DataChannelState>>,
    streams: Weak<StreamRegistry>,
    key: Arc<StreamKey>,
    stream_id: u64,
    inbound: InboundStream,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    debug!("Reading data stream '{key}'");
    let name = format!("Data stream '{key}'");
    let reason = tokio::select! {
        end = read_stream(&state, inbound, &name, Some(stream_id)) => match end {
            StreamEnd::Failed(reason) => {
                error!("{reason}");
                reason
            }
            StreamEnd::Closed(reason) => {
                debug!("{reason}");
                reason
            }
        },
        () = wait_for_shutdown(&mut shutdown_rx) => {
            debug!("{name} closed on shutdown");
            format!("{name} closed on shutdown")
        }
    };
    if let Some(streams) = streams.upgrade() {
        streams.remove_if_id(&key, stream_id);
    }
    // Only this stream instance's bundles fail; the runner retries them.
    lock_state(&state).fail_stream(stream_id, &reason);
}
