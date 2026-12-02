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

//! Shared synchronization, state-fixture, and descriptor helpers for harness integration tests.

#![allow(
    dead_code,
    reason = "shared by several test binaries, each using a different subset"
)]

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::mpsc;

use beam_harness::data::{
    BundleInbound, DataError, DataManager, DataStreamConnector, NamedStream, Outbound,
};
use beam_harness::state::{FnApiSideInputReader, SideInputSpecs, StateChannel};
use beam_harness::user_state::{BundleUserState, UserStateCache, UserStateSpecs};
use beam_model::fn_execution::{Elements, ProcessBundleDescriptor};

#[path = "descriptor.rs"]
mod descriptor;

#[allow(
    unused_imports,
    reason = "shared by several test binaries, each using a different subset"
)]
pub(crate) use descriptor::*;

/// How long a test waits for an event that should arrive promptly. Correct code takes
/// milliseconds; the deadline makes a lost input fail the test, not hang it.
pub(crate) const WAIT: Duration = Duration::from_secs(5);

/// Awaits `fut`, panicking with `what` if it does not complete within [`WAIT`].
pub(crate) async fn within<F: IntoFuture>(what: &str, fut: F) -> F::Output {
    tokio::time::timeout(WAIT, fut)
        .await
        .unwrap_or_else(|_| panic!("timed out after {WAIT:?} waiting for {what}"))
}

struct FixedOutboundConnector(mpsc::Sender<Elements>);

#[async_trait]
impl DataStreamConnector for FixedOutboundConnector {
    async fn connect(
        &self,
        _data_stream_id: &str,
        _endpoint: Option<&str>,
    ) -> Result<NamedStream, DataError> {
        Ok(NamedStream {
            outbound: self.0.clone(),
            inbound: Box::pin(tokio_stream::pending()),
        })
    }
}

/// Creates a `DataManager` whose lazy streams forward all outbound `Elements` to `outbound_tx`.
pub(crate) fn in_memory_data_manager(outbound_tx: mpsc::Sender<Elements>) -> DataManager {
    DataManager::lazy("", Arc::new(FixedOutboundConnector(outbound_tx)))
}

/// Creates an in-memory `DataManager` and opens its default stream for direct outbound writes.
pub(crate) async fn open_data_manager(outbound_tx: mpsc::Sender<Elements>) -> DataManager {
    let dm = in_memory_data_manager(outbound_tx);
    dm.ensure_stream_endpoint("", None)
        .await
        .expect("open default stream");
    dm
}

/// Registers an unbound inbound queue (`data` and optional `timers`) on `dm`.
/// Keep the returned [`BundleInbound`] (or its `registration`) alive until the bundle finishes.
pub(crate) fn reserve_inbound(
    dm: &DataManager,
    instruction_id: &str,
    timers: bool,
) -> BundleInbound {
    dm.reserve_bundle_inbound(instruction_id, "", &[] as &[Option<&str>], timers)
        .expect("reserve inbound")
        .0
}

/// Opens a single-stream [`Outbound`] on the default endpoint of `dm`.
pub(crate) fn default_outbound<'a>(
    dm: &DataManager,
    instruction_id: &str,
    sinks: impl IntoIterator<Item = &'a str>,
    timers: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Outbound {
    dm.outbound_routed(
        "",
        instruction_id,
        &[None],
        sinks.into_iter().map(|id| (id, 0)),
        timers.into_iter().map(|(t, f)| (t, f, 0)),
    )
    .expect("open default outbound")
}

/// The user state of one bundle of `descriptor` on `channel`. Panics when the descriptor
/// declares no user state.
pub(crate) fn bundle_user_state(
    descriptor: &ProcessBundleDescriptor,
    channel: StateChannel,
    cache: Option<UserStateCache>,
) -> BundleUserState {
    let coders = Arc::new(descriptor.coders.clone());
    let specs = UserStateSpecs::from_descriptor(descriptor, &coders)
        .expect("the descriptor declares user state");
    BundleUserState::new(Arc::new(specs), channel, cache)
}

/// The side input reader of one bundle of `descriptor` on `channel`, or `None` when the
/// descriptor reads no side inputs.
pub(crate) fn side_input_reader(
    descriptor: &ProcessBundleDescriptor,
    channel: Option<StateChannel>,
) -> Option<FnApiSideInputReader> {
    let coders = Arc::new(descriptor.coders.clone());
    SideInputSpecs::from_descriptor(descriptor, &coders)
        .map(|specs| FnApiSideInputReader::new(Arc::new(specs), channel))
}

/// A one-shot latch that threads block on until another thread opens it. Waits are bounded
/// by [`WAIT`], so a latch that never opens fails instead of hanging.
#[derive(Default)]
pub(crate) struct Gate {
    opened: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    pub(crate) fn new() -> Arc<Self> {
        Arc::default()
    }

    /// Opens the gate, releasing every current and future waiter. Idempotent.
    pub(crate) fn open(&self) {
        *self.opened.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.changed.notify_all();
    }

    pub(crate) fn is_open(&self) -> bool {
        *self.opened.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Blocks until the gate opens; panics if it is still closed after [`WAIT`].
    pub(crate) fn wait(&self, what: &str) {
        let guard = self.opened.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .changed
            .wait_timeout_while(guard, WAIT, |opened| !*opened)
            .unwrap_or_else(|e| e.into_inner());
        assert!(*guard, "timed out after {WAIT:?} waiting for {what}");
    }

    /// A guard that opens this gate when dropped, even during a panic, so a failing
    /// assertion cannot leave a blocked handler parked.
    pub(crate) fn open_on_drop(self: &Arc<Self>) -> OpenOnDrop {
        OpenOnDrop(Arc::clone(self))
    }
}

/// Opens its [`Gate`] on drop. See [`Gate::open_on_drop`].
pub(crate) struct OpenOnDrop(Arc<Gate>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}
