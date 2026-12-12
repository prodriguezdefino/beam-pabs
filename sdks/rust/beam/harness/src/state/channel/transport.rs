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

//! Dedicated Tokio runtime, bidirectional gRPC `State` stream, and reply-slot waiters.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use beam::internals::MAX_MESSAGE_BYTES;
use beam_model::fn_execution::beam_fn_state_client::BeamFnStateClient;
use beam_model::fn_execution::{StateRequest, StateResponse};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::mpsc::{self, UnboundedSender};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::Request;
use tracing::{debug, error};

use crate::grpc;

/// How long one state request may wait for the runner's reply before the bundle fails.
const STATE_RESPONSE_TIMEOUT: Duration = Duration::from_secs(600);

/// Prefix of the request ids; the number after it is the key of [`Waiters::pending`].
const REQUEST_ID_PREFIX: &str = "state_";

pub(super) type Reply = Result<StateResponse, String>;

/// The runtime that drives the state streams. Element code waits for replies on its own
/// thread, so the streams run on another thread.
pub(super) struct StateRuntime(Option<Runtime>);

impl StateRuntime {
    pub(super) fn start() -> Result<Arc<Self>, String> {
        Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("beam-state")
            .enable_all()
            .build()
            .map(|runtime| Arc::new(Self(Some(runtime))))
            .map_err(|e| e.to_string())
    }

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        if let Some(runtime) = &self.0 {
            runtime.spawn(task);
        }
    }
}

impl Drop for StateRuntime {
    /// Stops the runtime without waiting, so the last owner can drop it in async code.
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// The reply to one request. The reader task fills it and wakes the thread that waits for
/// it. That thread can differ from the thread that sent the request.
#[derive(Default)]
struct ReplySlot(Mutex<SlotState>);

#[derive(Default)]
struct SlotState {
    reply: Option<Reply>,
    /// The thread to wake when the reply arrives. The waiter sets it before it parks.
    waiter: Option<Thread>,
}

impl ReplySlot {
    fn fill(&self, reply: Reply) {
        let waiter = {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            state.reply = Some(reply);
            state.waiter.take()
        };
        if let Some(waiter) = waiter {
            waiter.unpark();
        }
    }

    /// Takes the reply if it arrived. If not, sets the current thread as the waiter. The
    /// lock covers the check and the set, so a reply that arrives before the park unparks
    /// this thread and the park returns at once.
    fn take_or_wait(&self) -> Option<Reply> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let reply = state.reply.take();
        if reply.is_none() && state.waiter.is_none() {
            state.waiter = Some(thread::current());
        }
        reply
    }
}

/// Requests awaiting their responses, by request number.
#[derive(Default)]
struct Waiters {
    pending: HashMap<u64, Arc<ReplySlot>>,
    /// Why the stream ended; all later requests fail with it.
    failed: Option<String>,
}

impl Waiters {
    /// Fails every waiting request and every later one.
    fn fail(&mut self, reason: String) {
        self.pending
            .drain()
            .for_each(|(_, slot)| slot.fill(Err(reason.clone())));
        self.failed = Some(reason);
    }
}

/// One bidirectional `State` stream runs per endpoint, shared across all bundles.
/// A reader task routes each response to the request with its id.
/// Bundles neither open connections nor block on each other's calls.
pub(super) struct StateClient {
    requests: UnboundedSender<StateRequest>,
    waiters: Arc<Mutex<Waiters>>,
    next_id: AtomicU64,
    /// Keeps the runtime of the stream while a channel uses the client.
    _runtime: Option<Arc<StateRuntime>>,
}

impl StateClient {
    pub(super) fn is_live(&self) -> bool {
        self.waiters.lock().is_ok_and(|w| w.failed.is_none())
    }

    pub(super) fn pending_requests(&self) -> usize {
        self.waiters.lock().map_or(0, |w| w.pending.len())
    }

    /// Opens the stream on `runtime`. Requests sent before it is open are queued.
    pub(super) fn connect(
        endpoint: &str,
        worker_id: &str,
        runtime: Result<Arc<StateRuntime>, String>,
    ) -> Self {
        let (requests, outbound) = mpsc::unbounded_channel();
        let waiters = Arc::new(Mutex::new(Waiters::default()));
        let fail = {
            let waiters = Arc::clone(&waiters);
            move |reason: String| {
                error!("{reason}");
                if let Ok(mut w) = waiters.lock() {
                    w.fail(reason);
                }
            }
        };
        let (endpoint, worker_id) = (endpoint.to_string(), worker_id.to_string());
        let route = Arc::clone(&waiters);
        let stream = async move {
            let channel = grpc::channel(&endpoint).await.map_err(|e| {
                format!("Failed to connect to the state endpoint '{endpoint}': {e}")
            })?;
            let mut request = Request::new(UnboundedReceiverStream::new(outbound));
            if !worker_id.is_empty() {
                grpc::attach_worker_id(&mut request, &worker_id);
            }
            let mut responses = BeamFnStateClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .state(request)
                .await
                .map_err(|e| format!("State stream to '{endpoint}' rejected: {e}"))?
                .into_inner();
            let reason = loop {
                match responses.message().await {
                    Ok(Some(response)) => {
                        let slot = response
                            .id
                            .strip_prefix(REQUEST_ID_PREFIX)
                            .and_then(|number| number.parse().ok())
                            .and_then(|number| route.lock().ok()?.pending.remove(&number));
                        match slot {
                            Some(slot) => slot.fill(Ok(response)),
                            // A page iterator that stops early drops its prefetched GET.
                            None => debug!(
                                "Dropping state response '{}' that no request is waiting for",
                                response.id
                            ),
                        }
                    }
                    Ok(None) => break format!("State stream to '{endpoint}' closed by runner"),
                    Err(e) => break format!("State stream to '{endpoint}' failed: {e}"),
                }
            };
            Err::<(), String>(reason)
        };
        let runtime = match runtime {
            Ok(runtime) => {
                runtime.spawn(async move {
                    if let Err(reason) = stream.await {
                        fail(reason);
                    }
                });
                Some(runtime)
            }
            Err(e) => {
                fail(format!("State runtime unavailable: {e}"));
                None
            }
        };
        Self {
            requests,
            waiters,
            next_id: AtomicU64::new(1),
            _runtime: runtime,
        }
    }

    /// Sends `request` with a new id and returns the response.
    pub(super) fn call(self: &Arc<Self>, request: StateRequest) -> Reply {
        self.send(request)?.wait()
    }

    /// Sends `request` with a new id. The reply arrives in the returned [`PendingReply`].
    pub(super) fn send(self: &Arc<Self>, request: StateRequest) -> Result<PendingReply, String> {
        let number = self.next_id.fetch_add(1, Ordering::Relaxed);
        let slot = Arc::new(ReplySlot::default());
        {
            let mut waiters = self.waiters.lock().map_err(|e| e.to_string())?;
            if let Some(reason) = &waiters.failed {
                return Err(reason.clone());
            }
            waiters.pending.insert(number, Arc::clone(&slot));
        }
        self.requests
            .send(StateRequest {
                id: format!("{REQUEST_ID_PREFIX}{number}"),
                ..request
            })
            .map_err(|_| "State gRPC request stream closed".to_string())?;
        Ok(PendingReply {
            client: Arc::clone(self),
            number,
            slot,
            filled: false,
        })
    }
}

/// A sent state request whose reply has not been read. Any thread can wait for the reply.
/// A drop before the reply arrives removes the request from the waiters.
#[must_use = "a state request fails silently unless its reply is read"]
pub struct PendingReply {
    client: Arc<StateClient>,
    number: u64,
    slot: Arc<ReplySlot>,
    /// The reader task filled the slot, so it also removed the request from the waiters.
    filled: bool,
}

impl PendingReply {
    /// Waits for the reply. A reply with an error is an `Err`.
    pub(super) fn wait(mut self) -> Reply {
        let reply = wait_for(&self.slot)
            .ok_or_else(|| format!("No state response within {STATE_RESPONSE_TIMEOUT:?}"))?;
        self.filled = true;
        match reply? {
            res if !res.error.is_empty() => Err(format!("Runner state error: {}", res.error)),
            res => Ok(res),
        }
    }

    /// Waits for the reply of a mutation.
    pub fn finish(self) -> Result<(), String> {
        self.wait().map(|_| ())
    }
}

impl fmt::Debug for PendingReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingReply")
            .field("number", &self.number)
            .field("filled", &self.filled)
            .finish()
    }
}

impl Drop for PendingReply {
    fn drop(&mut self) {
        if !self.filled
            && let Ok(mut w) = self.client.waiters.lock()
        {
            w.pending.remove(&self.number);
        }
    }
}

/// Waits up to [`STATE_RESPONSE_TIMEOUT`] for the reply in `slot`, or `None` at the timeout.
/// The thread does not spin: a spin costs a sequential caller more CPU than the wakeup that
/// it saves. The wait blocks the thread; the streams run on their own runtime, so they
/// continue.
fn wait_for(slot: &ReplySlot) -> Option<Reply> {
    let deadline = Instant::now() + STATE_RESPONSE_TIMEOUT;
    loop {
        if let Some(reply) = slot.take_or_wait() {
            return Some(reply);
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        thread::park_timeout(left);
    }
}
