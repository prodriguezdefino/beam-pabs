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

//! Fn API state channels, page iteration, and per-endpoint client pooling.

mod transport;

use std::collections::HashMap;
use std::mem;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Instant;

use beam::coders::{CoderError, PageStream, StateStreamReader};
use beam_model::fn_execution::{
    ProcessBundleDescriptor, StateAppendRequest, StateClearRequest, StateGetRequest, StateKey,
    StateRequest, state_key, state_request, state_response,
};
use tracing::debug;

use super::get_stats::{StateGetStats, StateGetTotals};
use transport::{Reply, StateClient, StateRuntime};

pub(crate) use transport::PendingReply;

/// The state streams of one worker, one per endpoint. Bundles share them. A stream that
/// ended is replaced at the next request for a channel to its endpoint.
pub struct StateClients {
    worker_id: String,
    clients: Mutex<HashMap<String, Arc<StateClient>>>,
    /// Starts at the first stream, so a worker without state has no state thread.
    runtime: OnceLock<Result<Arc<StateRuntime>, String>>,
}

impl StateClients {
    /// Clients that send `worker_id` to the runner, so it can match each stream with the
    /// worker of the control stream.
    pub fn new(worker_id: String) -> Self {
        Self {
            worker_id,
            clients: Mutex::default(),
            runtime: OnceLock::new(),
        }
    }

    /// A channel for `instruction_id` to the state endpoint of `descriptor`, or `None` if
    /// the descriptor has none.
    pub fn channel(
        &self,
        instruction_id: &str,
        descriptor: &ProcessBundleDescriptor,
    ) -> Option<StateChannel> {
        descriptor
            .state_api_service_descriptor
            .as_ref()
            .map(|d| d.url.as_str())
            .filter(|url| !url.is_empty())
            .map(|url| self.channel_to(instruction_id, url))
    }

    /// A channel for `instruction_id` to the state service at `endpoint`.
    pub fn channel_to(&self, instruction_id: &str, endpoint: &str) -> StateChannel {
        StateChannel {
            client: self.client(endpoint),
            instruction_id: instruction_id.to_string(),
            get_stats: Arc::default(),
        }
    }

    /// The live client for `endpoint`. Connects a new one if there is none or the stream of
    /// the last one ended.
    fn client(&self, endpoint: &str) -> Arc<StateClient> {
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        match clients.get(endpoint).filter(|client| client.is_live()) {
            Some(client) => Arc::clone(client),
            None => {
                let client = Arc::new(StateClient::connect(
                    endpoint,
                    &self.worker_id,
                    self.runtime(),
                ));
                clients.insert(endpoint.to_string(), Arc::clone(&client));
                client
            }
        }
    }

    fn runtime(&self) -> Result<Arc<StateRuntime>, String> {
        self.runtime.get_or_init(StateRuntime::start).clone()
    }
}

/// One instruction's view of the runner's state service.
#[derive(Clone)]
pub struct StateChannel {
    client: Arc<StateClient>,
    instruction_id: String,
    /// The GET requests of this channel and of its clones.
    get_stats: Arc<StateGetStats>,
}

impl StateChannel {
    /// The GET requests of this channel and of its clones so far.
    pub fn state_get_totals(&self) -> StateGetTotals {
        self.get_stats.totals()
    }

    /// Requests on the stream of this channel that wait for a reply. All channels to the
    /// same endpoint share the stream. For tests.
    #[doc(hidden)]
    pub fn pending_requests(&self) -> usize {
        self.client.pending_requests()
    }

    /// Fetches all bytes for `state_key`, starting from an optional prefetched first page.
    pub(crate) fn get_with_prefetched(
        &self,
        state_key: &StateKey,
        prefetched: Option<PendingReply>,
    ) -> Result<Vec<u8>, String> {
        let first = match prefetched {
            Some(reply) => Ok(reply),
            None => self.send_get(state_key, Vec::new()),
        };
        let (mut all, next) = self.read_page(state_key, true, first)?;
        let mut next_sent = next.map(|token| self.send_get(state_key, token));
        while let Some(sent) = next_sent.take() {
            let (page, following) = self.read_page(state_key, false, sent)?;
            next_sent = following.map(|token| self.send_get(state_key, token));
            all.extend_from_slice(&page);
        }
        Ok(all)
    }

    /// Sends a GET for one page of `state_key` at `continuation_token` without waiting.
    pub(crate) fn start_get(
        &self,
        state_key: &StateKey,
        continuation_token: Vec<u8>,
    ) -> Result<PendingReply, String> {
        self.send_get(state_key, continuation_token)
    }

    /// Waits for a GET reply started by [`Self::start_get`] and returns its page and next token.
    pub(crate) fn finish_get(
        &self,
        state_key: &StateKey,
        first_page: bool,
        sent: Result<PendingReply, String>,
    ) -> Result<(Vec<u8>, Option<Vec<u8>>), String> {
        self.read_page(state_key, first_page, sent)
    }

    /// Fetches all bytes for the given state key and concatenates the pages.
    pub fn get(&self, state_key: StateKey) -> Result<Vec<u8>, String> {
        self.stream_pages(state_key)
            .map_err(|e| e.to_string())?
            .try_fold(Vec::new(), |mut all, page| {
                all.extend_from_slice(&page.map_err(|e| e.to_string())?);
                Ok(all)
            })
    }

    /// Sends an append of `data` to `state_key` and returns without waiting for the reply.
    /// The runner applies the requests of one stream in order.
    pub fn start_append(&self, state_key: StateKey, data: Vec<u8>) -> Result<PendingReply, String> {
        self.start(
            state_key,
            state_request::Request::Append(StateAppendRequest { data }),
        )
    }

    /// Sends a clear of `state_key` and returns without waiting for the reply.
    pub fn start_clear(&self, state_key: StateKey) -> Result<PendingReply, String> {
        self.start(
            state_key,
            state_request::Request::Clear(StateClearRequest {}),
        )
    }

    fn start(
        &self,
        state_key: StateKey,
        request: state_request::Request,
    ) -> Result<PendingReply, String> {
        debug!(
            key = ?state_key,
            request = write_summary(&request),
            "State write"
        );
        self.client.send(StateRequest {
            instruction_id: self.instruction_id.clone(),
            state_key: Some(state_key),
            request: Some(request),
            ..Default::default()
        })
    }

    /// Appends encoded element bytes to the given state key.
    pub fn append(&self, state_key: StateKey, data: Vec<u8>) -> Result<(), String> {
        self.call(
            state_key,
            state_request::Request::Append(StateAppendRequest { data }),
        )
        .map(|_| ())
    }

    /// Clears all elements from the given state key.
    pub fn clear(&self, state_key: StateKey) -> Result<(), String> {
        self.call(
            state_key,
            state_request::Request::Clear(StateClearRequest {}),
        )
        .map(|_| ())
    }

    /// Opens an iterator over the pages of `state_key`. When a page has a next page, the
    /// iterator sends the GET for it before it returns the page.
    pub fn stream_pages(&self, state_key: StateKey) -> Result<PageStream, CoderError> {
        Ok(Box::new(StatePageIterator {
            channel: self.clone(),
            state_key,
            next: NextPage::Token(Vec::new()),
        }))
    }

    /// One page of `state_key` from `continuation_token` (empty for the first page), and the
    /// token for the next page if there is one.
    pub(crate) fn fetch_page(
        &self,
        state_key: &StateKey,
        continuation_token: Vec<u8>,
    ) -> Result<(Vec<u8>, Option<Vec<u8>>), String> {
        let first_page = continuation_token.is_empty();
        let sent = self.send_get(state_key, continuation_token);
        self.read_page(state_key, first_page, sent)
    }

    /// Sends a GET of the page of `state_key` at `continuation_token`.
    fn send_get(
        &self,
        state_key: &StateKey,
        continuation_token: Vec<u8>,
    ) -> Result<PendingReply, String> {
        self.client.send(StateRequest {
            instruction_id: self.instruction_id.clone(),
            state_key: Some(state_key.clone()),
            request: Some(state_request::Request::Get(StateGetRequest {
                continuation_token,
            })),
            ..Default::default()
        })
    }

    /// Waits for the reply to a GET and counts the page. The wait time is only the time that
    /// this call blocks, not the time that the request was in flight before the call.
    fn read_page(
        &self,
        state_key: &StateKey,
        first_page: bool,
        sent: Result<PendingReply, String>,
    ) -> Result<(Vec<u8>, Option<Vec<u8>>), String> {
        let started = Instant::now();
        let response = sent.and_then(PendingReply::wait);
        let waited = started.elapsed();
        let page =
            response.and_then(|response| get_page(&response.id, first_page, response.response));
        self.get_stats
            .record(page.as_ref().map_or(0, |(data, _)| data.len()), waited);
        debug!(
            key = ?state_key,
            first_page,
            bytes = page.as_ref().map(|(data, _)| data.len()).ok(),
            more = page.as_ref().map(|(_, next)| next.is_some()).ok(),
            "State get"
        );
        page
    }

    fn call(&self, state_key: StateKey, request: state_request::Request) -> Reply {
        self.client.call(StateRequest {
            instruction_id: self.instruction_id.clone(),
            state_key: Some(state_key),
            request: Some(request),
            ..Default::default()
        })
    }
}

impl StateStreamReader for StateChannel {
    fn stream_runner_pages(&self, token: &[u8]) -> Result<PageStream, CoderError> {
        debug!(
            "StateChannel: stream_runner_pages opening channel for runner continuation token (len={})",
            token.len()
        );
        let state_key = StateKey {
            r#type: Some(state_key::Type::Runner(state_key::Runner {
                key: token.to_vec(),
            })),
        };
        self.stream_pages(state_key)
    }
}

/// Reads a state key one page at a time. It keeps at most one GET in flight: the GET of the
/// page after the page that it returned last. The runner sends that page while the caller
/// decodes the page before it.
struct StatePageIterator {
    channel: StateChannel,
    state_key: StateKey,
    next: NextPage,
}

/// What the next call of [`StatePageIterator::next`] does.
enum NextPage {
    /// Send the GET of the page at this token (empty for the first page), then wait for it.
    Token(Vec<u8>),
    /// Wait for the GET that was sent, or return the error of its send. A drop of the
    /// iterator removes the waiter of the GET.
    Sent(Result<PendingReply, String>),
    /// The last page or an error was returned.
    Done,
}

impl Iterator for StatePageIterator {
    type Item = Result<Vec<u8>, CoderError>;

    fn next(&mut self) -> Option<Self::Item> {
        let (sent, first_page) = match mem::replace(&mut self.next, NextPage::Done) {
            NextPage::Token(token) => {
                let first_page = token.is_empty();
                (self.channel.send_get(&self.state_key, token), first_page)
            }
            NextPage::Sent(sent) => (sent, false),
            NextPage::Done => return None,
        };
        let page = self.channel.read_page(&self.state_key, first_page, sent);
        Some(
            page.map(|(page, next)| {
                if let Some(token) = next {
                    self.next = NextPage::Sent(self.channel.send_get(&self.state_key, token));
                }
                page
            })
            .map_err(CoderError::StateStream),
        )
    }
}

/// Interprets the body of a reply to a Get request as one page of state.
///
/// Runners such as Dataflow reply to a read of empty state (an empty iterable side
/// input, an unset key) with an unset `response`. That means "empty" only on the first
/// page. On a continuation page it looks like a final page and truncates the iterable.
/// An unset response on continuation pages violates protocol, as does any non-Get reply.
fn get_page(
    req_id: &str,
    first_page: bool,
    response: Option<state_response::Response>,
) -> Result<(Vec<u8>, Option<Vec<u8>>), String> {
    match response {
        Some(state_response::Response::Get(get)) => {
            let next = (!get.continuation_token.is_empty()).then_some(get.continuation_token);
            Ok((get.data, next))
        }
        None if first_page => Ok((Vec::new(), None)),
        None => Err(format!(
            "Empty response to continuation of state request '{req_id}'; the iterable would be \
             truncated"
        )),
        other => Err(format!(
            "Expected a Get response for state request '{req_id}', got: {other:?}"
        )),
    }
}

/// The kind and the size of a state request, for the debug log.
fn write_summary(request: &state_request::Request) -> String {
    match request {
        state_request::Request::Append(append) => format!("append {} bytes", append.data.len()),
        state_request::Request::Clear(_) => "clear".to_string(),
        state_request::Request::Get(_) => "get".to_string(),
    }
}
