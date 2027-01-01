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

//! Async `MutateRows` execution, server push-back flow control, and partial-failure retries.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use beam::destinations::DestinationErrors;
use beam::metrics::{ApiRequest, Metrics};
use beam::retry::{Decision, RetryWaits};
use tokio::task::JoinError;
use tokio::time::Instant as Clock;
use tonic::Code;

use super::batch::{BatchOutcome, partition_outcomes};
use super::decode::PendingEntry;
use super::options::WriteOptions;
use crate::bigtable::METRICS;
use crate::bigtable::client::{BigtableClient, RoutingCookies};
use crate::bigtable::proto::{MutateRowsRequest, MutateRowsResponse, Status};
use crate::bigtable::retry::{DEFAULT_RETRY, decision, status_name, wait_before_retry};
use crate::bigtable::target::WriteTarget;

#[derive(Default)]
struct BatchStats {
    mutations_written: u64,
    bytes_written: u64,
    write_retries: u64,
}

impl BatchStats {
    fn record(self) {
        if self.mutations_written > 0 {
            Metrics::counter(METRICS, "mutations_written")
                .inc_by(i64::try_from(self.mutations_written).unwrap_or(i64::MAX));
        }
        if self.bytes_written > 0 {
            Metrics::counter(METRICS, "bytes_written")
                .inc_by(i64::try_from(self.bytes_written).unwrap_or(i64::MAX));
        }
        if self.write_retries > 0 {
            Metrics::counter(METRICS, "write_retries")
                .inc_by(i64::try_from(self.write_retries).unwrap_or(i64::MAX));
        }
    }
}

/// The result of one `MutateRows` task, paired with its counters for worker-thread recording.
pub(super) struct MutateOutcome {
    result: Result<Vec<(PendingEntry, Status)>, String>,
    stats: BatchStats,
}

impl MutateOutcome {
    /// Records the task's metrics on the worker thread and returns any rejected entries.
    pub(super) fn settle(
        result: Result<Self, JoinError>,
    ) -> beam::Result<Vec<(PendingEntry, Status)>> {
        let outcome = result
            .map_err(|e| io::Error::other(format!("Bigtable MutateRows task panicked: {e}")))?;
        outcome.stats.record();
        outcome.result.map_err(beam::Error::msg)
    }
}

/// The flow-control gate of one `DoFn` instance. A batch does not start before the time that
/// the last `RateLimitInfo` push-back gives.
#[derive(Debug)]
pub(super) struct FlowGate {
    origin: Clock,
    /// Milliseconds after `origin` when new batches can start.
    resume_at_ms: AtomicU64,
}

impl FlowGate {
    pub(super) fn new() -> Self {
        Self {
            origin: Clock::now(),
            resume_at_ms: AtomicU64::new(0),
        }
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Holds back the batches that start in the next `delay`.
    fn push_back(&self, delay: Duration) {
        let resume_at = self
            .now_ms()
            .saturating_add(u64::try_from(delay.as_millis()).unwrap_or(u64::MAX));
        self.resume_at_ms.fetch_max(resume_at, Ordering::Relaxed);
    }

    /// The time until the gate opens, or `None` when it is open.
    fn closed_for(&self) -> Option<Duration> {
        let ms = self
            .resume_at_ms
            .load(Ordering::Relaxed)
            .saturating_sub(self.now_ms());
        (ms > 0).then(|| Duration::from_millis(ms))
    }

    /// Waits until the gate opens, and adds each wait to `waits` as throttling. A push-back
    /// that arrives during a wait holds the batch until its own time.
    pub(super) async fn pass(&self, waits: &RetryWaits) {
        while let Some(wait) = self.closed_for() {
            tokio::time::sleep(wait).await;
            waits.add(Decision::Wait(wait), wait);
        }
    }
}

/// The fixed inputs of the `MutateRows` calls of one batch.
pub(super) struct MutateCall {
    pub(super) client: Arc<BigtableClient>,
    pub(super) options: Arc<WriteOptions>,
    pub(super) target: Arc<WriteTarget>,
    pub(super) mutates: ApiRequest,
    pub(super) destination_errors: DestinationErrors,
}

/// With [`DestinationErrors::ToFailures`], a missing, denied or invalid target rejects the
/// entries that are left, so they go to the failures output. Else the batch fails.
fn reject_target(
    destination_errors: DestinationErrors,
    status: &tonic::Status,
    remaining: Vec<PendingEntry>,
    mut rejected: Vec<(PendingEntry, Status)>,
    message: String,
) -> Result<Vec<(PendingEntry, Status)>, String> {
    let target_error = matches!(
        status.code(),
        Code::NotFound | Code::PermissionDenied | Code::InvalidArgument
    );
    if destination_errors != DestinationErrors::ToFailures || !target_error {
        return Err(message);
    }
    let rpc_status = Status {
        code: i32::from(status.code()),
        message: status.message().to_string(),
        ..Status::default()
    };
    rejected.extend(
        remaining
            .into_iter()
            .map(|entry| (entry, rpc_status.clone())),
    );
    Ok(rejected)
}

pub(super) async fn mutate_batch_with_retry(
    call: &MutateCall,
    mut remaining: Vec<PendingEntry>,
    gate: &FlowGate,
    waits: &RetryWaits,
) -> MutateOutcome {
    let MutateCall {
        client,
        options,
        target,
        mutates,
        destination_errors,
    } = call;
    let retry_policy = DEFAULT_RETRY;
    let app_profile = options.app_profile_id.as_deref();
    let routing_header = target.routing_header(app_profile);
    let mut cookies = RoutingCookies::default();
    let mut all_rejected: Vec<(PendingEntry, Status)> = Vec::new();
    let mut attempt = 0u32;
    let resource = target.resource_name();
    let mut stats = BatchStats::default();

    while !remaining.is_empty() {
        // The request takes its entries, and a retry sends the failed entries again, so each
        // attempt copies them. Keys, qualifiers and values are `Bytes`: the copy shares their
        // buffers and allocates only the family names.
        let mut request = MutateRowsRequest {
            entries: remaining.iter().map(|p| p.entry.clone()).collect(),
            ..MutateRowsRequest::default()
        };
        target.apply_to_mutate(&mut request, app_profile);

        let started = Clock::now();
        let stream_res = tokio::time::timeout(
            options.attempt_timeout,
            client.mutate_rows(request, &routing_header, &mut cookies),
        )
        .await;
        match &stream_res {
            Ok(Ok(_)) => {}
            Ok(Err(status)) => mutates.record(status_name(status), started.elapsed()),
            Err(_) => mutates.record("deadline_exceeded", started.elapsed()),
        }

        let mut stream = match stream_res {
            Ok(Ok(stream)) => stream,
            Ok(Err(status))
                if retry_policy.allows_retry(attempt) && decision(&status) != Decision::Stop =>
            {
                let cause = status.to_string();
                wait_before_retry(
                    retry_policy,
                    attempt,
                    decision(&status),
                    waits,
                    "MutateRows",
                    &resource,
                    &cause,
                )
                .await;
                stats.write_retries += 1;
                attempt += 1;
                continue;
            }
            Ok(Err(status)) => {
                let message = format!("Bigtable MutateRows failed on {resource}: {status}");
                let result = reject_target(
                    *destination_errors,
                    &status,
                    remaining,
                    all_rejected,
                    message,
                );
                return MutateOutcome { result, stats };
            }
            Err(_) if retry_policy.allows_retry(attempt) => {
                wait_before_retry(
                    retry_policy,
                    attempt,
                    Decision::Backoff,
                    waits,
                    "MutateRows",
                    &resource,
                    "connect timed out",
                )
                .await;
                stats.write_retries += 1;
                attempt += 1;
                continue;
            }
            Err(_) => {
                return MutateOutcome {
                    result: Err(format!(
                        "Bigtable MutateRows connect timed out on {resource}"
                    )),
                    stats,
                };
            }
        };

        let mut responses: Vec<MutateRowsResponse> = Vec::new();
        let mut stream_status_err: Option<tonic::Status> = None;

        loop {
            match tokio::time::timeout(options.attempt_timeout, stream.message()).await {
                Ok(Ok(Some(resp))) => responses.push(resp),
                Ok(Ok(None)) => break,
                Ok(Err(status)) => {
                    cookies.extract(status.metadata());
                    stream_status_err = Some(status);
                    break;
                }
                Err(_) => {
                    stream_status_err = Some(tonic::Status::deadline_exceeded(
                        "MutateRows stream timed out",
                    ));
                    break;
                }
            }
        }
        let status = stream_status_err.as_ref().map_or("ok", status_name);
        mutates.record(status, started.elapsed());

        if let Some(status) = &stream_status_err
            && decision(status) == Decision::Stop
            && responses.is_empty()
        {
            let message = format!("Bigtable MutateRows stream failed on {resource}: {status}");
            let result = reject_target(
                *destination_errors,
                status,
                remaining,
                all_rejected,
                message,
            );
            return MutateOutcome { result, stats };
        }

        let attempt_count = remaining.len();
        let attempt_bytes: u64 = remaining.iter().map(|e| e.byte_size as u64).sum();
        match partition_outcomes(remaining, responses, options.enable_flow_control) {
            BatchOutcome::AllSucceeded { server_backoff } => {
                stats.mutations_written += attempt_count as u64;
                stats.bytes_written += attempt_bytes;
                if let Some(delay) = server_backoff {
                    gate.push_back(delay);
                }
                return MutateOutcome {
                    result: Ok(all_rejected),
                    stats,
                };
            }
            BatchOutcome::Partial {
                retryable,
                rejected,
                server_backoff,
                throttled,
            } => {
                let retry_bytes: u64 = retryable.iter().map(|e| e.byte_size as u64).sum();
                let rej_bytes: u64 = rejected.iter().map(|(e, _)| e.byte_size as u64).sum();
                let succeeded = attempt_count.saturating_sub(retryable.len() + rejected.len());
                stats.mutations_written += succeeded as u64;
                stats.bytes_written += attempt_bytes.saturating_sub(retry_bytes + rej_bytes);
                all_rejected.extend(rejected);
                if retryable.is_empty() {
                    if let Some(delay) = server_backoff {
                        gate.push_back(delay);
                    }
                    return MutateOutcome {
                        result: Ok(all_rejected),
                        stats,
                    };
                }
                // A permanent stream status fails at once. The `RateLimitInfo` delay is a floor
                // for the retry wait, and it and `RESOURCE_EXHAUSTED` count as push-back.
                let stream_decision = stream_status_err.as_ref().map(|s| (s, decision(s)));
                let retry = match (stream_decision, throttled) {
                    (Some((status, Decision::Stop)), _) => {
                        let message = format!(
                            "Bigtable MutateRows stream failed on {resource} \
                             with {} entries remaining: {status}",
                            retryable.len(),
                        );
                        let result = reject_target(
                            *destination_errors,
                            status,
                            retryable,
                            all_rejected,
                            message,
                        );
                        return MutateOutcome { result, stats };
                    }
                    (Some((_, retry @ (Decision::Throttled | Decision::Wait(_)))), _) => retry,
                    (_, true) => Decision::Throttled,
                    (Some((_, Decision::Backoff)) | None, false) => Decision::Backoff,
                };
                if !retry_policy.allows_retry(attempt) {
                    let msg = match stream_status_err {
                        Some(s) => s.to_string(),
                        None => "transient per-row MutateRows error".to_string(),
                    };
                    return MutateOutcome {
                        result: Err(format!(
                            "Bigtable MutateRows exhausted {} retries for {} entries on {resource}: {msg}",
                            retry_policy.retries(),
                            retryable.len(),
                        )),
                        stats,
                    };
                }
                let retry = match (server_backoff, retry.wait(retry_policy, attempt)) {
                    (Some(floor), Some(wait)) => Decision::Wait(wait.max(floor)),
                    (_, _) => retry,
                };
                let entries = retryable.len();
                let cause = format!("{entries} entries failed");
                wait_before_retry(
                    retry_policy,
                    attempt,
                    retry,
                    waits,
                    "MutateRows",
                    &resource,
                    &cause,
                )
                .await;
                stats.write_retries += 1;
                attempt += 1;
                remaining = retryable;
            }
        }
    }

    MutateOutcome {
        result: Ok(all_rejected),
        stats,
    }
}
