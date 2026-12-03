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

//! The status names and retry decisions of failed catalog calls.

use std::error::Error as StdError;
use std::time::Duration;

use beam::retry::Decision;
use iceberg::ErrorKind;
use reqwest::header::{HeaderMap, RETRY_AFTER};

/// The status name of a failed catalog call for the I/O request metrics.
pub fn catalog_status(error: &iceberg::Error) -> &'static str {
    match error.kind() {
        ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound => "not_found",
        ErrorKind::TableAlreadyExists | ErrorKind::NamespaceAlreadyExists => "already_exists",
        ErrorKind::CatalogCommitConflicts => "aborted",
        ErrorKind::PreconditionFailed => "failed_precondition",
        ErrorKind::DataInvalid => "invalid_argument",
        ErrorKind::FeatureUnsupported => "unimplemented",
        _ if is_throttled_catalog_error(error) => "resource_exhausted",
        _ => "unknown",
    }
}

/// Returns how to retry a failed Iceberg catalog call.
pub fn catalog_decision(error: &iceberg::Error) -> Decision {
    match error.kind() {
        ErrorKind::CatalogCommitConflicts => Decision::Backoff,
        ErrorKind::TableNotFound
        | ErrorKind::NamespaceNotFound
        | ErrorKind::TableAlreadyExists
        | ErrorKind::NamespaceAlreadyExists
        | ErrorKind::PreconditionFailed
        | ErrorKind::DataInvalid
        | ErrorKind::FeatureUnsupported => Decision::Stop,
        _ => {
            if is_throttled_catalog_error(error) {
                return Decision::Throttled;
            }
            if let Some(req) = reqwest_source(error) {
                if let Some(status) = req.status() {
                    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                        return Decision::Throttled;
                    }
                    return if is_transient_http(status.as_u16()) {
                        Decision::Backoff
                    } else {
                        Decision::Stop
                    };
                }
                if !req.is_builder() && !req.is_decode() {
                    return Decision::Backoff;
                }
            }
            if error.retryable() || is_transient_catalog_text(&format!("{error:?}")) {
                Decision::Backoff
            } else {
                Decision::Stop
            }
        }
    }
}

/// Parses a numeric delta-seconds `Retry-After` header.
pub fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds: u64 = headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Some(Duration::from_secs(seconds))
}

fn is_transient_http(code: u16) -> bool {
    matches!(code, 408 | 429 | 500 | 502 | 503 | 504)
}

fn reqwest_source<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a reqwest::Error> {
    let mut current = Some(error);
    while let Some(err) = current {
        if let Some(req) = err.downcast_ref::<reqwest::Error>() {
            return Some(req);
        }
        current = err.source();
    }
    None
}

/// Returns whether `error` reflects HTTP 429 or server rate limiting.
fn is_throttled_catalog_error(error: &iceberg::Error) -> bool {
    if reqwest_source(error)
        .is_some_and(|req| req.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS))
    {
        return true;
    }
    let text = format!("{error:?}").to_ascii_lowercase();
    text.contains("429 too many")
        || text.contains("status: 429")
        || text.contains("http 429")
        || text.contains("code: 429")
        || text.contains("\"code\":429")
        || text.contains("\"code\": 429")
        || text.contains("too many requests")
        || text.contains("rate limit")
        || text.contains("resource_exhausted")
}

/// Returns whether a formatted `iceberg::Error` names a transient HTTP status.
fn is_transient_catalog_text(debug: &str) -> bool {
    let text = debug.to_ascii_lowercase();
    [
        "status: 408",
        "status: 500",
        "status: 502",
        "status: 503",
        "status: 504",
        "http 408",
        "http 500",
        "http 502",
        "http 503",
        "http 504",
        "408 request timeout",
        "500 internal server error",
        "502 bad gateway",
        "503 service unavailable",
        "504 gateway timeout",
    ]
    .iter()
    .any(|needle| text.contains(needle))
}

/// Failure of one HTTP attempt of [`Connection`].
pub(super) enum SendError {
    Http {
        status: reqwest::StatusCode,
        retry_after: Option<Duration>,
        message: String,
    },
    Transport(reqwest::Error),
    Other(beam::Error),
}

impl From<SendError> for beam::Error {
    fn from(error: SendError) -> Self {
        match error {
            SendError::Http { message, .. } => Self::msg(message),
            SendError::Transport(err) => err.into(),
            SendError::Other(err) => err,
        }
    }
}

pub(super) fn send_decision(error: &SendError) -> Decision {
    match error {
        SendError::Http {
            status,
            retry_after,
            ..
        } => match (status.as_u16(), *retry_after) {
            (429 | 503, Some(delay)) => Decision::Wait(delay),
            (429, None) => Decision::Throttled,
            (408 | 500 | 502 | 503 | 504, _) => Decision::Backoff,
            _ => Decision::Stop,
        },
        SendError::Transport(err) if !err.is_builder() && !err.is_decode() => Decision::Backoff,
        SendError::Transport(_) | SendError::Other(_) => Decision::Stop,
    }
}
