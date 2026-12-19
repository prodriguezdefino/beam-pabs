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

//! Unit tests for `BeamFnLoggingLayer`, tracing spans, filtering, and log level resolution.

use std::error::Error as StdError;
use std::io::{Error as IoError, ErrorKind};

use prost_types::value::Kind;
use tokio::sync::mpsc;
use tracing::Level;
use tracing_subscriber::layer::SubscriberExt;

use beam::internals::MetricsScope;
use beam_harness::logging::{
    BeamFnLoggingHandle, BeamFnLoggingLayer, LOG_QUEUE_BATCHES, LogLevels, LoggingClient,
};
use beam_model::fn_execution::{LogEntry, log_entry};

use crate::common::within;

/// Runs `body` under a subscriber wired to a fresh layer and returns the entries it produced.
/// `with_default` installs the subscriber for this thread only, so tests stay independent.
async fn capture_entries(body: impl FnOnce()) -> Vec<LogEntry> {
    let handle = BeamFnLoggingHandle::new();
    let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let client = LoggingClient::new(tx);
    handle.set_client(client.clone());

    let subscriber = tracing_subscriber::registry().with(BeamFnLoggingLayer::new(handle));
    tracing::subscriber::with_default(subscriber, body);

    client.flush().await;
    within("a batch of captured entries", rx.recv())
        .await
        .expect("expected a batch of captured entries")
        .log_entries
}

#[tokio::test]
async fn test_beam_fn_logging_layer_with_tracing() {
    let handle = BeamFnLoggingHandle::new();
    let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let client = LoggingClient::new(tx);
    handle.set_client(client.clone());

    let layer = BeamFnLoggingLayer::new(handle);
    let subscriber = tracing_subscriber::registry().with(layer);

    tracing::subscriber::with_default(subscriber, || {
        tracing::info!("Test info message");
        tracing::warn!("Test warn message");
        tracing::error!("Test error message");

        // An event in a span takes instruction_id and transform_id from the span.
        let span = tracing::info_span!(
            "bundle_test",
            instruction_id = "test-instruction-999",
            transform_id = "test-transform-888"
        );
        let _enter = span.enter();
        tracing::info!("Inside bundle span");
    });

    client.flush().await;
    let batch = within("the batch of emitted events", rx.recv())
        .await
        .expect("expected batch with emitted events");
    assert_eq!(batch.log_entries.len(), 4);

    assert_eq!(
        batch.log_entries[0].severity,
        log_entry::severity::Enum::Info as i32
    );
    assert_eq!(batch.log_entries[0].message, "Test info message");
    assert!(batch.log_entries[0].instruction_id.is_empty());

    assert_eq!(
        batch.log_entries[1].severity,
        log_entry::severity::Enum::Warn as i32
    );
    assert_eq!(batch.log_entries[1].message, "Test warn message");

    assert_eq!(
        batch.log_entries[2].severity,
        log_entry::severity::Enum::Error as i32
    );
    assert_eq!(batch.log_entries[2].message, "Test error message");

    assert_eq!(batch.log_entries[3].message, "Inside bundle span");
    assert_eq!(batch.log_entries[3].instruction_id, "test-instruction-999");
    assert_eq!(batch.log_entries[3].transform_id, "test-transform-888");
}

#[tokio::test]
async fn test_transport_filtering() {
    let handle = BeamFnLoggingHandle::new();
    let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let client = LoggingClient::new(tx);
    handle.set_client(client.clone());

    let layer = BeamFnLoggingLayer::new(handle);
    let subscriber = tracing_subscriber::registry().with(layer);

    tracing::subscriber::with_default(subscriber, || {
        // The layer drops events from internal transport targets.
        tracing::event!(
            target: "tonic::transport::channel",
            Level::INFO,
            "gRPC connect"
        );
        tracing::event!(
            target: "hyper::proto::h2",
            Level::DEBUG,
            "HTTP/2 frame"
        );
        tracing::event!(
            target: "beam_harness::logging",
            Level::INFO,
            "Internal logging msg"
        );

        // The layer keeps events from SDK targets.
        tracing::info!("Valid SDK event");
    });

    client.flush().await;
    let batch = within("the filtered batch", rx.recv())
        .await
        .expect("expected batch");
    assert_eq!(batch.log_entries.len(), 1);
    assert_eq!(batch.log_entries[0].message, "Valid SDK event");
}

#[tokio::test]
async fn debug_and_trace_events_map_to_their_own_severities() {
    // The harness logs routine per-bundle messages at DEBUG, so levels must not collapse to INFO.
    let entries = capture_entries(|| {
        tracing::debug!("a debug message");
        tracing::trace!("a trace message");
    })
    .await;

    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].severity, log_entry::severity::Enum::Debug as i32);
    assert_eq!(entries[0].message, "a debug message");
    assert_eq!(entries[1].severity, log_entry::severity::Enum::Trace as i32);
    assert_eq!(entries[1].message, "a trace message");
}

#[tokio::test]
async fn metadata_recorded_after_span_creation_is_picked_up() {
    // Fields declared as `Empty` and filled in later go through `Layer::on_record`.
    let entries = capture_entries(|| {
        let span = tracing::info_span!(
            "deferred",
            instruction_id = tracing::field::Empty,
            transform_id = tracing::field::Empty
        );
        span.record("instruction_id", "instr-late");
        span.record("transform_id", "transform-late");

        let _enter = span.enter();
        tracing::info!("after record");
    })
    .await;

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].instruction_id, "instr-late");
    assert_eq!(entries[0].transform_id, "transform-late");
}

#[tokio::test]
async fn an_event_in_a_metrics_scope_names_the_running_transform() {
    let entries = capture_entries(|| {
        let _scope = MetricsScope::enter_process_wide("scoped-transform".into());
        tracing::info!("from user code");
    })
    .await;

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].transform_id, "scoped-transform");
}

#[test]
fn rust_log_replaces_the_level_options() {
    let overrides = ["beam_harness::data=debug".to_string()];

    let from_env = LogLevels::resolve(Some("warn,beam::io=trace"), Some("debug"), &overrides);
    assert!(!from_env.would_log("beam_harness::data", &Level::INFO));
    assert!(from_env.would_log("beam_harness::data", &Level::WARN));
    assert!(from_env.would_log("beam::io", &Level::TRACE));

    let from_options = LogLevels::resolve(None, Some("warn"), &overrides);
    assert!(!from_options.would_log("beam_harness::control", &Level::INFO));
    assert!(from_options.would_log("beam_harness::data::outbound", &Level::DEBUG));
    assert!(!from_options.would_log("beam_harness::data", &Level::TRACE));

    let blank_env = LogLevels::resolve(Some("  "), Some("error"), &[]);
    assert!(!blank_env.would_log("beam_harness", &Level::WARN));
}

#[test]
fn levels_that_do_not_parse_fall_back_to_info() {
    let bad_overrides = [
        "no_level".to_string(),
        "=debug".to_string(),
        "t=loud".to_string(),
    ];
    for levels in [
        LogLevels::resolve(Some("beam_harness=loud"), None, &[]),
        LogLevels::resolve(None, Some("loud"), &bad_overrides),
        LogLevels::resolve(None, None, &[]),
    ] {
        assert!(levels.would_log("t", &Level::INFO), "{levels:?}");
        assert!(!levels.would_log("t", &Level::DEBUG), "{levels:?}");
    }
}

#[tokio::test]
async fn typed_fields_become_typed_custom_data() {
    let entries = capture_entries(|| {
        tracing::info!(
            count = 7i64,
            size = 9u64,
            enabled = true,
            name = "bundle",
            "with fields"
        );
    })
    .await;

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].message, "with fields");

    let fields = &entries[0]
        .custom_data
        .as_ref()
        .expect("custom fields must be attached")
        .fields;

    assert_eq!(fields["count"].kind, Some(Kind::NumberValue(7.0)));
    assert_eq!(fields["size"].kind, Some(Kind::NumberValue(9.0)));
    assert_eq!(fields["enabled"].kind, Some(Kind::BoolValue(true)));
    assert_eq!(
        fields["name"].kind,
        Some(Kind::StringValue("bundle".to_string()))
    );
}

#[tokio::test]
async fn entries_carry_their_source_location_and_thread() {
    let entries = capture_entries(|| tracing::info!("located")).await;

    assert_eq!(entries.len(), 1);
    assert!(
        entries[0].log_location.contains("logging_layer_test.rs:"),
        "expected a file:line location, got '{}'",
        entries[0].log_location
    );
    assert!(
        !entries[0].thread.is_empty(),
        "every entry should name the thread that produced it"
    );
}

#[tokio::test]
async fn every_transport_target_prefix_is_filtered() {
    // Logging the transport that ships the logs would recurse, so all these prefixes are dropped.
    let entries = capture_entries(|| {
        tracing::event!(target: "h2::codec", Level::INFO, "framed write");
        tracing::event!(target: "rustls::session", Level::INFO, "handshake");
        tracing::event!(target: "tower::buffer", Level::INFO, "queued");
        tracing::info!("survives");
    })
    .await;

    let messages: Vec<&str> = entries.iter().map(|e| e.message.as_str()).collect();
    assert_eq!(
        messages,
        vec!["survives"],
        "only the SDK event should reach the handle"
    );
}

#[tokio::test]
async fn beam_metadata_comes_from_the_event_then_the_innermost_span_declaring_it() {
    type Case = (&'static str, fn(), (&'static str, &'static str));
    let cases: [Case; 5] = [
        (
            "the event wins over the span",
            || {
                let span = tracing::info_span!(
                    "outer",
                    instruction_id = "from-span",
                    transform_id = "from-span"
                );
                let _enter = span.enter();
                tracing::info!(
                    instruction_id = "from-event",
                    transform_id = "from-event",
                    "explicit metadata"
                );
            },
            ("from-event", "from-event"),
        ),
        (
            "the event sets only instruction_id",
            || {
                let span = tracing::info_span!(
                    "bundle",
                    instruction_id = "from-span",
                    transform_id = "from-span"
                );
                let _enter = span.enter();
                tracing::info!(instruction_id = "from-event", "partial");
            },
            ("from-event", "from-span"),
        ),
        (
            "the event sets only transform_id",
            || {
                let span = tracing::info_span!(
                    "bundle",
                    instruction_id = "from-span",
                    transform_id = "from-span"
                );
                let _enter = span.enter();
                tracing::info!(transform_id = "from-event", "partial");
            },
            ("from-span", "from-event"),
        ),
        (
            // The layer walks outwards until both ids are found.
            "each id from a different span",
            || {
                let outer = tracing::info_span!("outer", instruction_id = "instr-1");
                let _outer = outer.enter();
                let inner = tracing::info_span!("inner", transform_id = "transform-1");
                let _inner = inner.enter();
                tracing::info!("nested");
            },
            ("instr-1", "transform-1"),
        ),
        (
            "the innermost span wins",
            || {
                let outer =
                    tracing::info_span!("outer", instruction_id = "outer", transform_id = "outer");
                let _outer = outer.enter();
                let inner =
                    tracing::info_span!("inner", instruction_id = "inner", transform_id = "inner");
                let _inner = inner.enter();
                tracing::info!("nested");
            },
            ("inner", "inner"),
        ),
    ];
    for (case, body, expected) in cases {
        let entries = capture_entries(body).await;
        assert_eq!(entries.len(), 1, "{case}");
        assert_eq!(
            (
                entries[0].instruction_id.as_str(),
                entries[0].transform_id.as_str()
            ),
            expected,
            "{case}"
        );
        // Beam metadata is promoted to dedicated fields, never duplicated into custom data.
        assert!(entries[0].custom_data.is_none(), "{case}");
    }
}

#[derive(Debug, thiserror::Error)]
#[error("root error")]
struct TestRootError {
    #[source]
    source: TestMiddleError,
}

#[derive(Debug, thiserror::Error)]
#[error("middle error")]
struct TestMiddleError {
    #[source]
    source: IoError,
}

#[derive(Debug, thiserror::Error)]
#[error("plain leaf error")]
struct TestLeafError;

/// An error with a source chain populates trace and keeps the root in message.
#[tokio::test]
async fn a_log_event_with_an_error_source_chain_produces_log_entry_trace_with_the_chain() {
    let err = TestRootError {
        source: TestMiddleError {
            source: IoError::new(ErrorKind::ConnectionReset, "connection reset"),
        },
    };

    let entries = capture_entries(|| {
        tracing::error!(error = &err as &dyn StdError, "bundle execution failed");
    })
    .await;

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].severity, log_entry::severity::Enum::Error as i32);
    assert_eq!(entries[0].message, "bundle execution failed: root error");
    assert_eq!(
        entries[0].trace,
        "root error\nmiddle error\nconnection reset"
    );
}

/// An error without a source chain leaves trace empty.
#[tokio::test]
async fn a_log_event_with_an_error_without_sources_leaves_trace_empty() {
    let err = TestLeafError;

    let entries = capture_entries(|| {
        tracing::error!(error = &err as &dyn StdError, "bundle execution failed");
    })
    .await;

    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].message,
        "bundle execution failed: plain leaf error"
    );
    assert!(
        entries[0].trace.is_empty(),
        "trace must be empty when the error has no source chain"
    );
}

/// A log event without message text uses the error's display text.
#[tokio::test]
async fn an_error_logged_without_message_text_uses_the_error_display() {
    let err = TestRootError {
        source: TestMiddleError {
            source: IoError::new(ErrorKind::BrokenPipe, "broken pipe"),
        },
    };

    let entries = capture_entries(|| {
        tracing::error!(error = &err as &dyn StdError);
    })
    .await;

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].message, "root error");
    assert_eq!(entries[0].trace, "root error\nmiddle error\nbroken pipe");
}

/// An error recorded with a custom field name like 'err' populates trace and message.
#[tokio::test]
async fn an_error_field_named_err_populates_trace_and_message() {
    let err = TestRootError {
        source: TestMiddleError {
            source: IoError::new(ErrorKind::PermissionDenied, "permission denied"),
        },
    };

    let entries = capture_entries(|| {
        tracing::error!(err = &err as &dyn StdError, "access failed");
    })
    .await;

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].message, "access failed: root error");
    assert_eq!(
        entries[0].trace,
        "root error\nmiddle error\npermission denied"
    );
}
