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

//! Unit tests for `LoggingClient` micro-batching, buffering, flushing, and shutdown drain.

use std::time::Duration;

use tokio::sync::mpsc;

use beam_harness::logging::{
    BeamFnLoggingHandle, LOG_QUEUE_BATCHES, LOG_QUEUE_ENTRIES, LoggingClient,
};
use beam_model::fn_execution::{LogEntry, log_entry};

use crate::common::within;

#[tokio::test]
async fn test_logging_client_micro_batching() {
    let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let client = LoggingClient::new(tx);

    (0..150).for_each(|i| {
        let _ = client.info(format!("Batch message {i}"));
    });

    // All 150 messages arrive, split across batches. A full batch holds 100 entries.
    let first_batch = within("the first batch", rx.recv())
        .await
        .expect("expected first batch of 100");
    let mut total_received = first_batch.log_entries.len();
    assert_eq!(first_batch.log_entries[0].message, "Batch message 0");

    client.flush().await;
    while total_received < 150 {
        if let Ok(Some(batch)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            total_received += batch.log_entries.len();
        } else {
            break;
        }
    }
    assert_eq!(total_received, 150);
}

#[tokio::test]
async fn test_startup_buffering_and_drain() {
    let handle = BeamFnLoggingHandle::new();
    assert_eq!(handle.buffered_count(), 0);
    assert!(!handle.has_client());

    let entry = LogEntry {
        severity: log_entry::severity::Enum::Info as i32,
        message: "Early startup message".to_string(),
        ..Default::default()
    };
    handle.send(entry);
    assert_eq!(handle.buffered_count(), 1);

    let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let client = LoggingClient::new(tx);
    handle.set_client(client.clone());
    assert!(handle.has_client());
    assert_eq!(handle.buffered_count(), 0);

    client.flush().await;
    let batch = within("the drained startup batch", rx.recv())
        .await
        .expect("expected drained startup batch");
    assert_eq!(batch.log_entries.len(), 1);
    assert_eq!(batch.log_entries[0].message, "Early startup message");
}

#[tokio::test]
async fn a_later_client_replaces_the_first_and_only_the_active_client_is_cleared() {
    let handle = BeamFnLoggingHandle::new();
    let (first_tx, _first_rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let first = LoggingClient::new(first_tx);
    let (second_tx, mut second_rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let second = LoggingClient::new(second_tx);

    handle.set_client(first.clone());
    handle.set_client(second.clone());
    handle.clear_client(&first);
    assert!(
        handle.has_client(),
        "clearing a replaced client keeps the active one"
    );
    handle.send(LogEntry {
        message: "to the second client".to_string(),
        ..Default::default()
    });
    second.flush().await;
    let batch = within("the second client's batch", second_rx.recv())
        .await
        .expect("a batch");
    assert_eq!(batch.log_entries[0].message, "to the second client");

    handle.clear_client(&second);
    assert!(!handle.has_client());
    handle.send(LogEntry::default());
    assert_eq!(
        handle.buffered_count(),
        1,
        "entries wait for the next client"
    );
}

#[test]
fn the_startup_buffer_drops_the_oldest_entries_when_full() {
    // Without a bound, a worker that never connects would grow the buffer until it is
    // killed. The cap keeps the newest entries, which are the ones worth reporting.
    const CAPACITY: usize = 2048;

    let handle = BeamFnLoggingHandle::new();
    for i in 0..CAPACITY + 10 {
        handle.send(LogEntry {
            severity: log_entry::severity::Enum::Info as i32,
            message: format!("entry {i}"),
            ..Default::default()
        });
    }

    assert_eq!(handle.buffered_count(), CAPACITY);
    assert!(!handle.has_client());
}

#[tokio::test(flavor = "current_thread")]
async fn a_full_log_queue_drops_entries_and_reports_how_many() {
    let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let client = LoggingClient::new(tx);

    // The batching task cannot run until this task yields, so the queue fills up.
    (0..LOG_QUEUE_ENTRIES + 5).for_each(|i| {
        client.info(format!("entry {i}")).expect("never blocks");
    });
    client.flush().await;

    let mut entries = Vec::new();
    while entries.len() < LOG_QUEUE_ENTRIES + 1 {
        let batch = within("a batch of queued entries", rx.recv())
            .await
            .expect("batch");
        entries.extend(batch.log_entries);
    }
    let warning = entries
        .iter()
        .find(|e| e.message == "Dropped 5 log entries: the logging stream fell behind")
        .expect("the overflow is reported");
    // The runner files entries by severity and time, so the note needs both.
    assert_eq!(warning.severity, log_entry::severity::Enum::Warn as i32);
    assert!(
        warning.timestamp.is_some(),
        "the dropped-entries warning must carry a timestamp"
    );
    assert_eq!(
        entries
            .iter()
            .filter(|e| e.message.starts_with("entry "))
            .count(),
        LOG_QUEUE_ENTRIES
    );
}

#[tokio::test]
async fn warn_and_error_helpers_emit_entries_with_their_severity() {
    let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let client = LoggingClient::new(tx);

    client.warn("a warning").unwrap();
    client.error("an error").unwrap();
    client.flush().await;

    let mut entries = Vec::new();
    while entries.len() < 2 {
        let batch = within("the warn and error entries", rx.recv())
            .await
            .unwrap();
        entries.extend(batch.log_entries);
    }

    let got: Vec<(i32, &str)> = entries
        .iter()
        .map(|e| (e.severity, e.message.as_str()))
        .collect();
    assert_eq!(
        got,
        vec![
            (log_entry::severity::Enum::Warn as i32, "a warning"),
            (log_entry::severity::Enum::Error as i32, "an error"),
        ]
    );
    assert!(entries.iter().all(|e| e.timestamp.is_some()));
}

/// The stream holds one batch and has no reader, so a later full batch blocks the task
/// mid-send; it stays stalled past the batching tick while the flush is pending.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_flush_requested_while_the_batching_task_is_busy_waits_for_its_entries() {
    let (tx, mut rx) = mpsc::channel(1);
    let client = LoggingClient::new(tx);

    let mut expected: Vec<String> = (0..200).map(|i| format!("entry {i}")).collect();
    expected
        .iter()
        .for_each(|m| client.info(m.clone()).unwrap());
    // The paused clock advances only once all tasks are idle, so after this sleep the batching
    // task has filled the stream and is blocked sending another of the 200 entries' batches.
    tokio::time::sleep(Duration::from_millis(1)).await;

    client.info("last").unwrap();
    expected.push("last".to_string());
    let mut flush = tokio::spawn({
        let client = client.clone();
        async move { client.flush().await }
    });

    let mut received: Vec<String> = within("the first batch", rx.recv())
        .await
        .unwrap()
        .log_entries
        .into_iter()
        .map(|e| e.message)
        .collect();
    // The blocked batch now fills the stream, which stays stalled for several ticks.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !flush.is_finished(),
        "flush returned while entries were still queued behind a stalled stream"
    );

    // Read until the flush returns, keeping only what was sent by then.
    within("the flush", async {
        loop {
            tokio::select! {
                result = &mut flush => break result.unwrap(),
                batch = rx.recv() => received.extend(
                    batch.unwrap().log_entries.into_iter().map(|e| e.message),
                ),
            }
        }
    })
    .await;
    while let Ok(batch) = rx.try_recv() {
        received.extend(batch.log_entries.into_iter().map(|e| e.message));
    }

    assert_eq!(
        received, expected,
        "once flush returns, every entry logged before it has been sent, in order"
    );
}
