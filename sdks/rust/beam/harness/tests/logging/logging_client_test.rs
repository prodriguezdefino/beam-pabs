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

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc};

use beam::options::HarnessOptions;
use beam_harness::logging::{
    BeamFnLoggingHandle, LOG_QUEUE_BATCHES, LOG_QUEUE_ENTRIES, LoggingClient, global_handle,
};
use beam_harness::worker::Worker;
use beam_model::fn_execution::{LogEntry, log_entry};
use beam_test_utils::mock_fn_api::{ControlBehavior, LoggingBehavior, MockFnApiRunner, bind_local};

use crate::common::within;

fn log_info(
    client: &LoggingClient,
    message: impl Into<String>,
) -> Result<(), beam_harness::logging::LoggingError> {
    client.log_entry(LogEntry {
        severity: log_entry::severity::Enum::Info as i32,
        message: message.into(),
        ..Default::default()
    })
}

#[tokio::test]
async fn test_logging_client_micro_batching() {
    let (tx, mut rx) = mpsc::channel(LOG_QUEUE_BATCHES);
    let client = LoggingClient::new(tx);

    (0..150).for_each(|i| {
        let _ = log_info(&client, format!("Batch message {i}"));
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
        log_info(&client, format!("entry {i}")).expect("never blocks");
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

/// The stream holds one batch and has no reader, so a later full batch blocks the task
/// mid-send; it stays stalled past the batching tick while the flush is pending.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_flush_requested_while_the_batching_task_is_busy_waits_for_its_entries() {
    let (tx, mut rx) = mpsc::channel(1);
    let client = LoggingClient::new(tx);

    let mut expected: Vec<String> = (0..200).map(|i| format!("entry {i}")).collect();
    expected
        .iter()
        .for_each(|m| log_info(&client, m.clone()).unwrap());
    // The paused clock advances only once all tasks are idle, so after this sleep the batching
    // task has filled the stream and is blocked sending another of the 200 entries' batches.
    tokio::time::sleep(Duration::from_millis(1)).await;

    log_info(&client, "last").unwrap();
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

/// Serializes tests that install a process-wide worker client on `global_handle()`.
static GLOBAL_LOGGING_TEST_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

#[tokio::test]
async fn shutdown_waits_for_queued_log_batches_to_arrive_on_a_slow_stream() {
    let _guard = GLOBAL_LOGGING_TEST_LOCK.lock().await;
    let (listener, addr) = bind_local().await;
    let close_control = Arc::new(Notify::new());
    let runner = MockFnApiRunner::default()
        .with_control(ControlBehavior::WaitForClose(Arc::clone(&close_control)))
        // Delay each batch so shutdown must wait for the wire drain to finish.
        .with_logging(LoggingBehavior::Delayed(Duration::from_millis(60)));
    let rec = runner.rec.clone();
    let server = runner.serve_control_and_logging(listener);

    let worker = Worker::new(HarnessOptions {
        id: Some("worker-slow-log".to_string()),
        control_endpoint: Some(addr.clone()),
        logging_endpoint: Some(addr),
        ..Default::default()
    });
    let worker_task = tokio::spawn(async move { worker.run().await });

    within(
        "logging stream to connect",
        rec.logging_connected.notified(),
    )
    .await;
    within(
        "control stream to connect",
        rec.control_connected.notified(),
    )
    .await;

    const QUEUED: usize = 250;
    for i in 0..QUEUED {
        global_handle().send(LogEntry {
            severity: log_entry::severity::Enum::Info as i32,
            message: format!("queued-{i}"),
            ..Default::default()
        });
    }
    close_control.notify_one();

    let result = within("worker shutdown to drain slow logging stream", worker_task)
        .await
        .expect("worker task");
    assert!(result.is_ok(), "{result:?}");

    assert!(
        rec.saw_logging_eof.load(Ordering::SeqCst),
        "shutdown must close the logging stream and wait for the slow server to finish reading"
    );
    let messages = rec.log_messages.lock().expect("received lock").clone();
    for i in 0..QUEUED {
        let expected = format!("queued-{i}");
        assert!(
            messages.contains(&expected),
            "missing '{expected}' after shutdown; received {} entries",
            messages.len()
        );
    }

    server.abort();
}

#[tokio::test]
async fn shutdown_wakes_reconnect_backoff_when_logging_stream_closes_early() {
    let _guard = GLOBAL_LOGGING_TEST_LOCK.lock().await;
    let (listener, addr) = bind_local().await;
    let close_control = Arc::new(Notify::new());
    let runner = MockFnApiRunner::default()
        .with_control(ControlBehavior::WaitForClose(Arc::clone(&close_control)))
        .with_logging(LoggingBehavior::CloseImmediately);
    let rec = runner.rec.clone();
    let server = runner.serve_control_and_logging(listener);

    let worker = Worker::new(HarnessOptions {
        id: Some("worker-early-log-eof".to_string()),
        control_endpoint: Some(addr.clone()),
        logging_endpoint: Some(addr),
        ..Default::default()
    });
    let worker_task = tokio::spawn(async move { worker.run().await });

    within(
        "logging stream to connect",
        rec.logging_connected.notified(),
    )
    .await;
    within(
        "control stream to connect",
        rec.control_connected.notified(),
    )
    .await;
    // Allow the logging task to observe immediate EOF and enter the reconnect backoff sleep.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let shutdown_started = Instant::now();
    close_control.notify_one();

    let result = within("worker shutdown to wake reconnect backoff", worker_task)
        .await
        .expect("worker task");
    assert!(result.is_ok(), "{result:?}");
    let elapsed = shutdown_started.elapsed();
    assert!(
        elapsed < Duration::from_millis(400),
        "shutdown slept in logging reconnect backoff ({elapsed:?})"
    );

    server.abort();
}
