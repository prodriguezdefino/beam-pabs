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

//! Integration tests for outbound data megabyte batching and backpressure.

use std::iter;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::mpsc;

use beam_harness::data::{INBOUND_QUEUE_CHUNKS, OUTBOUND_FLUSH_BYTES, Outbound};
use beam_model::fn_execution::{Elements, elements};

use crate::common::{default_outbound, open_data_manager, reserve_inbound, within};

/// Must equal `OUTBOUND_PENDING_MESSAGES` in `src/data/outbound.rs`.
const PENDING_MESSAGES: usize = 64;

pub(crate) const INSTRUCTION: &str = "inst_out";

/// One data chunk, summarised: transform, length, distinct bytes, `is_last`.
pub(crate) type Summary = (String, usize, Vec<u8>, bool);

/// Appends `len` copies of `byte` to `sink`.
pub(crate) fn write(out: &mut Outbound, sink: usize, len: usize, byte: u8) {
    out.write(sink, |buf| {
        buf.resize(buf.len() + len, byte);
        Ok(())
    })
    .expect("write to a known sink");
}

/// Every message already queued, without waiting.
pub(crate) fn queued(rx: &mut mpsc::Receiver<Elements>) -> Vec<Elements> {
    iter::from_fn(|| rx.try_recv().ok()).collect()
}

/// Summarises each message's chunks so a failure does not print megabytes.
/// Every chunk must be for [`INSTRUCTION`].
pub(crate) fn summarise(messages: &[Elements]) -> Vec<Vec<Summary>> {
    messages
        .iter()
        .map(|elements| {
            elements
                .data
                .iter()
                .map(|data| {
                    assert_eq!(data.instruction_id, INSTRUCTION);
                    let mut bytes = data.data.clone();
                    bytes.dedup();
                    (
                        data.transform_id.clone(),
                        data.data.len(),
                        bytes,
                        data.is_last,
                    )
                })
                .collect()
        })
        .collect()
}

#[tokio::test]
async fn outbound_flushes_at_a_megabyte_and_not_before() {
    /// Writes as (sink, bytes).
    type Writes = &'static [(usize, usize)];
    const MB: usize = OUTBOUND_FLUSH_BYTES;
    // (case, writes, bytes per message sent)
    let cases: [(&str, Writes, &[usize]); 6] = [
        ("one byte short", &[(0, MB - 1)], &[]),
        ("exactly a megabyte", &[(0, MB)], &[MB]),
        (
            "two halves one byte short",
            &[(0, MB / 2), (0, MB / 2 - 1)],
            &[],
        ),
        ("two halves", &[(0, MB / 2), (0, MB / 2)], &[MB]),
        (
            "across sinks one byte short",
            &[(0, MB / 2), (1, MB / 2 - 1)],
            &[],
        ),
        (
            "a byte past a megabyte",
            &[(0, 1), (0, MB - 1), (0, 1)],
            &[MB],
        ),
    ];
    for (case, writes, expected) in cases {
        let (tx, mut rx) = mpsc::channel(16);
        let dm = open_data_manager(tx).await;
        let mut out = default_outbound(
            &dm,
            INSTRUCTION,
            ["sink_a", "sink_b"],
            iter::empty::<(&str, &str)>(),
        );
        for &(sink, len) in writes {
            write(&mut out, sink, len, 1);
        }
        let sent: Vec<usize> = queued(&mut rx)
            .iter()
            .map(|elements| elements.data.iter().map(|data| data.data.len()).sum())
            .collect();
        assert_eq!(sent, expected, "{case}");
    }

    // A full megabyte goes out as one chunk, for the written sink only.
    let (tx, mut rx) = mpsc::channel(16);
    let dm = open_data_manager(tx).await;
    let mut out = default_outbound(
        &dm,
        INSTRUCTION,
        ["sink_a", "sink_b", "sink_c"],
        iter::empty::<(&str, &str)>(),
    );
    write(&mut out, 1, OUTBOUND_FLUSH_BYTES, 7);
    assert_eq!(
        summarise(&queued(&mut rx)),
        [[("sink_b".to_string(), OUTBOUND_FLUSH_BYTES, vec![7], false)]]
    );
    assert!(!out.has_pending());
}

/// A drain sends the held messages in order.
#[tokio::test]
async fn drain_sends_held_messages_in_order() {
    let (tx, mut rx) = mpsc::channel(1);
    let dm = open_data_manager(tx).await;
    let mut out = default_outbound(&dm, INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());
    // One message fills the queue and the others stay within the limit of held messages.
    let messages = 1 + PENDING_MESSAGES;

    write(&mut out, 0, OUTBOUND_FLUSH_BYTES, 0);
    assert!(!out.has_pending(), "the first message fits in the queue");
    for i in 1..messages {
        write(&mut out, 0, OUTBOUND_FLUSH_BYTES, i as u8);
        assert!(out.has_pending(), "message {i} is held");
    }

    let reader = tokio::spawn(async move {
        let mut received = Vec::new();
        while let Some(elements) = rx.recv().await {
            let done = elements.data.iter().any(|data| data.is_last);
            received.push(elements);
            if done {
                break;
            }
        }
        received
    });
    within("drain", out.drain()).await.unwrap();
    assert!(!out.has_pending(), "drain sends everything held");
    within("finish", out.finish()).await.unwrap();

    let received = summarise(&within("the reader", reader).await.unwrap());
    let expected: Vec<Vec<Summary>> = (0..messages)
        .map(|i| {
            vec![(
                "sink".to_string(),
                OUTBOUND_FLUSH_BYTES,
                vec![i as u8],
                false,
            )]
        })
        .chain([vec![("sink".to_string(), 0, Vec::new(), true)]])
        .collect();
    assert_eq!(received, expected);
}

/// A flush first queues the held messages while the queue has room, then the new message.
#[tokio::test]
async fn a_flush_queues_held_messages_first_when_the_queue_has_room() {
    let (tx, mut rx) = mpsc::channel(2);
    let dm = open_data_manager(tx).await;
    let mut out = default_outbound(&dm, INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());
    let message = |i: u8| vec![("sink".to_string(), OUTBOUND_FLUSH_BYTES, vec![i], false)];
    let next = |rx: &mut mpsc::Receiver<Elements>| {
        summarise(&[rx.try_recv().expect("a queued message")]).remove(0)
    };

    // Messages 0 and 1 fill the queue, and messages 2 and 3 are held.
    (0..4).for_each(|i| write(&mut out, 0, OUTBOUND_FLUSH_BYTES, i));
    assert!(out.has_pending());
    assert_eq!(next(&mut rx), message(0));

    // One free slot: message 2 goes out, and messages 3 and 4 are held.
    write(&mut out, 0, OUTBOUND_FLUSH_BYTES, 4);
    assert_eq!(summarise(&queued(&mut rx)), [message(1), message(2)]);
    assert!(out.has_pending());

    // Two free slots: messages 3 and 4 go out, and message 5 is held.
    write(&mut out, 0, OUTBOUND_FLUSH_BYTES, 5);
    assert_eq!(summarise(&queued(&mut rx)), [message(3), message(4)]);
    assert!(out.has_pending());

    // Two free slots and one held message: messages 5 and 6 go out and nothing is held.
    write(&mut out, 0, OUTBOUND_FLUSH_BYTES, 6);
    assert!(!out.has_pending());
    assert_eq!(summarise(&queued(&mut rx)), [message(5), message(6)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_outbound_queue_holds_64_messages_then_blocks_the_writer() {
    let (tx, mut rx) = mpsc::channel(1);
    let dm = open_data_manager(tx).await;
    // One message fills the queue, then 64 are held, then one more blocks.
    let messages = 1 + PENDING_MESSAGES + 1;
    let written = Arc::new(AtomicUsize::new(0));

    // The writer blocks, as on a bundle thread.
    let runtime = tokio::runtime::Handle::current();
    let writer = tokio::task::spawn_blocking({
        let written = Arc::clone(&written);
        move || {
            let mut out =
                default_outbound(&dm, INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());
            let mut pending = Vec::new();
            for i in 0..messages {
                write(&mut out, 0, OUTBOUND_FLUSH_BYTES, i as u8);
                pending.push(out.has_pending());
                written.fetch_add(1, Ordering::SeqCst);
            }
            runtime.block_on(out.finish()).expect("finish");
            pending
        }
    });

    within("the writer to hold 64 messages", async {
        while written.load(Ordering::SeqCst) < messages - 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        written.load(Ordering::SeqCst),
        messages - 1,
        "the writer blocks on the 66th message until the queue is read"
    );

    let mut received = Vec::new();
    loop {
        let elements = within("the next message", rx.recv())
            .await
            .expect("the writer finishes before closing");
        let done = elements.data.iter().any(|data| data.is_last);
        received.push(elements);
        if done {
            break;
        }
    }
    let pending = within("the writer", writer).await.unwrap();

    assert_eq!(
        pending,
        (0..messages)
            .map(|i| (1..messages - 1).contains(&i))
            .collect::<Vec<_>>(),
        "messages are held from the second; the last write sends them all"
    );
    let expected: Vec<Vec<Summary>> = (0..messages)
        .map(|i| {
            vec![(
                "sink".to_string(),
                OUTBOUND_FLUSH_BYTES,
                vec![i as u8],
                false,
            )]
        })
        .chain([vec![("sink".to_string(), 0, Vec::new(), true)]])
        .collect();
    assert_eq!(summarise(&received), expected);
}

/// A bundle thread is a plain thread that holds only an enter guard of the runtime. On a full
/// queue with 64 held messages, its next write blocks and does not panic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_with_only_an_enter_guard_blocks_on_a_full_outbound_queue() {
    let (tx, mut rx) = mpsc::channel(1);
    let dm = open_data_manager(tx).await;
    let messages = 1 + PENDING_MESSAGES + 1;
    let written = Arc::new(AtomicUsize::new(0));

    let runtime = tokio::runtime::Handle::current();
    let writer = std::thread::spawn({
        let written = Arc::clone(&written);
        move || {
            let _runtime = runtime.enter();
            let mut out =
                default_outbound(&dm, INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());
            for i in 0..messages {
                write(&mut out, 0, OUTBOUND_FLUSH_BYTES, i as u8);
                written.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    within("the writer to hold 64 messages", async {
        while written.load(Ordering::SeqCst) < messages - 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(written.load(Ordering::SeqCst), messages - 1);
    assert!(
        !writer.is_finished(),
        "the writer waits in the 66th write; a panic ends the thread"
    );

    for _ in 0..messages {
        within("the next message", rx.recv())
            .await
            .expect("the writer keeps the channel open");
    }
    within("the writer to end", async {
        while !writer.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    writer.join().expect("the writer does not panic");
    assert_eq!(written.load(Ordering::SeqCst), messages);
}

/// While a write waits on a full outbound queue, the inbound limit grows: the stream takes
/// more chunks for a bundle that does not read than the base limit holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_waits_on_a_full_outbound_queue_raises_the_inbound_limit() {
    let (tx, mut rx) = mpsc::channel(1);
    let dm = open_data_manager(tx).await;
    let _unread = reserve_inbound(&dm, INSTRUCTION, false);
    let messages = 1 + PENDING_MESSAGES + 1;

    let runtime = tokio::runtime::Handle::current();
    let writer = std::thread::spawn({
        let dm = dm.clone();
        move || {
            let _runtime = runtime.enter();
            let mut out =
                default_outbound(&dm, INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());
            for i in 0..messages {
                write(&mut out, 0, OUTBOUND_FLUSH_BYTES, i as u8);
            }
        }
    });

    // At the base limit, the stream waits before the last of these chunks.
    within("the input above the base limit", async {
        for _ in 0..=2 * INBOUND_QUEUE_CHUNKS {
            dm.handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: INSTRUCTION.to_string(),
                    transform_id: "source".to_string(),
                    data: vec![0],
                    is_last: false,
                }],
                timers: Vec::new(),
            })
            .await;
        }
    })
    .await;

    for _ in 0..messages {
        within("the next message", rx.recv())
            .await
            .expect("the writer keeps the channel open");
    }
    within("the writer to end", async {
        while !writer.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    writer.join().expect("the writer does not panic");
}
