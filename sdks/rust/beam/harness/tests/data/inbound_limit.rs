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

//! Integration tests for inbound flow control on `BeamFnData`.
//!
//! Covers backpressure, starvation prevention, limit shrinking, and unregistered data timeouts.

use std::time::Duration;
use tokio::sync::mpsc;

use beam_harness::data::{INBOUND_QUEUE_CHUNKS, UNREGISTERED_DATA_TIMEOUT};

use crate::common::{
    SINK_ID, default_outbound, in_memory_data_manager, open_data_manager, reserve_inbound, within,
};
use crate::data_plane_test::chunk;

/// A bundle that does not read fills its queue, then its share of the stream's limit; only
/// then does the stream wait.
#[tokio::test]
async fn a_full_inbound_limit_pushes_back_on_the_stream() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let mut inbound = reserve_inbound(&dm, "inst_slow", false);
    let rx = &mut inbound.data;

    let reader = dm.clone();
    let stream = tokio::spawn(async move {
        for _ in 0..=2 * INBOUND_QUEUE_CHUNKS {
            reader
                .handle_inbound_elements(chunk("inst_slow", b"x", false))
                .await;
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !stream.is_finished(),
        "the stream waits for the bundle to read"
    );

    assert_eq!(
        within("the first chunk", rx.recv()).await,
        Some(Some(b"x".to_vec()))
    );
    within("the stream", stream).await.expect("stream task");
}

#[tokio::test]
async fn a_finished_bundle_does_not_hold_up_the_stream() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let inbound = reserve_inbound(&dm, "inst_gone", false);
    let _reg = inbound.registration;
    drop(inbound.data);

    let sends = (0..=INBOUND_QUEUE_CHUNKS)
        .map(|_| dm.handle_inbound_elements(chunk("inst_gone", b"x", false)));
    tokio::time::timeout(Duration::from_secs(5), async {
        for send in sends {
            send.await;
        }
    })
    .await
    .expect("sends to a dropped receiver return at once");
}

/// The deadlock seen on Dataflow. The runner does not read the SDK's output while it is
/// blocked sending input. Bundle "blocked" writes one output for each input chunk, so it stops
/// reading once the output channel is full, and its queue fills. The stream must still reach
/// bundle "other"; otherwise the runner stays blocked and never reads the output.
#[tokio::test]
async fn a_bundle_blocked_on_its_output_does_not_starve_other_bundles() {
    blocked_bundle_and_other_bundle(2 * INBOUND_QUEUE_CHUNKS).await;
}

/// As above, with more input than the base limit holds: the limit grows while output waits
/// on the runner, up to twice the base, so the runner can still send it all.
#[tokio::test]
async fn output_that_waits_on_the_runner_raises_the_inbound_limit() {
    blocked_bundle_and_other_bundle(4 * INBOUND_QUEUE_CHUNKS).await;
}

/// Sends `blocked_chunks` to a bundle that writes one output for each input, then one chunk
/// to another bundle, reading no output until all input is sent.
async fn blocked_bundle_and_other_bundle(blocked_chunks: usize) {
    let (out_tx, mut out_rx) = mpsc::channel(1);
    let dm = open_data_manager(out_tx).await;
    let blocked_in = reserve_inbound(&dm, "blocked", false);
    let mut other_in = reserve_inbound(&dm, "other", false);
    let bundle = tokio::spawn({
        let dm = dm.clone();
        async move {
            let mut blocked_in = blocked_in;
            let mut out = default_outbound(&dm, "blocked", [SINK_ID], []);
            let mut read = 0;
            while let Some(Some(input)) = blocked_in.data.recv().await {
                read += 1;
                out.write(0, |buf| {
                    buf.extend_from_slice(&input);
                    Ok(())
                })
                .expect("write output");
                out.flush().expect("flush output");
                out.drain().await.expect("output");
            }
            read
        }
    });

    // The runner sends all its input before it reads any output.
    let runner = async {
        for _ in 0..blocked_chunks {
            dm.handle_inbound_elements(chunk("blocked", b"x", false))
                .await;
        }
        dm.handle_inbound_elements(chunk("other", b"y", true)).await;
    };
    let (_, received) = within("the other bundle's input", async {
        tokio::join!(runner, other_in.data.recv())
    })
    .await;
    assert_eq!(received, Some(Some(b"y".to_vec())));

    dm.handle_inbound_elements(chunk("blocked", b"", true))
        .await;
    let drained = tokio::spawn(async move { while out_rx.recv().await.is_some() {} });
    assert_eq!(
        within("the blocked bundle", bundle)
            .await
            .expect("bundle task"),
        blocked_chunks
    );
    drained.abort();
}

#[tokio::test]
async fn early_data_is_bounded_like_registered_data_and_never_dropped() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);

    let reader = dm.clone();
    let stream = tokio::spawn(async move {
        for _ in 0..=2 * INBOUND_QUEUE_CHUNKS {
            reader
                .handle_inbound_elements(chunk("inst_early_full", b"x", false))
                .await;
        }
        reader
            .handle_inbound_elements(chunk("inst_early_full", b"", true))
            .await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !stream.is_finished(),
        "a full early queue and limit share make the stream wait"
    );

    let mut inbound = reserve_inbound(&dm, "inst_early_full", false);
    let rx = &mut inbound.data;
    let mut chunks = 0;
    while let Some(Some(_)) = within("the next early chunk", rx.recv()).await {
        chunks += 1;
    }
    assert_eq!(
        chunks,
        2 * INBOUND_QUEUE_CHUNKS + 1,
        "every early chunk is delivered"
    );
    within("the stream", stream).await.expect("stream task");
}

/// Early data that fills the stream's limit holds up the stream only until the timeout.
#[tokio::test(start_paused = true)]
async fn an_instruction_that_never_registers_is_abandoned() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let stream = tokio::spawn({
        let dm = dm.clone();
        async move {
            for _ in 0..=2 * INBOUND_QUEUE_CHUNKS {
                dm.handle_inbound_elements(chunk("inst_never", b"x", false))
                    .await;
            }
        }
    });
    // With time paused, the stream's wait for room runs out.
    tokio::time::sleep(UNREGISTERED_DATA_TIMEOUT + Duration::from_secs(120)).await;
    within("the stream", stream).await.unwrap();

    let mut inbound = reserve_inbound(&dm, "inst_never", false);
    let rx = &mut inbound.data;
    assert_eq!(
        within("the abandoned receiver", rx.recv()).await,
        None,
        "an abandoned instruction fails"
    );
}

#[tokio::test(start_paused = true)]
async fn an_unregistered_instruction_keeps_its_data_until_the_three_hour_timeout() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let stream = tokio::spawn({
        let dm = dm.clone();
        async move {
            for _ in 0..=2 * INBOUND_QUEUE_CHUNKS {
                dm.handle_inbound_elements(chunk("inst_late", b"x", false))
                    .await;
            }
            dm.handle_inbound_elements(chunk("inst_late", b"", true))
                .await;
        }
    });

    tokio::time::sleep(UNREGISTERED_DATA_TIMEOUT - Duration::from_secs(1)).await;
    let mut inbound = reserve_inbound(&dm, "inst_late", false);
    let rx = &mut inbound.data;
    let mut chunks = 0;
    while let Some(Some(_)) = within("the next chunk", rx.recv()).await {
        chunks += 1;
    }

    assert_eq!(chunks, 2 * INBOUND_QUEUE_CHUNKS + 1, "no chunk was dropped");
    within("the stream", stream).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_instruction_that_registers_while_the_stream_waits_is_not_abandoned() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    for _ in 0..2 * INBOUND_QUEUE_CHUNKS {
        dm.handle_inbound_elements(chunk("inst_racing", b"x", false))
            .await;
    }
    let stream = tokio::spawn({
        let dm = dm.clone();
        async move {
            dm.handle_inbound_elements(chunk("inst_racing", b"x", false))
                .await;
            dm.handle_inbound_elements(chunk("inst_racing", b"", true))
                .await;
        }
    });
    // Let the stream queue the extra chunks before the instruction registers.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }

    let mut inbound = reserve_inbound(&dm, "inst_racing", false);
    let rx = &mut inbound.data;
    tokio::time::sleep(UNREGISTERED_DATA_TIMEOUT + Duration::from_secs(60)).await;
    let mut chunks = 0;
    while let Some(Some(_)) = within("the next chunk", rx.recv()).await {
        chunks += 1;
    }

    assert_eq!(
        chunks,
        2 * INBOUND_QUEUE_CHUNKS + 1,
        "the chunk in flight when the instruction registered is delivered"
    );
    within("the stream", stream).await.unwrap();
}

/// Early chunks for an unregistered instruction can exceed the base limit without starving
/// registered sink bundles that wait on empty queues on the same stream, and all early
/// chunks arrive once the instruction registers.
#[tokio::test]
async fn unregistered_early_data_does_not_deadlock_waiting_registered_bundles() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let active_ids = ["reg_1", "reg_2", "reg_3"];
    let early_chunks = 6 * INBOUND_QUEUE_CHUNKS;

    let mut active_tasks = Vec::new();
    for id in active_ids {
        let inbound = reserve_inbound(&dm, id, false);
        active_tasks.push(tokio::spawn(async move {
            let mut inbound = inbound;
            let mut received = Vec::new();
            while let Some(Some(data)) = inbound.data.recv().await {
                received.extend_from_slice(&data);
            }
            received
        }));
    }

    let stream = tokio::spawn({
        let dm = dm.clone();
        async move {
            for i in 0..early_chunks {
                let payload = (i as u32).to_be_bytes();
                dm.handle_inbound_elements(chunk("inst_early", &payload, false))
                    .await;
            }
            for id in active_ids {
                dm.handle_inbound_elements(chunk(id, id.as_bytes(), true))
                    .await;
            }
            dm.handle_inbound_elements(chunk("inst_early", b"", true))
                .await;
        }
    });

    for (id, task) in active_ids.into_iter().zip(active_tasks) {
        let payload = within("the active registered bundle", task)
            .await
            .expect("active bundle task");
        assert_eq!(payload, id.as_bytes());
    }

    let mut early = reserve_inbound(&dm, "inst_early", false);
    let mut received = 0usize;
    while let Some(Some(data)) = within("the next early chunk", early.data.recv()).await {
        assert_eq!(data, (received as u32).to_be_bytes());
        received += 1;
    }
    assert_eq!(received, early_chunks, "every early chunk is delivered");
    within("the stream", stream).await.expect("stream task");
    drop(early);
}

/// Extra room added while a registered bundle waits shrinks back once queues drain, even
/// while queues stay open, so backpressure returns to the base limit when no bundle waits.
#[tokio::test]
async fn extra_room_shrinks_back_to_the_base_limit_after_queues_drain() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let waiting = reserve_inbound(&dm, "reg_waiting", false);
    let mut slow = reserve_inbound(&dm, "inst_slow", false);
    let early_chunks = 6 * INBOUND_QUEUE_CHUNKS;

    let waiter = tokio::spawn(async move {
        let mut waiting = waiting;
        let first = waiting.data.recv().await;
        let eof = waiting.data.recv().await;
        (first, eof)
    });
    let stream = tokio::spawn({
        let dm = dm.clone();
        async move {
            for _ in 0..early_chunks {
                dm.handle_inbound_elements(chunk("inst_early", b"x", false))
                    .await;
            }
            dm.handle_inbound_elements(chunk("reg_waiting", b"ok", true))
                .await;
            dm.handle_inbound_elements(chunk("inst_early", b"", true))
                .await;
        }
    });

    let (first, eof) = within("the waiting bundle", waiter)
        .await
        .expect("waiter task");
    assert_eq!(first, Some(Some(b"ok".to_vec())));
    assert_eq!(eof, Some(None));

    let mut early = reserve_inbound(&dm, "inst_early", false);
    let mut count = 0usize;
    while let Some(Some(_)) = within("the next early chunk", early.data.recv()).await {
        count += 1;
    }
    assert_eq!(count, early_chunks);
    within("the stream", stream).await.expect("stream task");

    // Two queues stay open (`inst_early` and `inst_slow`), so the base limit is 200 chunks
    // plus `inst_slow`'s own 100 chunks. Without waiting receivers, chunk 301 must block.
    let backpressure = tokio::spawn({
        let dm = dm.clone();
        async move {
            for _ in 0..=3 * INBOUND_QUEUE_CHUNKS {
                dm.handle_inbound_elements(chunk("inst_slow", b"x", false))
                    .await;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !backpressure.is_finished(),
        "extra room shrank back so the base limit pushes back"
    );
    assert_eq!(
        within("the first slow chunk", slow.data.recv()).await,
        Some(Some(b"x".to_vec()))
    );
    within("the backpressure stream", backpressure)
        .await
        .expect("backpressure task");
    drop(early);
}

/// A slow registered sink bundle with no outbound writes does not starve another registered
/// bundle that waits for data on the same stream.
#[tokio::test]
async fn a_slow_registered_bundle_does_not_starve_a_waiting_bundle_without_output() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let mut slow = reserve_inbound(&dm, "inst_slow", false);
    let waiting = reserve_inbound(&dm, "inst_waiting", false);
    let slow_chunks = 5 * INBOUND_QUEUE_CHUNKS;

    let waiter = tokio::spawn(async move {
        let mut waiting = waiting;
        let first = waiting.data.recv().await;
        let eof = waiting.data.recv().await;
        (first, eof)
    });
    let stream = tokio::spawn({
        let dm = dm.clone();
        async move {
            for _ in 0..slow_chunks {
                dm.handle_inbound_elements(chunk("inst_slow", b"s", false))
                    .await;
            }
            dm.handle_inbound_elements(chunk("inst_waiting", b"w", true))
                .await;
            dm.handle_inbound_elements(chunk("inst_slow", b"", true))
                .await;
        }
    });

    let (first, eof) = within("the waiting bundle", waiter)
        .await
        .expect("waiter task");
    assert_eq!(first, Some(Some(b"w".to_vec())));
    assert_eq!(eof, Some(None));

    let mut count = 0usize;
    while let Some(Some(_)) = within("the next slow chunk", slow.data.recv()).await {
        count += 1;
    }
    assert_eq!(count, slow_chunks);
    within("the stream", stream).await.expect("stream task");
}

/// An instruction that never registers is still abandoned after the timeout even while
/// another registered bundle waits on an empty queue.
#[tokio::test(start_paused = true)]
async fn an_abandoned_instruction_times_out_while_another_bundle_waits() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let waiting = reserve_inbound(&dm, "inst_waiting", false);
    let waiter = tokio::spawn(async move {
        let mut waiting = waiting;
        waiting.data.recv().await
    });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }

    // Fill the base room and trigger the first starvation raise.
    for _ in 0..=3 * INBOUND_QUEUE_CHUNKS {
        dm.handle_inbound_elements(chunk("inst_abandoned", b"x", false))
            .await;
    }
    tokio::time::sleep(UNREGISTERED_DATA_TIMEOUT + Duration::from_secs(120)).await;
    // Fill the extra room so the next wait checks for expired unregistered queues.
    for _ in 0..INBOUND_QUEUE_CHUNKS {
        dm.handle_inbound_elements(chunk("inst_abandoned", b"x", false))
            .await;
    }

    let mut abandoned = reserve_inbound(&dm, "inst_abandoned", false);
    assert_eq!(
        within("the abandoned receiver", abandoned.data.recv()).await,
        None,
        "an abandoned instruction fails after the timeout"
    );

    dm.handle_inbound_elements(chunk("inst_waiting", b"", true))
        .await;
    assert_eq!(
        within("the waiting bundle", waiter)
            .await
            .expect("waiter task"),
        Some(None)
    );
}
