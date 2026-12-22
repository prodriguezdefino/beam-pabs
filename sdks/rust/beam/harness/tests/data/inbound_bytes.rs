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

//! Byte-budget tests for inbound flow control on `BeamFnData`.

use std::time::Duration;
use tokio::sync::mpsc;

use beam_harness::data::{INBOUND_BASE_BYTES, INBOUND_QUEUE_CHUNKS};

use crate::common::{in_memory_data_manager, reserve_inbound, within};
use crate::data_plane_test::chunk;

/// Large chunks hit the shared byte budget before the per-queue chunk limit and resume once
/// the bundle drains a chunk.
#[tokio::test]
async fn a_byte_full_inbound_limit_pushes_back_before_chunk_limit() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let mut inbound = reserve_inbound(&dm, "inst_big", false);
    let rx = &mut inbound.data;

    let one_mib = vec![0u8; 1024 * 1024];
    let chunks_to_fill = INBOUND_BASE_BYTES / one_mib.len();
    assert!(chunks_to_fill < INBOUND_QUEUE_CHUNKS);

    let reader = dm.clone();
    let payload = one_mib.clone();
    let stream = tokio::spawn(async move {
        for _ in 0..=chunks_to_fill {
            reader
                .handle_inbound_elements(chunk("inst_big", &payload, false))
                .await;
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !stream.is_finished(),
        "the stream waits once held bytes reach INBOUND_BASE_BYTES"
    );

    let received = within("the first 1 MiB chunk", rx.recv()).await;
    assert_eq!(
        received.and_then(|c| c).map(|c| c.len()),
        Some(one_mib.len())
    );
    within("the stream", stream).await.expect("stream task");
}

/// A single chunk larger than [`INBOUND_BASE_BYTES`] enters when nothing else is held.
#[tokio::test]
async fn a_single_chunk_larger_than_the_base_byte_limit_still_enters() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let mut inbound = reserve_inbound(&dm, "inst_huge", false);
    let rx = &mut inbound.data;

    let huge = vec![7u8; INBOUND_BASE_BYTES + 1024];
    within(
        "oversized chunk send",
        dm.handle_inbound_elements(chunk("inst_huge", &huge, true)),
    )
    .await;
    let received = within("oversized chunk recv", rx.recv()).await;
    assert_eq!(received.and_then(|c| c).map(|c| c.len()), Some(huge.len()));
    assert_eq!(within("eof", rx.recv()).await, Some(None));
}

/// Filling the byte budget on an unregistered bundle does not starve a waiting registered
/// bundle: starvation raises extra byte room so the registered bundle still receives data.
#[tokio::test]
async fn a_byte_full_queue_does_not_starve_a_waiting_registered_bundle() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let mut inbound = reserve_inbound(&dm, "inst_waiting_bytes", false);
    let waiting = &mut inbound.data;

    let one_mib = vec![1u8; 1024 * 1024];
    let chunks_to_fill = INBOUND_BASE_BYTES / one_mib.len();
    let reader = dm.clone();
    let stream = tokio::spawn(async move {
        for _ in 0..chunks_to_fill + 4 {
            reader
                .handle_inbound_elements(chunk("inst_early_bytes", &one_mib, false))
                .await;
        }
        reader
            .handle_inbound_elements(chunk("inst_waiting_bytes", b"ok", true))
            .await;
    });

    assert_eq!(
        within("waiting bundle data", waiting.recv()).await,
        Some(Some(b"ok".to_vec()))
    );
    assert_eq!(
        within("waiting bundle eof", waiting.recv()).await,
        Some(None)
    );
    within("the stream", stream).await.expect("stream task");
}

/// A registered bundle that stops reading does not grow the byte budget past twice the base
/// while another bundle waits: the stream waits for the slow reader instead.
#[tokio::test]
async fn a_slow_registered_queue_does_not_grow_the_byte_budget_past_twice_the_base() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let mut slow_in = reserve_inbound(&dm, "inst_slow_registered", false);
    let slow = &mut slow_in.data;
    let waiting_in = reserve_inbound(&dm, "inst_waiting_registered", false);
    let waiting_reg = waiting_in.registration;
    let mut waiting = waiting_in.data;

    let one_mib = vec![2u8; 1024 * 1024];
    let slow_chunks = 3 * INBOUND_BASE_BYTES / one_mib.len();
    let reader = dm.clone();
    let stream = tokio::spawn(async move {
        for _ in 0..slow_chunks {
            reader
                .handle_inbound_elements(chunk("inst_slow_registered", &one_mib, false))
                .await;
        }
        reader
            .handle_inbound_elements(chunk("inst_waiting_registered", b"ok", true))
            .await;
    });
    let waiter = tokio::spawn(async move {
        let _reg = waiting_reg;
        (waiting.recv().await, waiting.recv().await)
    });

    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !stream.is_finished(),
        "the stream waits for the slow registered reader instead of raising the budget"
    );
    assert!(
        !waiter.is_finished(),
        "the waiting bundle's data is behind the slow chunks"
    );

    for _ in 0..slow_chunks {
        within("a slow chunk", slow.recv()).await;
    }
    let (data, eof) = within("waiting bundle", waiter).await.expect("waiter task");
    assert_eq!(data, Some(Some(b"ok".to_vec())));
    assert_eq!(eof, Some(None));
    within("the stream", stream).await.expect("stream task");
}
