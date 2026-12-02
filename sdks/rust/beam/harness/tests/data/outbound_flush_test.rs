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

//! Integration tests for outbound timer streaming, flush limits, and explicit output flushing.

use std::iter;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::outbound_test::{INSTRUCTION, queued, summarise, write};
use beam_harness::data::{DataManager, FlushLimits, OUTBOUND_FLUSH_BYTES};

#[tokio::test]
async fn outbound_streams_timers_and_flushes_at_a_megabyte() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = DataManager::new(tx);
    let mut out = dm.outbound("", "inst", iter::empty(), [("t_id", "f_id")]);

    let mut peak_buffered = 0;
    for _ in 0..2_000_000 {
        out.write_timer(0, |buf| {
            buf.extend_from_slice(b"t"); // 1 byte timer for test
            Ok(())
        })
        .unwrap();
        if out.buffered_bytes() > peak_buffered {
            peak_buffered = out.buffered_bytes();
        }
    }
    assert!(peak_buffered <= OUTBOUND_FLUSH_BYTES + 1); // Peak buffered never goes over limit + timer size
    out.finish().await.unwrap();
    let messages = queued(&mut rx);
    assert!(messages.len() > 1);

    let mut total_timers = 0;
    let mut last_marker_received = false;
    for m in messages {
        for t in m.timers {
            total_timers += t.timers.len();
            if t.is_last {
                last_marker_received = true;
                assert!(t.timers.is_empty());
            }
        }
    }
    assert_eq!(total_timers, 2_000_000);
    assert!(last_marker_received);
}

#[tokio::test]
async fn outbound_time_based_flush() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = DataManager::new(tx).with_flush_limits(FlushLimits {
        time: Some(Duration::from_millis(50)),
        ..FlushLimits::default()
    });
    let mut out = dm.outbound("", "inst", iter::empty(), [("t_id", "f_id")]);

    out.write_timer(0, |buf| {
        buf.push(1);
        Ok(())
    })
    .unwrap();

    // Wait for the timeout
    tokio::time::sleep(Duration::from_millis(60)).await;

    assert_eq!(out.time_until_flush(), Some(Duration::ZERO));
    out.flush().unwrap();

    let messages = queued(&mut rx);
    assert_eq!(messages.len(), 1);
}

/// Writes during one long element call (such as a streaming read) send their output once the
/// oldest buffered byte is older than the time limit, without waiting for a megabyte.
#[tokio::test]
async fn a_write_after_the_time_limit_flushes_the_buffer() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = DataManager::new(tx).with_flush_limits(FlushLimits {
        time: Some(Duration::from_millis(50)),
        ..FlushLimits::default()
    });
    let mut out = dm.outbound("", INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());

    write(&mut out, 0, 100, 1);
    assert!(queued(&mut rx).is_empty(), "the first write stays buffered");

    tokio::time::sleep(Duration::from_millis(60)).await;
    write(&mut out, 0, 100, 2);

    let messages = queued(&mut rx);
    assert_eq!(
        summarise(&messages),
        vec![vec![("sink".to_string(), 200, vec![1, 2], false)]]
    );
    assert_eq!(out.buffered_bytes(), 0);
}

/// Without a time limit, writes flush only at a megabyte.
#[tokio::test]
async fn without_a_time_limit_a_late_write_stays_buffered() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = DataManager::new(tx);
    let mut out = dm.outbound("", INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());

    write(&mut out, 0, 100, 1);
    tokio::time::sleep(Duration::from_millis(60)).await;
    write(&mut out, 0, 100, 2);

    assert!(queued(&mut rx).is_empty());
    assert_eq!(out.buffered_bytes(), 200);
}

/// A worker can lower the size at which a bundle sends its buffer.
#[tokio::test]
async fn a_smaller_byte_limit_flushes_earlier() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = DataManager::new(tx).with_flush_limits(FlushLimits {
        bytes: 10,
        time: None,
    });
    let mut out = dm.outbound("", INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());
    write(&mut out, 0, 9, 1);
    assert!(queued(&mut rx).is_empty(), "9 bytes stay buffered");
    write(&mut out, 0, 1, 2);
    assert_eq!(queued(&mut rx).len(), 1, "the 10th byte sends the buffer");
}
