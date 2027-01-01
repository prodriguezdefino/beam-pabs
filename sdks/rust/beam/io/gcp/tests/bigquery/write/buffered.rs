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

//! The offsets that the exactly-once writer of an unbounded input keeps for each shard.

use beam::coders::DefaultCoder;
use beam_io_gcp::bigquery::write::buffered::StreamState;

const STREAM: &str = "projects/p/datasets/d/tables/t/streams/s";

fn state(next_offset: i64, flushed: i64) -> StreamState {
    StreamState {
        next_offset,
        flushed,
        ..StreamState::new(STREAM.to_string())
    }
}

#[test]
fn a_new_stream_has_no_row_to_flush() {
    let state = StreamState::new(STREAM.to_string());
    assert_eq!((state.next_offset, state.flushed), (0, -1));
    assert!(!state.flush_pending);
    assert_eq!(state.unflushed(), None);
}

#[test]
fn unflushed_is_the_last_written_offset_after_the_flushed_one() {
    let cases = [
        // Ten rows at offsets 0..=9, none flushed.
        ((10, -1), Some(9)),
        // A flush made rows up to 3 visible.
        ((10, 3), Some(9)),
        // One row after the flushed rows.
        ((10, 8), Some(9)),
        // Every written row is flushed.
        ((10, 9), None),
        // An earlier flush went past the written rows, as after a retry.
        ((10, 12), None),
    ];
    for ((next_offset, flushed), expected) in cases {
        assert_eq!(
            state(next_offset, flushed).unflushed(),
            expected,
            "next_offset {next_offset}, flushed {flushed}"
        );
    }
}

#[test]
fn the_state_coder_keeps_every_field() {
    let state = StreamState {
        flush_pending: true,
        ..state(1 << 40, (1 << 40) - 7)
    };
    let mut bytes = Vec::new();
    state.encode_element(&mut bytes).expect("encodes the state");
    let decoded = StreamState::decode_element(&mut bytes.as_slice()).expect("decodes the state");
    assert_eq!(decoded, state);
}
