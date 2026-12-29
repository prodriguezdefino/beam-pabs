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

//! Wire-format and hostile-input tests for [`TimerCoder`] and [`TimerRecord`].

use std::io::ErrorKind;

use beam_core::Instant;
use beam_core::coders::{
    Coder, Context, IntervalWindowCoder, PaneInfo, TimerAction, TimerCoder, TimerRecord, Timing,
    URN_KV,
};
use beam_core::windowing::IntervalWindow;

use super::common::{
    SENTINEL, base_proto_coders, beam_timestamp, length_prefixed, proto_coder, varints,
};

/// Golden bytes from `standard_coders.yaml` for a set timer (`key`, `tag`, global window,
/// fire 1234, hold 5678, `NO_FIRING`).
const GOLDEN_SET_TIMER: &[u8] = &[
    0x03, b'k', b'e', b'y', // nested UTF-8 userKey "key"
    0x03, b't', b'a', b'g', // dynamicTimerTag "tag"
    0x00, 0x00, 0x00, 0x01, // 1 global window (empty bytes)
    0x00, // clearBit = false
    0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0xD2, // fireTimestamp 1234
    0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x16, 0x2E, // holdTimestamp 5678
    0x0F, // NO_FIRING pane
];

/// Golden bytes from `standard_coders.yaml` for a cleared timer (`key`, `tag`, global window).
const GOLDEN_CLEAR_TIMER: &[u8] = &[
    0x03, b'k', b'e', b'y', // nested UTF-8 userKey "key"
    0x03, b't', b'a', b'g', // dynamicTimerTag "tag"
    0x00, 0x00, 0x00, 0x01, // 1 global window (empty bytes)
    0x01, // clearBit = true
];

#[test]
fn standard_coders_yaml_golden_set_and_clear_round_trip() {
    let coders = base_proto_coders();
    let set_record = TimerRecord::new_set(
        length_prefixed(b"key"),
        "tag",
        Instant::from_millis(1234),
        Instant::from_millis(5678),
    );
    let clear_record = TimerRecord::new_clear(length_prefixed(b"key"), "tag");

    for (label, record, golden) in [
        ("set", set_record, GOLDEN_SET_TIMER),
        ("clear", clear_record, GOLDEN_CLEAR_TIMER),
    ] {
        let mut encoded = Vec::new();
        TimerCoder::encode(&record, &mut encoded).expect(label);
        assert_eq!(encoded, golden, "{label} encode mismatch");

        encoded.push(SENTINEL);
        let mut cursor = encoded.as_slice();
        let decoded = TimerCoder::decode(&mut cursor, "string", "gwindow", &coders).expect(label);
        assert_eq!(decoded, record, "{label} decode mismatch");
        assert_eq!(cursor, &[SENTINEL], "{label} did not stop at sentinel");
    }
}

#[test]
fn multi_window_interval_chunked_metadata_and_batch_timers_decode() {
    let coders = base_proto_coders();
    let mut win1 = Vec::new();
    let mut win2 = Vec::new();
    IntervalWindowCoder
        .encode(
            &IntervalWindow::new(Instant::from_millis(0), Instant::from_millis(10)),
            &mut win1,
            Context::Nested,
        )
        .unwrap();
    IntervalWindowCoder
        .encode(
            &IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(25)),
            &mut win2,
            Context::Nested,
        )
        .unwrap();

    let pane = PaneInfo::new(false, false, Timing::Late, Some(5), Some(3));
    let multi = TimerRecord {
        user_key: varints(&[42]),
        dynamic_tag: "dyn-αβ".to_string(),
        windows: vec![win1.clone(), win2.clone()],
        action: TimerAction::Set {
            fire_timestamp: Instant::from_millis(25),
            hold_timestamp: Instant::from_millis(20),
            pane,
        },
    };
    let clear = TimerRecord {
        user_key: varints(&[99]),
        dynamic_tag: String::new(),
        windows: Vec::new(),
        action: TimerAction::Clear,
    };

    // Encode two timers back-to-back and check exact batch boundary alignment.
    let mut batch = Vec::new();
    TimerCoder::encode(&multi, &mut batch).unwrap();
    TimerCoder::encode(&clear, &mut batch).unwrap();
    batch.push(SENTINEL);
    let mut cursor = batch.as_slice();
    assert_eq!(
        TimerCoder::decode(&mut cursor, "varint", "iwindow", &coders).unwrap(),
        multi
    );
    assert_eq!(
        TimerCoder::decode(&mut cursor, "varint", "iwindow", &coders).unwrap(),
        clear
    );
    assert_eq!(cursor, &[SENTINEL]);

    // Chunked (-1) windows and a pane with an 0x80 element metadata blob decode cleanly.
    let mut chunked = varints(&[42]);
    chunked.extend_from_slice(&length_prefixed("dyn-αβ".as_bytes()));
    chunked.extend_from_slice(&(-1i32).to_be_bytes());
    chunked.push(1); // chunk of 1 window
    chunked.extend_from_slice(&win1);
    chunked.push(1); // second chunk of 1 window
    chunked.extend_from_slice(&win2);
    chunked.push(0); // end of chunked windows
    chunked.push(0x00); // set
    chunked.extend_from_slice(&beam_timestamp(25));
    chunked.extend_from_slice(&beam_timestamp(20));
    pane.encode(true, &mut chunked).unwrap();
    chunked.extend_from_slice(&length_prefixed(&[0xDE, 0xAD]));
    chunked.push(SENTINEL);

    let mut cursor = chunked.as_slice();
    let decoded = TimerCoder::decode(&mut cursor, "varint", "iwindow", &coders).unwrap();
    assert_eq!(decoded, multi);
    assert_eq!(cursor, &[SENTINEL]);
}

#[test]
fn timer_decode_rejects_malformed_and_hostile_wire_inputs() {
    let coders = base_proto_coders();

    // Huge 2^60 tag length fails with UnexpectedEof instead of allocating.
    let mut huge_tag = vec![0x07];
    huge_tag.extend_from_slice(&varints(&[1 << 60]));
    huge_tag.extend_from_slice(b"abc");
    let err = TimerCoder::decode(&mut huge_tag.as_slice(), "varint", "gwindow", &coders)
        .expect_err("huge tag length");
    assert_eq!(err.kind(), ErrorKind::UnexpectedEof, "{err}");

    let mut invalid_cases: Vec<(&str, Vec<u8>)> = Vec::new();

    // Negative tag length.
    let mut neg_tag = vec![0x07];
    neg_tag.extend_from_slice(&varints(&[-1]));
    invalid_cases.push(("negative tag length", neg_tag));

    // Invalid UTF-8 tag bytes.
    let mut bad_utf8 = vec![0x07];
    bad_utf8.extend_from_slice(&length_prefixed(&[0xC3, 0x28]));
    bad_utf8.extend_from_slice(&1i32.to_be_bytes());
    bad_utf8.push(0x01);
    invalid_cases.push(("invalid UTF-8 tag", bad_utf8));

    // Invalid negative window count (-2).
    let mut neg_win = vec![0x07, 0x00];
    neg_win.extend_from_slice(&(-2i32).to_be_bytes());
    neg_win.push(0x01);
    invalid_cases.push(("negative window count", neg_win));

    // State-backed continuation tokens inside timer windows fail fast with InvalidData even
    // when truncated or claiming a huge token length.
    for (label, suffix) in [
        (
            "complete continuation token",
            [varints(&[-1, 3]).as_slice(), b"tok", &[0x01]].concat(),
        ),
        ("truncated continuation header", varints(&[-1])),
        ("huge continuation token length", varints(&[-1, 1 << 60])),
    ] {
        let mut wire = vec![0x07, 0x00];
        wire.extend_from_slice(&(-1i32).to_be_bytes());
        wire.extend_from_slice(&suffix);
        invalid_cases.push((label, wire));
    }

    // Non-boolean clear flag byte (2).
    let mut bad_clear = vec![0x07, 0x00];
    bad_clear.extend_from_slice(&1i32.to_be_bytes());
    bad_clear.push(0x02);
    invalid_cases.push(("non-boolean clear byte", bad_clear));

    // Hostile i32::MAX fixed empty windows (must hit MAX_EMPTY_ELEMENTS, not OOM).
    let mut hostile_fixed = vec![0x07, 0x00];
    hostile_fixed.extend_from_slice(&i32::MAX.to_be_bytes());
    hostile_fixed.push(0x01);
    invalid_cases.push(("hostile fixed empty window count", hostile_fixed));

    // Hostile i64::MAX chunked empty windows (must hit MAX_EMPTY_ELEMENTS, not hang).
    let mut hostile_chunked = vec![0x07, 0x00];
    hostile_chunked.extend_from_slice(&(-1i32).to_be_bytes());
    hostile_chunked.extend_from_slice(&varints(&[i64::MAX, 0]));
    hostile_chunked.push(0x01);
    invalid_cases.push(("hostile chunked empty window count", hostile_chunked));

    // Invalid pane encoding tag (0x3F) and negative 0x80 metadata length (-1).
    let mut bad_pane = GOLDEN_SET_TIMER[..GOLDEN_SET_TIMER.len() - 1].to_vec();
    bad_pane.push(0x3F);
    let mut neg_meta = GOLDEN_SET_TIMER[..GOLDEN_SET_TIMER.len() - 1].to_vec();
    neg_meta.push(0x8F);
    neg_meta.extend_from_slice(&varints(&[-1]));
    for (label, wire) in [
        ("invalid pane encoding tag", bad_pane),
        ("negative pane metadata length", neg_meta),
    ] {
        let err = TimerCoder::decode(&mut wire.as_slice(), "string", "gwindow", &coders)
            .expect_err(label);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{label}: {err}");
    }

    for (label, wire) in invalid_cases {
        let err = TimerCoder::decode(&mut wire.as_slice(), "varint", "gwindow", &coders)
            .expect_err(label);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{label}: {err}");
    }

    // Missing nested key or window coder fails with InvalidData, not UnexpectedEof.
    let mut clear_bytes = GOLDEN_CLEAR_TIMER;
    let err = TimerCoder::decode(&mut clear_bytes, "missing", "gwindow", &coders)
        .expect_err("missing key coder");
    assert_eq!(err.kind(), ErrorKind::InvalidData, "{err}");
    let mut clear_bytes = GOLDEN_CLEAR_TIMER;
    let err = TimerCoder::decode(&mut clear_bytes, "string", "missing", &coders)
        .expect_err("missing window coder");
    assert_eq!(err.kind(), ErrorKind::InvalidData, "{err}");

    // Empty-step counter is shared across timer windows (no per-window amplification).
    let mut dag_coders = base_proto_coders();
    for level in 0..9 {
        let child = if level == 8 {
            "gwindow".to_string()
        } else {
            format!("dag{}", level + 1)
        };
        dag_coders.insert(
            format!("dag{level}"),
            proto_coder(URN_KV, &[&child, &child], Vec::new()),
        );
    }
    let mut one_dag_win = vec![0x07, 0x00];
    one_dag_win.extend_from_slice(&1i32.to_be_bytes());
    one_dag_win.push(0x01);
    let mut one_cursor = one_dag_win.as_slice();
    let decoded_one = TimerCoder::decode(&mut one_cursor, "varint", "dag0", &dag_coders)
        .expect("single 9-level DAG window stays within empty-step cap");
    assert_eq!(decoded_one.windows.len(), 1);
    assert!(one_cursor.is_empty());

    let mut two_dag_wins = vec![0x07, 0x00];
    two_dag_wins.extend_from_slice(&2i32.to_be_bytes());
    two_dag_wins.push(0x01);
    let err = TimerCoder::decode(&mut two_dag_wins.as_slice(), "varint", "dag0", &dag_coders)
        .expect_err("multi-window empty DAG amplification");
    assert_eq!(err.kind(), ErrorKind::InvalidData, "{err}");
    assert!(err.to_string().contains("empty skip steps"), "{err}");
    // Truncated trailing fields in a set timer return UnexpectedEof.
    let mut meta_timer = GOLDEN_SET_TIMER[..GOLDEN_SET_TIMER.len() - 1].to_vec();
    meta_timer.extend_from_slice(&[0x8F, 0x04, 0xAA, 0xBB]); // 0x80 metadata claiming 4 bytes
    for (label, truncated) in [
        ("truncated fire timestamp", &GOLDEN_SET_TIMER[..17]),
        ("truncated hold timestamp", &GOLDEN_SET_TIMER[..25]),
        (
            "missing pane info",
            &GOLDEN_SET_TIMER[..GOLDEN_SET_TIMER.len() - 1],
        ),
        ("truncated pane metadata blob", meta_timer.as_slice()),
    ] {
        let mut cur = truncated;
        let err = TimerCoder::decode(&mut cur, "string", "gwindow", &coders).expect_err(label);
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof, "{label}: {err}");
    }
}

#[test]
fn timer_encode_validates_empty_window_cap_before_writing() {
    // Control: exactly 1,024 empty windows succeed.
    let at_limit = TimerRecord {
        user_key: vec![0x07],
        dynamic_tag: "tag".to_string(),
        windows: vec![Vec::new(); 1024],
        action: TimerAction::Clear,
    };
    let mut ok_out = Vec::new();
    TimerCoder::encode(&at_limit, &mut ok_out).expect("1024 empty windows allowed");

    let oversized = TimerRecord {
        user_key: vec![0x07],
        dynamic_tag: "tag".to_string(),
        windows: vec![Vec::new(); 1025],
        action: TimerAction::Clear,
    };
    let mut out = vec![0xEE];
    let err = TimerCoder::encode(&oversized, &mut out).expect_err("exceeds empty-window limit");
    assert_eq!(err.kind(), ErrorKind::InvalidData, "{err}");
    assert_eq!(out, vec![0xEE], "validation error must leave output intact");
}
