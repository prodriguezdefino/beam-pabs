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

//! Wire-traversal tests for [`skip_coder_value`] and related functions.
//!
//! Each skip operation must place the cursor on the exact next byte, so tests check the final
//! cursor position against a trailing sentinel byte rather than only checking `Ok`.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::sync::Arc;

use beam_core::coders::{
    Coder, CoderError, CoderRegistry, Context, DefaultCoder, ElementMetadata, GlobalWindowCoder,
    ParamWindowedValueCoder, RowCoder, SUPPORTED_CODER_URNS, SkipPlan, StringUtf8Coder, URN_BOOL,
    URN_BYTES, URN_DOUBLE, URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW, URN_ITERABLE, URN_KV,
    URN_LENGTH_PREFIX, URN_NULLABLE, URN_PARAM_WINDOWED_VALUE, URN_ROW, URN_SHARDED_KEY,
    URN_STATE_BACKED_ITERABLE, URN_STRING_UTF8, URN_TIMER, URN_VARINT, URN_WINDOWED_VALUE,
    ValueKind, VarIntCoder, WindowedValue, WindowedValueCoder, extract_row_schema, kv_key_coder_id,
    skip_pane_info, skips_exactly,
};
use beam_core::schema::{
    Field, FieldType, FieldValue, Row, Schema, TypeInfo, URN_DECIMAL, URN_MILLIS_INSTANT,
};
use beam_core::windowing::GlobalWindow;
use beam_model::pipeline::Coder as ProtoCoder;

use super::common::{SENTINEL, base_proto_coders, length_prefixed, proto_coder, varints};

/// Skips with [`beam_core::coders::skip_coder_value`] and with a compiled [`SkipPlan`], and checks
/// that both end at the same position with the same result.
fn skip_coder_value(
    cursor: &mut &[u8],
    coder_id: &str,
    coders: &HashMap<String, ProtoCoder>,
    nested: bool,
) -> Result<(), std::io::Error> {
    let mut planned = *cursor;
    let plan_result = SkipPlan::new(coder_id, coders).skip(&mut planned, nested);
    let result = beam_core::coders::skip_coder_value(cursor, coder_id, coders, nested);
    match (&result, &plan_result) {
        (Ok(()), Ok(())) => assert_eq!(cursor.len(), planned.len(), "{coder_id}"),
        (Err(a), Err(b)) => {
            assert_eq!(
                (a.kind(), a.to_string()),
                (b.kind(), b.to_string()),
                "{coder_id}"
            );
        }
        _ => panic!("{coder_id}: skip_coder_value {result:?}, SkipPlan {plan_result:?}"),
    }
    result
}

type CoderSpec<'a> = (&'a str, &'a str, &'a [&'a str]);

fn coders_with(extra: &[CoderSpec<'_>]) -> HashMap<String, ProtoCoder> {
    let mut coders = base_proto_coders();
    for &(id, urn, components) in extra {
        coders.insert(id.to_string(), proto_coder(urn, components, Vec::new()));
    }
    coders
}

/// Asserts that skipping `coder_id` over `body` consumes `body` and stops at the sentinel byte.
fn assert_skips_exactly(
    body: &[u8],
    coder_id: &str,
    coders: &HashMap<String, ProtoCoder>,
    nested: bool,
) {
    let mut encoded = body.to_vec();
    encoded.push(SENTINEL);

    let mut cursor = encoded.as_slice();
    skip_coder_value(&mut cursor, coder_id, coders, nested).expect("skip should succeed");
    assert_eq!(
        encoded.len() - cursor.len(),
        body.len(),
        "skip of '{coder_id}' stopped at the wrong offset"
    );
}

fn assert_invalid_data(err: &std::io::Error, message: &str) {
    assert_eq!(err.kind(), ErrorKind::InvalidData, "{err}");
    assert_eq!(err.to_string(), message);
}

#[test]
fn primitives_skip_exactly_their_encoding() {
    let coders = base_proto_coders();

    for (id, body) in [
        ("varint", vec![0x96, 0x01]),
        ("double", vec![0x00; 8]),
        ("bool", vec![0x00]),
        ("bool", vec![0x01]),
        ("string", length_prefixed(b"hello")),
        ("bytes", length_prefixed(b"\x00\x01")),
        ("gwindow", Vec::new()),
        ("iwindow", vec![0, 0, 0, 0, 0, 0, 0, 0, 0x0A]),
    ] {
        assert_skips_exactly(&body, id, &coders, true);
    }

    let err = skip_coder_value(&mut [0x02].as_slice(), "bool", &coders, true)
        .expect_err("non-boolean byte");
    assert_invalid_data(&err, "Invalid boolean byte: 2");
}

#[test]
fn undelimitable_values_consume_whole_stream_and_reject_nested() {
    let coders = coders_with(&[
        ("custom", "beam:coder:not_a_real_coder:v1", &[]),
        ("row", URN_ROW, &[]),
        ("lp_custom", URN_LENGTH_PREFIX, &["custom"]),
    ]);

    for (coder_id, encoded) in [
        ("bytes", &b"no prefix at all"[..]),
        ("does_not_exist", &[1, 2, 3, 4]),
        ("custom", &[9, 9, 9]),
        ("row", &[1, 2, 3]),
    ] {
        let mut cursor = encoded;
        skip_coder_value(&mut cursor, coder_id, &coders, false).expect(coder_id);
        assert!(cursor.is_empty(), "{coder_id} did not consume slice");
    }

    for coder_id in ["does_not_exist", "custom", "row"] {
        let err = skip_coder_value(&mut [1, 2, 3].as_slice(), coder_id, &coders, true)
            .expect_err(coder_id);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{coder_id}: {err}");
    }

    // WholeStream (nested = false) context forwards through composite wrappers to raw bytes.
    let ws_coders = coders_with(&[
        ("kv_ws", URN_KV, &["varint", "bytes"]),
        ("null_ws", URN_NULLABLE, &["bytes"]),
        ("wv_ws", URN_WINDOWED_VALUE, &["bytes", "gwindow"]),
        ("pwv_ws", URN_PARAM_WINDOWED_VALUE, &["bytes", "gwindow"]),
    ]);
    for (id, body) in [
        ("kv_ws", vec![0x07, b'r', b'a', b'w']),
        ("null_ws", vec![0x01, b'r', b'a', b'w']),
        (
            "wv_ws",
            vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x0F, b'r', b'a', b'w'],
        ),
        ("pwv_ws", vec![b'r', b'a', b'w']),
    ] {
        let mut cursor = body.as_slice();
        skip_coder_value(&mut cursor, id, &ws_coders, false).expect(id);
        assert!(
            cursor.is_empty(),
            "{id} did not forward WholeStream context"
        );
    }

    assert_skips_exactly(&length_prefixed(&[9, 9, 9]), "lp_custom", &coders, true);
}

#[test]
fn kv_and_nullable_validate_components_and_tags() {
    let coders = coders_with(&[
        ("kv", URN_KV, &["string", "varint"]),
        ("kv_bad", URN_KV, &["varint"]),
        ("maybe", URN_NULLABLE, &["varint"]),
        ("nullable_bare", URN_NULLABLE, &[]),
    ]);

    let mut kv_body = length_prefixed(b"key");
    kv_body.push(0x07);
    assert_skips_exactly(&kv_body, "kv", &coders, true);
    assert_skips_exactly(&[0x00], "maybe", &coders, true);
    assert_skips_exactly(&[0x01, 0x2A], "maybe", &coders, true);

    let err = skip_coder_value(&mut [0x01].as_slice(), "kv_bad", &coders, true)
        .expect_err("KV requires two components");
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let err = skip_coder_value(&mut [0x02, 0x2A].as_slice(), "maybe", &coders, true)
        .expect_err("non-boolean nullable tag");
    assert_invalid_data(&err, "Invalid boolean byte: 2");

    let err = skip_coder_value(&mut [0x01].as_slice(), "nullable_bare", &coders, true)
        .expect_err("nullable without component");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn iterables_skip_fixed_chunked_state_backed_and_reject_malformed() {
    let coders = coders_with(&[
        ("iter", URN_ITERABLE, &["varint"]),
        ("sb_iter", URN_STATE_BACKED_ITERABLE, &["varint"]),
        ("iter_bare", URN_ITERABLE, &[]),
    ]);

    let mut fixed = 3i32.to_be_bytes().to_vec();
    fixed.extend_from_slice(&[0x01, 0x02, 0x03]);
    let mut chunked = (-1i32).to_be_bytes().to_vec();
    chunked.extend_from_slice(&[0x02, 0x01, 0x02, 0x01, 0x03, 0x00]);
    let mut sb = (-1i32).to_be_bytes().to_vec();
    sb.extend_from_slice(&[0x01, 0x2A]);
    sb.extend_from_slice(&varints(&[-1, 3]));
    sb.extend_from_slice(b"tok");
    let mut empty_token = (-1i32).to_be_bytes().to_vec();
    empty_token.extend_from_slice(&[0x01, 0x2A]);
    empty_token.extend_from_slice(&varints(&[-1, 0]));

    for (id, body) in [
        ("iter", fixed),
        ("iter", 0i32.to_be_bytes().to_vec()),
        ("iter", chunked),
        ("sb_iter", sb),
        ("iter", empty_token),
    ] {
        assert_skips_exactly(&body, id, &coders, true);
    }

    let mut bad_chunk = (-1i32).to_be_bytes().to_vec();
    bad_chunk.extend_from_slice(&varints(&[-2]));
    let mut neg_tok = (-1i32).to_be_bytes().to_vec();
    neg_tok.extend_from_slice(&varints(&[-1, -1]));
    for (label, id, wire, expected) in [
        (
            "invalid negative count",
            "iter",
            (-2i32).to_be_bytes().to_vec(),
            "Invalid iterable count: -2",
        ),
        (
            "invalid chunk header",
            "iter",
            bad_chunk,
            "Invalid iterable chunk header: -2",
        ),
        (
            "negative token length",
            "iter",
            neg_tok,
            "Invalid continuation token length: -1",
        ),
    ] {
        let err = skip_coder_value(&mut wire.as_slice(), id, &coders, true).expect_err(label);
        assert_invalid_data(&err, expected);
    }

    let mut trunc_tok = (-1i32).to_be_bytes().to_vec();
    trunc_tok.extend_from_slice(&varints(&[-1, 5]));
    trunc_tok.extend_from_slice(b"ab");
    let err = skip_coder_value(&mut trunc_tok.as_slice(), "sb_iter", &coders, true)
        .expect_err("truncated continuation token");
    assert_eq!(err.kind(), ErrorKind::UnexpectedEof, "{err}");

    let err = skip_coder_value(
        &mut 0i32.to_be_bytes().as_slice(),
        "iter_bare",
        &coders,
        true,
    )
    .expect_err("missing component");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn windowed_value_skips_fixed_empty_chunked_and_metadata_forms() {
    let coders = coders_with(&[
        ("wv", URN_WINDOWED_VALUE, &["varint", "iwindow"]),
        ("wv_global", URN_WINDOWED_VALUE, &["varint", "gwindow"]),
        ("wv_str", URN_WINDOWED_VALUE, &["bytes", "gwindow"]),
        ("wv_no_comp", URN_WINDOWED_VALUE, &[]),
        ("wv_one_comp", URN_WINDOWED_VALUE, &["varint"]),
        ("pwv_no_comp", URN_PARAM_WINDOWED_VALUE, &[]),
    ]);

    let mut fixed = vec![0u8; 8];
    fixed.extend_from_slice(&2i32.to_be_bytes());
    fixed.extend_from_slice(&[0u8; 8]);
    fixed.push(0x0A);
    fixed.extend_from_slice(&[0u8; 8]);
    fixed.push(0x0B);
    fixed.extend_from_slice(&[0x00, 0x2A]);

    let mut no_wins = vec![0x80, 0, 0, 0, 0, 0, 0, 0];
    no_wins.extend_from_slice(&0i32.to_be_bytes());
    no_wins.extend_from_slice(&[0x0F, 0x05]);

    let mut chunked = vec![0x80, 0, 0, 0, 0, 0, 0, 0];
    chunked.extend_from_slice(&(-1i32).to_be_bytes());
    chunked.push(1);
    chunked.extend_from_slice(&[0u8; 8]);
    chunked.extend_from_slice(&[0x0A, 0x00, 0x0F, 0x05]);

    let mut with_meta = Vec::new();
    WindowedValueCoder::new(StringUtf8Coder)
        .with_element_metadata()
        .encode(
            &WindowedValue::<String, GlobalWindow>::global("abc".to_string(), 5).with_metadata(
                ElementMetadata {
                    value_kind: ValueKind::Delete,
                    ..Default::default()
                },
            ),
            &mut with_meta,
            Context::Nested,
        )
        .unwrap();

    for (id, body) in [
        ("wv", fixed),
        ("wv_global", no_wins),
        ("wv", chunked),
        ("wv_str", with_meta),
    ] {
        assert_skips_exactly(&body, id, &coders, true);
    }

    let mut bad_count = vec![0x80, 0, 0, 0, 0, 0, 0, 0];
    bad_count.extend_from_slice(&(-2i32).to_be_bytes());
    bad_count.extend_from_slice(&[0x0F, 0x05]);
    let err = skip_coder_value(&mut bad_count.as_slice(), "wv_global", &coders, true)
        .expect_err("invalid window count");
    assert_invalid_data(&err, "Invalid iterable count: -2");

    for (label, suffix) in [
        (
            "complete continuation",
            [varints(&[-1, 1]).as_slice(), b"x", &[0x0F, 0x05]].concat(),
        ),
        ("truncated continuation", varints(&[-1])),
        ("huge continuation length", varints(&[-1, 1 << 60])),
    ] {
        let mut cont_win = vec![0x80, 0, 0, 0, 0, 0, 0, 0];
        cont_win.extend_from_slice(&(-1i32).to_be_bytes());
        cont_win.extend_from_slice(&suffix);
        let err = skip_coder_value(&mut cont_win.as_slice(), "wv_global", &coders, true)
            .expect_err(label);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{label}: {err}");

        let wv_err = WindowedValueCoder::<i64, _>::new(VarIntCoder)
            .decode(&mut cont_win.as_slice(), Context::Nested)
            .expect_err(label);
        assert!(
            matches!(wv_err, CoderError::Format(_)),
            "{label}: expected Format, got {wv_err:?}"
        );

        let pwv_err = ParamWindowedValueCoder::<i64, _, _>::from_payload(
            VarIntCoder,
            &GlobalWindowCoder,
            &cont_win,
        )
        .expect_err(label);
        assert!(
            matches!(pwv_err, CoderError::Format(_)),
            "{label}: expected Format, got {pwv_err:?}"
        );
    }

    for id in ["wv_no_comp", "wv_one_comp", "pwv_no_comp"] {
        let err = skip_coder_value(&mut [0u8; 16].as_slice(), id, &coders, true).expect_err(id);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{id}: {err}");
    }
}

#[test]
fn pane_info_length_depends_on_its_leading_byte() {
    for body in [
        &[0x00][..],
        &[0x10, 0x05],
        &[0x28, 0x05, 0x06],
        &[0x80, 0x02, 0xAA, 0xBB],
        &[0x90, 0x05, 0x02, 0xAA, 0xBB],
    ] {
        let mut encoded = body.to_vec();
        encoded.push(SENTINEL);
        let mut cursor = encoded.as_slice();
        skip_pane_info(&mut cursor).expect("pane info should skip");
        assert_eq!(
            encoded.len() - cursor.len(),
            body.len(),
            "pane byte {:#04x}",
            body[0]
        );
    }

    skip_pane_info(&mut [0x30, 0x05, 0x06].as_slice())
        .expect_err("undefined pane encoding must fail");
}

#[test]
fn timer_skips_set_clear_chunked_windows_and_rejects_malformed() {
    let coders = coders_with(&[
        ("timer", URN_TIMER, &["string", "gwindow"]),
        ("timer_no_comp", URN_TIMER, &[]),
        ("timer_one_comp", URN_TIMER, &["string"]),
    ]);

    // Set timers with NO_FIRING, Late panes (1 or 2 indices), and 0x80 metadata blob.
    for pane in [
        &[0x0F][..],
        &[0x1A, 0x02],
        &[0x2A, 0x02, 0x01],
        &[0x9A, 0x02, 0x02, 0xAA, 0xBB],
    ] {
        let mut set = length_prefixed(b"key");
        set.extend_from_slice(&length_prefixed(b"tag"));
        set.extend_from_slice(&1i32.to_be_bytes());
        set.push(0x00);
        set.extend_from_slice(&[0u8; 16]);
        set.extend_from_slice(pane);
        assert_skips_exactly(&set, "timer", &coders, true);
    }

    let mut cleared = length_prefixed(b"key");
    cleared.extend_from_slice(&length_prefixed(b"tag"));
    cleared.extend_from_slice(&(-1i32).to_be_bytes());
    cleared.extend_from_slice(&[0x01, 0x00, 0x01]);
    assert_skips_exactly(&cleared, "timer", &coders, true);

    let mut bad_clear = length_prefixed(b"key");
    bad_clear.extend_from_slice(&length_prefixed(b"tag"));
    bad_clear.extend_from_slice(&1i32.to_be_bytes());
    bad_clear.push(0x02);
    let err = skip_coder_value(&mut bad_clear.as_slice(), "timer", &coders, true)
        .expect_err("non-boolean clear byte");
    assert_invalid_data(&err, "Invalid boolean byte: 2");

    let mut bad_win = length_prefixed(b"key");
    bad_win.extend_from_slice(&length_prefixed(b"tag"));
    bad_win.extend_from_slice(&i32::MIN.to_be_bytes());
    bad_win.push(0x01);
    let err = skip_coder_value(&mut bad_win.as_slice(), "timer", &coders, true)
        .expect_err("invalid negative window count");
    assert_invalid_data(&err, "Invalid iterable count: -2147483648");

    // Continuation tokens in timer windows fail fast with InvalidData even if truncated.
    for (label, suffix) in [
        (
            "complete continuation",
            [varints(&[-1, 1]).as_slice(), b"x", &[0x01]].concat(),
        ),
        ("truncated continuation", varints(&[-1])),
        ("huge continuation length", varints(&[-1, 1 << 60])),
    ] {
        let mut cont_timer = length_prefixed(b"key");
        cont_timer.extend_from_slice(&length_prefixed(b"tag"));
        cont_timer.extend_from_slice(&(-1i32).to_be_bytes());
        cont_timer.extend_from_slice(&suffix);
        let err =
            skip_coder_value(&mut cont_timer.as_slice(), "timer", &coders, true).expect_err(label);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{label}: {err}");
    }

    for id in ["timer_no_comp", "timer_one_comp"] {
        let err = skip_coder_value(&mut [0u8; 8].as_slice(), id, &coders, true).expect_err(id);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{id}: {err}");
    }
}

#[test]
fn supported_coder_urns_are_unique_and_handled_in_nested_skip() {
    let unique: HashSet<&str> = SUPPORTED_CODER_URNS.iter().copied().collect();
    assert_eq!(unique.len(), SUPPORTED_CODER_URNS.len(), "duplicate URNs");

    let schema = row_schema();
    let mut coders = coders_with(&[
        ("lp", URN_LENGTH_PREFIX, &["varint"]),
        ("kv", URN_KV, &["varint", "varint"]),
        ("iter", URN_ITERABLE, &["varint"]),
        ("sb_iter", URN_STATE_BACKED_ITERABLE, &["varint"]),
        ("nullable", URN_NULLABLE, &["varint"]),
        ("wv", URN_WINDOWED_VALUE, &["varint", "gwindow"]),
        ("pwv", URN_PARAM_WINDOWED_VALUE, &["varint", "gwindow"]),
        ("timer", URN_TIMER, &["varint", "gwindow"]),
        ("sharded", URN_SHARDED_KEY, &["varint"]),
    ]);
    coders.insert(
        "row".to_string(),
        proto_coder(URN_ROW, &[], schema.to_proto_bytes()),
    );

    let samples: HashMap<&str, (&str, Vec<u8>)> = HashMap::from([
        (URN_BYTES, ("bytes", length_prefixed(b"a"))),
        (URN_BOOL, ("bool", vec![1])),
        (URN_STRING_UTF8, ("string", length_prefixed(b"a"))),
        (URN_VARINT, ("varint", vec![1])),
        (URN_DOUBLE, ("double", vec![0; 8])),
        (URN_KV, ("kv", vec![1, 2])),
        (URN_ITERABLE, ("iter", 0i32.to_be_bytes().to_vec())),
        (
            URN_STATE_BACKED_ITERABLE,
            ("sb_iter", 0i32.to_be_bytes().to_vec()),
        ),
        (URN_LENGTH_PREFIX, ("lp", length_prefixed(&[1]))),
        (URN_GLOBAL_WINDOW, ("gwindow", Vec::new())),
        (
            URN_INTERVAL_WINDOW,
            ("iwindow", vec![0, 0, 0, 0, 0, 0, 0, 0, 1]),
        ),
        (URN_NULLABLE, ("nullable", vec![0])),
        (
            URN_WINDOWED_VALUE,
            ("wv", vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x0F, 1]),
        ),
        (URN_PARAM_WINDOWED_VALUE, ("pwv", vec![1])),
        (URN_TIMER, ("timer", vec![1, 0, 0, 0, 0, 0, 1])),
        (URN_ROW, ("row", encoded_row(&schema))),
        (URN_SHARDED_KEY, ("sharded", vec![0, 1])),
    ]);

    for urn in SUPPORTED_CODER_URNS {
        let (id, body) = samples
            .get(urn)
            .unwrap_or_else(|| panic!("missing test sample for advertised URN {urn}"));
        assert_skips_exactly(body, id, &coders, true);
    }
}

#[test]
fn kv_key_coder_id_and_extract_row_schema_unwrap_and_reject_invalid_graphs() {
    let schema = Schema::new(vec![
        Field::new("id", FieldType::int64()),
        Field::new("name", FieldType::string()),
    ])
    .expect("test schema");
    let mut coders = coders_with(&[
        ("kv", URN_KV, &["string", "varint"]),
        ("kv_one", URN_KV, &["string"]),
        ("wv_kv", URN_WINDOWED_VALUE, &["kv", "gwindow"]),
        ("pwv_kv", URN_PARAM_WINDOWED_VALUE, &["kv", "gwindow"]),
        ("lp_wv_kv", URN_LENGTH_PREFIX, &["wv_kv"]),
        ("lp_pwv_kv", URN_LENGTH_PREFIX, &["pwv_kv"]),
        ("lp_kv", URN_LENGTH_PREFIX, &["kv"]),
        ("wv_lp_kv", URN_WINDOWED_VALUE, &["lp_kv", "gwindow"]),
        ("wv_novalue", URN_WINDOWED_VALUE, &["varint", "gwindow"]),
        ("kv_bare", URN_KV, &[]),
        ("lp_cyc", URN_LENGTH_PREFIX, &["lp_cyc"]),
        ("wv_row", URN_WINDOWED_VALUE, &["lp_row", "gwindow"]),
        ("lp_row", URN_LENGTH_PREFIX, &["null_row"]),
        ("null_row", URN_NULLABLE, &["row"]),
        ("iter_row", URN_ITERABLE, &["row"]),
        ("sb_iter_row", URN_STATE_BACKED_ITERABLE, &["lp_row"]),
        ("row_empty", URN_ROW, &[]),
        ("lp_empty", URN_LENGTH_PREFIX, &[]),
        ("cyc_a", URN_LENGTH_PREFIX, &["cyc_b"]),
        ("cyc_b", URN_NULLABLE, &["cyc_a"]),
    ]);
    coders.insert(
        "row".to_string(),
        proto_coder(URN_ROW, &[], schema.to_proto_bytes()),
    );
    coders.insert(
        "row_corrupt".to_string(),
        proto_coder(URN_ROW, &[], vec![0xFF; 3]),
    );

    for id in ["kv", "wv_kv", "pwv_kv", "lp_wv_kv", "lp_pwv_kv"] {
        assert_eq!(kv_key_coder_id(id, &coders), Some("string"), "{id}");
    }
    for id in [
        "missing",
        "varint",
        "wv_novalue",
        "kv_bare",
        "kv_one",
        "lp_kv",
        "wv_lp_kv",
        "lp_cyc",
    ] {
        assert_eq!(kv_key_coder_id(id, &coders), None, "{id}");
    }

    for id in ["wv_row", "iter_row", "sb_iter_row"] {
        assert_eq!(
            extract_row_schema(id, &coders).as_deref(),
            Some(&schema),
            "{id}"
        );
    }
    for id in [
        "missing",
        "varint",
        "row_empty",
        "row_corrupt",
        "lp_empty",
        "cyc_a",
    ] {
        assert!(extract_row_schema(id, &coders).is_none(), "{id}");
    }

    // Skipping a truncated Row preserves UnexpectedEof; corrupt schema proto is InvalidData.
    let row_bytes = encoded_row(&Arc::new(schema));
    let eof = skip_coder_value(&mut &row_bytes[..row_bytes.len() - 1], "row", &coders, true)
        .expect_err("truncated row must report EOF");
    assert_eq!(eof.kind(), ErrorKind::UnexpectedEof);
    let corrupt = skip_coder_value(&mut row_bytes.as_slice(), "row_corrupt", &coders, true)
        .expect_err("corrupt row schema must fail");
    assert_eq!(corrupt.kind(), ErrorKind::InvalidData);
}

#[derive(Default)]
struct MapRegistry(RefCell<HashMap<String, ProtoCoder>>);

impl CoderRegistry for MapRegistry {
    fn register_coder_with_payload(
        &self,
        urn: &str,
        component_coder_ids: Vec<String>,
        payload: Vec<u8>,
    ) -> String {
        let mut map = self.0.borrow_mut();
        let id = format!("c{}", map.len());
        let components: Vec<&str> = component_coder_ids.iter().map(String::as_str).collect();
        map.insert(id.clone(), proto_coder(urn, &components, payload));
        id
    }
}

#[test]
fn row_register_value_coder_roundtrips_non_empty_and_empty_schemas() {
    let registry = MapRegistry::default();
    let bare_id = Row::register_coder(&registry);
    let schema = row_schema();
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Int64(7)),
            Some(FieldValue::String("ok".into())),
        ],
    )
    .unwrap();
    let populated_id = row.register_value_coder(&registry);

    let empty_schema = Arc::new(Schema::default());
    let empty_row = Row::new(Arc::clone(&empty_schema), Vec::new()).unwrap();
    let empty_id = empty_row.register_value_coder(&registry);

    let coders = registry.0.borrow();
    assert!(extract_row_schema(&bare_id, &coders).is_none());
    assert_eq!(
        extract_row_schema(&populated_id, &coders).as_deref(),
        Some(schema.as_ref())
    );
    let extracted_empty = extract_row_schema(&empty_id, &coders).expect("empty row schema");
    assert_eq!(extracted_empty.num_fields(), 0);

    assert_skips_exactly(&row.to_row_bytes().unwrap(), &populated_id, &coders, true);
    assert_skips_exactly(&empty_row.to_row_bytes().unwrap(), &empty_id, &coders, true);
}

fn nested_chain(
    coders: &mut HashMap<String, ProtoCoder>,
    name: &str,
    levels: usize,
    wrap: impl Fn(&str) -> ProtoCoder,
) {
    for level in 0..levels {
        let inner = if level + 1 == levels {
            "varint".to_string()
        } else {
            format!("{name}{}", level + 1)
        };
        coders.insert(format!("{name}{level}"), wrap(&inner));
    }
}

#[test]
fn every_recursive_path_is_bounded_by_the_depth_guard() {
    let repeat = |pattern: &[u8]| -> Vec<u8> { pattern.repeat(100) };
    let ts_one_win = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    struct CycleCase<'a> {
        path: &'a str,
        root: &'a str,
        extra: &'a [CoderSpec<'a>],
        data: Vec<u8>,
        culprit: &'a str,
    }
    let cases = [
        CycleCase {
            path: "nullable cycle",
            root: "a",
            extra: &[("a", URN_NULLABLE, &["b"]), ("b", URN_NULLABLE, &["a"])],
            data: repeat(&[0x01]),
            culprit: "b",
        },
        CycleCase {
            path: "fixed iterable cycle",
            root: "it",
            extra: &[("it", URN_ITERABLE, &["it"])],
            data: repeat(&1i32.to_be_bytes()),
            culprit: "it",
        },
        CycleCase {
            path: "chunked iterable cycle",
            root: "it",
            extra: &[("it", URN_ITERABLE, &["it"])],
            data: repeat(&[0xFF, 0xFF, 0xFF, 0xFF, 0x01]),
            culprit: "it",
        },
        CycleCase {
            path: "kv key cycle",
            root: "kv",
            extra: &[("kv", URN_KV, &["kv", "varint"])],
            data: repeat(&[0x01]),
            culprit: "kv",
        },
        CycleCase {
            path: "kv value cycle",
            root: "kv",
            extra: &[("kv", URN_KV, &["varint", "kv"])],
            data: repeat(&[0x00]),
            culprit: "varint",
        },
        CycleCase {
            path: "windowed value window cycle",
            root: "wv",
            extra: &[("wv", URN_WINDOWED_VALUE, &["varint", "wv"])],
            data: repeat(&ts_one_win),
            culprit: "wv",
        },
        CycleCase {
            path: "windowed value element cycle",
            root: "wv",
            extra: &[("wv", URN_WINDOWED_VALUE, &["wv", "gwindow"])],
            data: repeat(&[ts_one_win.as_slice(), &[0x0F]].concat()),
            culprit: "gwindow",
        },
        CycleCase {
            path: "timer window cycle",
            root: "t",
            extra: &[("t", URN_TIMER, &["varint", "t"])],
            data: repeat(&[0x00, 0x00, 0, 0, 0, 1]),
            culprit: "varint",
        },
    ];
    for case in cases {
        let coders = coders_with(case.extra);
        let err = skip_coder_value(&mut case.data.as_slice(), case.root, &coders, true)
            .expect_err(case.path);
        assert_invalid_data(
            &err,
            &format!("coder '{}' nests deeper than 64 levels", case.culprit),
        );
    }

    // These coders recurse before reading a byte, so use finite chains rather than cycles.
    let mut coders = base_proto_coders();
    nested_chain(&mut coders, "p", 70, |inner| {
        proto_coder(URN_PARAM_WINDOWED_VALUE, &[inner], Vec::new())
    });
    nested_chain(&mut coders, "tk", 70, |inner| {
        proto_coder(URN_TIMER, &[inner, "gwindow"], Vec::new())
    });
    let mut timer_data = vec![0x07];
    timer_data.extend([0x00, 0, 0, 0, 0, 0x01].repeat(70));
    for (root, data, culprit) in [("p0", vec![0x07], "p65"), ("tk0", timer_data, "tk65")] {
        let err = skip_coder_value(&mut data.as_slice(), root, &coders, true).expect_err(root);
        assert_invalid_data(
            &err,
            &format!("coder '{culprit}' nests deeper than 64 levels"),
        );
    }

    // An acyclic binary KV DAG over GlobalWindow hits the shared empty-step cap directly,
    // across iterable elements (no per-element reset), and across chained composites (no
    // composite-exit reset on a single consumed byte).
    let mut dag = base_proto_coders();
    for level in 0..64 {
        let child = if level == 63 {
            "gwindow".to_string()
        } else {
            format!("dag{}", level + 1)
        };
        dag.insert(
            format!("dag{level}"),
            proto_coder(URN_KV, &[&child, &child], Vec::new()),
        );
    }
    // dag55 has 9 KV levels over gwindow: 2^10 - 1 = 1,023 empty steps per invocation.
    dag.insert(
        "iter_dag".to_string(),
        proto_coder(URN_ITERABLE, &["dag55"], Vec::new()),
    );
    dag.insert(
        "kv_inner".to_string(),
        proto_coder(URN_KV, &["varint", "dag55"], Vec::new()),
    );
    dag.insert(
        "kv_outer".to_string(),
        proto_coder(URN_KV, &["kv_inner", "dag55"], Vec::new()),
    );

    // Positive controls: a single 9-level invocation stays at 1,023 <= 1,024 empty steps.
    for (label, root, wire) in [
        ("single 9-level DAG", "dag55", Vec::new()),
        (
            "1-element iterable over 9-level DAG",
            "iter_dag",
            1i32.to_be_bytes().to_vec(),
        ),
        ("single inner KV over 9-level DAG", "kv_inner", vec![0x00]),
    ] {
        let mut cursor = wire.as_slice();
        skip_coder_value(&mut cursor, root, &dag, true).expect(label);
        assert!(cursor.is_empty(), "{label} left trailing bytes");
    }

    for (label, root, wire) in [
        ("64-level binary KV DAG", "dag0", Vec::new()),
        (
            "iterable amplification over 9-level DAG",
            "iter_dag",
            2i32.to_be_bytes().to_vec(),
        ),
        ("composite-exit reset amplification", "kv_outer", vec![0x00]),
    ] {
        let err = skip_coder_value(&mut wire.as_slice(), root, &dag, true).expect_err(label);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{label}: {err}");
        assert!(
            err.to_string().contains("empty skip steps"),
            "{label}: {err}"
        );
    }
}

/// Returns a two-field schema for Row tests.
fn row_schema() -> Arc<Schema> {
    Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::new("name", FieldType::string()),
        ])
        .expect("row schema"),
    )
}

/// Encodes a sample row with a schema from [`row_schema`].
fn encoded_row(schema: &Arc<Schema>) -> Vec<u8> {
    let row = Row::new(
        Arc::clone(schema),
        vec![
            Some(FieldValue::Int64(42)),
            Some(FieldValue::String("beam".to_string())),
        ],
    )
    .expect("row must match its schema");

    let mut buf = Vec::new();
    RowCoder::encode_row(&row, &mut buf).expect("row must encode");
    buf
}

#[test]
fn row_skips_exactly_one_encoded_row() {
    let schema = row_schema();
    let mut coders = base_proto_coders();
    coders.insert(
        "row".to_string(),
        proto_coder(URN_ROW, &[], schema.to_proto_bytes()),
    );

    assert_skips_exactly(&encoded_row(&schema), "row", &coders, true);
}

#[test]
fn a_row_coder_with_a_corrupt_schema_is_an_error() {
    let mut coders = base_proto_coders();
    coders.insert(
        "row".to_string(),
        proto_coder(URN_ROW, &[], vec![0xFF, 0xFF, 0xFF, 0xFF]),
    );

    let encoded = [0u8; 4];
    let mut cursor = &encoded[..];
    let err = skip_coder_value(&mut cursor, "row", &coders, true)
        .expect_err("an undecodable schema must not be skipped silently");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

/// A schema with every kind of field that changes the length of a row.
fn every_kind_schema() -> Arc<Schema> {
    let point = Schema::new(vec![
        Field::new("x", FieldType::int32()),
        Field::nullable("label", FieldType::string()),
    ])
    .expect("point schema");
    Arc::new(
        Schema::new(vec![
            Field::new("byte", FieldType::byte()),
            Field::new("short", FieldType::int16()),
            Field::new("float", FieldType::float()),
            Field::new("double", FieldType::double()),
            Field::new("flag", FieldType::boolean()),
            Field::new("bytes", FieldType::bytes()),
            Field::nullable("maybe", FieldType::int64()),
            Field::new(
                "tags",
                FieldType::array(FieldType::string().with_nullable(true)),
            ),
            Field::new(
                "counts",
                FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true)),
            ),
            Field::new("point", FieldType::row(point)),
            Field::new(
                "millis",
                FieldType::logical(URN_MILLIS_INSTANT, Vec::new(), FieldType::int64()),
            ),
            Field::new(
                "decimal",
                FieldType::logical(URN_DECIMAL, Vec::new(), FieldType::bytes()),
            ),
        ])
        .expect("every kind schema"),
    )
}

fn decimal_wire(scale: i64, unscaled: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    VarIntCoder::encode_varint_to_vec(scale, &mut out);
    VarIntCoder::encode_varint_to_vec(unscaled.len() as i64, &mut out);
    out.extend_from_slice(unscaled);
    out
}

fn every_kind_row(schema: &Arc<Schema>, maybe: Option<i64>) -> Vec<u8> {
    let point = match &schema.fields()[9].field_type.type_info {
        TypeInfo::Row(point) => Arc::clone(point),
        _ => unreachable!("field 9 is a row"),
    };
    let values = vec![
        Some(FieldValue::Byte(-3)),
        Some(FieldValue::Int16(1_000)),
        Some(FieldValue::Float(0.5)),
        Some(FieldValue::Double(2.25)),
        Some(FieldValue::Boolean(true)),
        Some(FieldValue::Bytes(vec![0, 1, 2])),
        maybe.map(FieldValue::Int64),
        Some(FieldValue::Array(vec![
            Some(FieldValue::String("a".to_string())),
            None,
        ])),
        Some(FieldValue::Map(vec![
            (
                FieldValue::String("k".to_string()),
                Some(FieldValue::Int64(300)),
            ),
            (FieldValue::String("absent".to_string()), None),
        ])),
        Some(FieldValue::Row(
            Row::new(point, vec![Some(FieldValue::Int32(-7)), None]).expect("point"),
        )),
        Some(FieldValue::Int64(1_700_000_000_000)),
        Some(FieldValue::Bytes(decimal_wire(-2, &[0x04, 0xD2]))),
    ];
    let row = Row::new(Arc::clone(schema), values).expect("the values match the schema");
    let mut buf = Vec::new();
    RowCoder::encode_row(&row, &mut buf).expect("row must encode");
    buf
}

fn assert_row_skip_stops_at_sentinel(
    schema: &Arc<Schema>,
    plan: &SkipPlan,
    body: &[u8],
    case: &str,
) {
    let encoded = [body, &[SENTINEL]].concat();

    let mut row_cursor = &encoded[..];
    RowCoder::skip_row(schema, &mut row_cursor).expect(case);
    assert_eq!(row_cursor, &[SENTINEL], "{case}");

    for nested in [true, false] {
        let mut plan_cursor = &encoded[..];
        plan.skip(&mut plan_cursor, nested).expect(case);
        assert_eq!(plan_cursor, &[SENTINEL], "{case} (nested={nested})");
    }
}

fn assert_row_skip_err(
    schema: &Schema,
    plan: &SkipPlan,
    bytes: &[u8],
    expected: ErrorKind,
    case: &str,
) {
    let row_err = RowCoder::skip_row(schema, &mut &bytes[..]).expect_err(case);
    let plan_err = plan.skip(&mut &bytes[..], true).expect_err(case);
    assert_eq!(row_err.kind(), expected, "{case}: {row_err}");
    assert_eq!(plan_err.kind(), expected, "{case}: {plan_err}");
    assert_eq!(plan_err.to_string(), row_err.to_string(), "{case}");
}

#[test]
fn skip_row_stops_at_the_end_of_every_kind_of_row() {
    let schema = every_kind_schema();
    let positioned = Arc::new(
        Schema::new(vec![
            Field::new("late", FieldType::string()).with_encoding_position(1),
            Field::new("early", FieldType::int64()).with_encoding_position(0),
        ])
        .expect("positioned schema"),
    );
    let positioned_row = Row::new(
        Arc::clone(&positioned),
        vec![
            Some(FieldValue::String("text".to_string())),
            Some(FieldValue::Int64(5)),
        ],
    )
    .expect("positioned row");
    let mut positioned_bytes = Vec::new();
    RowCoder::encode_row(&positioned_row, &mut positioned_bytes).expect("row must encode");

    let cases = [
        ("every kind", &schema, every_kind_row(&schema, Some(9))),
        ("a null field", &schema, every_kind_row(&schema, None)),
        ("encoding positions", &positioned, positioned_bytes),
    ];
    for (case, case_schema, body) in &cases {
        let plan = SkipPlan::for_row(case_schema.as_ref());
        assert_row_skip_stops_at_sentinel(case_schema, &plan, body, case);
    }
}

#[test]
fn skip_plan_for_row_handles_reordered_fields_nulls_and_nested_containers() {
    let inner = Arc::new(
        Schema::new(vec![
            Field::nullable("note", FieldType::string()).with_encoding_position(2),
            Field::new("code", FieldType::int32()).with_encoding_position(0),
            Field::nullable(
                "amount",
                FieldType::logical(URN_DECIMAL, Vec::new(), FieldType::bytes()),
            )
            .with_encoding_position(1),
        ])
        .expect("inner schema"),
    );
    let outer = Arc::new(
        Schema::new(vec![
            Field::nullable("label", FieldType::string()).with_encoding_position(3),
            Field::nullable("nested", FieldType::row(Arc::clone(&inner))).with_encoding_position(1),
            Field::new(
                "items",
                FieldType::array(FieldType::row(Arc::clone(&inner)).with_nullable(true)),
            )
            .with_encoding_position(2),
            Field::new(
                "prices",
                FieldType::map(
                    FieldType::string(),
                    FieldType::logical(URN_DECIMAL, Vec::new(), FieldType::bytes())
                        .with_nullable(true),
                ),
            )
            .with_encoding_position(0),
        ])
        .expect("outer schema"),
    );
    let plan = SkipPlan::for_row(&outer);

    let inner_full = Row::new(
        Arc::clone(&inner),
        vec![
            Some(FieldValue::String("ok".to_string())),
            Some(FieldValue::Int32(-42)),
            Some(FieldValue::Bytes(decimal_wire(4, &[0x01, 0x00]))),
        ],
    )
    .expect("inner full");
    let inner_nulls = Row::new(
        Arc::clone(&inner),
        vec![None, Some(FieldValue::Int32(7)), None],
    )
    .expect("inner nulls");

    let populated = Row::new(
        Arc::clone(&outer),
        vec![
            Some(FieldValue::String("tail".to_string())),
            Some(FieldValue::Row(inner_full.clone())),
            Some(FieldValue::Array(vec![
                Some(FieldValue::Row(inner_nulls)),
                None,
                Some(FieldValue::Row(inner_full)),
            ])),
            Some(FieldValue::Map(vec![
                (
                    FieldValue::String("a".to_string()),
                    Some(FieldValue::Bytes(decimal_wire(2, &[0x2A]))),
                ),
                (FieldValue::String("b".to_string()), None),
            ])),
        ],
    )
    .expect("populated outer");
    let sparse = Row::new(
        Arc::clone(&outer),
        vec![
            None,
            None,
            Some(FieldValue::Array(Vec::new())),
            Some(FieldValue::Map(Vec::new())),
        ],
    )
    .expect("sparse outer");

    for (case, row) in [("populated", populated), ("sparse", sparse)] {
        let mut bytes = Vec::new();
        RowCoder::encode_row(&row, &mut bytes).expect("row encodes");
        assert_row_skip_stops_at_sentinel(&outer, &plan, &bytes, case);
    }

    // Short null bitmask on a 9-field schema: missing bitmask bytes mean non-null.
    let nine_fields = Arc::new(
        Schema::new(
            (0..9)
                .map(|i| Field::nullable(format!("f{i}"), FieldType::int32()))
                .collect(),
        )
        .expect("nine field schema"),
    );
    let nine_plan = SkipPlan::for_row(&nine_fields);
    let mut short_mask = vec![0x09, 0x01, 0x05]; // fields 0 and 2 are null; 1 and 3..=8 follow
    short_mask.extend(1..=7u8);
    assert_row_skip_stops_at_sentinel(&nine_fields, &nine_plan, &short_mask, "short bitmask");
}

#[test]
fn skip_row_reports_a_cut_off_row_as_unexpected_eof() {
    let schema = every_kind_schema();
    let plan = SkipPlan::for_row(&schema);
    let body = every_kind_row(&schema, Some(9));
    // Every cut must say "wait for more bytes", or the harness drops a partial element.
    for cut in 0..body.len() {
        assert_row_skip_err(
            &schema,
            &plan,
            &body[..cut],
            ErrorKind::UnexpectedEof,
            "cut-off row",
        );
    }
}

#[test]
fn skip_row_rejects_corrupt_headers_containers_and_lengths() {
    let schema = row_schema();
    let plan = SkipPlan::for_row(&schema);
    assert_row_skip_err(
        &schema,
        &plan,
        &[0x03, 0x00],
        ErrorKind::InvalidData,
        "wrong field count",
    );

    let mut neg_fields = Vec::new();
    VarIntCoder::encode_varint_to_vec(-1, &mut neg_fields);
    assert_row_skip_err(
        &schema,
        &plan,
        &neg_fields,
        ErrorKind::InvalidData,
        "negative field count",
    );

    let mut neg_mask = vec![0x02];
    VarIntCoder::encode_varint_to_vec(-1, &mut neg_mask);
    assert_row_skip_err(
        &schema,
        &plan,
        &neg_mask,
        ErrorKind::InvalidData,
        "negative bitmask length",
    );

    let mut overlong_hdr = vec![0x80u8; 10];
    overlong_hdr.push(0x01);
    assert_row_skip_err(
        &schema,
        &plan,
        &overlong_hdr,
        ErrorKind::InvalidData,
        "overlong header varint",
    );

    let mut neg_str = vec![0x02, 0x00, 0x01];
    VarIntCoder::encode_varint_to_vec(-2, &mut neg_str);
    assert_row_skip_err(
        &schema,
        &plan,
        &neg_str,
        ErrorKind::InvalidData,
        "negative string length",
    );

    let dec_schema = Schema::new(vec![Field::new(
        "d",
        FieldType::logical(URN_DECIMAL, Vec::new(), FieldType::bytes()),
    )])
    .expect("decimal schema");
    let dec_plan = SkipPlan::for_row(&dec_schema);
    let mut neg_dec = vec![0x01, 0x00, 0x02];
    VarIntCoder::encode_varint_to_vec(-3, &mut neg_dec);
    assert_row_skip_err(
        &dec_schema,
        &dec_plan,
        &neg_dec,
        ErrorKind::InvalidData,
        "negative decimal length",
    );

    let mut huge_dec = vec![0x01, 0x00, 0x02];
    VarIntCoder::encode_varint_to_vec(1 << 60, &mut huge_dec);
    huge_dec.extend_from_slice(b"abc");
    assert_row_skip_err(
        &dec_schema,
        &dec_plan,
        &huge_dec,
        ErrorKind::UnexpectedEof,
        "huge decimal length",
    );

    let tags = Schema::new(vec![Field::new(
        "tags",
        FieldType::array(FieldType::string().with_nullable(true)),
    )])
    .expect("tags schema");
    let tags_plan = SkipPlan::for_row(&tags);
    let negative = [&[0x01, 0x00][..], &(-2i32).to_be_bytes()].concat();
    assert_row_skip_err(
        &tags,
        &tags_plan,
        &negative,
        ErrorKind::InvalidData,
        "negative iterable count",
    );

    let truncated_chunked = [&[0x01, 0x00][..], &(-1i32).to_be_bytes()].concat();
    assert_row_skip_err(
        &tags,
        &tags_plan,
        &truncated_chunked,
        ErrorKind::UnexpectedEof,
        "truncated chunked iterable",
    );

    let bad_presence = [&[0x01, 0x00][..], &1i32.to_be_bytes(), &[0x02]].concat();
    assert_row_skip_err(
        &tags,
        &tags_plan,
        &bad_presence,
        ErrorKind::InvalidData,
        "bad array presence byte",
    );

    let map_schema = Schema::new(vec![Field::new(
        "m",
        FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true)),
    )])
    .expect("map schema");
    let map_plan = SkipPlan::for_row(&map_schema);
    let neg_map = [&[0x01, 0x00][..], &(-1i32).to_be_bytes()].concat();
    assert_row_skip_err(
        &map_schema,
        &map_plan,
        &neg_map,
        ErrorKind::InvalidData,
        "negative map count",
    );

    let nested_schema = Schema::new(vec![Field::new("inner", FieldType::row(row_schema()))])
        .expect("nested schema");
    let nested_plan = SkipPlan::for_row(&nested_schema);
    assert_row_skip_err(
        &nested_schema,
        &nested_plan,
        &[0x01, 0x00, 0x05, 0x00],
        ErrorKind::InvalidData,
        "wrong nested row field count",
    );
}

fn kv_key_bytes(
    element: &[u8],
    coder_id: &str,
    coders: &HashMap<String, ProtoCoder>,
) -> Option<Vec<u8>> {
    let key_id = kv_key_coder_id(coder_id, coders)?;
    SkipPlan::new(key_id, coders)
        .key_slice(element)
        .map(<[u8]>::to_vec)
}

#[test]
fn skip_plan_key_slice_returns_the_encoded_key() {
    let mut coders = base_proto_coders();
    coders.insert(
        "kv".to_string(),
        proto_coder(URN_KV, &["string", "varint"], Vec::new()),
    );

    let key = length_prefixed(b"user_1");
    let mut element = key.clone();
    element.push(0x63);

    assert_eq!(kv_key_bytes(&element, "kv", &coders), Some(key.clone()));

    coders.insert(
        "wv".to_string(),
        proto_coder(URN_WINDOWED_VALUE, &["kv", "gwindow"], Vec::new()),
    );
    assert_eq!(kv_key_bytes(&element, "wv", &coders), Some(key));
}

#[test]
fn extract_row_schema_sees_through_kv_and_iterable() {
    let schema = Schema::builder()
        .field("id", FieldType::int64())
        .nullable_field("name", FieldType::string())
        .build()
        .expect("test schema");
    let mut coders = base_proto_coders();
    coders.insert(
        "row".to_string(),
        proto_coder(URN_ROW, &[], schema.to_proto_bytes()),
    );
    coders.insert(
        "lp_row".to_string(),
        proto_coder(URN_LENGTH_PREFIX, &["row"], Vec::new()),
    );
    coders.insert(
        "iter_row".to_string(),
        proto_coder(URN_ITERABLE, &["lp_row"], Vec::new()),
    );
    coders.insert(
        "kv_iter_row".to_string(),
        proto_coder(URN_KV, &["varint", "iter_row"], Vec::new()),
    );

    assert_eq!(
        extract_row_schema("kv_iter_row", &coders).as_deref(),
        Some(&schema)
    );
}

#[test]
fn extract_row_schema_is_none_for_two_different_row_schemas() {
    let key = Schema::builder()
        .field("id", FieldType::int64())
        .build()
        .expect("key schema");
    let value = Schema::builder()
        .field("name", FieldType::string())
        .build()
        .expect("value schema");
    let mut coders = base_proto_coders();
    coders.insert(
        "key".to_string(),
        proto_coder(URN_ROW, &[], key.to_proto_bytes()),
    );
    coders.insert(
        "value".to_string(),
        proto_coder(URN_ROW, &[], value.to_proto_bytes()),
    );
    coders.insert(
        "kv".to_string(),
        proto_coder(URN_KV, &["key", "value"], Vec::new()),
    );
    coders.insert(
        "same".to_string(),
        proto_coder(URN_KV, &["key", "key"], Vec::new()),
    );

    assert!(extract_row_schema("kv", &coders).is_none());
    assert_eq!(extract_row_schema("same", &coders).as_deref(), Some(&key));
}

#[test]
fn skips_exactly_holds_only_for_coders_whose_end_the_skip_finds() {
    let custom = "beam:coder:test:custom:v1";
    let mut coders = base_proto_coders();
    coders.extend([
        ("custom".to_string(), proto_coder(custom, &[], Vec::new())),
        (
            "kv".to_string(),
            proto_coder(URN_KV, &["string", "varint"], Vec::new()),
        ),
        (
            "kv_of_custom".to_string(),
            proto_coder(URN_KV, &["string", "custom"], Vec::new()),
        ),
        (
            "iterable".to_string(),
            proto_coder(URN_ITERABLE, &["kv"], Vec::new()),
        ),
        (
            "nullable_custom".to_string(),
            proto_coder(URN_NULLABLE, &["custom"], Vec::new()),
        ),
        (
            "prefixed_custom".to_string(),
            proto_coder(URN_LENGTH_PREFIX, &["custom"], Vec::new()),
        ),
        (
            "row".to_string(),
            proto_coder(URN_ROW, &[], row_schema().to_proto_bytes()),
        ),
        (
            "row_no_schema".to_string(),
            proto_coder(URN_ROW, &[], Vec::new()),
        ),
        // Refers to itself, so only the depth limit ends the check.
        (
            "cycle".to_string(),
            proto_coder(URN_KV, &["string", "cycle"], Vec::new()),
        ),
    ]);

    for id in [
        "varint",
        "string",
        "bool",
        "double",
        "gwindow",
        "iwindow",
        "kv",
        "iterable",
        "prefixed_custom",
        "row",
    ] {
        assert!(skips_exactly(id, &coders), "{id}");
    }
    for id in [
        "custom",
        "kv_of_custom",
        "nullable_custom",
        "row_no_schema",
        "cycle",
        "missing",
    ] {
        assert!(!skips_exactly(id, &coders), "{id}");
    }
}
