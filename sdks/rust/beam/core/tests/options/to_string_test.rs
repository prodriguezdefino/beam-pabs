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

//! Tests for the coder-driven formatter behind `beam:transform:to_string:v1`. Runners use
//! it to render sampled elements, for example in Dataflow data sampling.

use std::collections::HashMap;

use beam_core::Instant;
use beam_core::coders::{
    Coder, Context, IntervalWindowCoder, PaneInfo, StringUtf8Coder, URN_BOOL, URN_BYTES,
    URN_DOUBLE, URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW, URN_ITERABLE, URN_KV, URN_LENGTH_PREFIX,
    URN_NULLABLE, URN_STRING_UTF8, URN_VARINT, URN_WINDOWED_VALUE, VarIntCoder, WindowedValue,
    WindowedValueCoder,
};
use beam_core::internals::ElementFormatter;
use beam_core::pipeline::{URN_TO_STRING, standard_capabilities};
use beam_core::windowing::IntervalWindow;
use beam_model::pipeline as proto;

fn coder(urn: &str, components: &[&str]) -> proto::Coder {
    proto::Coder {
        spec: Some(proto::FunctionSpec {
            urn: urn.to_string(),
            payload: Vec::new(),
        }),
        component_coder_ids: components.iter().map(|c| (*c).to_string()).collect(),
    }
}

/// Every coder the tests need, by id.
fn coders() -> HashMap<String, proto::Coder> {
    [
        ("str", coder(URN_STRING_UTF8, &[])),
        ("bytes", coder(URN_BYTES, &[])),
        ("varint", coder(URN_VARINT, &[])),
        ("double", coder(URN_DOUBLE, &[])),
        ("bool", coder(URN_BOOL, &[])),
        ("gw", coder(URN_GLOBAL_WINDOW, &[])),
        ("iw", coder(URN_INTERVAL_WINDOW, &[])),
        ("kv_str_varint", coder(URN_KV, &["str", "varint"])),
        ("iter_varint", coder(URN_ITERABLE, &["varint"])),
        ("nullable_str", coder(URN_NULLABLE, &["str"])),
        ("custom", coder("beam:coder:java:custom:v1", &[])),
        ("lp_custom", coder(URN_LENGTH_PREFIX, &["custom"])),
        ("wv_str_iw", coder(URN_WINDOWED_VALUE, &["str", "iw"])),
        ("wv_str_gw", coder(URN_WINDOWED_VALUE, &["str", "gw"])),
        ("iter_gw", coder(URN_ITERABLE, &["gw"])),
        ("cyclic", coder(URN_KV, &["cyclic", "cyclic"])),
    ]
    .into_iter()
    .map(|(id, c)| (id.to_string(), c))
    .collect()
}

fn nested_str(s: &str) -> Vec<u8> {
    let mut out = Vec::new();
    VarIntCoder::encode_varint(s.len() as i64, &mut out).expect("writing to a Vec succeeds");
    out.extend_from_slice(s.as_bytes());
    out
}

fn varint(v: i64) -> Vec<u8> {
    let mut out = Vec::new();
    VarIntCoder::encode_varint(v, &mut out).expect("writing to a Vec succeeds");
    out
}

fn format(coder_id: &str, bytes: &[u8]) -> String {
    ElementFormatter::new(coder_id, &coders()).format(bytes)
}

#[test]
fn formats_primitives() {
    assert_eq!(format("str", &nested_str("hello")), "hello");
    assert_eq!(format("varint", &varint(-42)), "-42");
    assert_eq!(format("double", &1.0f64.to_be_bytes()), "1.0");
    assert_eq!(format("bool", &[1]), "true");
    assert_eq!(format("bytes", &[2, b'a', 0xff]), "b\"a\\xff\"");
    assert_eq!(format("gw", &[]), "GlobalWindow");
}

#[test]
fn formats_composites_with_quoted_strings() {
    let kv = [nested_str("k"), varint(7)].concat();
    assert_eq!(format("kv_str_varint", &kv), "(\"k\", 7)");

    let iter = [3i32.to_be_bytes().to_vec(), varint(1), varint(2), varint(3)].concat();
    assert_eq!(format("iter_varint", &iter), "[1, 2, 3]");

    // Chunked encoding with a continuation token.
    let chunked = [
        (-1i32).to_be_bytes().to_vec(),
        varint(1),
        varint(9),
        varint(-1),
        nested_str("tok"),
    ]
    .concat();
    assert_eq!(format("iter_varint", &chunked), "[9, ...]");

    assert_eq!(format("nullable_str", &[0]), "null");
    assert_eq!(
        format("nullable_str", &[[1].as_slice(), &nested_str("x")].concat()),
        "x"
    );
    assert_eq!(
        format("nullable_str", &[2, b'x']),
        "<undecodable b\"\\x02x\">"
    );
}

#[test]
fn formats_windows_and_windowed_values() {
    let end: i64 = 2_000;
    let interval = [
        ((end as u64) ^ (1 << 63)).to_be_bytes().to_vec(),
        varint(1_000),
    ]
    .concat();
    assert_eq!(format("iw", &interval), "[1000, 2000)");

    let mut wv = Vec::new();
    WindowedValueCoder::with_window_coder(StringUtf8Coder, IntervalWindowCoder)
        .encode(
            &WindowedValue::new(
                "v".to_string(),
                1_500,
                vec![IntervalWindow::new(
                    Instant::from_millis(1_000),
                    Instant::from_millis(2_000),
                )],
                PaneInfo::NO_FIRING,
            ),
            &mut wv,
            Context::Nested,
        )
        .unwrap();
    let rendered = format("wv_str_iw", &wv);
    assert!(
        rendered.starts_with("\"v\" @ 1500 in [[1000, 2000)]"),
        "{rendered}"
    );
}

/// A global window reads no bytes, so a corrupt count must not render it 2^31 times.
#[test]
fn a_huge_count_of_zero_width_elements_renders_as_a_count() {
    let mut wv = vec![0u8; 8]; // timestamp
    wv.extend_from_slice(&i32::MAX.to_be_bytes()); // window count
    wv.push(0x0F); // pane
    wv.extend(nested_str("v"));
    let rendered = format("wv_str_gw", &wv);
    assert!(rendered.contains("(and 2147483646 more)"), "{rendered}");

    let iterable = i32::MAX.to_be_bytes();
    assert!(format("iter_gw", &iterable).contains("(and 2147483646 more)"));
}

/// Coders the SDK cannot interpret arrive length-prefixed; their bytes are shown escaped.
#[test]
fn unknown_coders_render_as_escaped_bytes() {
    assert_eq!(format("lp_custom", b"\x03a\x00b"), "b\"a\\x00b\"");
    assert_eq!(format("missing", b"raw"), "b\"raw\"");
}

/// Mismatched bytes and hostile coder graphs never fail or overflow the stack.
#[test]
fn malformed_input_is_rendered_not_failed() {
    assert_eq!(format("str", b"\x09ab"), "<undecodable b\"\\tab\">");
    let rendered = format("cyclic", b"\x01a\x01b");
    assert!(!rendered.is_empty());
}

#[test]
fn to_string_is_advertised() {
    assert!(standard_capabilities().iter().any(|c| c == URN_TO_STRING));
}
