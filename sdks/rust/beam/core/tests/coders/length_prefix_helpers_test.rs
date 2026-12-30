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

//! Tests for length-prefix coder unwrapping and [`write_length_prefixed`].

use std::collections::HashMap;
use std::io::{Error, ErrorKind};

use beam_core::coders::{
    Coder, CoderError, Context, LengthPrefixCoder, URN_LENGTH_PREFIX, URN_VARINT,
    URN_WINDOWED_VALUE, coder_urn, length_prefix_component, peel_length_prefixes,
    write_length_prefixed,
};
use beam_model::pipeline::Coder as ProtoCoder;

use super::common::{length_prefixed, proto_coder};

/// Coder table with `lp2 -> lp1 -> wv`, plus unresolvable length prefixes.
fn coders() -> HashMap<String, ProtoCoder> {
    HashMap::from([
        (
            "wv".to_string(),
            proto_coder(URN_WINDOWED_VALUE, &["v"], Vec::new()),
        ),
        ("v".to_string(), proto_coder(URN_VARINT, &[], Vec::new())),
        (
            "lp1".to_string(),
            proto_coder(URN_LENGTH_PREFIX, &["wv"], Vec::new()),
        ),
        (
            "lp2".to_string(),
            proto_coder(URN_LENGTH_PREFIX, &["lp1"], Vec::new()),
        ),
        (
            "dangling".to_string(),
            proto_coder(URN_LENGTH_PREFIX, &["missing"], Vec::new()),
        ),
        (
            "empty".to_string(),
            proto_coder(URN_LENGTH_PREFIX, &[], Vec::new()),
        ),
    ])
}

#[test]
fn length_prefixes_unwrap_one_level_or_all() {
    let coders = coders();
    let cases = [
        ("lp1", Some(URN_WINDOWED_VALUE), URN_WINDOWED_VALUE),
        ("lp2", Some(URN_LENGTH_PREFIX), URN_WINDOWED_VALUE),
        ("wv", None, URN_WINDOWED_VALUE),
        // An unresolvable prefix has no component, so peeling stops at it.
        ("dangling", None, URN_LENGTH_PREFIX),
        ("empty", None, URN_LENGTH_PREFIX),
    ];
    for (id, component, peeled) in cases {
        let coder = &coders[id];
        assert_eq!(
            length_prefix_component(coder, &coders).map(coder_urn),
            component,
            "{id}"
        );
        assert_eq!(
            coder_urn(peel_length_prefixes(coder, &coders)),
            peeled,
            "{id}"
        );
    }
}

#[test]
fn peel_length_prefixes_stops_on_cyclic_graphs() {
    let self_loop = HashMap::from([(
        "a".to_string(),
        proto_coder(URN_LENGTH_PREFIX, &["a"], Vec::new()),
    )]);
    assert_eq!(
        coder_urn(peel_length_prefixes(&self_loop["a"], &self_loop)),
        URN_LENGTH_PREFIX
    );

    let two_cycle = HashMap::from([
        (
            "a".to_string(),
            proto_coder(URN_LENGTH_PREFIX, &["b"], Vec::new()),
        ),
        (
            "b".to_string(),
            proto_coder(URN_LENGTH_PREFIX, &["a"], Vec::new()),
        ),
    ]);
    assert!(std::ptr::eq(
        peel_length_prefixes(&two_cycle["a"], &two_cycle),
        &two_cycle["b"]
    ));

    // A 10-node cycle exercises the overflow HashSet path beyond the 8-entry stack buffer.
    let long_cycle: HashMap<String, ProtoCoder> = (0..10)
        .map(|i| {
            let next = format!("n{}", (i + 1) % 10);
            (
                format!("n{i}"),
                proto_coder(URN_LENGTH_PREFIX, &[&next], Vec::new()),
            )
        })
        .collect();
    assert!(std::ptr::eq(
        peel_length_prefixes(&long_cycle["n0"], &long_cycle),
        &long_cycle["n9"]
    ));
}

#[test]
fn write_length_prefixed_handles_equal_greater_less_zero_and_clamped_reserve() {
    let cases: [(&str, usize, Vec<u8>, usize); 6] = [
        ("equal 1-byte varint", 1, b"hello".to_vec(), 1),
        ("grow 1 -> 2-byte varint", 1, vec![0x42; 128], 2),
        ("shrink 3 -> 1-byte varint", 3, b"short".to_vec(), 1),
        ("zero initial reserve", 0, b"abc".to_vec(), 1),
        ("empty payload with zero reserve", 0, Vec::new(), 1),
        ("huge reserve clamps to 10", usize::MAX, b"hi".to_vec(), 1),
    ];

    for (label, initial_reserve, payload, expected_reserve) in cases {
        let mut out = vec![0xEE];
        let mut reserve = initial_reserve;
        let written = write_length_prefixed(&mut out, &mut reserve, |buf| -> Result<(), Error> {
            buf.extend_from_slice(&payload);
            Ok(())
        })
        .expect(label);

        assert_eq!(written, payload.len(), "{label}");
        assert_eq!(reserve, expected_reserve, "{label}");
        let mut expected = vec![0xEE];
        expected.extend_from_slice(&length_prefixed(&payload));
        assert_eq!(out, expected, "{label}");
    }
}

#[test]
fn write_length_prefixed_rolls_back_on_error_and_truncation() {
    // Inner error restores prior buffer contents and preserves *reserve.
    let mut out = vec![0xEE];
    let mut reserve = 2;
    let err = write_length_prefixed(&mut out, &mut reserve, |buf| {
        buf.extend_from_slice(b"partial");
        Err(Error::other("boom"))
    })
    .expect_err("inner failure");
    assert_eq!(err.kind(), ErrorKind::Other);
    assert_eq!(out, vec![0xEE]);
    assert_eq!(reserve, 2);

    // Direct writer truncating output returns InvalidData and restores prefix.
    let mut trunc_out = vec![0xEE];
    let mut trunc_reserve = 2;
    let err = write_length_prefixed(
        &mut trunc_out,
        &mut trunc_reserve,
        |buf| -> Result<(), Error> {
            buf.pop();
            Ok(())
        },
    )
    .expect_err("buffer truncation");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(trunc_out, vec![0xEE]);
    assert_eq!(trunc_reserve, 2);

    // LengthPrefixCoder reports inner buffer truncation as CoderError::Format and rolls back.
    struct TruncatingCoder;
    impl Coder<()> for TruncatingCoder {
        fn urn(&self) -> &'static str {
            "test:truncating:v1"
        }
        fn encode(&self, _: &(), output: &mut Vec<u8>, _: Context) -> Result<(), CoderError> {
            output.pop();
            Ok(())
        }
        fn decode(&self, _: &mut &[u8], _: Context) -> Result<(), CoderError> {
            unreachable!()
        }
    }
    let mut coder_buf = vec![0xBB];
    let err = LengthPrefixCoder::new(TruncatingCoder)
        .encode(&(), &mut coder_buf, Context::Nested)
        .expect_err("inner truncation");
    assert!(
        matches!(err, CoderError::Format(ref msg) if msg.contains("truncated")),
        "expected Format error, got {err:?}"
    );
    assert_eq!(coder_buf, vec![0xBB]);
}
