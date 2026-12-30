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

//! Hostile wire-input guards for length-prefixed framing and traversal skipping.
//!
//! The Fn API data plane is a trust boundary: corrupt lengths or huge empty-element counts must
//! return an error immediately rather than allocating unbounded memory or hanging the worker.
//! Every hostile case pairs with a valid control so a reject-all stub cannot pass.

use std::io::ErrorKind;

use beam_core::coders::{
    BeamIterable, BytesCoder, Coder, CoderError, Context, DefaultCoder, LengthPrefixCoder,
    URN_ITERABLE, URN_TIMER,
    URN_WINDOWED_VALUE, VarIntCoder, read_length_prefixed_slice, skip_coder_value,
};

use super::common::{base_proto_coders, length_prefixed, proto_coder, varints};

/// A positive `i64` varint length far larger than any real element buffer.
const HUGE: i64 = 1 << 60;

#[test]
fn large_valid_bytes_frame_decodes_cleanly() {
    let payload: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    let framed = length_prefixed(&payload);
    assert_eq!(
        BytesCoder
            .decode(&mut framed.as_slice(), Context::Nested)
            .expect("large frame"),
        payload
    );
}

#[test]
fn length_prefix_and_slice_reader_reject_huge_and_negative_lengths() {
    let mut huge_frame = varints(&[HUGE]);
    huge_frame.extend_from_slice(b"abc");

    let lp = LengthPrefixCoder::new(VarIntCoder);
    let err = Coder::<i64>::decode(&lp, &mut huge_frame.as_slice(), Context::Nested)
        .expect_err("huge frame length");
    assert!(
        matches!(err, CoderError::Io(ref io) if io.kind() == ErrorKind::UnexpectedEof),
        "expected UnexpectedEof, got {err:?}"
    );
    // Control: valid length-prefixed varint decodes cleanly.
    let valid_lp = length_prefixed(&[0x2A]);
    assert_eq!(
        Coder::<i64>::decode(&lp, &mut valid_lp.as_slice(), Context::Nested).unwrap(),
        42
    );

    // read_length_prefixed_slice: huge length -> UnexpectedEof, negative -> InvalidData.
    let err = read_length_prefixed_slice(&mut huge_frame.as_slice()).expect_err("huge length");
    assert_eq!(err.kind(), ErrorKind::UnexpectedEof, "{err}");

    let mut neg_frame = varints(&[-1]);
    neg_frame.extend_from_slice(b"abc");
    let err = read_length_prefixed_slice(&mut neg_frame.as_slice()).expect_err("negative length");
    assert_eq!(err.kind(), ErrorKind::InvalidData, "{err}");

    let valid_slice = length_prefixed(b"ok");
    let mut cursor = valid_slice.as_slice();
    assert_eq!(read_length_prefixed_slice(&mut cursor).unwrap(), b"ok");
    assert!(cursor.is_empty());
}

#[test]
fn skip_coder_value_caps_hostile_empty_element_counts() {
    let mut coders = base_proto_coders();
    coders.insert(
        "iter_empty".to_string(),
        proto_coder(URN_ITERABLE, &["gwindow"], Vec::new()),
    );
    coders.insert(
        "wv_empty".to_string(),
        proto_coder(URN_WINDOWED_VALUE, &["varint", "gwindow"], Vec::new()),
    );
    coders.insert(
        "timer_empty".to_string(),
        proto_coder(URN_TIMER, &["varint", "gwindow"], Vec::new()),
    );

    // Control: 1,024 empty elements succeed across all three framings.
    assert!(
        skip_coder_value(
            &mut 1024i32.to_be_bytes().as_slice(),
            "iter_empty",
            &coders,
            true
        )
        .is_ok()
    );
    let mut wv_ok = vec![0u8; 8];
    wv_ok.extend_from_slice(&1024i32.to_be_bytes());
    wv_ok.extend_from_slice(&[0x0F, 0x05]);
    assert!(skip_coder_value(&mut wv_ok.as_slice(), "wv_empty", &coders, true).is_ok());

    let mut timer_ok = vec![0x07, 0x00];
    timer_ok.extend_from_slice(&1024i32.to_be_bytes());
    timer_ok.push(0x01);
    assert!(skip_coder_value(&mut timer_ok.as_slice(), "timer_empty", &coders, true).is_ok());

    // Hostile fixed (i32::MAX) and chunked (i64::MAX) empty counts fail immediately with InvalidData.
    let mut chunked_huge = (-1i32).to_be_bytes().to_vec();
    chunked_huge.extend_from_slice(&varints(&[i64::MAX, 0]));

    let mut wv_huge = vec![0u8; 8];
    wv_huge.extend_from_slice(&i32::MAX.to_be_bytes());
    wv_huge.extend_from_slice(&[0x0F, 0x05]);

    let mut timer_huge = vec![0x07, 0x00];
    timer_huge.extend_from_slice(&i32::MAX.to_be_bytes());
    timer_huge.push(0x01);

    for (label, coder_id, wire) in [
        (
            "iterable fixed i32::MAX",
            "iter_empty",
            i32::MAX.to_be_bytes().to_vec(),
        ),
        ("iterable chunked i64::MAX", "iter_empty", chunked_huge),
        ("windowed value fixed i32::MAX", "wv_empty", wv_huge),
        ("timer fixed i32::MAX", "timer_empty", timer_huge),
    ] {
        let err = skip_coder_value(&mut wire.as_slice(), coder_id, &coders, true).expect_err(label);
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{label}: {err}");
    }
}

#[test]
fn large_inline_iterable_decodes_cleanly() {
    let expected: Vec<i64> = (0..4096).collect();
    let encoded = BeamIterable::from_vec(expected.clone())
        .encode()
        .expect("encode 4096 elements");
    let decoded = BeamIterable::<i64>::decode(&encoded)
        .expect("decode 4096 elements")
        .into_vec()
        .expect("collect elements");
    assert_eq!(decoded, expected);
}

#[test]
fn unit_iterable_decodes_and_rejects_hostile_count() {
    let expected = vec![(); 16];
    let encoded = BeamIterable::from_vec(expected.clone())
        .encode()
        .expect("encode unit elements");
    let decoded = BeamIterable::<()>::decode(&encoded)
        .expect("decode unit elements")
        .into_vec()
        .expect("collect unit elements");
    assert_eq!(decoded, expected);

    let mut hostile = i32::MAX.to_be_bytes().to_vec();
    hostile.extend_from_slice(&[0u8; 64]);
    let err = BeamIterable::<()>::decode(&hostile).expect_err("truncated hostile unit iterable");
    assert!(
        matches!(&err, CoderError::Io(io_err) if io_err.kind() == ErrorKind::UnexpectedEof),
        "expected UnexpectedEof, got: {err}"
    );
}
