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

//! Tests for the `Decimal` coder.

use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam_core::coders::{
    BeamIterable, Coder, CoderError, Context, DecimalCoder, DefaultCoder, LengthPrefixed,
};
use proptest::prelude::*;
use rust_decimal::Decimal;

use super::common::{
    RecordingRegistry, SENTINEL, counting_reader, state_backed_iterable, with_reader,
};

fn encode(value: &Decimal, context: Context) -> Vec<u8> {
    let mut buf = Vec::new();
    DecimalCoder
        .encode(value, &mut buf, context)
        .expect("encoding to a Vec does not fail");
    buf
}

/// The payload is a varint scale and then the minimal two's-complement unscaled value, the
/// whole-stream bytes of the Java `BigDecimalCoder`. In nested context, the bytes coder adds
/// the payload length first.
#[test]
fn decimal_encodes_scale_and_minimal_unscaled_bytes_and_round_trips_boundaries() {
    // 123.45: scale 2, unscaled 12345 = 0x3039.
    let value = Decimal::new(12345, 2);
    assert_eq!(encode(&value, Context::WholeStream), [0x02, 0x30, 0x39]);
    assert_eq!(encode(&value, Context::Nested), [0x03, 0x02, 0x30, 0x39]);
    assert_eq!(value.encode().unwrap(), [0x03, 0x02, 0x30, 0x39]);

    // -1.5: scale 1, unscaled -15 = 0xF1. 128: leading 0x00 keeps the sign positive.
    assert_eq!(
        encode(&Decimal::new(-15, 1), Context::WholeStream),
        [0x01, 0xF1]
    );
    assert_eq!(
        encode(&Decimal::new(128, 0), Context::WholeStream),
        [0x00, 0x00, 0x80]
    );
    const {
        assert!(!Decimal::CANONICAL_BYTES);
    }

    let boundaries = [
        Decimal::ZERO,
        Decimal::from_parts(0, 0, 0, true, 0),
        Decimal::from(-1),
        Decimal::from(127),
        Decimal::from(128),
        Decimal::from(-128),
        Decimal::from(-129),
        Decimal::new(1, 28),
        Decimal::MIN,
        Decimal::MAX,
    ];
    for sample in boundaries {
        for context in [Context::WholeStream, Context::Nested] {
            let mut wire = encode(&sample, context);
            if context == Context::Nested {
                wire.push(SENTINEL);
            }
            let mut cursor = wire.as_slice();
            let decoded = DecimalCoder.decode(&mut cursor, context).unwrap();
            assert_eq!(decoded, sample);
            assert_eq!(decoded.scale(), sample.scale());
            assert_eq!(
                cursor,
                if context == Context::Nested {
                    &[SENTINEL][..]
                } else {
                    &[][..]
                }
            );
        }

        // Skip nested stops at the exact sentinel boundary.
        let mut framed = sample.encode().unwrap();
        framed.push(SENTINEL);
        let mut cursor = framed.as_slice();
        Decimal::skip_nested(&mut cursor).unwrap();
        assert_eq!(cursor, &[SENTINEL]);

        // Wrappers round-trip through DefaultCoder.
        let lp = LengthPrefixed::new(sample);
        assert_eq!(
            LengthPrefixed::<Decimal>::decode(&lp.encode().unwrap())
                .unwrap()
                .into_inner(),
            sample
        );
        let opt = Some(sample);
        assert_eq!(
            Option::<Decimal>::decode(&opt.encode().unwrap()).unwrap(),
            opt
        );
    }
    assert_eq!(
        Option::<Decimal>::decode(&None::<Decimal>.encode().unwrap()).unwrap(),
        None
    );
}

#[test]
fn decimal_normalizes_negative_scales_from_java_and_python_and_rejects_overflow() {
    // Java/Go encode negative int32 scale -2 as unsigned 32-bit varint 0xFFFF_FFFE.
    let java_neg2 = [0xFE, 0xFF, 0xFF, 0xFF, 0x0F, 0x01];
    assert_eq!(
        DecimalCoder
            .decode(&mut java_neg2.as_slice(), Context::WholeStream)
            .unwrap(),
        Decimal::from(100)
    );
    // Python encodes negative scale -2 as signed 64-bit varint.
    let py_neg2 = [
        0xFE, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0xFB,
    ];
    assert_eq!(
        DecimalCoder
            .decode(&mut py_neg2.as_slice(), Context::WholeStream)
            .unwrap(),
        Decimal::from(-500)
    );
    // Zero mantissa with negative scale normalizes to zero.
    let zero_neg2 = [0xFE, 0xFF, 0xFF, 0xFF, 0x0F, 0x00];
    assert_eq!(
        DecimalCoder
            .decode(&mut zero_neg2.as_slice(), Context::WholeStream)
            .unwrap(),
        Decimal::ZERO
    );

    // Negative scales whose product exceeds 96 bits fail with ValueOutOfRange.
    let neg29_java = [0xE3, 0xFF, 0xFF, 0xFF, 0x0F, 0x01];
    let neg50_py = [
        0xCE, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0x01,
    ];
    for overflow in [&neg29_java[..], &neg50_py[..]] {
        let err = DecimalCoder
            .decode(&mut &overflow[..], Context::WholeStream)
            .expect_err("negative scale overflow");
        assert!(matches!(err, CoderError::Schema(_)), "{err:?}");
    }
}

#[test]
fn decimal_registers_the_bytes_coder() {
    let registry = RecordingRegistry::default();
    let id = Decimal::register_coder(&registry);
    let entry = registry.get(&id);
    assert_eq!(entry.urn, "beam:coder:bytes:v1");
    assert!(entry.components.is_empty());
    assert!(entry.payload.is_empty());
    assert_eq!(DecimalCoder.urn(), "beam:coder:bytes:v1");
}

#[test]
fn decimal_with_a_bad_payload_is_an_error() {
    // Scale 1 and no unscaled bytes.
    let err = DecimalCoder
        .decode(&mut &[0x01][..], Context::WholeStream)
        .expect_err("no unscaled bytes");
    assert!(err.to_string().contains("i128"), "{err}");
    // Scale 40 exceeds the 28 digits that `Decimal` holds; 64-bit scales outside i32/u32
    // fail even with a zero mantissa.
    let err = DecimalCoder
        .decode(&mut &[0x28, 0x01][..], Context::WholeStream)
        .expect_err("scale too large");
    assert!(err.to_string().contains("out of range"), "{err}");
    let scale_2_32 = [0x80, 0x80, 0x80, 0x80, 0x10, 0x00];
    let scale_i64_min = [
        0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01, 0x00,
    ];
    for bad_scale in [&scale_2_32[..], &scale_i64_min[..]] {
        let err = DecimalCoder
            .decode(&mut &bad_scale[..], Context::WholeStream)
            .expect_err("64-bit out-of-range scale");
        assert!(matches!(err, CoderError::Schema(_)), "{err:?}");
    }
    // Mantissa wider than 96 bits (13 bytes = 2^96) or wider than 16 bytes fails.
    let mut over_96 = vec![0x00, 0x01];
    over_96.extend_from_slice(&[0x00; 12]);
    let mut over_128 = vec![0x00, 0x01];
    over_128.extend_from_slice(&[0x00; 16]);
    for wide in [&over_96[..], &over_128[..]] {
        let err = DecimalCoder
            .decode(&mut &wide[..], Context::WholeStream)
            .expect_err("wide mantissa");
        assert!(matches!(err, CoderError::Schema(_)), "{err:?}");
    }
    // Empty or incomplete scale varint is a format error.
    for input in [&[][..], &[0x80][..]] {
        let mut cursor = input;
        let err = DecimalCoder
            .decode(&mut cursor, Context::WholeStream)
            .expect_err("truncated whole-stream decimal");
        assert!(matches!(err, CoderError::Format(_)), "{err:?}");
    }
    // Overlong scale varint preserves the non-EOF I/O error.
    let overlong = [0x80u8; 11];
    let mut cursor = overlong.as_slice();
    let err = DecimalCoder
        .decode(&mut cursor, Context::WholeStream)
        .expect_err("overlong scale varint");
    assert!(
        matches!(err, CoderError::Io(ref io) if io.kind() == ErrorKind::InvalidData),
        "{err:?}"
    );
}

#[test]
fn decimal_with_a_truncated_nested_frame_fails_fast_on_paged_streams() {
    let valid_page = encode(&Decimal::new(12345, 2), Context::Nested);
    let encoded = state_backed_iterable(&[], b"decimal-tok");

    // Complete framed payloads with truncated scale varints fail on page 1.
    for bad_page in [&[0x00][..], &[0x01, 0x80][..]] {
        let pulls = Arc::new(AtomicUsize::new(0));
        let reader = counting_reader(
            vec![bad_page.to_vec(), valid_page.clone()],
            Arc::clone(&pulls),
        );
        let mut cursor = encoded.as_slice();
        let iterable = BeamIterable::<Decimal>::decode_in_context(
            &mut cursor,
            Context::Nested,
            &with_reader(&reader),
        )
        .unwrap();
        let err = iterable.into_vec().expect_err("truncated decimal frame");
        assert!(matches!(err, CoderError::Format(_)), "{err:?}");
        assert_eq!(pulls.load(Ordering::Relaxed), 1);
    }

    // A valid decimal split across two pages still appends the second page and succeeds.
    let split = valid_page.len() / 2;
    let pulls = Arc::new(AtomicUsize::new(0));
    let reader = counting_reader(
        vec![valid_page[..split].to_vec(), valid_page[split..].to_vec()],
        Arc::clone(&pulls),
    );
    let mut cursor = encoded.as_slice();
    let values = BeamIterable::<Decimal>::decode_in_context(
        &mut cursor,
        Context::Nested,
        &with_reader(&reader),
    )
    .unwrap()
    .into_vec()
    .unwrap();
    assert_eq!(values, vec![Decimal::new(12345, 2)]);
    assert_eq!(pulls.load(Ordering::Relaxed), 2);
}

proptest! {
    #[test]
    fn a_decimal_round_trips(mantissa in any::<i64>(), scale in 0u32..=28) {
        let value = Decimal::new(mantissa, scale);
        for context in [Context::Nested, Context::WholeStream] {
            let bytes = encode(&value, context);
            let decoded = DecimalCoder.decode(&mut bytes.as_slice(), context).unwrap();
            // The scale is part of the value: 1.50 and 1.5 stay different.
            prop_assert_eq!(decoded, value);
            prop_assert_eq!(decoded.scale(), value.scale());
        }
    }
}
