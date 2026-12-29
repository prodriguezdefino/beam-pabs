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

//! Coder for [`Decimal`] values.

use std::io::ErrorKind;

use rust_decimal::Decimal;

use super::URN_BYTES;
use super::standard::{VarIntCoder, read_nested_bytes};
use super::traits::{Coder, CoderError, CoderRegistry, Context, DefaultCoder};
use crate::schema::logical::{decimal_from_parts, minimal_twos_complement};

/// Coder for [`Decimal`], registered as `beam:coder:bytes:v1`.
///
/// Beam has no standard decimal coder. The bytes payload is a varint scale followed by the
/// minimal big-endian two's-complement unscaled integer, matching the whole-stream encoding of
/// Java `BigDecimalCoder`. Runners recognize the bytes coder and add no outer length prefix.
///
/// [`Decimal`] holds a 96-bit signed mantissa with scale `0..=28` (representable negative wire
/// scales normalize to scale `0`). [`DefaultCoder::CANONICAL_BYTES`] stays `false` because
/// equal values with different scales (such as `1.0` and `1.00`) produce different wire bytes.
#[derive(Clone, Copy, Debug, Default)]
pub struct DecimalCoder;

fn decimal_from_payload(payload: &[u8]) -> Result<Decimal, CoderError> {
    let mut rest = payload;
    let scale = VarIntCoder::decode_varint(&mut rest).map_err(|err| {
        if err.kind() == ErrorKind::UnexpectedEof {
            CoderError::Format(format!("truncated decimal payload: {err}"))
        } else {
            CoderError::Io(err)
        }
    })?;
    decimal_from_parts(scale, rest).map_err(CoderError::Schema)
}

impl Coder<Decimal> for DecimalCoder {
    fn urn(&self) -> &'static str {
        URN_BYTES
    }

    fn encode(
        &self,
        value: &Decimal,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        let mut scale_buf = [0u8; 10];
        let scale_len = VarIntCoder::encode_varint_bytes(i64::from(value.scale()), &mut scale_buf);
        let full = value.mantissa().to_be_bytes();
        let unscaled = minimal_twos_complement(&full);
        if context == Context::Nested {
            let payload_len = i64::try_from(scale_len + unscaled.len())
                .map_err(|_| CoderError::Format("decimal payload length overflow".to_string()))?;
            VarIntCoder::encode_varint_to_vec(payload_len, output);
        }
        output.extend_from_slice(&scale_buf[..scale_len]);
        output.extend_from_slice(unscaled);
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<Decimal, CoderError> {
        let payload = match context {
            Context::Nested => read_nested_bytes(input)?,
            Context::WholeStream => std::mem::take(input),
        };
        decimal_from_payload(payload)
    }
}

impl DefaultCoder for Decimal {
    type Coder = DecimalCoder;

    fn coder() -> Self::Coder {
        DecimalCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        DecimalCoder.encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        DecimalCoder.decode(input, Context::Nested)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        read_nested_bytes(input).map(|_| ())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_BYTES, Vec::new())
    }
}
