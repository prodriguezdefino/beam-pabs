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

//! Standard primitive Beam coders and the wire helpers that the other coders share.

mod wire;

pub(crate) use wire::{
    WireError, cautious_reserve_count, consumed, decode_iterable, decode_timestamp,
    encode_timestamp, parse_presence_io, read_array,
    read_be_i32, read_bool, read_bool_byte, read_bytes, read_count, read_count_io, read_f32,
    read_f64, read_i8, read_i16, read_i32_varint, read_i32_varint_io, read_length_prefixed_slow,
    read_nested_bytes, read_presence, read_presence_io, read_timestamp,
    try_read_short_length_prefixed, with_scratch_buffer, write_bool, write_bytes, write_count,
    write_f32, write_f64, write_i8, write_i16, write_i32_varint,
};
pub use wire::take_bytes;

use std::io::{self, Write};

use super::traits::{Coder, CoderError, CoderRegistry, Context, DefaultCoder};
use super::{URN_BOOL, URN_BYTES, URN_DOUBLE, URN_STRING_UTF8, URN_VARINT};

/// Largest non-negative value encoded in one Beam varint byte (high continuation bit is 0).
pub(crate) const MAX_SINGLE_BYTE_VARINT: u8 = 0x7F;
/// Continuation bit set on every Beam varint byte except the last.
const VARINT_CONTINUATION_BIT: u8 = 0x80;

/// Coder for UTF-8 strings (`beam:coder:string_utf8:v1`).
#[derive(Clone, Debug, Default)]
pub struct StringUtf8Coder;

impl Coder<String> for StringUtf8Coder {
    fn urn(&self) -> &'static str {
        URN_STRING_UTF8
    }

    fn encode(
        &self,
        value: &String,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        write_bytes(value.as_bytes(), output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<String, CoderError> {
        let bytes = read_bytes(input, context)?;
        Ok(String::from_utf8(bytes)?)
    }
}

impl DefaultCoder for String {
    type Coder = StringUtf8Coder;
    const CANONICAL_BYTES: bool = true;

    fn coder() -> Self::Coder {
        StringUtf8Coder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        StringUtf8Coder.encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        StringUtf8Coder.decode(input, Context::Nested)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        read_nested_bytes(input).map(|_| ())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_STRING_UTF8, Vec::new())
    }
}

/// Coder for raw byte vectors.
#[derive(Clone, Debug, Default)]
pub struct BytesCoder;

impl Coder<Vec<u8>> for BytesCoder {
    fn urn(&self) -> &'static str {
        URN_BYTES
    }

    fn encode(
        &self,
        value: &Vec<u8>,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        write_bytes(value, output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<Vec<u8>, CoderError> {
        read_bytes(input, context)
    }
}

impl DefaultCoder for Vec<u8> {
    type Coder = BytesCoder;
    const CANONICAL_BYTES: bool = true;

    fn coder() -> Self::Coder {
        BytesCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        BytesCoder.encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        BytesCoder.decode(input, Context::Nested)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        read_nested_bytes(input).map(|_| ())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_BYTES, Vec::new())
    }
}

/// Coder for booleans, as one byte: 0 is false and 1 is true. Other values are an error.
#[derive(Clone, Debug, Default)]
pub struct BoolCoder;

impl Coder<bool> for BoolCoder {
    fn urn(&self) -> &'static str {
        URN_BOOL
    }

    fn encode(
        &self,
        value: &bool,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        write_bool(*value, output);
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<bool, CoderError> {
        read_bool(input)
    }
}

impl DefaultCoder for bool {
    type Coder = BoolCoder;
    const CANONICAL_BYTES: bool = true;

    fn coder() -> Self::Coder {
        BoolCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        BoolCoder.encode(self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        BoolCoder.decode(input, Context::WholeStream)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        read_bool(input).map(|_| ())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_BOOL, Vec::new())
    }
}

/// Coder for 64-bit IEEE 754 floating-point values, big-endian.
#[derive(Clone, Debug, Default)]
pub struct DoubleCoder;

impl Coder<f64> for DoubleCoder {
    fn urn(&self) -> &'static str {
        URN_DOUBLE
    }

    fn encode(
        &self,
        value: &f64,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        write_f64(*value, output);
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<f64, CoderError> {
        Ok(read_f64(input)?)
    }
}

impl DefaultCoder for f64 {
    type Coder = DoubleCoder;
    fn coder() -> Self::Coder {
        DoubleCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        DoubleCoder.encode(self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        DoubleCoder.decode(input, Context::WholeStream)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_DOUBLE, Vec::new())
    }
}

/// Coder for 32-bit floats, in the format of `beam:coder:double:v1`, so other SDKs read a
/// double. A double outside the `f32` range decodes as an infinity.
#[derive(Clone, Debug, Default)]
pub struct FloatCoder;

impl Coder<f32> for FloatCoder {
    fn urn(&self) -> &'static str {
        URN_DOUBLE
    }

    fn encode(
        &self,
        value: &f32,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        DoubleCoder.encode(&f64::from(*value), output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<f32, CoderError> {
        // The narrowing is the documented behavior: an `f32` written here comes back exactly.
        DoubleCoder.decode(input, context).map(|value| value as f32)
    }
}

impl DefaultCoder for f32 {
    type Coder = FloatCoder;
    fn coder() -> Self::Coder {
        FloatCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        FloatCoder.encode(self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        FloatCoder.decode(input, Context::WholeStream)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_DOUBLE, Vec::new())
    }
}

/// Coder for 64-bit varints (`beam:coder:varint:v1`). A negative value encodes as its
/// two's-complement `u64` (10 bytes).
///
/// For `i32`, this coder encodes standalone `PCollection<i32>` elements under
/// `beam:coder:varint:v1` (sign-extended to 64 bits). Beam Row `INT32` fields use a separate
/// 32-bit zero-extended varint format inside `RowCoder`.
#[derive(Clone, Debug, Default)]
pub struct VarIntCoder;

impl VarIntCoder {
    pub(crate) fn encode_varint_bytes(value: i64, buf: &mut [u8; 10]) -> usize {
        let low_bits = u64::from(MAX_SINGLE_BYTE_VARINT);
        let mut v = value.cast_unsigned();
        let mut len = 0;
        loop {
            if (v & !low_bits) == 0 {
                buf[len] = v as u8;
                return len + 1;
            }
            buf[len] = ((v & low_bits) as u8) | VARINT_CONTINUATION_BIT;
            len += 1;
            v >>= 7;
        }
    }

    /// Writes the 64-bit varint encoding of `value` to `writer`.
    pub fn encode_varint(value: i64, writer: &mut impl Write) -> Result<(), io::Error> {
        let mut buf = [0u8; 10];
        let len = Self::encode_varint_bytes(value, &mut buf);
        writer.write_all(&buf[..len])
    }

    /// Appends the 64-bit varint encoding of `value` to `output`.
    #[doc(hidden)]
    pub fn encode_varint_to_vec(value: i64, output: &mut Vec<u8>) {
        let mut buf = [0u8; 10];
        let len = Self::encode_varint_bytes(value, &mut buf);
        output.extend_from_slice(&buf[..len]);
    }

    /// Returns an error if the varint is longer than 64 bits.
    pub fn decode_varint(input: &mut &[u8]) -> Result<i64, io::Error> {
        if let Some((&first, rest)) = input.split_first()
            && first <= MAX_SINGLE_BYTE_VARINT
        {
            *input = rest;
            return Ok(i64::from(first));
        }
        decode_varint_wire_slow(input).map_err(Into::into)
    }
}

pub(crate) fn decode_varint_wire(input: &mut &[u8]) -> Result<i64, WireError> {
    if let Some((&first, rest)) = input.split_first()
        && first <= MAX_SINGLE_BYTE_VARINT
    {
        *input = rest;
        return Ok(i64::from(first));
    }
    decode_varint_wire_slow(input)
}

fn decode_varint_wire_slow(input: &mut &[u8]) -> Result<i64, WireError> {
    let mut result: u64 = 0;
    let mut shift = 0;
    loop {
        let (&byte, rest) = input
            .split_first()
            .ok_or(WireError::UnexpectedEof { wanted: 1, left: 0 })?;
        *input = rest;
        // The 10th byte holds only bit 63, so any value above 1 (including 0x80) overflows 64 bits.
        if shift == 63 && byte > 1 {
            return Err(WireError::VarIntTooLong);
        }
        let bits = u64::from(byte & MAX_SINGLE_BYTE_VARINT);
        result |= bits << shift;
        if (byte & VARINT_CONTINUATION_BIT) == 0 {
            break;
        }
        shift += 7;
    }
    Ok(result.cast_signed())
}

impl Coder<i64> for VarIntCoder {
    fn urn(&self) -> &'static str {
        URN_VARINT
    }

    fn encode(
        &self,
        value: &i64,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        Self::encode_varint(*value, output)?;
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<i64, CoderError> {
        let v = Self::decode_varint(input)?;
        Ok(v)
    }
}

impl DefaultCoder for i64 {
    type Coder = VarIntCoder;
    const CANONICAL_BYTES: bool = true;

    fn coder() -> Self::Coder {
        VarIntCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        Coder::<i64>::encode(&VarIntCoder, self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        Coder::<i64>::decode(&VarIntCoder, input, Context::WholeStream)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        VarIntCoder::decode_varint(input)?;
        Ok(())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_VARINT, Vec::new())
    }
}

impl Coder<i32> for VarIntCoder {
    fn urn(&self) -> &'static str {
        URN_VARINT
    }

    fn encode(
        &self,
        value: &i32,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        Self::encode_varint(i64::from(*value), output)?;
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<i32, CoderError> {
        let v = Self::decode_varint(input)?;
        i32::try_from(v)
            .map_err(|_| CoderError::Format(format!("varint {v} is outside the i32 range")))
    }
}

impl DefaultCoder for i32 {
    type Coder = VarIntCoder;
    const CANONICAL_BYTES: bool = true;

    fn coder() -> Self::Coder {
        VarIntCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        Coder::<i32>::encode(&VarIntCoder, self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        Coder::<i32>::decode(&VarIntCoder, input, Context::WholeStream)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        Self::decode_element(input).map(|_| ())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_VARINT, Vec::new())
    }
}

/// Coder for the unit type `()`. It uses the bytes coder URN and encodes an empty payload.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnitCoder;

impl Coder<()> for UnitCoder {
    fn urn(&self) -> &'static str {
        URN_BYTES
    }

    fn encode(
        &self,
        _value: &(),
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        write_bytes(&[], output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<(), CoderError> {
        let _ = read_bytes(input, context)?;
        Ok(())
    }
}

impl DefaultCoder for () {
    type Coder = UnitCoder;
    const CANONICAL_BYTES: bool = true;

    fn coder() -> Self::Coder {
        UnitCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        UnitCoder.encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        UnitCoder.decode(input, Context::Nested)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        read_nested_bytes(input).map(|_| ())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_BYTES, Vec::new())
    }
}
