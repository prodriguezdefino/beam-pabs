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

//! Wire helpers that the coders share: byte reads, counts, lengths and timestamps.

use std::io::Write;

use super::VarIntCoder;
use crate::coders::traits::{CoderError, Context};

pub(super) fn unexpected_eof(wanted: usize, left: usize) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        format!("expected {wanted} bytes, {left} left"),
    )
}

/// Splits the next `len` bytes off `input` and returns them, borrowed.
#[doc(hidden)]
pub fn take_bytes<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], std::io::Error> {
    if input.len() < len {
        return Err(unexpected_eof(len, input.len()));
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Ok(head)
}

/// The bytes between `start` and `rest`, where `rest` is what is left of `start` after reads.
pub(crate) fn consumed<'a>(start: &'a [u8], rest: &[u8]) -> &'a [u8] {
    &start[..start.len() - rest.len()]
}

thread_local! {
    static SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Runs `f` with an empty buffer of this thread, kept between calls so that encoding to
/// measure or hash a value does not allocate. A nested call gets a new buffer.
pub(crate) fn with_scratch_buffer<R>(f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    SCRATCH.with(|cell| match cell.try_borrow_mut() {
        Ok(mut buf) => {
            buf.clear();
            f(&mut buf)
        }
        Err(_) => f(&mut Vec::new()),
    })
}

pub(crate) fn read_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], std::io::Error> {
    let bytes = take_bytes(input, N)?;
    let mut buf = [0u8; N];
    buf.copy_from_slice(bytes);
    Ok(buf)
}

/// Writes a boolean as one byte: 0 is false and 1 is true.
pub(crate) fn write_bool(value: bool, output: &mut Vec<u8>) {
    output.push(u8::from(value));
}

/// Reads a boolean byte. A byte other than 0 or 1 is an error.
pub(crate) fn read_bool(input: &mut &[u8]) -> Result<bool, CoderError> {
    match read_array::<1>(input)? {
        [0] => Ok(false),
        [1] => Ok(true),
        [other] => Err(CoderError::Format(format!("Invalid boolean byte: {other}"))),
    }
}

/// Validates a nullable presence byte: `0` is absent (`false`), `1` is present (`true`), and
/// any other byte is [`CoderError::Format`].
pub(crate) fn parse_presence(byte: u8) -> Result<bool, CoderError> {
    match byte {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(CoderError::Format(format!(
            "Invalid nullable presence byte: {other}"
        ))),
    }
}

/// Reads the presence byte of a nullable container element (`0` = absent, `1` = present).
pub(crate) fn read_presence(input: &mut &[u8]) -> Result<bool, CoderError> {
    let [byte] = read_array(input)?;
    parse_presence(byte)
}

pub(crate) fn write_i8(value: i8, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_i8(input: &mut &[u8]) -> Result<i8, std::io::Error> {
    read_array(input).map(i8::from_be_bytes)
}

/// Writes a fixed-width big-endian `i16`, the only fixed-width integer of the row format.
pub(crate) fn write_i16(value: i16, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_i16(input: &mut &[u8]) -> Result<i16, std::io::Error> {
    read_array(input).map(i16::from_be_bytes)
}

/// Writes an `i32` as a 32-bit zero-extended varint (five bytes for negative values) for
/// `beam:coder:row:v1`.
pub(crate) fn write_i32_varint(value: i32, output: &mut Vec<u8>) {
    VarIntCoder::encode_varint_to_vec(i64::from(value as u32), output);
}

/// Reads a 32-bit zero-extended varint (`0..=u32::MAX`) and converts it to `i32`.
pub(crate) fn read_i32_varint(input: &mut &[u8]) -> Result<i32, CoderError> {
    let n = VarIntCoder::decode_varint(input)?;
    u32::try_from(n)
        .map(|u| u as i32)
        .map_err(|_| CoderError::Format(format!("Int32 field value {n} is out of range")))
}

pub(crate) fn write_f32(value: f32, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_f32(input: &mut &[u8]) -> Result<f32, std::io::Error> {
    read_array(input).map(f32::from_be_bytes)
}

pub(crate) fn write_f64(value: f64, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_f64(input: &mut &[u8]) -> Result<f64, std::io::Error> {
    read_array(input).map(f64::from_be_bytes)
}

/// Encodes big-endian milliseconds with the sign bit flipped, so byte order matches time order.
#[doc(hidden)]
pub const fn encode_timestamp(millis: i64) -> [u8; 8] {
    ((millis as u64) ^ (1 << 63)).to_be_bytes()
}

/// Decodes a timestamp written by [`encode_timestamp`].
#[doc(hidden)]
pub fn decode_timestamp(bytes: [u8; 8]) -> i64 {
    (u64::from_be_bytes(bytes) ^ (1 << 63)) as i64
}

/// Reads a timestamp written by [`encode_timestamp`].
pub(crate) fn read_timestamp(input: &mut &[u8]) -> Result<i64, std::io::Error> {
    read_array(input).map(decode_timestamp)
}

/// Reads `len` bytes into a new buffer. The length is checked against the input first, so a
/// corrupt length cannot allocate more than the input holds.
pub(crate) fn read_exact_vec(input: &mut &[u8], len: usize) -> Result<Vec<u8>, std::io::Error> {
    take_bytes(input, len).map(<[u8]>::to_vec)
}

pub(crate) fn read_be_i32(input: &mut &[u8]) -> Result<i32, std::io::Error> {
    Ok(i32::from_be_bytes(read_array(input)?))
}

/// Reads a 32-bit big-endian element count. A negative count is an error: it would read zero
/// elements and leave the input on the wrong byte.
pub(crate) fn read_count(input: &mut &[u8]) -> Result<usize, CoderError> {
    let count = read_be_i32(input)?;
    usize::try_from(count)
        .map_err(|_| CoderError::Format(format!("Negative element count: {count}")))
}

/// Writes a collection length as the 32-bit big-endian count of the wire format.
pub(crate) fn write_count(len: usize, output: &mut Vec<u8>) -> Result<(), CoderError> {
    let count = i32::try_from(len)
        .map_err(|_| CoderError::Format(format!("length {len} exceeds the i32 wire limit")))?;
    output.extend_from_slice(&count.to_be_bytes());
    Ok(())
}

/// Reads a varint length prefix. A negative length is an error, not a huge `usize`.
pub(crate) fn read_varint_len(input: &mut &[u8]) -> Result<usize, CoderError> {
    let len = VarIntCoder::decode_varint(input)?;
    usize::try_from(len).map_err(|_| CoderError::Format(format!("Negative length: {len}")))
}

/// Writes a byte payload, with a varint length prefix in `Nested` context.
pub(crate) fn write_bytes(
    value: &[u8],
    output: &mut Vec<u8>,
    context: Context,
) -> Result<(), CoderError> {
    if context == Context::Nested {
        VarIntCoder::encode_varint(value.len() as i64, output)?;
    }
    output.write_all(value)?;
    Ok(())
}

/// Reads a byte payload: varint length-prefixed in `Nested` context, else the rest of the stream.
#[inline]
pub(crate) fn read_bytes(input: &mut &[u8], context: Context) -> Result<Vec<u8>, CoderError> {
    match context {
        Context::Nested => read_nested_bytes(input).map(<[u8]>::to_vec),
        Context::WholeStream => Ok(std::mem::take(input).to_vec()),
    }
}

/// Borrows a varint length-prefixed byte payload.
#[inline]
pub(crate) fn read_nested_bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], CoderError> {
    let len = read_varint_len(input)?;
    Ok(take_bytes(input, len)?)
}

/// Decodes an iterable without a state channel.
pub(crate) fn decode_iterable<T>(
    input: &mut &[u8],
    decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<Vec<T>, CoderError> {
    crate::coders::iterable::decode_inline_iterable(input, decode_element)
}
