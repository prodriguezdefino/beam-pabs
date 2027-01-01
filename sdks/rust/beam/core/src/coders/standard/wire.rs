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

use std::cell::RefCell;
use std::fmt;
use std::io::{self, ErrorKind};
use std::mem;

use super::{MAX_SINGLE_BYTE_VARINT, VarIntCoder, decode_varint_wire};
use crate::coders::iterable::decode_inline_iterable;
use crate::coders::traits::{CoderError, Context};

/// Compact error payload for wire helpers so cold formatting stays out of hot decode paths.
#[derive(Clone, Copy, Debug)]
pub(crate) enum WireError {
    UnexpectedEof { wanted: usize, left: usize },
    VarIntTooLong,
    NegativeLength(i64),
    LengthExceedsInput(i64),
    LengthExceedsI64(usize),
    LengthExceedsI32(usize),
    NegativeElementCount(i32),
    InvalidBoolByte(u8),
    InvalidPresenceByte(u8),
    Int32OutOfRange(i64),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedEof { wanted, left } => {
                write!(f, "expected {wanted} bytes, {left} left")
            }
            Self::VarIntTooLong => f.write_str("varint too long or out of range"),
            Self::NegativeLength(raw_len) => write!(f, "Negative length: {raw_len}"),
            Self::LengthExceedsInput(raw_len) => {
                write!(f, "length {raw_len} exceeds remaining input")
            }
            Self::LengthExceedsI64(len) => write!(f, "length {len} exceeds i64"),
            Self::LengthExceedsI32(len) => write!(f, "length {len} exceeds the i32 wire limit"),
            Self::NegativeElementCount(count) => write!(f, "Negative element count: {count}"),
            Self::InvalidBoolByte(byte) => write!(f, "Invalid boolean byte: {byte}"),
            Self::InvalidPresenceByte(byte) => {
                write!(f, "Invalid nullable presence byte: {byte}")
            }
            Self::Int32OutOfRange(value) => write!(f, "Int32 field value {value} is out of range"),
        }
    }
}

impl From<WireError> for io::Error {
    fn from(error: WireError) -> Self {
        let kind = match error {
            WireError::UnexpectedEof { .. } | WireError::LengthExceedsInput(_) => {
                ErrorKind::UnexpectedEof
            }
            WireError::VarIntTooLong
            | WireError::NegativeLength(_)
            | WireError::LengthExceedsI64(_)
            | WireError::LengthExceedsI32(_)
            | WireError::NegativeElementCount(_)
            | WireError::InvalidBoolByte(_)
            | WireError::InvalidPresenceByte(_)
            | WireError::Int32OutOfRange(_) => ErrorKind::InvalidData,
        };
        Self::new(kind, error.to_string())
    }
}

impl From<WireError> for CoderError {
    fn from(error: WireError) -> Self {
        match error {
            WireError::UnexpectedEof { .. }
            | WireError::VarIntTooLong
            | WireError::LengthExceedsInput(_) => Self::Io(error.into()),
            WireError::NegativeLength(_)
            | WireError::LengthExceedsI64(_)
            | WireError::LengthExceedsI32(_)
            | WireError::NegativeElementCount(_)
            | WireError::InvalidBoolByte(_)
            | WireError::InvalidPresenceByte(_)
            | WireError::Int32OutOfRange(_) => Self::Format(error.to_string()),
        }
    }
}

fn unexpected_eof(wanted: usize, left: usize) -> io::Error {
    io::Error::new(
        ErrorKind::UnexpectedEof,
        format!("expected {wanted} bytes, {left} left"),
    )
}

/// Splits the next `len` bytes off `input` and returns them, borrowed.
#[doc(hidden)]
pub fn take_bytes<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], io::Error> {
    if input.len() < len {
        return Err(unexpected_eof(len, input.len()));
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Ok(head)
}

/// Returns the bytes between `start` and `rest`, where `rest` is the unread suffix of `start`.
pub(crate) fn consumed<'a>(start: &'a [u8], rest: &[u8]) -> &'a [u8] {
    let len = start.len().saturating_sub(rest.len());
    start.get(..len).unwrap_or_default()
}

thread_local! {
    static SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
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

pub(crate) fn read_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], io::Error> {
    let bytes = take_bytes(input, N)?;
    let mut buf = [0u8; N];
    buf.copy_from_slice(bytes);
    Ok(buf)
}

/// Reads one strict Beam boolean wire byte (`0` is false, `1` is true, other bytes fail).
pub(crate) fn read_bool_byte(input: &mut &[u8]) -> Result<bool, io::Error> {
    read_bool_wire(input).map_err(Into::into)
}

/// Writes a boolean as one byte: 0 is false and 1 is true.
pub(crate) fn write_bool(value: bool, output: &mut Vec<u8>) {
    output.push(u8::from(value));
}

/// Reads a boolean byte. A byte other than 0 or 1 is an error.
pub(crate) fn read_bool(input: &mut &[u8]) -> Result<bool, CoderError> {
    read_bool_wire(input).map_err(Into::into)
}

fn read_bool_wire(input: &mut &[u8]) -> Result<bool, WireError> {
    let Some((&byte, rest)) = input.split_first() else {
        return Err(WireError::UnexpectedEof { wanted: 1, left: 0 });
    };
    *input = rest;
    match byte {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(WireError::InvalidBoolByte(other)),
    }
}

/// Checks a nullable presence byte (`0` = absent, `1` = present) for `io::Error` callers.
pub(crate) fn parse_presence_io(byte: u8) -> Result<bool, io::Error> {
    parse_presence_wire(byte).map_err(Into::into)
}

fn parse_presence_wire(byte: u8) -> Result<bool, WireError> {
    match byte {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(WireError::InvalidPresenceByte(other)),
    }
}

/// Reads the presence byte of a nullable container element (`0` = absent, `1` = present).
pub(crate) fn read_presence(input: &mut &[u8]) -> Result<bool, CoderError> {
    read_presence_wire(input).map_err(Into::into)
}

/// Reads the presence byte of a nullable container element for `io::Error` callers.
pub(crate) fn read_presence_io(input: &mut &[u8]) -> Result<bool, io::Error> {
    read_presence_wire(input).map_err(Into::into)
}

fn read_presence_wire(input: &mut &[u8]) -> Result<bool, WireError> {
    let Some((&byte, rest)) = input.split_first() else {
        return Err(WireError::UnexpectedEof { wanted: 1, left: 0 });
    };
    *input = rest;
    parse_presence_wire(byte)
}

pub(crate) fn write_i8(value: i8, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_i8(input: &mut &[u8]) -> Result<i8, io::Error> {
    read_array(input).map(i8::from_be_bytes)
}

/// Writes a fixed-width big-endian `i16`, the only fixed-width integer of the row format.
pub(crate) fn write_i16(value: i16, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_i16(input: &mut &[u8]) -> Result<i16, io::Error> {
    read_array(input).map(i16::from_be_bytes)
}

/// Writes an `i32` as an unsigned 32-bit varint (five bytes for negative values) for
/// `beam:coder:row:v1`.
pub(crate) fn write_i32_varint(value: i32, output: &mut Vec<u8>) {
    VarIntCoder::encode_varint_to_vec(i64::from(value.cast_unsigned()), output);
}

/// Reads an unsigned 32-bit varint (`0..=u32::MAX`) and converts it to `i32`.
pub(crate) fn read_i32_varint(input: &mut &[u8]) -> Result<i32, CoderError> {
    read_i32_varint_wire(input).map_err(Into::into)
}

/// Reads an unsigned 32-bit varint (`0..=u32::MAX`) for `io::Error` callers.
pub(crate) fn read_i32_varint_io(input: &mut &[u8]) -> Result<i32, io::Error> {
    read_i32_varint_wire(input).map_err(Into::into)
}

fn read_i32_varint_wire(input: &mut &[u8]) -> Result<i32, WireError> {
    let n = decode_varint_wire(input)?;
    u32::try_from(n)
        .map(u32::cast_signed)
        .map_err(|_| WireError::Int32OutOfRange(n))
}

pub(crate) fn write_f32(value: f32, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_f32(input: &mut &[u8]) -> Result<f32, io::Error> {
    read_array(input).map(f32::from_be_bytes)
}

pub(crate) fn write_f64(value: f64, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_f64(input: &mut &[u8]) -> Result<f64, io::Error> {
    read_array(input).map(f64::from_be_bytes)
}

/// Encodes big-endian milliseconds with the sign bit flipped, so byte order matches time order.
#[doc(hidden)]
pub const fn encode_timestamp(millis: i64) -> [u8; 8] {
    (millis.cast_unsigned() ^ (1 << 63)).to_be_bytes()
}

/// Decodes a timestamp written by [`encode_timestamp`].
#[doc(hidden)]
pub fn decode_timestamp(bytes: [u8; 8]) -> i64 {
    (u64::from_be_bytes(bytes) ^ (1 << 63)).cast_signed()
}

/// Reads a timestamp written by [`encode_timestamp`].
pub(crate) fn read_timestamp(input: &mut &[u8]) -> Result<i64, io::Error> {
    read_array(input).map(decode_timestamp)
}

pub(crate) fn read_be_i32(input: &mut &[u8]) -> Result<i32, io::Error> {
    Ok(i32::from_be_bytes(read_array(input)?))
}

/// Reads a 32-bit big-endian element count. A negative count is an error: it would read no
/// elements and leave the input on the wrong byte.
pub(crate) fn read_count(input: &mut &[u8]) -> Result<usize, CoderError> {
    let raw_count = read_be_i32(input)?;
    usize::try_from(raw_count).map_err(|_| WireError::NegativeElementCount(raw_count).into())
}

/// Reads a 32-bit big-endian element count for `io::Error` callers.
pub(crate) fn read_count_io(input: &mut &[u8]) -> Result<usize, io::Error> {
    let raw_count = read_be_i32(input)?;
    usize::try_from(raw_count).map_err(|_| WireError::NegativeElementCount(raw_count).into())
}

/// Writes a collection length as the 32-bit big-endian count of the wire format.
pub(crate) fn write_count(len: usize, output: &mut Vec<u8>) -> Result<(), CoderError> {
    let count = i32::try_from(len).map_err(|_| WireError::LengthExceedsI32(len))?;
    output.extend_from_slice(&count.to_be_bytes());
    Ok(())
}

/// Writes a byte payload, with a varint length prefix in `Nested` context.
pub(crate) fn write_bytes(
    value: &[u8],
    output: &mut Vec<u8>,
    context: Context,
) -> Result<(), CoderError> {
    if context == Context::Nested {
        write_nested_len(value.len(), output)?;
    }
    output.extend_from_slice(value);
    Ok(())
}

fn write_nested_len(len: usize, output: &mut Vec<u8>) -> Result<(), CoderError> {
    if let Ok(small) = u8::try_from(len)
        && small <= MAX_SINGLE_BYTE_VARINT
    {
        output.push(small);
        return Ok(());
    }
    write_nested_len_slow(len, output)
}

fn write_nested_len_slow(len: usize, output: &mut Vec<u8>) -> Result<(), CoderError> {
    let raw_len = i64::try_from(len).map_err(|_| WireError::LengthExceedsI64(len))?;
    VarIntCoder::encode_varint_to_vec(raw_len, output);
    Ok(())
}

/// Reads a byte payload: varint length-prefixed in `Nested` context, else the rest of the stream.
pub(crate) fn read_bytes(input: &mut &[u8], context: Context) -> Result<Vec<u8>, CoderError> {
    match context {
        Context::Nested => read_nested_bytes(input).map(<[u8]>::to_vec),
        Context::WholeStream => Ok(mem::take(input).to_vec()),
    }
}

/// Reads a length-prefixed slice whose length fits in one varint byte (`0..=127`).
///
/// Returns `None` on empty input, multi-byte lengths, or truncated payloads so callers fall back
/// to [`read_length_prefixed_slow`].
pub(crate) fn try_read_short_length_prefixed<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let (&len_byte, rest) = input.split_first()?;
    if len_byte > MAX_SINGLE_BYTE_VARINT {
        return None;
    }
    let (bytes, tail) = rest.split_at_checked(usize::from(len_byte))?;
    *input = tail;
    Some(bytes)
}

/// Borrows a varint length-prefixed byte payload.
pub(crate) fn read_nested_bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], CoderError> {
    if let Some(bytes) = try_read_short_length_prefixed(input) {
        return Ok(bytes);
    }
    read_length_prefixed_slow(input).map_err(Into::into)
}

/// Slow path for multi-byte or invalid varint length prefixes.
///
/// Shared across `CoderError` and `io::Error` callers so fast paths stay compact.
pub(crate) fn read_length_prefixed_slow<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], WireError> {
    let raw_len = decode_varint_wire(input)?;
    if raw_len < 0 {
        return Err(WireError::NegativeLength(raw_len));
    }
    let Ok(len) = usize::try_from(raw_len) else {
        return Err(WireError::LengthExceedsInput(raw_len));
    };
    let Some((bytes, tail)) = input.split_at_checked(len) else {
        return Err(WireError::UnexpectedEof {
            wanted: len,
            left: input.len(),
        });
    };
    *input = tail;
    Ok(bytes)
}

/// Caps upfront collection pre-allocation at 1 MiB, matching `serde`'s cautious size hint.
///
/// This bounds hostile wire counts while letting large valid collections avoid repeated copies.
const MAX_INITIAL_RESERVE_BYTES: usize = 1024 * 1024;

/// Returns a bounded initial element count to reserve for a wire collection of `T`.
pub(crate) fn cautious_reserve_count<T>(declared: usize, max_elements: usize) -> usize {
    let elem_size = size_of::<T>();
    if elem_size == 0 {
        return 0;
    }
    declared
        .min(max_elements)
        .min(MAX_INITIAL_RESERVE_BYTES / elem_size)
}

/// Decodes an iterable without a state channel.
pub(crate) fn decode_iterable<T>(
    input: &mut &[u8],
    decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<Vec<T>, CoderError> {
    decode_inline_iterable(input, decode_element)
}
