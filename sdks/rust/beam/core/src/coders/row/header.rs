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

//! The `beam:coder:row:v1` header: the field count and the null bitmask. [`RowCoder`] and
//! the code that `#[derive(BeamRow)]` generates use these functions, so both write the same
//! bytes.
//!
//! [`RowCoder`]: super::RowCoder

use std::fmt;
use std::io::{self, ErrorKind};

use crate::coders::standard::{MAX_SINGLE_BYTE_VARINT, VarIntCoder, WireError, decode_varint_wire};
use crate::coders::traits::CoderError;

/// Maximum field count whose null-bitmask header fits in the stack scratch buffer.
const STACK_HEADER_MAX_FIELDS: usize = 64;
/// Byte count of a single-byte field count plus single-byte bitmask length prefix.
const HEADER_PREFIX_LEN: usize = 2;
/// Stack buffer length for headers up to [`STACK_HEADER_MAX_FIELDS`] fields.
const STACK_HEADER_BUF_LEN: usize = HEADER_PREFIX_LEN + STACK_HEADER_MAX_FIELDS / 8;

/// Error returned by [`read_row_header_slow`], keeping row-specific variants off [`WireError`].
#[derive(Clone, Copy, Debug)]
enum RowHeaderError {
    Wire(WireError),
    FieldCountMismatch { expected: usize, got: i64 },
    InvalidBitmaskLen { got: i64, max: usize, fields: usize },
}

impl From<WireError> for RowHeaderError {
    fn from(error: WireError) -> Self {
        Self::Wire(error)
    }
}

impl fmt::Display for RowHeaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wire(error) => error.fmt(f),
            Self::FieldCountMismatch { expected, got } => {
                write!(
                    f,
                    "Row field count mismatch: expected {expected}, got {got}"
                )
            }
            Self::InvalidBitmaskLen { got, max, fields } => write!(
                f,
                "Invalid row null bitmask length {got} (expected 0..={max} for {fields} fields)"
            ),
        }
    }
}

impl From<RowHeaderError> for io::Error {
    fn from(error: RowHeaderError) -> Self {
        match error {
            RowHeaderError::Wire(wire) => wire.into(),
            RowHeaderError::FieldCountMismatch { .. }
            | RowHeaderError::InvalidBitmaskLen { .. } => {
                Self::new(ErrorKind::InvalidData, error.to_string())
            }
        }
    }
}

impl From<RowHeaderError> for CoderError {
    fn from(error: RowHeaderError) -> Self {
        match error {
            RowHeaderError::Wire(wire) => wire.into(),
            RowHeaderError::FieldCountMismatch { .. }
            | RowHeaderError::InvalidBitmaskLen { .. } => Self::Format(error.to_string()),
        }
    }
}

fn encode_usize_varint(value: usize, output: &mut Vec<u8>) {
    let raw = i64::try_from(value).unwrap_or(i64::MAX);
    VarIntCoder::encode_varint_to_vec(raw, output);
}

/// Writes the header for a row with no null fields.
fn write_present_row_header(num_fields: usize, output: &mut Vec<u8>) {
    if let Ok(small) = u8::try_from(num_fields)
        && small <= MAX_SINGLE_BYTE_VARINT
    {
        output.extend_from_slice(&[small, 0]);
    } else {
        encode_usize_varint(num_fields, output);
        output.push(0);
    }
}

/// Writes the header for a row known to have at least one null field.
fn write_null_row_header(num_fields: usize, is_null: impl Fn(usize) -> bool, output: &mut Vec<u8>) {
    if num_fields <= STACK_HEADER_MAX_FIELDS
        && let Ok(small_fields) = u8::try_from(num_fields)
    {
        let bitmask_bytes = num_fields.div_ceil(8);
        let mut buf = [0u8; STACK_HEADER_BUF_LEN];
        buf[0] = small_fields;
        if let Ok(small_mask) = u8::try_from(bitmask_bytes) {
            buf[1] = small_mask;
        }
        for position in (0..num_fields).filter(|&position| is_null(position)) {
            if let Some(byte) = buf.get_mut(HEADER_PREFIX_LEN + position / 8) {
                *byte |= 1 << (position % 8);
            }
        }
        if let Some(header) = buf.get(..HEADER_PREFIX_LEN + bitmask_bytes) {
            output.extend_from_slice(header);
        }
        return;
    }
    write_large_null_row_header(num_fields, is_null, output);
}

fn write_large_null_row_header(
    num_fields: usize,
    is_null: impl Fn(usize) -> bool,
    output: &mut Vec<u8>,
) {
    encode_usize_varint(num_fields, output);
    let bitmask_bytes = num_fields.div_ceil(8);
    encode_usize_varint(bitmask_bytes, output);
    let start = output.len();
    output.resize(start.saturating_add(bitmask_bytes), 0);
    if let Some(bitmask) = output.get_mut(start..) {
        for position in (0..num_fields).filter(|&position| is_null(position)) {
            if let Some(byte) = bitmask.get_mut(position / 8) {
                *byte |= 1 << (position % 8);
            }
        }
    }
}

/// Writes the field count and the null bitmask. `is_null` gives the flag at a wire position.
/// With no null field, the bitmask is empty.
pub(crate) fn write_row_header(
    num_fields: usize,
    is_null: impl Fn(usize) -> bool,
    output: &mut Vec<u8>,
) {
    if (0..num_fields).any(&is_null) {
        write_null_row_header(num_fields, is_null, output);
    } else {
        write_present_row_header(num_fields, output);
    }
}

/// Reads a row header with 127 or fewer fields and a single-byte bitmask length.
///
/// Returns `None` on mismatch, multi-byte varints, or truncated input so callers fall back to
/// [`read_row_header_slow`].
fn try_read_short_row_header<'a>(expected_fields: usize, input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let expected_byte = u8::try_from(expected_fields)
        .ok()
        .filter(|&n| n <= MAX_SINGLE_BYTE_VARINT)?;
    let [count, raw_mask_len, rest @ ..] = *input else {
        return None;
    };
    if *count != expected_byte {
        return None;
    }
    // For 127 or fewer fields, ceil(fields / 8) is at most 16. Any valid mask length fits in
    // one varint byte, and any multi-byte varint (>= 128) fails this bound.
    let mask_len = usize::from(*raw_mask_len);
    if mask_len > expected_fields.div_ceil(8) {
        return None;
    }
    let (mask, tail) = rest.split_at_checked(mask_len)?;
    *input = tail;
    Some(mask)
}

/// Reads the field count and borrows the null bitmask. Returns an error if the field count
/// is not `expected_fields` or the bitmask exceeds the byte count for `expected_fields`.
pub(crate) fn read_row_header<'a>(
    expected_fields: usize,
    input: &mut &'a [u8],
) -> Result<&'a [u8], CoderError> {
    if let Some(mask) = try_read_short_row_header(expected_fields, input) {
        return Ok(mask);
    }
    read_row_header_slow(expected_fields, input).map_err(Into::into)
}

/// Reads the field count and borrows the null bitmask for `io::Error` callers.
pub(crate) fn read_row_header_io<'a>(
    expected_fields: usize,
    input: &mut &'a [u8],
) -> Result<&'a [u8], io::Error> {
    if let Some(mask) = try_read_short_row_header(expected_fields, input) {
        return Ok(mask);
    }
    read_row_header_slow(expected_fields, input).map_err(Into::into)
}

fn read_row_header_slow<'a>(
    expected_fields: usize,
    input: &mut &'a [u8],
) -> Result<&'a [u8], RowHeaderError> {
    let raw_fields = decode_varint_wire(input)?;
    let num_fields = usize::try_from(raw_fields).ok();
    if num_fields != Some(expected_fields) {
        return Err(RowHeaderError::FieldCountMismatch {
            expected: expected_fields,
            got: raw_fields,
        });
    }
    let raw_bitmask_len = decode_varint_wire(input)?;
    let max_bitmask_len = expected_fields.div_ceil(8);
    let bitmask_len = usize::try_from(raw_bitmask_len)
        .ok()
        .filter(|&len| len <= max_bitmask_len)
        .ok_or(RowHeaderError::InvalidBitmaskLen {
            got: raw_bitmask_len,
            max: max_bitmask_len,
            fields: expected_fields,
        })?;
    let Some((mask, tail)) = input.split_at_checked(bitmask_len) else {
        return Err(WireError::UnexpectedEof {
            wanted: bitmask_len,
            left: input.len(),
        }
        .into());
    };
    *input = tail;
    Ok(mask)
}

/// Returns true when wire `position` is marked null in `null_bits`. A bitmask shorter than
/// the field count marks the missing positions as not null.
pub(crate) fn bit_is_null(null_bits: &[u8], position: usize) -> bool {
    null_bits
        .get(position / 8)
        .is_some_and(|byte| byte & (1 << (position % 8)) != 0)
}
