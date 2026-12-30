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

use crate::coders::standard::{VarIntCoder, WireError};
use crate::coders::traits::CoderError;

fn encode_usize_varint(value: usize, output: &mut Vec<u8>) {
    let raw = i64::try_from(value).unwrap_or(i64::MAX);
    VarIntCoder::encode_varint_to_vec(raw, output);
}

/// Writes the header for a row with no null fields.
fn write_present_row_header(num_fields: usize, output: &mut Vec<u8>) {
    if let Ok(small) = u8::try_from(num_fields)
        && small < 0x80
    {
        output.extend_from_slice(&[small, 0]);
    } else {
        encode_usize_varint(num_fields, output);
        output.push(0);
    }
}

/// Writes the header for a row known to have at least one null field.
fn write_null_row_header(num_fields: usize, is_null: impl Fn(usize) -> bool, output: &mut Vec<u8>) {
    if let Ok(small_fields) = u8::try_from(num_fields)
        && small_fields <= 64
    {
        let bitmask_bytes = num_fields.div_ceil(8);
        let mut buf = [0u8; 10];
        buf[0] = small_fields;
        if let Ok(small_mask) = u8::try_from(bitmask_bytes) {
            buf[1] = small_mask;
        }
        for position in (0..num_fields).filter(|&position| is_null(position)) {
            if let Some(byte) = buf.get_mut(2 + position / 8) {
                *byte |= 1 << (position % 8);
            }
        }
        if let Some(header) = buf.get(..2 + bitmask_bytes) {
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

/// Reads the field count and borrows the null bitmask. Returns an error if the field count
/// is not `expected_fields` or the bitmask exceeds the byte count for `expected_fields`.
pub(crate) fn read_row_header<'a>(
    expected_fields: usize,
    input: &mut &'a [u8],
) -> Result<&'a [u8], CoderError> {
    if expected_fields < 0x80
        && let [count, mask_len, rest @ ..] = *input
        && usize::from(*count) == expected_fields
    {
        let mask_len = usize::from(*mask_len);
        if mask_len == 0 {
            *input = rest;
            return Ok(&[]);
        }
        if mask_len <= expected_fields.div_ceil(8)
            && let Some((mask, tail)) = rest.split_at_checked(mask_len)
        {
            *input = tail;
            return Ok(mask);
        }
    }
    read_row_header_slow(expected_fields, input)
}

fn read_row_header_slow<'a>(
    expected_fields: usize,
    input: &mut &'a [u8],
) -> Result<&'a [u8], CoderError> {
    let raw_fields = VarIntCoder::decode_varint(input)?;
    let num_fields = usize::try_from(raw_fields).ok();
    if num_fields != Some(expected_fields) {
        return Err(WireError::RowFieldCountMismatch {
            expected: expected_fields,
            got: raw_fields,
        }
        .into());
    }
    let raw_bitmask_len = VarIntCoder::decode_varint(input)?;
    let max_bitmask_len = expected_fields.div_ceil(8);
    let bitmask_len = usize::try_from(raw_bitmask_len)
        .ok()
        .filter(|&len| len <= max_bitmask_len)
        .ok_or(WireError::InvalidRowBitmaskLen {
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
