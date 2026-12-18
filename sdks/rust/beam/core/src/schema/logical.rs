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

//! Portable Beam logical types.
//!
//! Only the logical-type URNs in `LogicalTypes.Enum` in `schema.proto` are portable across
//! Beam SDKs. This SDK supports [`URN_MICROS_INSTANT`], [`URN_MILLIS_INSTANT`], [`URN_DATE`],
//! and [`URN_DECIMAL`].
//!
//! # `beam:logical_type:decimal:v1` wire format
//!
//! This SDK encodes the `BYTES` representation of `beam:logical_type:decimal:v1` as
//! `VarInt(scale) || VarInt(len) || two's-complement big-endian unscaled` (`BigDecimalCoder`
//! layout, compatible with the Java expansion service). The Python SDK encodes this logical
//! type as UTF-8 text; use a `STRING` field when sharing decimal values with Python transforms.

use crate::coders::{CoderError, VarIntCoder};

/// Timestamp as seconds + microseconds since the epoch.
pub const URN_MICROS_INSTANT: &str = "beam:logical_type:micros_instant:v1";

/// Timestamp as milliseconds since the epoch (encoded as 8-byte big-endian `INT64` in row wire
/// payloads).
pub const URN_MILLIS_INSTANT: &str = "beam:logical_type:millis_instant:v1";

/// Date as days since the epoch.
pub const URN_DATE: &str = "beam:logical_type:date:v1";

/// Arbitrary-scale decimal.
pub const URN_DECIMAL: &str = "beam:logical_type:decimal:v1";

enum DecimalPartsError {
    Io(std::io::Error),
    NegativeLength(i64),
    Truncated { declared: usize, remaining: usize },
}

fn parse_decimal_parts<'a>(reader: &mut &'a [u8]) -> Result<(i64, &'a [u8]), DecimalPartsError> {
    let scale = VarIntCoder::decode_varint(reader).map_err(DecimalPartsError::Io)?;
    let length = VarIntCoder::decode_varint(reader).map_err(DecimalPartsError::Io)?;
    let len = usize::try_from(length).map_err(|_| DecimalPartsError::NegativeLength(length))?;
    let Some((unscaled, rest)) = reader.split_at_checked(len) else {
        return Err(DecimalPartsError::Truncated {
            declared: len,
            remaining: reader.len(),
        });
    };
    *reader = rest;
    Ok((scale, unscaled))
}

/// Reads a self-delimiting decimal (`VarInt(scale) || VarInt(len) || unscaled`) from `reader`,
/// returning `(scale, unscaled)`.
pub(crate) fn read_decimal_parts<'a>(reader: &mut &'a [u8]) -> Result<(i64, &'a [u8]), CoderError> {
    parse_decimal_parts(reader).map_err(|err| match err {
        DecimalPartsError::Io(e) => CoderError::Io(e),
        DecimalPartsError::NegativeLength(length) => {
            CoderError::Format(format!("Negative decimal length {length}"))
        }
        DecimalPartsError::Truncated {
            declared,
            remaining,
        } => CoderError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("expected {declared} bytes, {remaining} left"),
        )),
    })
}
