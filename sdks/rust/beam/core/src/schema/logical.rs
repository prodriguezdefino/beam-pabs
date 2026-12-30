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
//! `VarInt(scale) || VarInt(len) || two's-complement big-endian unscaled`, matching the Java
//! `BigDecimalCoder` and Python `DecimalCoderImpl` row wire layout.

use crate::coders::standard::read_nested_bytes;
use crate::coders::{CoderError, VarIntCoder};

/// Timestamp as seconds + microseconds since the epoch.
pub const URN_MICROS_INSTANT: &str = "beam:logical_type:micros_instant:v1";

/// Timestamp as milliseconds since the epoch (encoded as an 8-byte big-endian timestamp with the
/// sign bit flipped in row wire payloads).
pub const URN_MILLIS_INSTANT: &str = "beam:logical_type:millis_instant:v1";

/// Date as days since the epoch.
pub const URN_DATE: &str = "beam:logical_type:date:v1";

/// Arbitrary-scale decimal.
pub const URN_DECIMAL: &str = "beam:logical_type:decimal:v1";

/// Reads a self-delimiting decimal (`VarInt(scale) || VarInt(len) || unscaled`) from `input`,
/// returning `(scale, unscaled)`.
pub(crate) fn read_decimal_parts<'a>(input: &mut &'a [u8]) -> Result<(i64, &'a [u8]), CoderError> {
    let scale = VarIntCoder::decode_varint(input)?;
    let unscaled = read_nested_bytes(input)?;
    Ok((scale, unscaled))
}
