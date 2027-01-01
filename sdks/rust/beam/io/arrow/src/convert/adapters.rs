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

//! Typed adapters over Arrow arrays for reading values into Beam schemas.

use std::ops::Range;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use beam::coders::VarIntCoder;
use beam::internals::minimal_twos_complement;

use super::{MICROS_PER_SECOND, NANOS_PER_DAY, NANOS_PER_SECOND, out_of_range};
use crate::error::{ArrowBridgeError, Result};
use crate::schema::has_timezone;

const MILLIS_PER_SECOND: i64 = 1_000;
const MICROS_PER_MILLI: i64 = 1_000;
const NANOS_PER_MICRO: i64 = 1_000;
const NANOS_PER_MILLI: i64 = 1_000_000;
const MILLIS_PER_DAY: i64 = 86_400_000;

pub(super) fn arrow_mismatch(name: &str, expected: &str, data_type: &DataType) -> ArrowBridgeError {
    ArrowBridgeError::TypeMismatch {
        field: name.to_string(),
        expected: expected.to_string(),
        actual: format!("Arrow {data_type}"),
    }
}

/// Any Arrow integer array, read as `i64`.
pub(super) enum Integers<'a> {
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
}

impl<'a> Integers<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
        Some(match array.data_type() {
            DataType::Int8 => Self::Int8(array.as_primitive::<Int8Type>()),
            DataType::Int16 => Self::Int16(array.as_primitive::<Int16Type>()),
            DataType::Int32 => Self::Int32(array.as_primitive::<Int32Type>()),
            DataType::Int64 => Self::Int64(array.as_primitive::<Int64Type>()),
            DataType::UInt8 => Self::UInt8(array.as_primitive::<UInt8Type>()),
            DataType::UInt16 => Self::UInt16(array.as_primitive::<UInt16Type>()),
            DataType::UInt32 => Self::UInt32(array.as_primitive::<UInt32Type>()),
            DataType::UInt64 => Self::UInt64(array.as_primitive::<UInt64Type>()),
            _ => return None,
        })
    }

    /// The value at `index`, if `T` holds it. `expected` names the Beam type for the error.
    pub(super) fn get<T: TryFrom<i64>>(
        &self,
        index: usize,
        name: &str,
        expected: &str,
    ) -> Result<T> {
        let value = match self {
            Self::Int8(array) => i64::from(array.value(index)),
            Self::Int16(array) => i64::from(array.value(index)),
            Self::Int32(array) => i64::from(array.value(index)),
            Self::Int64(array) => array.value(index),
            Self::UInt8(array) => i64::from(array.value(index)),
            Self::UInt16(array) => i64::from(array.value(index)),
            Self::UInt32(array) => i64::from(array.value(index)),
            Self::UInt64(array) => {
                let value = array.value(index);
                i64::try_from(value).map_err(|_| out_of_range(name, &value, "INT64"))?
            }
        };
        T::try_from(value).map_err(|_| out_of_range(name, &value, expected))
    }
}

/// A `Float64` array, or a `Float32` array read as `f64`.
pub(super) enum Doubles<'a> {
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
}

impl<'a> Doubles<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
        match array.data_type() {
            DataType::Float32 => Some(Self::Float32(array.as_primitive::<Float32Type>())),
            _ => array.as_primitive_opt::<Float64Type>().map(Self::Float64),
        }
    }

    pub(super) fn get(&self, index: usize) -> f64 {
        match self {
            Self::Float32(array) => f64::from(array.value(index)),
            Self::Float64(array) => array.value(index),
        }
    }
}

/// Any Arrow string array.
pub(super) enum Texts<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    View(&'a StringViewArray),
}

impl<'a> Texts<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
        Some(match array.data_type() {
            DataType::Utf8 => Self::Utf8(array.as_string::<i32>()),
            DataType::LargeUtf8 => Self::LargeUtf8(array.as_string::<i64>()),
            DataType::Utf8View => Self::View(array.as_string_view()),
            _ => return None,
        })
    }

    pub(super) fn get(&self, index: usize) -> &'a str {
        match self {
            Self::Utf8(array) => array.value(index),
            Self::LargeUtf8(array) => array.value(index),
            Self::View(array) => array.value(index),
        }
    }
}

/// Any Arrow binary array.
pub(super) enum Binaries<'a> {
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    View(&'a BinaryViewArray),
    FixedSize(&'a FixedSizeBinaryArray),
}

impl<'a> Binaries<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
        Some(match array.data_type() {
            DataType::Binary => Self::Binary(array.as_binary::<i32>()),
            DataType::LargeBinary => Self::LargeBinary(array.as_binary::<i64>()),
            DataType::BinaryView => Self::View(array.as_binary_view()),
            DataType::FixedSizeBinary(_) => Self::FixedSize(array.as_fixed_size_binary()),
            _ => return None,
        })
    }

    pub(super) fn get(&self, index: usize) -> &'a [u8] {
        match self {
            Self::Binary(array) => array.value(index),
            Self::LargeBinary(array) => array.value(index),
            Self::View(array) => array.value(index),
            Self::FixedSize(array) => array.value(index),
        }
    }
}

/// Any Arrow timestamp array.
pub(super) enum Timestamps<'a> {
    Second(&'a TimestampSecondArray),
    Millisecond(&'a TimestampMillisecondArray),
    Microsecond(&'a TimestampMicrosecondArray),
    Nanosecond(&'a TimestampNanosecondArray),
}

impl<'a> Timestamps<'a> {
    /// Reads a timezone-aware Arrow timestamp array as UTC instants.
    pub(super) fn new_instant(name: &str, array: &'a dyn Array) -> Result<Self> {
        let DataType::Timestamp(unit, tz) = array.data_type() else {
            return Err(arrow_mismatch(
                name,
                "TIMESTAMP with time zone",
                array.data_type(),
            ));
        };
        if !has_timezone(tz.as_ref()) {
            return Err(arrow_mismatch(
                name,
                "TIMESTAMP with time zone",
                array.data_type(),
            ));
        }
        Ok(Self::from_unit(*unit, array))
    }

    /// Reads a timezone-naive Arrow timestamp array as local wall-clock datetimes.
    pub(super) fn new_datetime(name: &str, array: &'a dyn Array) -> Result<Self> {
        let DataType::Timestamp(unit, tz) = array.data_type() else {
            return Err(arrow_mismatch(
                name,
                "TIMESTAMP without time zone",
                array.data_type(),
            ));
        };
        if has_timezone(tz.as_ref()) {
            return Err(arrow_mismatch(
                name,
                "TIMESTAMP without time zone",
                array.data_type(),
            ));
        }
        Ok(Self::from_unit(*unit, array))
    }

    fn from_unit(unit: TimeUnit, array: &'a dyn Array) -> Self {
        match unit {
            TimeUnit::Second => Self::Second(array.as_primitive::<TimestampSecondType>()),
            TimeUnit::Millisecond => {
                Self::Millisecond(array.as_primitive::<TimestampMillisecondType>())
            }
            TimeUnit::Microsecond => {
                Self::Microsecond(array.as_primitive::<TimestampMicrosecondType>())
            }
            TimeUnit::Nanosecond => {
                Self::Nanosecond(array.as_primitive::<TimestampNanosecondType>())
            }
        }
    }

    /// The value at `index` in `unit`. A lower resolution rounds toward negative infinity.
    pub(super) fn get(&self, index: usize, unit: TimeUnit, name: &str) -> Result<i64> {
        let (value, scaled) = match self {
            Self::Second(array) => {
                let v = array.value(index);
                let scaled = match unit {
                    TimeUnit::Nanosecond => v.checked_mul(NANOS_PER_SECOND),
                    TimeUnit::Microsecond => v.checked_mul(MICROS_PER_SECOND),
                    TimeUnit::Millisecond => v.checked_mul(MILLIS_PER_SECOND),
                    TimeUnit::Second => Some(v),
                };
                (v, scaled)
            }
            Self::Millisecond(array) => {
                let v = array.value(index);
                let scaled = match unit {
                    TimeUnit::Nanosecond => v.checked_mul(NANOS_PER_MILLI),
                    TimeUnit::Microsecond => v.checked_mul(MICROS_PER_MILLI),
                    TimeUnit::Millisecond => Some(v),
                    TimeUnit::Second => Some(v.div_euclid(MILLIS_PER_SECOND)),
                };
                (v, scaled)
            }
            Self::Microsecond(array) => {
                let v = array.value(index);
                let scaled = match unit {
                    TimeUnit::Nanosecond => v.checked_mul(NANOS_PER_MICRO),
                    TimeUnit::Microsecond => Some(v),
                    TimeUnit::Millisecond => Some(v.div_euclid(MICROS_PER_MILLI)),
                    TimeUnit::Second => Some(v.div_euclid(MICROS_PER_SECOND)),
                };
                (v, scaled)
            }
            Self::Nanosecond(array) => {
                let v = array.value(index);
                let scaled = match unit {
                    TimeUnit::Nanosecond => Some(v),
                    TimeUnit::Microsecond => Some(v.div_euclid(NANOS_PER_MICRO)),
                    TimeUnit::Millisecond => Some(v.div_euclid(NANOS_PER_MILLI)),
                    TimeUnit::Second => Some(v.div_euclid(NANOS_PER_SECOND)),
                };
                (v, scaled)
            }
        };
        scaled.ok_or_else(|| out_of_range(name, &value, &format!("timestamp {unit:?}")))
    }

    /// The days since the epoch and nanoseconds since midnight of the value at `index`.
    pub(super) fn get_datetime(&self, index: usize, name: &str) -> Result<(i64, i64)> {
        let total_nanos: i128 = match self {
            Self::Second(array) => i128::from(array.value(index)) * i128::from(NANOS_PER_SECOND),
            Self::Millisecond(array) => {
                i128::from(array.value(index)) * i128::from(NANOS_PER_MILLI)
            }
            Self::Microsecond(array) => {
                i128::from(array.value(index)) * i128::from(NANOS_PER_MICRO)
            }
            Self::Nanosecond(array) => i128::from(array.value(index)),
        };
        let days = i64::try_from(total_nanos.div_euclid(NANOS_PER_DAY))
            .map_err(|_| out_of_range(name, &total_nanos, "i64 days"))?;
        let time_nanos = total_nanos.rem_euclid(NANOS_PER_DAY) as i64;
        Ok((days, time_nanos))
    }
}

/// The seconds and the micros of a `micros_instant` value of `micros` microseconds.
pub(super) fn seconds_and_micros(micros: i64) -> (i64, i64) {
    (
        micros.div_euclid(MICROS_PER_SECOND),
        micros.rem_euclid(MICROS_PER_SECOND),
    )
}

/// The seconds and the subseconds (nanoseconds) of a `timestamp` value of `nanos` nanoseconds.
pub(super) fn seconds_and_nanos(nanos: i64) -> (i64, i64) {
    (
        nanos.div_euclid(NANOS_PER_SECOND),
        nanos.rem_euclid(NANOS_PER_SECOND),
    )
}

/// An Arrow date array, or an integer day count, read as days since the epoch.
pub(super) enum Dates<'a> {
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    Days(Integers<'a>),
}

impl<'a> Dates<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
        match array.data_type() {
            DataType::Date32 => Some(Self::Date32(array.as_primitive::<Date32Type>())),
            DataType::Date64 => Some(Self::Date64(array.as_primitive::<Date64Type>())),
            _ => Integers::new(array).map(Self::Days),
        }
    }

    pub(super) fn get(&self, index: usize, name: &str) -> Result<i64> {
        Ok(match self {
            Self::Date32(array) => i64::from(array.value(index)),
            Self::Date64(array) => array.value(index).div_euclid(MILLIS_PER_DAY),
            Self::Days(days) => days.get(index, name, "DATE")?,
        })
    }
}

/// An Arrow `Decimal128` or `Decimal256` array, read as Beam `decimal` payloads.
pub(super) enum Decimals<'a> {
    Decimal128(&'a Decimal128Array, i8),
    Decimal256(&'a Decimal256Array, i8),
}

impl<'a> Decimals<'a> {
    pub(super) fn new(name: &str, array: &'a dyn Array) -> Result<Self> {
        Ok(match array.data_type() {
            DataType::Decimal128(_, scale) => {
                Self::Decimal128(array.as_primitive::<Decimal128Type>(), *scale)
            }
            DataType::Decimal256(_, scale) => {
                Self::Decimal256(array.as_primitive::<Decimal256Type>(), *scale)
            }
            other => return Err(arrow_mismatch(name, "DECIMAL", other)),
        })
    }

    /// The `decimal` payload of the value at `index`: the varint scale, the varint length
    /// and the big-endian two's complement of the unscaled value.
    pub(super) fn payload(&self, index: usize, name: &str) -> Result<Vec<u8>> {
        match self {
            Self::Decimal128(array, scale) => {
                decimal_payload(name, *scale, &array.value(index).to_be_bytes())
            }
            Self::Decimal256(array, scale) => {
                decimal_payload(name, *scale, &array.value(index).to_be_bytes())
            }
        }
    }
}

fn decimal_payload(name: &str, scale: i8, unscaled: &[u8]) -> Result<Vec<u8>> {
    let digits = minimal_twos_complement(unscaled);
    let mut buffer = Vec::with_capacity(digits.len() + 4);
    VarIntCoder::encode_varint(i64::from(scale), &mut buffer)
        .and_then(|()| VarIntCoder::encode_varint(digits.len() as i64, &mut buffer))
        .map_err(|e| out_of_range(name, &e, "decimal encoding"))?;
    buffer.extend_from_slice(digits);
    Ok(buffer)
}

/// The child ranges of the values of a list array, and its child array.
pub(super) enum Ranges<'a> {
    Small(&'a [i32]),
    Large(&'a [i64]),
    /// A fixed-size list: the size of each list and the offset of the array.
    Fixed(usize, usize),
}

impl<'a> Ranges<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<(Self, &'a dyn Array)> {
        if let Some(list) = array.as_list_opt::<i32>() {
            Some((Self::Small(list.value_offsets()), list.values().as_ref()))
        } else if let Some(list) = array.as_list_opt::<i64>() {
            Some((Self::Large(list.value_offsets()), list.values().as_ref()))
        } else {
            array.as_fixed_size_list_opt().map(|list| {
                let size = usize::try_from(list.value_length()).unwrap_or(0);
                (Self::Fixed(size, list.offset()), list.values().as_ref())
            })
        }
    }

    /// The range of child elements of the list at `index`.
    pub(super) fn get(&self, index: usize) -> Range<usize> {
        match self {
            Self::Small(offsets) => offset_range(offsets, index),
            Self::Large(offsets) => offset_range(offsets, index),
            Self::Fixed(size, offset) => (offset + index) * size..(offset + index + 1) * size,
        }
    }
}

/// The range between the offsets at `index` and `index + 1`.
pub(super) fn offset_range<O: Copy + TryInto<usize>>(offsets: &[O], index: usize) -> Range<usize> {
    let at = |i: usize| {
        offsets
            .get(i)
            .and_then(|offset| (*offset).try_into().ok())
            .unwrap_or(0)
    };
    let (start, end) = (at(index), at(index + 1));
    start..end.max(start)
}
