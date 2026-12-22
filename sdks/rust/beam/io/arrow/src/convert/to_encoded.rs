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

//! Arrow record batch to row coder bytes, with no Beam [`Row`](beam::schema::Row) between them.
//!
//! The writer reads the values from the [`Reader`]s that the conversion to Beam rows also reads,
//! and writes the `beam:coder:row:v1` encoding of each row.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::TimeUnit;
use beam::coders::{VarIntCoder, encode_timestamp};
use beam::schema::{RowElement, Schema, SchemaError};
use beam::transforms::ProcessContext;

use super::adapters::{offset_range, seconds_and_micros, seconds_and_nanos};
use super::out_of_range;
use super::readers::{ReadKind, Reader, RowReaders, Wire, dictionary_key};
use crate::error::{ArrowBridgeError, Result};

/// Streams each row of `batch` into `ctx`, writing `beam:coder:row:v1` bytes directly into the
/// destination sink buffer.
pub(crate) fn emit_encoded_batch(
    batch: &RecordBatch,
    schema: &Arc<Schema>,
    ctx: &mut ProcessContext<'_, RowElement>,
) -> Result<beam::Result> {
    let readers = RowReaders::for_batch(batch, schema)?;
    let mut encode_err = None;
    let sink_res = ctx.emit_encoded_batch(batch.num_rows(), |index, buf| {
        if let Err(err) = write_row(&readers, index, buf) {
            encode_err = Some(err);
            return Err(String::new());
        }
        Ok(())
    });
    if let Some(err) = encode_err {
        return Err(err);
    }
    Ok(sink_res)
}

/// Streams each row of `batch` as `beam:coder:row:v1` bytes into `emit`, reusing one buffer.
pub(crate) fn for_each_encoded_row<E>(
    batch: &RecordBatch,
    schema: &Arc<Schema>,
    mut emit: impl FnMut(&[u8]) -> std::result::Result<(), E>,
) -> Result<std::result::Result<(), E>> {
    let readers = RowReaders::for_batch(batch, schema)?;
    let mut scratch = Vec::new();
    for index in 0..batch.num_rows() {
        scratch.clear();
        write_row(&readers, index, &mut scratch)?;
        if let Err(err) = emit(&scratch) {
            return Ok(Err(err));
        }
    }
    Ok(Ok(()))
}

/// Converts an Arrow record batch into the row coder bytes of each row, as rows of `schema`.
/// The columns convert as for [`record_batch_to_rows`](super::record_batch_to_rows).
pub fn record_batch_to_encoded_rows(
    batch: &RecordBatch,
    schema: &Arc<Schema>,
) -> Result<Vec<Vec<u8>>> {
    let mut out = Vec::with_capacity(batch.num_rows());
    let Ok(()) = for_each_encoded_row::<std::convert::Infallible>(batch, schema, |bytes| {
        out.push(bytes.to_vec());
        Ok(())
    })?;
    Ok(out)
}

/// Writes the field count, the null bitmask and the values that are not null of the row at
/// `index`. Fails if a field that is not nullable is null.
pub(super) fn write_row(readers: &RowReaders<'_>, index: usize, out: &mut Vec<u8>) -> Result<()> {
    let count = readers.fields.len();
    if !readers.has_nulls {
        write_present_header(count, out);
        return match &readers.order {
            None => readers
                .fields
                .iter()
                .try_for_each(|field| write_value(field, index, out)),
            Some(order) => order
                .iter()
                .try_for_each(|&field_idx| write_value(&readers.fields[field_idx], index, out)),
        };
    }
    let field_at = |position: usize| readers.order.as_ref().map_or(position, |o| o[position]);
    let mask_bytes = count.div_ceil(8);
    let mut inline = [0u8; 8];
    let mut heap = Vec::new();
    let bitmask: &mut [u8] = if mask_bytes <= inline.len() {
        &mut inline[..mask_bytes]
    } else {
        heap.resize(mask_bytes, 0);
        &mut heap
    };
    let mut any_null = false;
    for position in 0..count {
        let field = &readers.fields[field_at(position)];
        if field.is_null(index)? {
            if !field.nullable {
                return Err(ArrowBridgeError::UnexpectedNull {
                    field: field.name.clone(),
                });
            }
            bitmask[position / 8] |= 1 << (position % 8);
            any_null = true;
        }
    }
    if any_null {
        write_varint(out, count as i64);
        write_varint(out, bitmask.len() as i64);
        out.extend_from_slice(bitmask);
        (0..count)
            .filter(|position| bitmask[position / 8] & (1 << (position % 8)) == 0)
            .try_for_each(|position| write_value(&readers.fields[field_at(position)], index, out))
    } else {
        write_present_header(count, out);
        (0..count)
            .try_for_each(|position| write_value(&readers.fields[field_at(position)], index, out))
    }
}

fn write_present_header(count: usize, out: &mut Vec<u8>) {
    if count < 0x80 {
        out.extend_from_slice(&[count as u8, 0]);
    } else {
        write_varint(out, count as i64);
        out.push(0);
    }
}

/// Writes an element of a list or a map value. A nullable element starts with a presence
/// byte: 1 means present.
fn write_element(reader: &Reader<'_>, index: usize, out: &mut Vec<u8>) -> Result<()> {
    match (reader.is_null(index)?, reader.nullable) {
        (true, true) => {
            out.push(0);
            Ok(())
        }
        (true, false) => Err(ArrowBridgeError::UnexpectedNull {
            field: reader.name.clone(),
        }),
        (false, true) => {
            out.push(1);
            write_value(reader, index, out)
        }
        (false, false) => write_value(reader, index, out),
    }
}

/// Writes the value at `index`, which is not null.
fn write_value(reader: &Reader<'_>, index: usize, out: &mut Vec<u8>) -> Result<()> {
    let name = reader.name.as_str();
    match (&reader.kind, reader.wire) {
        (ReadKind::Missing, _) => return Err(ArrowBridgeError::MissingField(reader.name.clone())),
        (ReadKind::Dictionary { keys, values }, _) => {
            return write_value(values, dictionary_key(keys, index, name)?, out);
        }
        (ReadKind::Byte(values), _) => out.push(values.get::<i8>(index, name, "BYTE")? as u8),
        (ReadKind::Int16(values), _) => {
            out.extend_from_slice(&values.get::<i16>(index, name, "INT16")?.to_be_bytes());
        }
        (ReadKind::Int32(values), _) => {
            let value = values.get::<i32>(index, name, "INT32")?;
            write_varint(out, i64::from(value as u32));
        }
        // A `millis_instant` represented as an INT64 column keeps its shifted fixed width.
        (ReadKind::Int64(values), Wire::FixedInt64) => {
            out.extend_from_slice(&encode_timestamp(values.get::<i64>(index, name, "INT64")?));
        }
        (ReadKind::Int64(values), _) => write_varint(out, values.get(index, name, "INT64")?),
        (ReadKind::Float(values), _) => out.extend_from_slice(&values.value(index).to_be_bytes()),
        (ReadKind::Double(values), _) => out.extend_from_slice(&values.get(index).to_be_bytes()),
        (ReadKind::Boolean(values), _) => out.push(u8::from(values.value(index))),
        (ReadKind::String(values), _) => write_bytes(out, values.get(index).as_bytes()),
        // A `decimal` represented as a BYTES column holds the payload, with no length.
        (ReadKind::Bytes(values), Wire::Payload) => out.extend_from_slice(values.get(index)),
        (ReadKind::Bytes(values), _) => write_bytes(out, values.get(index)),
        (ReadKind::MicrosInstant { values, order, .. }, _) => {
            let (seconds, micros) =
                seconds_and_micros(values.get(index, TimeUnit::Microsecond, name)?);
            write_two_varints(out, seconds, micros, order.as_deref());
        }
        (ReadKind::MillisInstant(values), _) => {
            let millis = values.get(index, TimeUnit::Millisecond, name)?;
            out.extend_from_slice(&encode_timestamp(millis));
        }
        (ReadKind::NanosTimestamp { values, order, .. }, _) => {
            let (seconds, nanos) =
                seconds_and_nanos(values.get(index, TimeUnit::Nanosecond, name)?);
            write_two_varints(out, seconds, nanos, order.as_deref());
        }
        (ReadKind::DateTime { values, order, .. }, _) => {
            let (days, time_nanos) = values.get_datetime(index, name)?;
            write_two_varints(out, days, time_nanos, order.as_deref());
        }
        (ReadKind::Date(values), _) => write_varint(out, values.get(index, name)?),
        (ReadKind::Decimal(values), _) => out.extend_from_slice(&values.payload(index, name)?),
        (ReadKind::List { ranges, items }, _) => {
            let range = ranges.get(index);
            write_count(out, range.len(), name)?;
            range
                .into_iter()
                .try_for_each(|item| write_element(items, item, out))?;
        }
        (
            ReadKind::Map {
                offsets,
                keys,
                values,
            },
            _,
        ) => {
            let range = offset_range(offsets, index);
            write_count(out, range.len(), name)?;
            range.into_iter().try_for_each(|entry| {
                if keys.is_null(entry)? {
                    return Err(ArrowBridgeError::Schema(SchemaError::NullMapKey));
                }
                write_value(keys, entry, out)?;
                write_element(values, entry, out)
            })?;
        }
        (ReadKind::Struct(rows), _) => write_row(rows, index, out)?,
    }
    Ok(())
}

/// Writes a two-field row with no null fields in encoding order.
fn write_two_varints(out: &mut Vec<u8>, first: i64, second: i64, order: Option<&[usize]>) {
    out.extend_from_slice(&[2, 0]);
    let (a, b) = match order {
        Some([1, 0]) => (second, first),
        _ => (first, second),
    };
    write_varint(out, a);
    write_varint(out, b);
}

/// Writes a `beam:coder:varint:v1` value: the 64 bits of the integer, 7 bits in each byte,
/// low bits first.
fn write_varint(out: &mut Vec<u8>, value: i64) {
    VarIntCoder::encode_varint_to_vec(value, out);
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_varint(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

/// Writes the 32-bit big-endian element count of a list or a map value.
fn write_count(out: &mut Vec<u8>, count: usize, name: &str) -> Result<()> {
    let count =
        i32::try_from(count).map_err(|_| out_of_range(name, &count, "i32 element count"))?;
    out.extend_from_slice(&count.to_be_bytes());
    Ok(())
}
