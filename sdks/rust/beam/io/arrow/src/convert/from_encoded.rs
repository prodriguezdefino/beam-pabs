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

//! Row coder bytes to an Arrow record batch, with no Beam [`Row`] between them.
//!
//! The reader walks the `beam:coder:row:v1` encoding and fills the [`RowColumns`] that the
//! conversion of Beam rows also fills.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;
use beam::coders::{CoderError, VarIntCoder, decode_timestamp};
use beam::internals::skip_field_value;
use beam::schema::{BeamRow, Row, RowElement, Schema, SchemaError};

use super::columns::{
    Column, DATETIME_ROW, INSTANT_ROW, Kind, NANOS_TIMESTAMP_ROW, RowColumns, Slot, date_days,
    instant_micros, instant_nanos, push_offset, record_batch,
};
use super::projection::Projection;
use super::to_arrow::append_whole_row;
use crate::error::{ArrowBridgeError, Result};
use crate::schema::beam_to_arrow_schema;

/// Converts the row coder bytes of rows of `schema` into one Arrow record batch.
pub fn encoded_rows_to_record_batch<'a>(
    schema: &Schema,
    rows: impl IntoIterator<Item = &'a [u8]>,
) -> Result<RecordBatch> {
    let mut builder = RowBatchBuilder::new(schema)?;
    rows.into_iter()
        .try_for_each(|row| builder.append_encoded(row))?;
    builder.finish()
}

/// Converts the row coder bytes of rows of `schema` into one Arrow record batch of the fields
/// that `projection` selects.
pub fn encoded_rows_to_projected_batch<'a>(
    schema: &Schema,
    rows: impl IntoIterator<Item = &'a [u8]>,
    projection: &Projection,
) -> Result<RecordBatch> {
    let mut builder = RowBatchBuilder::with_projection(schema, projection)?;
    rows.into_iter()
        .try_for_each(|row| builder.append_encoded(row))?;
    builder.finish()
}

/// Builds an Arrow record batch from rows of one Beam schema, one row at a time. A row is
/// its row coder bytes, a [`Row`] or a `#[derive(BeamRow)]` value.
///
/// After an append fails, the builder holds part of the bad row, so the columns can have
/// different lengths. Do not call `append` or `finish` again: drop the builder.
pub struct RowBatchBuilder {
    schema: Arc<ArrowSchema>,
    columns: RowColumns,
    rows: usize,
    scratch: Vec<u8>,
}

impl RowBatchBuilder {
    /// A builder for rows of `schema`. Fails if a field type has no Arrow type.
    pub fn new(schema: &Schema) -> Result<Self> {
        Ok(Self {
            schema: Arc::new(beam_to_arrow_schema(schema)?),
            columns: RowColumns::new(None, schema)?,
            rows: 0,
            scratch: Vec::new(),
        })
    }

    /// A builder for the fields of rows of `schema` that `projection` selects. Fails if a
    /// selected field type has no Arrow type, or if `projection` names no field of `schema`.
    pub fn with_projection(schema: &Schema, projection: &Projection) -> Result<Self> {
        let (columns, schema) = projection.columns(schema)?;
        Ok(Self {
            schema: Arc::new(schema),
            columns,
            rows: 0,
            scratch: Vec::new(),
        })
    }

    /// Adds `row`, from its row coder bytes or its values.
    pub fn append(&mut self, row: &RowElement) -> Result<()> {
        match row {
            RowElement::Encoded(bytes) => self.append_encoded(bytes),
            RowElement::Row(row) => self.append_row(row),
        }
    }

    /// Adds the row that `bytes` encodes.
    pub fn append_encoded(&mut self, bytes: &[u8]) -> Result<()> {
        let mut input = bytes;
        read_row(&mut self.columns, &mut input)?;
        self.rows += 1;
        Ok(())
    }

    /// Encodes `value` directly into the batch without building a [`Row`].
    pub fn append_beam_row<T: BeamRow>(&mut self, value: &T) -> Result<()> {
        self.scratch.clear();
        value
            .encode_row_bytes(&mut self.scratch)
            .map_err(from_coder_error(&self.columns.name))?;
        let mut input = self.scratch.as_slice();
        read_row(&mut self.columns, &mut input)?;
        self.rows += 1;
        Ok(())
    }

    /// Adds `row`. Fails if `row` does not have one value for each field of the schema.
    pub fn append_row(&mut self, row: &Row) -> Result<()> {
        append_whole_row(&mut self.columns, row)?;
        self.rows += 1;
        Ok(())
    }

    /// The number of rows since the last [`finish`](Self::finish).
    pub fn len(&self) -> usize {
        self.rows
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Returns the batch of the added rows and empties the builder.
    pub fn finish(&mut self) -> Result<RecordBatch> {
        let rows = std::mem::take(&mut self.rows);
        record_batch(&self.schema, &mut self.columns, rows)
    }
}

/// The error of a row coder call on the row `name`. A schema error keeps its own field name.
pub(super) fn from_coder_error(name: &str) -> impl Fn(CoderError) -> ArrowBridgeError + '_ {
    move |err| match err {
        CoderError::Schema(schema) => ArrowBridgeError::Schema(schema),
        other => invalid(name, &other),
    }
}

/// Reads the field count, the null bitmask and the values that are not null.
fn read_row(row: &mut RowColumns, input: &mut &[u8]) -> Result<()> {
    let name = row.name.as_str();
    let count = read_varint(input, name)?;
    if usize::try_from(count).ok() != Some(row.slots.len()) {
        return Err(SchemaError::ValueCountMismatch {
            expected: row.slots.len(),
            actual: usize::try_from(count).unwrap_or_default(),
        }
        .into());
    }
    let bitmask = read_length(input, name)?;
    let nulls = take(input, bitmask, name)?;
    (0..row.slots.len()).try_for_each(|position| {
        let index = row.order.as_ref().map_or(position, |order| order[position]);
        let is_null = nulls
            .get(position / 8)
            .is_some_and(|byte| byte & (1 << (position % 8)) != 0);
        match (&mut row.slots[index], is_null) {
            (Slot::Read(column), true) => column.append_null(false),
            (Slot::Read(column), false) => read_value(column, input),
            (Slot::Skip { .. }, true) => Ok(()),
            (Slot::Skip { name, field_type }, false) => {
                skip_field_value(field_type, input).map_err(|e| invalid(name, &e))
            }
            (Slot::Unnest(rows), true) => Err(ArrowBridgeError::UnexpectedNull {
                field: rows.name.clone(),
            }),
            (Slot::Unnest(rows), false) => read_row(rows, input),
        }
    })
}

/// Reads one element of a list or a map value. A nullable element starts with a presence
/// byte: 1 means present.
fn read_element(column: &mut Column, input: &mut &[u8]) -> Result<()> {
    if column.nullable && take_array::<1>(input, &column.name)?[0] == 0 {
        column.append_null(false)
    } else {
        read_value(column, input)
    }
}

/// Reads one value that is not null.
fn read_value(column: &mut Column, input: &mut &[u8]) -> Result<()> {
    let name = column.name.as_str();
    match &mut column.kind {
        Kind::Int8(values) => values.append_value(i8::from_be_bytes(take_array(input, name)?)),
        Kind::Int16(values) => values.append_value(i16::from_be_bytes(take_array(input, name)?)),
        // The row coder encodes INT32 as a 32-bit zero-extended varint (`0..=u32::MAX`).
        Kind::Int32(values) => {
            let raw = read_varint(input, name)?;
            let value = u32::try_from(raw)
                .map(|u| u as i32)
                .map_err(|_| invalid(name, &format!("INT32 value {raw} is out of range")))?;
            values.append_value(value);
        }
        Kind::Int64(values) => values.append_value(read_varint(input, name)?),
        Kind::Float32(values) => values.append_value(f32::from_be_bytes(take_array(input, name)?)),
        Kind::Float64(values) => values.append_value(f64::from_be_bytes(take_array(input, name)?)),
        Kind::Boolean(values) => values.append_value(take_array::<1>(input, name)?[0] != 0),
        Kind::Utf8(values) => {
            let length = read_length(input, name)?;
            let text =
                std::str::from_utf8(take(input, length, name)?).map_err(|e| invalid(name, &e))?;
            values.append_value(text);
        }
        Kind::Binary(values) => {
            let length = read_length(input, name)?;
            values.append_value(take(input, length, name)?);
        }
        Kind::MicrosInstant { values, order } => {
            let (seconds, micros) = read_two_varints(input, order.as_deref(), name, INSTANT_ROW)?;
            values.append_value(instant_micros(name, seconds, micros)?);
        }
        Kind::MillisInstant(values) => {
            values.append_value(decode_timestamp(take_array(input, name)?));
        }
        Kind::NanosTimestamp { values, order } => {
            let (seconds, nanos) =
                read_two_varints(input, order.as_deref(), name, NANOS_TIMESTAMP_ROW)?;
            values.append_value(instant_nanos(name, seconds, nanos)?);
        }
        Kind::DateTime { values, order } => {
            let (days, time_nanos) = read_two_varints(input, order.as_deref(), name, DATETIME_ROW)?;
            values.append_datetime(name, days, time_nanos)?;
        }
        Kind::Date(values) => values.append_value(date_days(name, read_varint(input, name)?)?),
        Kind::Decimal(values) => {
            let start = *input;
            read_varint(input, name)?;
            let length = read_length(input, name)?;
            take(input, length, name)?;
            values.append_value(&start[..start.len() - input.len()]);
        }
        Kind::List {
            offsets,
            nulls,
            items,
            ..
        } => {
            let count = read_count(input, name)?;
            (0..count).try_for_each(|_| read_element(items, input))?;
            push_offset(offsets, count, name)?;
            nulls.append_non_null();
        }
        Kind::Map {
            offsets,
            nulls,
            keys,
            values,
            ..
        } => {
            let count = read_count(input, name)?;
            (0..count).try_for_each(|_| {
                read_value(keys, input)?;
                read_element(values, input)
            })?;
            push_offset(offsets, count, name)?;
            nulls.append_non_null();
        }
        Kind::Struct {
            nulls, rows, len, ..
        } => {
            read_row(rows, input)?;
            nulls.append_non_null();
            *len += 1;
        }
    }
    Ok(())
}

/// Reads a two-field row whose fields are non-null varints. `order` gives the field index at
/// each position of the encoding.
fn read_two_varints(
    input: &mut &[u8],
    order: Option<&[usize]>,
    name: &str,
    expected: &str,
) -> Result<(i64, i64)> {
    let count = read_varint(input, name)?;
    let bitmask = read_length(input, name)?;
    let nulls = take(input, bitmask, name)?;
    if count != 2 || nulls.iter().any(|byte| *byte != 0) {
        return Err(ArrowBridgeError::TypeMismatch {
            field: name.to_string(),
            expected: format!("{expected} with no null field"),
            actual: format!("a row of {count} fields with the null bitmask {nulls:?}"),
        });
    }
    let first = read_varint(input, name)?;
    let second = read_varint(input, name)?;
    Ok(match order {
        Some([1, 0]) => (second, first),
        _ => (first, second),
    })
}

fn invalid(name: &str, detail: &(impl std::fmt::Display + ?Sized)) -> ArrowBridgeError {
    ArrowBridgeError::InvalidEncoding {
        field: name.to_string(),
        detail: detail.to_string(),
    }
}

fn take<'a>(input: &mut &'a [u8], length: usize, name: &str) -> Result<&'a [u8]> {
    if input.len() < length {
        return Err(invalid(
            name,
            &format!("{length} bytes expected, {} left", input.len()),
        ));
    }
    let (value, rest) = input.split_at(length);
    *input = rest;
    Ok(value)
}

fn take_array<const N: usize>(input: &mut &[u8], name: &str) -> Result<[u8; N]> {
    let bytes = take(input, N, name)?;
    let mut array = [0; N];
    array.copy_from_slice(bytes);
    Ok(array)
}

/// Reads a `beam:coder:varint:v1` value: the 64 bits of the integer, 7 bits in each byte,
/// low bits first.
fn read_varint(input: &mut &[u8], name: &str) -> Result<i64> {
    VarIntCoder::decode_varint(input).map_err(|e| invalid(name, &e))
}

fn read_length(input: &mut &[u8], name: &str) -> Result<usize> {
    let length = read_varint(input, name)?;
    usize::try_from(length).map_err(|_| invalid(name, &format!("negative length {length}")))
}

/// Reads the 32-bit big-endian element count of a list or a map value.
fn read_count(input: &mut &[u8], name: &str) -> Result<usize> {
    let count = i32::from_be_bytes(take_array::<4>(input, name)?);
    usize::try_from(count).map_err(|_| invalid(name, &format!("negative element count {count}")))
}
