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

//! Writes the values of a [`Row`] as an Avro datum, and the Avro primitives that the walk
//! over row coder bytes also uses.

use std::collections::HashMap;
use std::fmt;

use beam::coders::WireValue;
use beam::schema::{FieldValue, Row};

use super::schema::{AvroNull, ValueKind, ValuePlan, WriteOp};

const MICROS_PER_SECOND: i64 = 1_000_000;

/// Writes `row` with the record plan `plan`.
pub(super) fn write_row(plan: &ValuePlan, row: &Row, out: &mut Vec<u8>) -> Result<(), String> {
    let fields = &plan.children;
    if row.values().len() != fields.len() {
        return Err(format!(
            "Row value count mismatch for '{}': expected {}, got {}",
            plan.op.name,
            fields.len(),
            row.values().len(),
        ));
    }
    fields
        .iter()
        .zip(row.values())
        .try_for_each(|(field, value)| write_field(field, value.as_ref(), out))
}

fn write_field(
    plan: &ValuePlan,
    value: Option<&FieldValue>,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    match value {
        None => write_null(&plan.op, out),
        Some(value) => {
            write_present_tag(plan.op.avro_null, out);
            write_value(plan, value, out)
        }
    }
}

fn write_value(plan: &ValuePlan, value: &FieldValue, out: &mut Vec<u8>) -> Result<(), String> {
    let name = plan.op.name.as_str();
    match &plan.op.kind {
        ValueKind::MicrosInstant => match value {
            FieldValue::Row(row) => write_zigzag(out, row_instant_micros(name, row, value)?),
            other => return Err(type_mismatch(name, "micros_instant row", other)),
        },
        ValueKind::InstantPart(_) => {
            return Err(type_mismatch(name, "micros_instant row", value));
        }
        ValueKind::Array => match value {
            FieldValue::Array(items) => {
                let [item_plan] = &*plan.children else {
                    return Err(format!("Field '{name}' has no item plan"));
                };
                if !items.is_empty() {
                    write_zigzag(out, avro_count(name, items.len())?);
                    items
                        .iter()
                        .try_for_each(|item| write_field(item_plan, item.as_ref(), out))?;
                }
                out.push(0x00);
            }
            other => return Err(type_mismatch(name, "ARRAY", other)),
        },
        ValueKind::Map => match value {
            FieldValue::Map(entries) => {
                let [_, value_plan] = &*plan.children else {
                    return Err(format!("Field '{name}' has no value plan"));
                };
                if !entries.is_empty() {
                    write_zigzag(out, avro_count(name, entries.len())?);
                    for (key, entry) in entries {
                        let FieldValue::String(key) = key else {
                            return Err(type_mismatch(name, "STRING map key", key));
                        };
                        write_avro_bytes(out, key.as_bytes());
                        write_field(value_plan, entry.as_ref(), out)?;
                    }
                }
                out.push(0x00);
            }
            other => return Err(type_mismatch(name, "MAP", other)),
        },
        ValueKind::Record => match value {
            FieldValue::Row(row) => write_row(plan, row, out)?,
            other => return Err(type_mismatch(name, "ROW", other)),
        },
        kind => match field_value_to_wire(value) {
            Some(wire) => write_scalar(&plan.op, wire, out)?,
            None => return Err(type_mismatch(name, expected_kind_name(kind), value)),
        },
    }
    Ok(())
}

/// Encodes one non-null scalar value for `op`, shared by the `Row` and `RowWalk` paths.
pub(super) fn write_scalar(
    op: &WriteOp,
    value: WireValue<'_>,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let name = op.name.as_str();
    match (&op.kind, value) {
        (ValueKind::Boolean, WireValue::Boolean(v)) => out.push(u8::from(v)),
        (ValueKind::ByteToInt, WireValue::Byte(v)) => write_zigzag(out, i64::from(v)),
        (ValueKind::Int16ToInt, WireValue::Int16(v)) => write_zigzag(out, i64::from(v)),
        (ValueKind::Int32ToInt, WireValue::Int32(v)) => write_zigzag(out, i64::from(v)),
        (ValueKind::Int64ToLong, WireValue::Int64(v)) => write_zigzag(out, v),
        (ValueKind::Float, WireValue::Float(v)) => out.extend_from_slice(&v.to_le_bytes()),
        (ValueKind::FloatToDouble, WireValue::Float(v)) => {
            out.extend_from_slice(&f64::from(v).to_le_bytes());
        }
        (ValueKind::Double, WireValue::Double(v)) => out.extend_from_slice(&v.to_le_bytes()),
        (ValueKind::String, WireValue::String(v)) => write_avro_bytes(out, v.as_bytes()),
        (ValueKind::Bytes, WireValue::Bytes(v)) => write_avro_bytes(out, v),
        (ValueKind::Enum(symbols), WireValue::String(v)) => write_enum(symbols, v, out)?,
        (ValueKind::Date, WireValue::Int64(days)) => {
            write_zigzag(out, i64::from(date_days(name, days)?));
        }
        (ValueKind::MillisInstant, WireValue::Int64(millis)) => write_zigzag(out, millis),
        (kind, other) => return Err(type_mismatch(name, expected_kind_name(kind), &other)),
    }
    Ok(())
}

fn field_value_to_wire(value: &FieldValue) -> Option<WireValue<'_>> {
    Some(match value {
        FieldValue::Boolean(v) => WireValue::Boolean(*v),
        FieldValue::Byte(v) => WireValue::Byte(*v),
        FieldValue::Int16(v) => WireValue::Int16(*v),
        FieldValue::Int32(v) => WireValue::Int32(*v),
        FieldValue::Int64(v) => WireValue::Int64(*v),
        FieldValue::Float(v) => WireValue::Float(*v),
        FieldValue::Double(v) => WireValue::Double(*v),
        FieldValue::String(v) => WireValue::String(v),
        FieldValue::Bytes(v) => WireValue::Bytes(v),
        FieldValue::Array(_) | FieldValue::Map(_) | FieldValue::Row(_) => return None,
    })
}

fn expected_kind_name(kind: &ValueKind) -> &'static str {
    match kind {
        ValueKind::Boolean => "BOOLEAN",
        ValueKind::ByteToInt => "BYTE",
        ValueKind::Int16ToInt => "INT16",
        ValueKind::Int32ToInt => "INT32",
        ValueKind::Int64ToLong => "INT64",
        ValueKind::Float | ValueKind::FloatToDouble => "FLOAT",
        ValueKind::Double => "DOUBLE",
        ValueKind::String | ValueKind::Enum(_) => "STRING",
        ValueKind::Bytes => "BYTES",
        ValueKind::Date => "INT64 (date)",
        ValueKind::MillisInstant => "INT64 (millis_instant)",
        ValueKind::MicrosInstant | ValueKind::InstantPart(_) => "micros_instant row",
        ValueKind::Array => "ARRAY",
        ValueKind::Map => "MAP",
        ValueKind::Record => "ROW",
    }
}

fn row_instant_micros(name: &str, row: &Row, value: &FieldValue) -> Result<i64, String> {
    match row.values() {
        [
            Some(FieldValue::Int64(seconds)),
            Some(FieldValue::Int64(micros)),
        ] => instant_micros(name, *seconds, *micros),
        [
            Some(FieldValue::Int64(seconds)),
            Some(FieldValue::Int32(micros)),
        ] => instant_micros(name, *seconds, i64::from(*micros)),
        _ => Err(type_mismatch(name, "micros_instant row", value)),
    }
}

pub(super) fn write_null(plan: &WriteOp, out: &mut Vec<u8>) -> Result<(), String> {
    if !plan.beam_nullable {
        return Err(format!("Field '{}' is not nullable", plan.name));
    }
    match plan.avro_null {
        AvroNull::None => Err(format!("Avro field '{}' is not nullable", plan.name)),
        AvroNull::NullFirst => {
            out.push(0x00);
            Ok(())
        }
        AvroNull::NullSecond => {
            out.push(0x02);
            Ok(())
        }
    }
}

pub(super) fn write_present_tag(avro_null: AvroNull, out: &mut Vec<u8>) {
    match avro_null {
        AvroNull::None => {}
        AvroNull::NullFirst => out.push(0x02),
        AvroNull::NullSecond => out.push(0x00),
    }
}

/// Writes `value` in the Avro zig-zag base-128 varint encoding.
pub(super) fn write_zigzag(out: &mut Vec<u8>, value: i64) {
    let n = zigzag(value);
    if n < 0x80 {
        out.push(n as u8);
    } else {
        let (buf, len) = varint_bytes(n);
        out.extend_from_slice(&buf[..len]);
    }
}

/// Inserts `value` at `start` in the Avro zig-zag varint encoding.
pub(super) fn insert_zigzag(out: &mut Vec<u8>, start: usize, value: i64) {
    let (buf, len) = varint_bytes(zigzag(value));
    out.splice(start..start, buf[..len].iter().copied());
}

fn zigzag(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

fn varint_bytes(mut n: u64) -> ([u8; 10], usize) {
    let mut buf = [0u8; 10];
    let mut len = 0;
    while n >= 0x80 {
        buf[len] = (n as u8) | 0x80;
        n >>= 7;
        len += 1;
    }
    buf[len] = n as u8;
    (buf, len + 1)
}

pub(super) fn write_avro_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_zigzag(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

/// Converts the element count of an array or map block.
pub(super) fn avro_count(name: &str, count: usize) -> Result<i64, String> {
    i64::try_from(count).map_err(|_| format!("Field '{name}' element count {count} exceeds i64"))
}

fn write_enum(
    symbols: &HashMap<String, i32>,
    value: &str,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let index = symbols
        .get(value)
        .copied()
        .ok_or_else(|| format!("'{value}' is not a symbol of the enum"))?;
    write_zigzag(out, i64::from(index));
    Ok(())
}

fn date_days(name: &str, days: i64) -> Result<i32, String> {
    i32::try_from(days).map_err(|_| format!("Field '{name}' date {days} is outside i32 range"))
}

pub(super) fn instant_micros(name: &str, seconds: i64, micros: i64) -> Result<i64, String> {
    seconds
        .checked_mul(MICROS_PER_SECOND)
        .and_then(|s| s.checked_add(micros))
        .ok_or_else(|| format!("Field '{name}' timestamp {seconds}s + {micros}us is out of range"))
}

pub(super) fn type_mismatch(name: &str, expected: &str, actual: &dyn fmt::Debug) -> String {
    format!("Field '{name}': expected {expected}, got {actual:?}")
}
