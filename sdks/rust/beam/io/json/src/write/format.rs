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

//! Primitive and logical JSON byte-formatting helpers.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use beam::coders::{VarIntCoder, WireValue};
use beam::schema::FieldValue;
use serde::Serialize;

fn write_number<T: Serialize>(out: &mut Vec<u8>, value: &T) -> Result<(), String> {
    serde_json::to_writer(out, value).map_err(|e| e.to_string())
}

pub(super) fn write_json_str(out: &mut Vec<u8>, s: &str) -> Result<(), String> {
    serde_json::to_writer(out, s).map_err(|e| e.to_string())
}

fn write_quoted_i64(out: &mut Vec<u8>, n: i64) -> Result<(), String> {
    out.push(b'"');
    write_number(out, &n)?;
    out.push(b'"');
    Ok(())
}

fn write_finite(out: &mut Vec<u8>, n: f64) -> Result<(), String> {
    if n.is_finite() {
        serde_json::to_writer(out, &n).map_err(|e| e.to_string())
    } else {
        Err(format!("{n} has no JSON number"))
    }
}

fn write_base64(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), String> {
    out.push(b'"');
    let start = out.len();
    let encoded_len = base64::encoded_len(bytes.len(), true)
        .ok_or_else(|| "base64 output length overflow".to_string())?;
    out.resize(start + encoded_len, 0);
    let written = BASE64
        .encode_slice(bytes, &mut out[start..])
        .map_err(|e| e.to_string())?;
    out.truncate(start + written);
    out.push(b'"');
    Ok(())
}

fn write_decimal(out: &mut Vec<u8>, scale: i64, unscaled: &[u8]) -> Result<(), String> {
    let len = i64::try_from(unscaled.len())
        .map_err(|_| "decimal byte length exceeds i64::MAX".to_string())?;
    let mut payload = Vec::with_capacity(unscaled.len() + 20);
    VarIntCoder::encode_varint_to_vec(scale, &mut payload);
    VarIntCoder::encode_varint_to_vec(len, &mut payload);
    payload.extend_from_slice(unscaled);
    write_base64(out, &payload)
}

pub(super) fn write_scalar_wire(out: &mut Vec<u8>, value: WireValue<'_>) -> Result<(), String> {
    match value {
        WireValue::Boolean(b) => {
            out.extend_from_slice(if b { b"true" } else { b"false" });
            Ok(())
        }
        WireValue::Byte(n) => write_number(out, &n),
        WireValue::Int16(n) => write_number(out, &n),
        WireValue::Int32(n) => write_number(out, &n),
        WireValue::Int64(n) => write_number(out, &n),
        WireValue::Float(n) => write_finite(out, f64::from(n)),
        WireValue::Double(n) => write_finite(out, n),
        WireValue::String(s) => write_json_str(out, s),
        WireValue::Bytes(bytes) => write_base64(out, bytes),
        WireValue::Decimal { scale, unscaled } => write_decimal(out, scale, unscaled),
    }
}

pub(super) fn write_map_key_wire(out: &mut Vec<u8>, value: WireValue<'_>) -> Result<(), String> {
    match value {
        WireValue::String(s) => write_json_str(out, s),
        WireValue::Byte(n) => write_quoted_i64(out, i64::from(n)),
        WireValue::Int16(n) => write_quoted_i64(out, i64::from(n)),
        WireValue::Int32(n) => write_quoted_i64(out, i64::from(n)),
        WireValue::Int64(n) => write_quoted_i64(out, n),
        WireValue::Bytes(bytes) => write_base64(out, bytes),
        WireValue::Decimal { scale, unscaled } => write_decimal(out, scale, unscaled),
        WireValue::Boolean(_) | WireValue::Float(_) | WireValue::Double(_) => {
            Err("key must be a string".to_string())
        }
    }
}

/// Writes a scalar [`FieldValue`] directly to JSON bytes, returning `None` for compound values.
pub(super) fn write_scalar_value(
    out: &mut Vec<u8>,
    value: &FieldValue,
) -> Option<Result<(), String>> {
    let wire = match value {
        FieldValue::Boolean(b) => WireValue::Boolean(*b),
        FieldValue::Byte(n) => WireValue::Byte(*n),
        FieldValue::Int16(n) => WireValue::Int16(*n),
        FieldValue::Int32(n) => WireValue::Int32(*n),
        FieldValue::Int64(n) => WireValue::Int64(*n),
        FieldValue::Float(n) => WireValue::Float(*n),
        FieldValue::Double(n) => WireValue::Double(*n),
        FieldValue::String(s) => WireValue::String(s),
        FieldValue::Bytes(bytes) => WireValue::Bytes(bytes),
        FieldValue::Array(_) | FieldValue::Map(_) | FieldValue::Row(_) => return None,
    };
    Some(write_scalar_wire(out, wire))
}

/// Writes a [`FieldValue`] map key as a JSON string key.
pub(super) fn write_map_key_value(out: &mut Vec<u8>, key: &FieldValue) -> Result<(), String> {
    let wire = match key {
        FieldValue::String(s) => WireValue::String(s),
        FieldValue::Byte(n) => WireValue::Byte(*n),
        FieldValue::Int16(n) => WireValue::Int16(*n),
        FieldValue::Int32(n) => WireValue::Int32(*n),
        FieldValue::Int64(n) => WireValue::Int64(*n),
        FieldValue::Bytes(bytes) => WireValue::Bytes(bytes),
        FieldValue::Boolean(_)
        | FieldValue::Float(_)
        | FieldValue::Double(_)
        | FieldValue::Array(_)
        | FieldValue::Map(_)
        | FieldValue::Row(_) => return Err("key must be a string".to_string()),
    };
    write_map_key_wire(out, wire)
}
