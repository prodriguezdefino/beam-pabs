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

//! Conversion of JSON values to prost protobuf values.

use prost_types::value::Kind;
use prost_types::{ListValue, Struct, Value};
use serde_json::Value as JsonValue;

/// Converts a JSON object to a prost `Struct`, returning an empty `Struct` for other JSON types.
pub(crate) fn json_to_prost_struct(val: &JsonValue) -> Struct {
    match json_to_prost_value(val).kind {
        Some(Kind::StructValue(s)) => s,
        _ => Struct::default(),
    }
}

/// Converts a JSON value to a prost protobuf value.
///
/// Protobuf `Struct` stores numbers as `f64`. Callers that need exact integers must encode
/// them before calling this function.
pub(crate) fn json_to_prost_value(val: &JsonValue) -> Value {
    let kind = match val {
        JsonValue::Null => Kind::NullValue(0),
        JsonValue::Bool(b) => Kind::BoolValue(*b),
        JsonValue::Number(n) => n.as_f64().map_or(Kind::NullValue(0), Kind::NumberValue),
        JsonValue::String(s) => Kind::StringValue(s.clone()),
        JsonValue::Array(arr) => Kind::ListValue(ListValue {
            values: arr.iter().map(json_to_prost_value).collect(),
        }),
        JsonValue::Object(map) => Kind::StructValue(Struct {
            fields: map
                .iter()
                .map(|(k, v)| (k.clone(), json_to_prost_value(v)))
                .collect(),
        }),
    };
    Value { kind: Some(kind) }
}
