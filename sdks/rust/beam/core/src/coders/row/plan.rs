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

//! Field type wire resolution for [`RowCoder`](super::RowCoder).

use std::sync::Arc;

use crate::coders::traits::CoderError;
use crate::schema::{AtomicType, FieldType, Schema, TypeInfo, URN_DECIMAL, URN_MILLIS_INSTANT};

/// Wire shape of a row field after resolving non-special logical types.
pub(super) enum ResolvedType<'a> {
    Atomic(AtomicType),
    Decimal,
    MillisInstant,
    Iterable(&'a FieldType),
    Map(&'a FieldType, &'a FieldType),
    Row(&'a Arc<Schema>),
}

/// Resolves `field_type` to its wire shape, unwrapping logical types that encode as their
/// representation type. Returns the offending logical URN when a logical type uses a nullable
/// representation type.
pub(super) fn resolve_type(field_type: &FieldType) -> Result<ResolvedType<'_>, &str> {
    match &field_type.type_info {
        TypeInfo::Atomic(atomic) => Ok(ResolvedType::Atomic(*atomic)),
        TypeInfo::Array(elem) | TypeInfo::Iterable(elem) => Ok(ResolvedType::Iterable(elem)),
        TypeInfo::Map(key, value) => Ok(ResolvedType::Map(key, value)),
        TypeInfo::Row(schema) => Ok(ResolvedType::Row(schema)),
        TypeInfo::Logical {
            urn,
            representation,
            ..
        } => resolve_logical_type(urn, representation),
    }
}

fn resolve_logical_type<'a>(
    urn: &'a str,
    representation: &'a FieldType,
) -> Result<ResolvedType<'a>, &'a str> {
    if representation.nullable {
        return Err(urn);
    }
    match (urn, &representation.type_info) {
        (URN_DECIMAL, TypeInfo::Atomic(AtomicType::Bytes)) => Ok(ResolvedType::Decimal),
        (URN_MILLIS_INSTANT, TypeInfo::Atomic(AtomicType::Int64)) => {
            Ok(ResolvedType::MillisInstant)
        }
        _ => resolve_type(representation),
    }
}

pub(super) fn unsupported_nullable_logical(urn: &str) -> CoderError {
    CoderError::Format(format!(
        "Logical type '{urn}' with a nullable representation type is not supported"
    ))
}
