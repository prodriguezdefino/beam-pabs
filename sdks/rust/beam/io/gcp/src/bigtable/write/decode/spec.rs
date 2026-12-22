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

//! Validation of the decoded mutation fields and conversion into a proto [`Mutation`].

use std::borrow::Cow;

use bytes::Bytes;

use crate::bigtable::proto::{Mutation, TimestampRange, mutate_rows_request::Entry, mutation};
use crate::bigtable::{
    MUTATION_DELETE_FROM_COLUMN, MUTATION_DELETE_FROM_FAMILY, MUTATION_DELETE_FROM_ROW,
    MUTATION_SET_CELL,
};

/// The fields of one mutation, before the checks of its `kind`.
#[derive(Default)]
pub(super) struct MutationSpec<'a> {
    pub(super) kind: Cow<'a, str>,
    pub(super) family: Option<String>,
    pub(super) qualifier: Option<Bytes>,
    pub(super) value: Option<Bytes>,
    pub(super) timestamp_micros: Option<i64>,
    pub(super) start_timestamp_micros: Option<i64>,
    pub(super) end_timestamp_micros: Option<i64>,
}

pub(super) fn validate_row_key(row_key: &[u8]) -> Result<(), String> {
    if row_key.is_empty() {
        return Err("Bigtable mutation 'key' must not be empty".to_string());
    }
    Ok(())
}

/// Validates the required fields of a mutation without taking ownership of its values.
pub(super) fn validate_mutation_fields(
    kind: &str,
    family: Option<&str>,
    has_qualifier: bool,
    has_value: bool,
) -> Result<(), String> {
    let require_family = |op: &str| {
        let fam = family.ok_or_else(|| format!("{op} requires 'family_name'"))?;
        if fam.is_empty() {
            return Err(format!("{op} 'family_name' must not be empty"));
        }
        Ok(())
    };
    match kind {
        MUTATION_SET_CELL => {
            require_family(MUTATION_SET_CELL)?;
            if !has_qualifier {
                return Err("SetCell requires 'column_qualifier'".to_string());
            }
            if !has_value {
                return Err("SetCell requires 'value'".to_string());
            }
            Ok(())
        }
        MUTATION_DELETE_FROM_COLUMN => {
            require_family(MUTATION_DELETE_FROM_COLUMN)?;
            if !has_qualifier {
                return Err("DeleteFromColumn requires 'column_qualifier'".to_string());
            }
            Ok(())
        }
        MUTATION_DELETE_FROM_FAMILY => require_family(MUTATION_DELETE_FROM_FAMILY),
        MUTATION_DELETE_FROM_ROW => Ok(()),
        other => Err(format!(
            "Unknown Bigtable mutation type '{other}': expected SetCell, DeleteFromColumn, DeleteFromFamily, or DeleteFromRow"
        )),
    }
}

pub(super) fn build_single_entry(row_key: Bytes, spec: MutationSpec<'_>) -> Result<Entry, String> {
    validate_row_key(&row_key)?;
    let mutation = build_proto_mutation(spec)?;
    Ok(Entry {
        row_key,
        mutations: vec![mutation],
        idempotency: None,
    })
}

pub(super) fn build_proto_mutation(spec: MutationSpec<'_>) -> Result<Mutation, String> {
    validate_mutation_fields(
        spec.kind.as_ref(),
        spec.family.as_deref(),
        spec.qualifier.is_some(),
        spec.value.is_some(),
    )?;
    Ok(build_validated_mutation(spec))
}

/// Converts a [`MutationSpec`] whose fields have already passed [`validate_mutation_fields`].
pub(super) fn build_validated_mutation(spec: MutationSpec<'_>) -> Mutation {
    let inner = match spec.kind.as_ref() {
        MUTATION_SET_CELL => mutation::Mutation::SetCell(mutation::SetCell {
            family_name: spec.family.unwrap_or_default(),
            column_qualifier: spec.qualifier.unwrap_or_default(),
            timestamp_micros: spec.timestamp_micros.unwrap_or(-1),
            value: spec.value.unwrap_or_default(),
        }),
        MUTATION_DELETE_FROM_COLUMN => {
            let time_range = match (spec.start_timestamp_micros, spec.end_timestamp_micros) {
                (None, None) => None,
                (start, end) => Some(TimestampRange {
                    start_timestamp_micros: start.unwrap_or(0),
                    end_timestamp_micros: end.unwrap_or(0),
                }),
            };
            mutation::Mutation::DeleteFromColumn(mutation::DeleteFromColumn {
                family_name: spec.family.unwrap_or_default(),
                column_qualifier: spec.qualifier.unwrap_or_default(),
                time_range,
            })
        }
        MUTATION_DELETE_FROM_FAMILY => {
            mutation::Mutation::DeleteFromFamily(mutation::DeleteFromFamily {
                family_name: spec.family.unwrap_or_default(),
            })
        }
        _ => mutation::Mutation::DeleteFromRow(mutation::DeleteFromRow {}),
    };
    Mutation {
        mutation: Some(inner),
        timestamp_origin: mutation::TimestampOrigin::Unspecified.into(),
    }
}
