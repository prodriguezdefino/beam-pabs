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

//! Failure schemas and rows of static and routed writes.

use std::sync::Arc;

use crate::schema::{Field, FieldType, FieldValue, Row, Schema};

/// `{failed_row, error_message}`: the failure schema of a static write.
#[expect(
    clippy::expect_used,
    clippy::missing_panics_doc,
    reason = "static failure schema has distinct field names"
)]
pub fn failure_schema(failed_type: FieldType) -> Schema {
    Schema::new(vec![
        Field::new("failed_row", failed_type),
        Field::new("error_message", FieldType::string()),
    ])
    .expect("static failure schema has unique field names")
}

/// `{failed_row: ROW<input_schema>, error_message: STRING}`: the dead-letter schema for a
/// row write.
pub fn failed_row_schema(input_schema: &Schema) -> Schema {
    failure_schema(FieldType::row(input_schema.clone()))
}

/// `{failed_row, error_message, destination}`: the failure schema of a routed write.
#[expect(
    clippy::expect_used,
    clippy::missing_panics_doc,
    reason = "static routed failure schema has distinct field names"
)]
pub fn routed_failure_schema(failed_type: FieldType) -> Schema {
    Schema::new(vec![
        Field::new("failed_row", failed_type),
        Field::new("error_message", FieldType::string()),
        Field::new("destination", FieldType::string()),
    ])
    .expect("static routed failure schema has unique field names")
}

/// Builds one row of [`routed_failure_schema`].
pub fn routed_failure_row(
    routed_schema: &Arc<Schema>,
    failed_value: FieldValue,
    error_message: impl Into<String>,
    destination: impl Into<String>,
) -> crate::Result<Row> {
    Ok(Row::new(
        Arc::clone(routed_schema),
        vec![
            Some(failed_value),
            Some(FieldValue::String(error_message.into())),
            Some(FieldValue::String(destination.into())),
        ],
    )?)
}

/// Adds `destination` to `failure`, a row of [`failure_schema`].
pub fn with_destination(
    routed_schema: &Arc<Schema>,
    failure: Row,
    destination: &str,
) -> crate::Result<Row> {
    let mut values = failure.into_values();
    values.push(Some(FieldValue::String(destination.to_string())));
    Ok(Row::new(Arc::clone(routed_schema), values)?)
}
