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

//! Rows to JSON objects.

mod encoded;
mod format;
mod row;

use std::sync::Arc;

use beam::coders::RowWalk;
use beam::schema::{Row, RowElement, Schema};

use encoded::{JsonOp, JsonVisitor, WalkPlan, WriteError};
use row::{RowPlan, write_planned_row, write_row_direct};

/// Writes `row` as a JSON object into `buffer`, after clearing it.
pub fn write_json(row: &Row, buffer: &mut Vec<u8>) -> Result<(), String> {
    buffer.clear();
    let result = write_row_direct(row, buffer);
    if result.is_err() {
        buffer.clear();
    }
    result
}

/// Writes rows of one Beam [`Schema`] as JSON objects, with pre-rendered field name prefixes
/// and direct encoding from `beam:coder:row:v1` bytes without allocating a [`Row`].
pub struct JsonWriter {
    schema: Arc<Schema>,
    root: RowPlan,
    walk: RowWalk<JsonOp>,
}

impl JsonWriter {
    /// Builds a writer for `schema`.
    ///
    /// # Errors
    ///
    /// Fails if the compiled row walker cannot bind `schema`.
    pub fn new(schema: Arc<Schema>) -> Result<Self, String> {
        let root = RowPlan::compile(&schema)?;
        let ops = WalkPlan::compile_row(&schema, true, 0)?;
        let walk = RowWalk::compile(&schema, &ops).map_err(|e| e.to_string())?;
        Ok(Self { schema, root, walk })
    }

    /// Writes `element` (a decoded [`Row`] or encoded `beam:coder:row:v1` bytes) as a JSON
    /// object into `buffer`, after clearing it.
    pub fn write_row_element(
        &self,
        element: &RowElement,
        buffer: &mut Vec<u8>,
    ) -> Result<(), String> {
        match element {
            RowElement::Row(row) => self.write_row(row, buffer),
            RowElement::Encoded(bytes) => self.write_encoded(bytes, buffer),
        }
    }

    /// Writes `row` as a JSON object into `buffer`, after clearing it.
    pub fn write_row(&self, row: &Row, buffer: &mut Vec<u8>) -> Result<(), String> {
        if !Arc::ptr_eq(row.schema(), &self.schema) && row.schema().as_ref() != self.schema.as_ref()
        {
            return write_json(row, buffer);
        }
        buffer.clear();
        let result = write_planned_row(&self.root, row, buffer);
        if result.is_err() {
            buffer.clear();
        }
        result
    }

    /// Writes a `beam:coder:row:v1` encoded row directly as a JSON object into `buffer`,
    /// after clearing it.
    pub fn write_encoded(&self, mut bytes: &[u8], buffer: &mut Vec<u8>) -> Result<(), String> {
        buffer.clear();
        buffer.push(b'{');
        let mut visitor = JsonVisitor::new(buffer);
        let result = self.walk.walk(&mut bytes, &mut visitor);
        match result {
            Ok(()) => {
                buffer.push(b'}');
                Ok(())
            }
            Err(WriteError(message)) => {
                buffer.clear();
                Err(message)
            }
        }
    }
}

/// Pre-rendered JSON key prefix (`"name":` or `,"name":`) for a row field.
pub(super) fn field_prefix(name: &str, comma: bool) -> Result<Box<[u8]>, String> {
    let mut prefix = Vec::with_capacity(name.len() + 4);
    if comma {
        prefix.push(b',');
    }
    format::write_json_str(&mut prefix, name)?;
    prefix.push(b':');
    Ok(prefix.into_boxed_slice())
}
