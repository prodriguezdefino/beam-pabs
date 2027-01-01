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

//! Column-wise conversion between Beam [`Row`](beam::schema::Row)s and Arrow
//! [`RecordBatch`](arrow_array::RecordBatch)es.
//!
//! Rows to batch and encoded rows to batch fill the same Arrow builders, one value at a time,
//! with lists, maps and structs as child builders. The first reads the values of Beam rows,
//! the second reads the row coder bytes and builds no Beam row.
//!
//! Batch to rows follows the requested Beam schema, such as that of a `#[derive(BeamRow)]`
//! struct, and accepts Arrow types that convert losslessly: any integer width (range
//! checked), `Float32` for `DOUBLE`, large/view strings, binaries and lists, dictionary
//! columns, any timestamp unit and `Date64`. Columns and struct children match **by name**.

mod adapters;
mod columns;
mod from_arrow;
mod from_encoded;
mod projection;
mod readers;
mod to_arrow;
mod to_encoded;

use beam::internals::encoding_order;
use beam::schema::Schema;

use crate::error::{ArrowBridgeError, Result};

pub use from_arrow::{array_to_values, record_batch_to_beam_rows, record_batch_to_rows};
pub(crate) use from_arrow::{for_each_beam_row, for_each_row};
pub use from_encoded::{
    RowBatchBuilder, encoded_rows_to_projected_batch, encoded_rows_to_record_batch,
};
pub use projection::{FieldSelection, Projection};
pub use to_arrow::{beam_rows_to_record_batch, rows_to_projected_batch, rows_to_record_batch};
pub use to_encoded::record_batch_to_encoded_rows;
pub(crate) use to_encoded::{emit_encoded_batch, for_each_encoded_row};

const MICROS_PER_SECOND: i64 = 1_000_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const NANOS_PER_DAY: i128 = 86_400_000_000_000;

fn out_of_range(
    name: &str,
    value: &(impl std::fmt::Display + ?Sized),
    target: &str,
) -> ArrowBridgeError {
    ArrowBridgeError::OutOfRange {
        field: name.to_string(),
        value: value.to_string(),
        target: target.to_string(),
    }
}

fn checked_order(field: &str, schema: &Schema) -> Result<Option<Vec<usize>>> {
    encoding_order(schema).map_err(|err| ArrowBridgeError::InvalidEncoding {
        field: field.to_string(),
        detail: err.to_string(),
    })
}
