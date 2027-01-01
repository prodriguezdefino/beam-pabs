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

//! Avro binary datums and Beam [`Row`]s, built on `arrow-avro` and `arrow_io`.
//!
//! Connectors that read or write record-level Avro datums use this module. [`DatumDecoder`]
//! decodes batches of [`Frame`]s into rows, and [`DatumEncoder`] encodes rows into plain
//! datums or Confluent frames.
//!
//! [`Row`]: beam::schema::Row

mod decode;
mod encode;

use std::collections::HashMap;
use std::sync::Arc;

use arrow_avro::schema::AvroSchema;
use beam::schema::Schema;

use decode::build_decoder;
use encode::build_encoder;

pub use decode::DatumDecoder;
pub use encode::DatumEncoder;

/// First byte of a frame in the Confluent wire format, before the 4-byte schema ID.
pub const CONFLUENT_MAGIC: u8 = 0;

/// Schema ID assigned to plain datums when framed for `arrow-avro`.
pub const PLAIN_ID: u32 = 0;

/// Maximum rows decoded per Arrow batch.
pub const BATCH_ROWS: usize = 1024;

/// Wire framing of an encoded Avro datum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireFormat {
    /// The Avro binary datum alone.
    Plain,
    /// Byte `0`, the big-endian 4-byte schema ID, then the Avro binary datum.
    Confluent(u32),
}

/// Returns the Beam [`Schema`] for the Avro record schema JSON `avro_schema`.
///
/// # Errors
///
/// Fails if `avro_schema` is not a valid Avro record schema or does not map to a Beam schema.
pub fn beam_schema(avro_schema: &str) -> Result<Arc<Schema>, String> {
    let schema: Arc<str> = avro_schema.into();
    let decoder = build_decoder(&schema, &HashMap::from([(PLAIN_ID, Arc::clone(&schema))]))?;
    beam_io_arrow::arrow_to_beam_schema(&decoder.schema())
        .map(Arc::new)
        .map_err(|e| format!("The Avro schema has no Beam schema: {e}"))
}

/// Returns the Avro record schema JSON derived from `row_schema`.
///
/// # Errors
///
/// Fails if `row_schema` cannot map to an Arrow and Avro schema.
pub fn avro_schema(row_schema: &Schema) -> Result<String, String> {
    let arrow_schema =
        beam_io_arrow::beam_to_arrow_schema(row_schema).map_err(|e| e.to_string())?;
    AvroSchema::try_from(&arrow_schema)
        .map(|schema| schema.json_string)
        .map_err(|e| format!("The rows have no Avro schema: {e}"))
}

/// Checks that `schema` has the field names of `expected`, in order.
///
/// # Errors
///
/// Fails when the field names or order differ.
pub fn check_fields(expected: &Schema, schema: &Schema) -> Result<(), String> {
    let names = schema.fields().iter().map(|f| f.name.as_str());
    if names.eq(expected.fields().iter().map(|f| f.name.as_str())) {
        Ok(())
    } else {
        Err(format!(
            "The rows have the fields {:?}, but the Avro schema has {:?}",
            schema.fields().iter().map(|f| &f.name).collect::<Vec<_>>(),
            expected
                .fields()
                .iter()
                .map(|f| &f.name)
                .collect::<Vec<_>>(),
        ))
    }
}

/// Checks that `writer_schema` with ID `id` resolves to `read_schema`.
///
/// # Errors
///
/// Fails when `writer_schema` is invalid or does not resolve to `read_schema`.
pub fn check_writer_schema(
    read_schema: &Arc<str>,
    id: u32,
    writer_schema: &Arc<str>,
) -> Result<(), String> {
    build_decoder(
        read_schema,
        &HashMap::from([(id, Arc::clone(writer_schema))]),
    )
    .map(|_| ())
    .map_err(|e| format!("The writer schema {id}: {e}"))
}

/// Checks that an encoder can be built for `avro_schema` and `format`.
///
/// # Errors
///
/// Fails when `avro_schema` cannot build an encoder.
pub fn check_encoder(avro_schema: &Arc<str>, format: WireFormat) -> Result<(), String> {
    build_encoder(avro_schema, format).map(|_| ())
}

/// One Avro datum and the ID of its writer schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    pub schema_id: u32,
    /// The Avro binary datum, with no header.
    pub datum: &'a [u8],
}

fn avro_error(e: impl std::fmt::Display) -> String {
    format!("Avro: {e}")
}
