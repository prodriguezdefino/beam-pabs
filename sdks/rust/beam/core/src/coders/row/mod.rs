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

//! Standard Row coder (`beam:coder:row:v1`) for a Beam [`Row`] with its [`Schema`]. The wire
//! format has three parts, in this order:
//!
//! - The number of fields, as a `beam:coder:varint:v1`.
//! - The null bitmask: a packed byte array with a varint length prefix. A 1 bit means that
//!   the field at that position is null. If no field is null, the length is 0.
//! - The encodings of all non-null field values, one after the other.
//!
//! The bitmask and the values use the *encoding position* order (see [`encoding_order`]).
//! Two logical types do not encode as their representation type: see
//! [`encode_field_value`](encode::encode_field_value).

mod decode;
mod encode;
pub(crate) mod header;
mod plan;

pub(crate) use decode::decode_field_value;
pub(crate) use encode::encode_field_value;

use std::sync::Arc;

use crate::coders::URN_ROW;
use crate::coders::traits::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder,
};
use crate::schema::{Field, FieldValue, Row, Schema, SchemaError};
use header::{bit_is_null, read_row_header, write_row_header};

const OPTION_STATIC_ENCODING: &str = "beam:option:row:static_encoding";
const EMPTY_SCHEMA_WIRE_ID: &str = "00000000-0000-0000-0000-000000000000";

/// Coder for Beam [`Row`] instances.
#[derive(Clone, Debug, Default)]
pub struct RowCoder {
    schema: Option<Arc<Schema>>,
}

impl PartialEq for RowCoder {
    fn eq(&self, other: &Self) -> bool {
        match (&self.schema, &other.schema) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right) || left == right,
            (None, None) => true,
            _ => false,
        }
    }
}

impl RowCoder {
    /// Creates a row coder bound to `schema`.
    #[must_use]
    pub fn new(schema: Arc<Schema>) -> Self {
        Self {
            schema: Some(schema),
        }
    }

    /// Returns the schema attached to this coder, if any.
    #[must_use]
    pub fn schema(&self) -> Option<&Arc<Schema>> {
        self.schema.as_ref()
    }

    /// Encodes a row with the schema of the row.
    pub fn encode_row(row: &Row, output: &mut Vec<u8>) -> Result<(), CoderError> {
        let schema = row.schema();
        check_supported_schema(schema)?;
        let num_fields = schema.num_fields();
        let order = encoding_order(schema)?;
        let field_at = |position: usize| order.as_ref().map_or(position, |o| o[position]);
        let values = row.values();

        write_row_header(
            num_fields,
            |position| values[field_at(position)].is_none(),
            output,
        );
        (0..num_fields)
            .map(field_at)
            .try_for_each(|index| match values[index].as_ref() {
                Some(field_val) => {
                    encode_field_value(field_val, &schema.fields()[index].field_type, output)
                }
                None if schema.fields()[index].field_type.nullable => Ok(()),
                None => Err(unexpected_null_field(&schema.fields()[index])),
            })
    }

    /// Decodes a row with `schema`. Returns an error if the field count does not match.
    pub fn decode_row(schema: &Arc<Schema>, input: &mut &[u8]) -> Result<Row, CoderError> {
        check_supported_schema(schema)?;
        let num_fields = schema.num_fields();
        let order = encoding_order(schema)?;
        let null_bits = read_row_header(num_fields, input)?;
        let field_at = |position: usize| order.as_ref().map_or(position, |o| o[position]);

        let mut values = vec![None; num_fields];
        (0..num_fields).try_for_each(|position| -> Result<(), CoderError> {
            let index = field_at(position);
            if !null_bits.is_empty() && bit_is_null(null_bits, position) {
                if !schema.fields()[index].field_type.nullable {
                    return Err(unexpected_null_field(&schema.fields()[index]));
                }
            } else {
                values[index] = Some(decode_field_value(
                    &schema.fields()[index].field_type,
                    input,
                )?);
            }
            Ok(())
        })?;

        Row::from_checked_values(Arc::clone(schema), values).map_err(CoderError::Schema)
    }
}

pub(super) fn check_supported_schema(schema: &Schema) -> Result<(), CoderError> {
    if schema.options.is_empty() {
        return Ok(());
    }
    check_supported_schema_options(schema)
}

fn check_supported_schema_options(schema: &Schema) -> Result<(), CoderError> {
    let has_static_encoding = schema.options.iter().any(|opt| {
        opt.name == OPTION_STATIC_ENCODING
            && matches!(opt.value.value(), Ok(Some(FieldValue::Boolean(true))))
    });
    if has_static_encoding {
        return Err(CoderError::Format(
            "Schema option 'beam:option:row:static_encoding' is not supported".into(),
        ));
    }
    Ok(())
}

pub(super) fn unexpected_null_field(field: &Field) -> CoderError {
    CoderError::Schema(SchemaError::UnexpectedNull {
        expected: format!("{} (field '{}')", field.field_type, field.name),
    })
}

/// Maps wire position to field index, or returns `Ok(None)` when wire order matches schema order.
///
/// A schema can set an `encoding_position` per field so fields can be reordered, renamed, or
/// appended without changing wire bytes. Both the null bitmask and the field values use this
/// order.
///
/// # Errors
///
/// Returns [`CoderError::Format`] when `encoding_positions_set` is true and the field positions
/// do not form a bijection over `0..schema.num_fields()`.
pub fn encoding_order(schema: &Schema) -> Result<Option<Vec<usize>>, CoderError> {
    if !schema.encoding_positions_set || is_identity_encoding_order(schema) {
        return Ok(None);
    }
    resolve_encoding_order(schema).map(Some)
}

fn is_identity_encoding_order(schema: &Schema) -> bool {
    schema.fields().iter().enumerate().all(|(index, field)| {
        i32::try_from(index).is_ok_and(|expected| field.encoding_position == Some(expected))
    })
}

fn resolve_encoding_order(schema: &Schema) -> Result<Vec<usize>, CoderError> {
    let num_fields = schema.num_fields();
    let mut order: Vec<Option<usize>> = vec![None; num_fields];
    for (index, field) in schema.fields().iter().enumerate() {
        let raw_pos = field.encoding_position.ok_or_else(|| {
            CoderError::Format(format!(
                "Schema sets encoding_positions_set but field '{}' has no encoding_position",
                field.name
            ))
        })?;
        let pos = usize::try_from(raw_pos)
            .ok()
            .filter(|&p| p < num_fields)
            .ok_or_else(|| {
                CoderError::Format(format!(
                    "Field '{}' has invalid encoding_position {raw_pos} for schema with {num_fields} fields",
                    field.name
                ))
            })?;
        if order[pos].replace(index).is_some() {
            return Err(CoderError::Format(format!(
                "Duplicate encoding_position {pos} in schema"
            )));
        }
    }
    order
        .into_iter()
        .collect::<Option<Vec<usize>>>()
        .ok_or_else(|| CoderError::Format("Incomplete encoding positions in schema".into()))
}

impl Coder<Row> for RowCoder {
    fn urn(&self) -> &'static str {
        URN_ROW
    }

    fn encode(
        &self,
        value: &Row,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        Self::encode_row(value, output)
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<Row, CoderError> {
        let schema = self.schema.as_ref().ok_or_else(|| {
            CoderError::Format("Cannot decode Row without an associated Schema in RowCoder".into())
        })?;
        Self::decode_row(schema, input)
    }
}

impl DefaultCoder for Row {
    type Coder = RowCoder;

    fn coder() -> Self::Coder {
        RowCoder::default()
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        RowCoder::encode_row(self, output)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        Self::decode_in_context(input, Context::Nested, &DecodeContext::default())
    }

    /// A row has the same bytes in each context.
    fn decode_in_context(
        input: &mut &[u8],
        _context: Context,
        decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        let schema = decode_cx.schema.ok_or_else(|| {
            CoderError::Format(
                "Row cannot be decoded without a Schema; use decode_in_context or RowCoder::new(schema)"
                    .into(),
            )
        })?;
        RowCoder::decode_row(schema, input)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_ROW, vec![])
    }

    fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
        let mut payload = self.schema().to_proto_bytes();
        if payload.is_empty() {
            // An anonymous 0-field schema encodes to 0 proto3 bytes, colliding with an
            // unparameterized URN_ROW coder. Attach a deterministic nil UUID on the wire.
            let mut wire_schema = (**self.schema()).clone();
            wire_schema.id = Some(EMPTY_SCHEMA_WIRE_ID.to_string());
            payload = wire_schema.to_proto_bytes();
        }
        registry.register_coder_with_payload(URN_ROW, vec![], payload)
    }
}
