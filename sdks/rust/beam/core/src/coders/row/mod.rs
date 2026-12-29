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
mod element;
mod encode;
pub(crate) mod header;
mod plan;
mod skip;
pub(crate) mod walk;

pub(crate) use decode::decode_field_value;
pub use element::{RowElementCoder, RowStructCoder};
pub(crate) use encode::encode_field_value;
pub(crate) use plan::RowPlan;
pub use skip::skip_field_value;
pub(crate) use skip::{FieldWire, field_wire};
pub use walk::{RowOps, RowVisitor, RowWalk, WireValue};

use std::io::{self, Error as IoError, ErrorKind};
use std::sync::Arc;

use crate::coders::URN_ROW;
use crate::coders::traits::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder,
};
use crate::schema::{Field, FieldValue, Row, Schema, SchemaError};
use header::{bit_is_null, read_row_header, read_row_header_io, write_row_header};

const OPTION_STATIC_ENCODING: &str = "beam:option:row:static_encoding";
const EMPTY_SCHEMA_WIRE_ID: &str = "00000000-0000-0000-0000-000000000000";

/// Coder for Beam [`Row`] instances.
#[derive(Clone, Debug, Default)]
pub struct RowCoder {
    schema: Option<Arc<Schema>>,
    plan: Option<Arc<RowPlan>>,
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
    /// Creates a row coder that compiles and caches the wire plan for `schema`.
    #[must_use]
    pub fn new(schema: Arc<Schema>) -> Self {
        let plan = RowPlan::compile(Arc::clone(&schema)).ok().map(Arc::new);
        Self {
            schema: Some(schema),
            plan,
        }
    }

    /// Returns the schema attached to this coder, if any.
    #[must_use]
    pub fn schema(&self) -> Option<&Arc<Schema>> {
        self.schema.as_ref()
    }

    fn plan(&self) -> Option<&Arc<RowPlan>> {
        self.plan.as_ref()
    }

    /// Encodes a row with the schema of the row.
    pub fn encode_row(row: &Row, output: &mut Vec<u8>) -> Result<(), CoderError> {
        let schema = row.schema();
        check_supported_schema(schema)?;
        if !schema.encoding_positions_set {
            return encode_row_in_schema_order(schema.fields(), row.values(), output);
        }
        encode_row_reordered(schema, row.values(), output)
    }

    /// Decodes a row with `schema`. Returns an error if the field count does not match.
    pub fn decode_row(schema: &Arc<Schema>, input: &mut &[u8]) -> Result<Row, CoderError> {
        check_supported_schema(schema)?;
        if !schema.encoding_positions_set {
            return decode_row_in_schema_order(schema, input);
        }
        decode_row_reordered(schema, input)
    }

    /// Moves `input` past one row encoded with `schema`, with no [`Row`] and no copy of the
    /// field values. It allocates only for a schema with non-identity encoding positions.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::UnexpectedEof`] if the bytes stop before the end of the row, so a caller
    /// can wait for the next chunk. [`ErrorKind::InvalidData`] if the schema is unsupported, the
    /// field count or null bitmask is invalid, a non-nullable field is null, or a value is
    /// malformed.
    pub fn skip_row(schema: &Schema, input: &mut &[u8]) -> io::Result<()> {
        check_supported_schema_io(schema)?;
        if !schema.encoding_positions_set {
            return skip_row_in_schema_order(schema.fields(), input);
        }
        skip_row_reordered(schema, input)
    }
}

fn encode_row_in_schema_order(
    fields: &[Field],
    values: &[Option<FieldValue>],
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    write_row_header(
        fields.len(),
        |position| values.get(position).is_some_and(Option::is_none),
        output,
    );
    fields
        .iter()
        .zip(values)
        .try_for_each(|(field, value)| match value {
            Some(field_val) => encode_field_value(field_val, &field.field_type, output),
            None if field.field_type.nullable => Ok(()),
            None => Err(unexpected_null_field(field)),
        })
}

fn encode_row_reordered(
    schema: &Schema,
    values: &[Option<FieldValue>],
    output: &mut Vec<u8>,
) -> Result<(), CoderError> {
    let Some(order) = encoding_order(schema)? else {
        return encode_row_in_schema_order(schema.fields(), values, output);
    };
    let fields = schema.fields();
    write_row_header(
        order.len(),
        |position| values.get(order[position]).is_some_and(Option::is_none),
        output,
    );
    order.iter().try_for_each(|&index| {
        let field = &fields[index];
        match values[index].as_ref() {
            Some(field_val) => encode_field_value(field_val, &field.field_type, output),
            None if field.field_type.nullable => Ok(()),
            None => Err(unexpected_null_field(field)),
        }
    })
}

fn decode_row_in_schema_order(schema: &Arc<Schema>, input: &mut &[u8]) -> Result<Row, CoderError> {
    let fields = schema.fields();
    let null_bits = read_row_header(fields.len(), input)?;
    let mut values = Vec::with_capacity(fields.len());
    if null_bits.is_empty() {
        for field in fields {
            values.push(Some(decode_field_value(&field.field_type, input)?));
        }
    } else {
        for (position, field) in fields.iter().enumerate() {
            if bit_is_null(null_bits, position) {
                if field.field_type.nullable {
                    values.push(None);
                } else {
                    return Err(unexpected_null_field(field));
                }
            } else {
                values.push(Some(decode_field_value(&field.field_type, input)?));
            }
        }
    }
    Row::from_checked_values(Arc::clone(schema), values).map_err(CoderError::Schema)
}

fn decode_row_reordered(schema: &Arc<Schema>, input: &mut &[u8]) -> Result<Row, CoderError> {
    let Some(order) = encoding_order(schema)? else {
        return decode_row_in_schema_order(schema, input);
    };
    let fields = schema.fields();
    let null_bits = read_row_header(fields.len(), input)?;
    let mut values = vec![None; fields.len()];
    order
        .iter()
        .enumerate()
        .try_for_each(|(position, &index)| -> Result<(), CoderError> {
            let field = &fields[index];
            if !null_bits.is_empty() && bit_is_null(null_bits, position) {
                if !field.field_type.nullable {
                    return Err(unexpected_null_field(field));
                }
            } else {
                values[index] = Some(decode_field_value(&field.field_type, input)?);
            }
            Ok(())
        })?;
    Row::from_checked_values(Arc::clone(schema), values).map_err(CoderError::Schema)
}

fn skip_row_in_schema_order(fields: &[Field], input: &mut &[u8]) -> io::Result<()> {
    let null_bits = read_row_header_io(fields.len(), input)?;
    if null_bits.is_empty() {
        fields
            .iter()
            .try_for_each(|field| skip_field_value(&field.field_type, input))
    } else {
        fields.iter().enumerate().try_for_each(|(position, field)| {
            if bit_is_null(null_bits, position) {
                if !field.field_type.nullable {
                    return Err(unexpected_null_field_io(field));
                }
                Ok(())
            } else {
                skip_field_value(&field.field_type, input)
            }
        })
    }
}

fn skip_row_reordered(schema: &Schema, input: &mut &[u8]) -> io::Result<()> {
    let Some(order) = encoding_order(schema).map_err(into_io_error)? else {
        return skip_row_in_schema_order(schema.fields(), input);
    };
    let fields = schema.fields();
    let null_bits = read_row_header_io(fields.len(), input)?;
    order.iter().enumerate().try_for_each(|(position, &index)| {
        let field = &fields[index];
        if !null_bits.is_empty() && bit_is_null(null_bits, position) {
            if !field.field_type.nullable {
                return Err(unexpected_null_field_io(field));
            }
            Ok(())
        } else {
            skip_field_value(&field.field_type, input)
        }
    })
}

pub(crate) fn check_supported_schema(schema: &Schema) -> Result<(), CoderError> {
    if schema.options.is_empty() {
        return Ok(());
    }
    check_supported_schema_options(schema)
}

fn check_supported_schema_io(schema: &Schema) -> io::Result<()> {
    if schema.options.is_empty() {
        return Ok(());
    }
    check_supported_schema_options(schema).map_err(into_io_error)
}

fn unexpected_null_field_io(field: &Field) -> IoError {
    into_io_error(unexpected_null_field(field))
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

pub(crate) fn unexpected_null_field(field: &Field) -> CoderError {
    CoderError::Schema(SchemaError::UnexpectedNull {
        expected: format!("{} (field '{}')", field.field_type, field.name),
    })
}

/// Encodes `schema` as a `URN_ROW` payload, attaching a nil UUID when an empty anonymous schema
/// would otherwise serialize to empty bytes and collide with an unparameterized row coder.
pub(crate) fn row_schema_wire_payload(schema: &Schema) -> Vec<u8> {
    let payload = schema.to_proto_bytes();
    if !payload.is_empty() {
        return payload;
    }
    let mut wire_schema = schema.clone();
    wire_schema.id = Some(EMPTY_SCHEMA_WIRE_ID.to_string());
    wire_schema.to_proto_bytes()
}

/// Keeps the kind of an I/O error, so that a caller sees `UnexpectedEof`. Other errors are
/// `InvalidData`.
pub(crate) fn into_io_error(error: CoderError) -> IoError {
    match error {
        CoderError::Io(error) => error,
        error @ (CoderError::Utf8(_)
        | CoderError::Schema(_)
        | CoderError::Format(_)
        | CoderError::StateStream(_)) => IoError::new(ErrorKind::InvalidData, error),
    }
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
        match &self.plan {
            Some(plan) => plan.encode_row(value, output),
            None => Self::encode_row(value, output),
        }
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<Row, CoderError> {
        if let Some(plan) = &self.plan {
            return plan.decode_row(input);
        }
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
        if let Some(plan) = decode_cx
            .row_plan
            .filter(|plan| Arc::ptr_eq(plan.schema(), schema))
        {
            return plan.decode_row(input);
        }
        RowCoder::decode_row(schema, input)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_ROW, vec![])
    }

    fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
        registry.register_coder_with_payload(
            URN_ROW,
            vec![],
            row_schema_wire_payload(self.schema()),
        )
    }
}
