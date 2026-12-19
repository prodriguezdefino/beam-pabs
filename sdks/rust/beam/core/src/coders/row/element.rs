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

//! Row coders for [`RowElement`] and for structs that implement
//! [`BeamRow`](crate::schema::BeamRow).

use std::io::Write;
use std::sync::Arc;

use super::RowCoder;
use crate::coders::URN_ROW;
use crate::coders::traits::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, FieldMap,
};
use crate::schema::{BeamRow, Row, RowElement, Schema, SchemaError};

/// Coder for a [`RowElement`]: the standard Beam row coder. A row that ends its element (a
/// whole element, or the value of a pair) decodes into its bytes, with no [`Row`]. A row
/// before other bytes decodes into a [`Row`], because only the schema tells where it ends.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowElementCoder {
    coder: RowCoder,
}

impl RowElementCoder {
    pub fn new(schema: Arc<Schema>) -> Self {
        Self {
            coder: RowCoder::new(schema),
        }
    }
}

impl Coder<RowElement> for RowElementCoder {
    fn urn(&self) -> &'static str {
        URN_ROW
    }

    fn encode(
        &self,
        value: &RowElement,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        match value {
            RowElement::Encoded(bytes) => {
                writer.extend_from_slice(bytes);
                Ok(())
            }
            RowElement::Row(row) => self.coder.encode(row, writer, Context::Nested),
        }
    }

    fn decode(&self, reader: &mut &[u8], context: Context) -> Result<RowElement, CoderError> {
        let decode_cx = DecodeContext {
            schema: self.coder.schema(),
            row_plan: self.coder.plan(),
            ..DecodeContext::default()
        };
        RowElement::decode_in_context(reader, context, &decode_cx)
    }
}

impl RowElement {
    /// Returns the row. Decodes the bytes with `schema` if the element holds bytes.
    pub fn into_row(self, schema: &Arc<Schema>) -> Result<Row, CoderError> {
        match self {
            Self::Encoded(bytes) => RowCoder::decode_row(schema, &mut bytes.as_slice()),
            Self::Row(row) => Ok(row),
        }
    }
}

impl DefaultCoder for RowElement {
    type Coder = RowElementCoder;

    fn coder() -> Self::Coder {
        RowElementCoder::default()
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        match self {
            Self::Encoded(bytes) => Ok(writer.write_all(bytes)?),
            Self::Row(row) => RowCoder::encode_row(row, writer),
        }
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        Self::decode_in_context(reader, Context::Nested, &DecodeContext::default())
    }

    /// Keeps raw row bytes when this row ends the stream or standalone element; otherwise
    /// decodes into a [`Row`] using the schema to find where the row ends.
    fn decode_in_context(
        reader: &mut &[u8],
        context: Context,
        decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        if context == Context::WholeStream || decode_cx.whole_element {
            Ok(Self::Encoded(std::mem::take(reader).to_vec()))
        } else {
            Row::decode_in_context(reader, context, decode_cx).map(Self::Row)
        }
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        Row::register_coder(registry)
    }

    fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
        match self {
            Self::Row(row) => row.register_value_coder(registry),
            Self::Encoded(_) => Self::register_coder(registry),
        }
    }
}

/// Coder for a struct that implements [`BeamRow`]. It reads and writes rows in the layout of
/// a writer schema, which is the schema of `T` unless [`Self::with_writer_schema`] sets
/// another one.
#[derive(Clone, Debug)]
pub struct RowStructCoder<T> {
    schema: Arc<Schema>,
    field_map: FieldMap,
    _marker: std::marker::PhantomData<fn() -> T>,
}

impl<T: BeamRow> Default for RowStructCoder<T> {
    fn default() -> Self {
        Self {
            schema: T::beam_schema(),
            field_map: FieldMap::Same,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<T: BeamRow> RowStructCoder<T> {
    /// Creates a coder for rows in the layout of the schema of `T`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a coder for rows in the layout of `writer_schema`. Fields are matched by name.
    /// The coder skips writer fields that `T` does not have on decode, and writes them as null
    /// on encode.
    ///
    /// # Errors
    ///
    /// [`SchemaError::FieldNotFound`] if `writer_schema` has no field for a required field
    /// of `T`.
    pub fn with_writer_schema(writer_schema: Arc<Schema>) -> Result<Self, SchemaError> {
        let field_map = T::field_map(&writer_schema)?;
        Ok(Self {
            schema: writer_schema,
            field_map,
            _marker: std::marker::PhantomData,
        })
    }

    /// Moves the values of `row`, which has the schema of `T`, to the writer field positions.
    fn writer_row(&self, row: Row, indices: &[Option<usize>]) -> Result<Row, SchemaError> {
        let slots = vec![None; self.schema.num_fields()];
        let values =
            row.into_values()
                .into_iter()
                .zip(indices)
                .fold(slots, |mut slots, (value, index)| {
                    if let Some(index) = index {
                        slots[*index] = value;
                    }
                    slots
                });
        let missing = values
            .iter()
            .zip(&self.schema.fields)
            .find(|(value, field)| value.is_none() && !field.field_type.nullable);
        if let Some((_, field)) = missing {
            return Err(SchemaError::UnexpectedNull {
                expected: format!("writer field '{}' of type {}", field.name, field.field_type),
            });
        }
        Row::new(Arc::clone(&self.schema), values)
    }
}

impl<T: BeamRow + Send + Sync + 'static> Coder<T> for RowStructCoder<T> {
    fn urn(&self) -> &'static str {
        URN_ROW
    }

    fn encode(&self, value: &T, writer: &mut Vec<u8>, _context: Context) -> Result<(), CoderError> {
        match &self.field_map {
            FieldMap::Same => value.encode_row_bytes(writer),
            FieldMap::ByName(indices) => {
                let row = self.writer_row(value.to_row()?, indices)?;
                RowCoder::encode_row(&row, writer)
            }
        }
    }

    fn decode(&self, reader: &mut &[u8], _context: Context) -> Result<T, CoderError> {
        match &self.field_map {
            FieldMap::Same => T::decode_row_bytes(reader),
            FieldMap::ByName(indices) => T::decode_row_bytes_mapped(&self.schema, indices, reader),
        }
    }
}
