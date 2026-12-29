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

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use super::{RowCoder, check_supported_schema};
use crate::coders::URN_ROW;
use crate::coders::traits::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, FieldMap,
};
use crate::schema::{
    BeamRow, Field, FieldType, FieldValue, Row, RowElement, Schema, SchemaError, TypeInfo,
};

/// Coder for a [`RowElement`] in standard Beam row format.
///
/// A row that ends its element (a whole element or the value of a pair) decodes into its raw
/// bytes with no [`Row`]. A row before trailing siblings decodes into a [`Row`], because only the
/// schema shows where it ends.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowElementCoder {
    coder: RowCoder,
}

impl RowElementCoder {
    /// Creates a row-element coder with `schema`.
    #[must_use]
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
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        match value {
            RowElement::Encoded(bytes) => {
                output.extend_from_slice(bytes);
                Ok(())
            }
            RowElement::Row(row) => self.coder.encode(row, output, Context::Nested),
        }
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<RowElement, CoderError> {
        let decode_cx = DecodeContext {
            schema: self.coder.schema(),
            row_plan: self.coder.plan(),
            ..DecodeContext::default()
        };
        RowElement::decode_in_context(input, context, &decode_cx)
    }
}

impl RowElement {
    /// Returns the row, decoding raw bytes with `schema` and rejecting trailing bytes.
    pub fn into_row(self, schema: &Arc<Schema>) -> Result<Row, CoderError> {
        match self {
            Self::Encoded(bytes) => Row::from_row_bytes(schema, &bytes),
            Self::Row(row) => Ok(row),
        }
    }
}

impl DefaultCoder for RowElement {
    type Coder = RowElementCoder;

    fn coder() -> Self::Coder {
        RowElementCoder::default()
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        match self {
            Self::Encoded(bytes) => {
                output.extend_from_slice(bytes);
                Ok(())
            }
            Self::Row(row) => RowCoder::encode_row(row, output),
        }
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        Self::decode_in_context(input, Context::Nested, &DecodeContext::default())
    }

    /// Keeps raw row bytes when this row ends the stream or standalone element; otherwise
    /// decodes into a [`Row`] using the schema to find where the row ends.
    fn decode_in_context(
        input: &mut &[u8],
        context: Context,
        decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        if context == Context::WholeStream || decode_cx.whole_element {
            Ok(Self::Encoded(std::mem::take(input).to_vec()))
        } else {
            Row::decode_in_context(input, context, decode_cx).map(Self::Row)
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

/// Coder for a struct that implements [`BeamRow`].
///
/// Reads and writes rows in the layout of a writer schema, which is the schema of `T` unless
/// [`Self::with_writer_schema`] sets another one.
pub struct RowStructCoder<T> {
    schema: Arc<Schema>,
    field_map: FieldMap,
    _marker: PhantomData<fn() -> T>,
}

// Bypasses a `T: Clone` bound because `PhantomData<fn() -> T>` holds no `T`.
impl<T> Clone for RowStructCoder<T> {
    fn clone(&self) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            field_map: self.field_map.clone(),
            _marker: PhantomData,
        }
    }
}

// Bypasses a `T: Debug` bound because `PhantomData<fn() -> T>` holds no `T`.
impl<T> fmt::Debug for RowStructCoder<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowStructCoder")
            .field("schema", &self.schema)
            .field("field_map", &self.field_map)
            .finish()
    }
}

impl<T: BeamRow> Default for RowStructCoder<T> {
    fn default() -> Self {
        Self {
            schema: T::beam_schema(),
            field_map: FieldMap::Same,
            _marker: PhantomData,
        }
    }
}

impl<T: BeamRow> RowStructCoder<T> {
    /// Creates a coder for rows in the layout of the schema of `T`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a coder for rows in the layout of `writer_schema`.
    ///
    /// Matches fields by name. On decode, skips writer fields absent from `T`. On encode, writes
    /// extra writer fields as null and omits nullable fields of `T` absent from `writer_schema`.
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
            _marker: PhantomData,
        })
    }
}

fn adapt_slot(value: Option<FieldValue>, field: &Field) -> Result<Option<FieldValue>, SchemaError> {
    match value {
        Some(v) => adapt_value_for_type(v, &field.field_type).map(Some),
        None if field.field_type.nullable => Ok(None),
        None => Err(SchemaError::UnexpectedNull {
            expected: format!("writer field '{}' of type {}", field.name, field.field_type),
        }),
    }
}

fn contains_row(ft: &FieldType) -> bool {
    match &ft.type_info {
        TypeInfo::Row(_) => true,
        TypeInfo::Array(e) | TypeInfo::Iterable(e) => contains_row(e),
        TypeInfo::Map(k, v) => contains_row(k) || contains_row(v),
        TypeInfo::Logical { representation, .. } => contains_row(representation),
        TypeInfo::Atomic(_) => false,
    }
}

fn adapt_row(source: Row, target: &Arc<Schema>) -> Result<Row, SchemaError> {
    if source.schema() == target {
        return Ok(source);
    }
    let src_schema = Arc::clone(source.schema());
    if let Some(missing) = src_schema
        .fields()
        .iter()
        .find(|f| !f.field_type.nullable && target.field_index(&f.name).is_none())
    {
        return Err(SchemaError::FieldNotFound(missing.name.clone()));
    }
    let mut src_vals = source.into_values();
    let adapted = target
        .fields()
        .iter()
        .map(|f| {
            let val = src_schema
                .field_index(&f.name)
                .and_then(|i| src_vals.get_mut(i).and_then(Option::take));
            adapt_slot(val, f)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Row::new(Arc::clone(target), adapted)
}

fn adapt_value_for_type(value: FieldValue, target: &FieldType) -> Result<FieldValue, SchemaError> {
    match (&target.type_info, value) {
        (TypeInfo::Logical { representation, .. }, other) => {
            adapt_value_for_type(other, representation)
        }
        (TypeInfo::Row(schema), FieldValue::Row(inner)) => {
            adapt_row(inner, schema).map(FieldValue::Row)
        }
        (TypeInfo::Array(e) | TypeInfo::Iterable(e), FieldValue::Array(items))
            if contains_row(e) =>
        {
            items
                .into_iter()
                .map(|item| item.map(|v| adapt_value_for_type(v, e)).transpose())
                .collect::<Result<_, _>>()
                .map(FieldValue::Array)
        }
        (TypeInfo::Map(k_ty, v_ty), FieldValue::Map(entries))
            if contains_row(k_ty) || contains_row(v_ty) =>
        {
            entries
                .into_iter()
                .map(|(k, v)| {
                    Ok((
                        adapt_value_for_type(k, k_ty)?,
                        v.map(|val| adapt_value_for_type(val, v_ty)).transpose()?,
                    ))
                })
                .collect::<Result<_, _>>()
                .map(FieldValue::Map)
        }
        (_, value) => Ok(value),
    }
}

impl<T: BeamRow + Send + Sync + 'static> Coder<T> for RowStructCoder<T> {
    fn urn(&self) -> &'static str {
        URN_ROW
    }

    fn encode(&self, value: &T, output: &mut Vec<u8>, _context: Context) -> Result<(), CoderError> {
        check_supported_schema(&self.schema)?;
        match &self.field_map {
            FieldMap::Same => value.encode_row_bytes(output),
            FieldMap::ByName(_) => {
                let row = adapt_row(value.to_row()?, &self.schema)?;
                RowCoder::encode_row(&row, output)
            }
        }
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<T, CoderError> {
        check_supported_schema(&self.schema)?;
        match &self.field_map {
            FieldMap::Same => T::decode_row_bytes(input),
            FieldMap::ByName(indices) => T::decode_row_bytes_mapped(&self.schema, indices, input),
        }
    }
}
