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

//! Type-driven conversion between Rust types and Beam schema values.
//!
//! All elements of a `PCollection` share one schema, so the schema depends on the Rust type
//! only: [`BeamField::beam_field_type`] and [`BeamRow::beam_schema`] take no `self`.
//!
//! # Unmapped types
//!
//! Beam has no unsigned types and no integer wider than 64 bits. `u16` and `u32` widen losslessly
//! into `INT32` and `INT64`, while `u8`, `u64`, `i128`, `u128`, `usize`, and `isize` have no
//! [`BeamField`] implementation: their use is a compile error, not a truncation. So a bare
//! `Vec<u8>` does not compile, and coherence does not let it override the blanket `Vec<T>`
//! implementation. Select the type explicitly:
//!
//! | Intent | Write |
//! |---|---|
//! | `BYTES` | [`bytes::Bytes`], or `Vec<u8>` with `#[beam(bytes)]` |
//! | `ARRAY<BYTE>` | `Vec<i8>` |

use std::sync::Arc;

#[doc(hidden)]
pub mod derive_support;
mod fields;

use super::error::SchemaError;
use super::row::{FieldValue, Row};
use super::types::{AtomicType, FieldType, Schema, TypeInfo};
use crate::coders::row::{check_supported_schema, decode_field_value, encode_field_value};
use crate::coders::{CoderError, Context, FieldMap, RowCoder};

/// Marker for types that are not already nullable.
///
/// Beam nullability is a flag on [`FieldType`], so `Option<Option<T>>` would collapse to one
/// level; the `Option<T>` implementation requires this marker to make that a compile error.
/// Mapped types and `#[derive(BeamRow)]` implement it. Do not implement it by hand.
///
/// A map key also requires the marker, because a Beam map key cannot be null:
///
/// ```compile_fail
/// # use beam_core as beam;
/// use std::collections::HashMap;
///
/// use beam::schema::BeamField;
///
/// <HashMap<Option<String>, i64> as BeamField>::beam_field_type();
/// ```
///
/// With a key that is not an `Option`, the map compiles:
///
/// ```
/// # use beam_core as beam;
/// use std::collections::{BTreeMap, HashMap};
///
/// use beam::schema::BeamField;
///
/// <HashMap<String, Option<i64>> as BeamField>::beam_field_type();
/// <BTreeMap<i32, Vec<String>> as BeamField>::beam_field_type();
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is nullable and cannot be nested in `Option` or used as a Beam map key",
    label = "`{Self}` is already nullable",
    note = "Beam stores nullability on the field; remove the outer `Option` or use a non-null key type"
)]
pub trait NotNullable {}

/// Rust type with a statically known Beam field type.
///
/// Values convert to `Option<FieldValue>` because Beam stores nullability in the enclosing slot
/// (see [`Row::values`], [`FieldValue::Array`], [`FieldValue::Map`]), so `Option<T>` uses this
/// trait.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not map to a Beam schema field type",
    label = "`BeamField` is not implemented for `{Self}`",
    note = "derive `BeamRow` or `BeamEnum`; use `bytes::Bytes` or `#[beam(bytes)]` for `Vec<u8>`, and signed integers for numeric fields"
)]
pub trait BeamField: Sized {
    /// True when this Rust type encodes a nullable schema field (`Option<T>`).
    const NULLABLE: bool = false;

    /// Returns the Beam field type for this Rust type.
    fn beam_field_type() -> FieldType;

    /// Converts this value into a Beam [`FieldValue`], or `None` when null.
    ///
    /// Implementations must return values matching [`beam_field_type`](Self::beam_field_type).
    fn to_field_value(&self) -> Result<Option<FieldValue>, SchemaError>;

    /// Converts an optional Beam [`FieldValue`] into `Self`.
    fn from_field_value(value: Option<&FieldValue>) -> Result<Self, SchemaError>;

    /// Returns true when this value is null (`Option::None`).
    fn is_null(&self) -> bool {
        false
    }

    /// Reconstructs a null field value (`None` for `Option<T>`, error otherwise).
    fn decode_null() -> Result<Self, CoderError> {
        Self::from_field_value(None).map_err(CoderError::Schema)
    }

    /// Writes a non-null field payload in `beam:coder:row:v1` format.
    fn encode_field(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        let field_type = Self::beam_field_type();
        let value = self.to_field_value()?.ok_or_else(|| {
            CoderError::Schema(SchemaError::UnexpectedNull {
                expected: field_type.to_string(),
            })
        })?;
        encode_field_value(&value, &field_type, output)
    }

    /// Reads a non-null field payload in `beam:coder:row:v1` format.
    fn decode_field(input: &mut &[u8]) -> Result<Self, CoderError> {
        let field_type = Self::beam_field_type();
        let value = decode_field_value(&field_type, input)?;
        Self::from_field_value(Some(&value)).map_err(CoderError::Schema)
    }

    /// Reads a non-null field payload encoded with `field_type`.
    fn decode_field_with_type(
        field_type: &FieldType,
        input: &mut &[u8],
    ) -> Result<Self, CoderError> {
        if Self::matches_type_info(&field_type.type_info) {
            Self::decode_field(input)
        } else {
            let value = decode_field_value(field_type, input)?;
            Self::from_field_value(Some(&value)).map_err(CoderError::Schema)
        }
    }

    /// Returns true when `type_info` has the wire layout of `Self` ignoring nullability.
    fn matches_type_info(type_info: &TypeInfo) -> bool {
        *type_info == Self::beam_field_type().type_info
    }

    /// Returns true when `field_type` has the wire layout and nullability of `Self`.
    fn matches_field_type(field_type: &FieldType) -> bool {
        field_type.nullable == Self::NULLABLE && Self::matches_type_info(&field_type.type_info)
    }
}

/// Rust struct that maps to a Beam [`Row`].
///
/// `#[derive(BeamRow)]` also emits a [`BeamField`] implementation so the type can nest. A blanket
/// `impl<T: BeamRow> BeamField for T` would overlap each primitive implementation.
///
/// ```
/// # use beam_core as beam;
/// #[derive(beam::schema::BeamRow)]
/// # #[beam(crate = "beam_core")]
/// struct Event {
///     #[beam(encoding_position = 1)]
///     id: i64,
///     #[beam(rename = "kind", encoding_position = 0)]
///     name: String,
/// }
///
/// #[derive(beam::schema::BeamRow)]
/// # #[beam(crate = "beam_core")]
/// struct Pair<T> {
///     key: String,
///     value: T,
/// }
/// ```
///
/// The derive rejects lifetime and const generic parameters because decoded rows own their
/// values:
///
/// ```compile_fail
/// # use beam_core as beam;
/// #[derive(beam::schema::BeamRow)]
/// # #[beam(crate = "beam_core")]
/// struct Borrowed<'a> {
///     id: &'a str,
/// }
/// ```
///
/// ```compile_fail
/// # use beam_core as beam;
/// #[derive(beam::schema::BeamRow)]
/// # #[beam(crate = "beam_core")]
/// struct Fixed<const N: usize> {
///     id: i64,
/// }
/// ```
///
/// It rejects two fields with the same Beam name, also after `rename`:
///
/// ```compile_fail
/// # use beam_core as beam;
/// #[derive(beam::schema::BeamRow)]
/// # #[beam(crate = "beam_core")]
/// struct Event {
///     id: i64,
///     #[beam(rename = "id")]
///     name: String,
/// }
/// ```
///
/// It rejects an `encoding_position` on some fields only, a duplicate position, and a
/// position outside `0..n`:
///
/// ```compile_fail
/// # use beam_core as beam;
/// #[derive(beam::schema::BeamRow)]
/// # #[beam(crate = "beam_core")]
/// struct Event {
///     #[beam(encoding_position = 0)]
///     id: i64,
///     name: String,
/// }
/// ```
///
/// ```compile_fail
/// # use beam_core as beam;
/// #[derive(beam::schema::BeamRow)]
/// # #[beam(crate = "beam_core")]
/// struct Event {
///     #[beam(encoding_position = 0)]
///     id: i64,
///     #[beam(encoding_position = 0)]
///     name: String,
/// }
/// ```
///
/// ```compile_fail
/// # use beam_core as beam;
/// #[derive(beam::schema::BeamRow)]
/// # #[beam(crate = "beam_core")]
/// struct Event {
///     #[beam(encoding_position = 0)]
///     id: i64,
///     #[beam(encoding_position = 2)]
///     name: String,
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not map to a Beam schema row",
    label = "`BeamRow` is not implemented for `{Self}`",
    note = "add `#[derive(BeamRow)]` to a struct with named fields"
)]
pub trait BeamRow: Sized {
    /// Returns the schema for this type.
    ///
    /// A non-generic derived type builds the schema once. A generic derived type builds it and
    /// its nested generic schemas on each call, so `to_row` and `beam_field_type` allocate a
    /// schema per value.
    fn beam_schema() -> Arc<Schema>;

    /// Converts this struct into a Beam [`Row`].
    fn to_row(&self) -> Result<Row, SchemaError>;

    /// Converts a Beam [`Row`] into `Self`.
    fn from_row(row: &Row) -> Result<Self, SchemaError>;

    /// Returns true when `schema` has the wire layout of `Self`.
    fn matches_schema(schema: &Schema) -> bool {
        let expected = Self::beam_schema();
        schema.fields() == expected.fields()
            && schema.encoding_positions_set == expected.encoding_positions_set
            && check_supported_schema(schema).is_ok()
    }

    /// Builds a [`FieldMap`] from `writer` to `Self`.
    fn field_map(writer: &Schema) -> Result<FieldMap, SchemaError> {
        if Self::matches_schema(writer) {
            return Ok(FieldMap::Same);
        }
        let expected = Self::beam_schema();
        let indices = expected
            .fields()
            .iter()
            .map(|field| match writer.field_index(&field.name) {
                Some(index) => Ok(Some(index)),
                None if field.field_type.nullable => Ok(None),
                None => Err(SchemaError::FieldNotFound(field.name.clone())),
            })
            .collect::<Result<_, _>>()?;
        Ok(FieldMap::ByName(indices))
    }

    /// Converts `row` using writer field indices from [`Self::field_map`].
    fn from_row_mapped(row: &Row, _indices: &[Option<usize>]) -> Result<Self, SchemaError> {
        Self::from_row(row)
    }

    /// Appends the `beam:coder:row:v1` encoding of `self` to `output`.
    fn encode_row_bytes(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        let row = self.to_row()?;
        RowCoder::encode_row(&row, output)
    }

    /// Reads `Self` from `beam:coder:row:v1` bytes encoded with the schema of `Self`.
    fn decode_row_bytes(input: &mut &[u8]) -> Result<Self, CoderError> {
        let row = RowCoder::decode_row(&Self::beam_schema(), input)?;
        Self::from_row(&row).map_err(CoderError::Schema)
    }

    /// Reads `Self` from `beam:coder:row:v1` bytes encoded with `writer` using `indices`
    /// from [`Self::field_map`].
    fn decode_row_bytes_mapped(
        writer: &Arc<Schema>,
        indices: &[Option<usize>],
        input: &mut &[u8],
    ) -> Result<Self, CoderError> {
        let row = RowCoder::decode_row(writer, input)?;
        Self::from_row_mapped(&row, indices).map_err(CoderError::Schema)
    }
}

/// Builds the `Some`/`None`/mismatch arms shared by every implementation.
macro_rules! from_field_value_arms {
    ($value:expr, $variant:ident, $name:literal, $extract:expr) => {
        match $value {
            Some(FieldValue::$variant(v)) => $extract(v),
            Some(other) => Err(SchemaError::ValueTypeMismatch {
                expected: $name.to_string(),
                actual: format!("{other:?}"),
            }),
            None => Err(SchemaError::UnexpectedNull {
                expected: $name.to_string(),
            }),
        }
    };
}
use from_field_value_arms;
