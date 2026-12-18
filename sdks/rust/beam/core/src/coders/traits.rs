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

//! Core traits and context definitions for Beam coders.

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use thiserror::Error;

use crate::schema::{BeamRow, RowElement, derive_support};

/// Error encountered during element encoding or decoding.
#[derive(Error, Debug)]
pub enum CoderError {
    /// Underlying I/O failure while reading or writing wire bytes.
    #[error("IO error during encoding/decoding: {0}")]
    Io(#[from] std::io::Error),
    /// Invalid UTF-8 byte sequence in a decoded string.
    #[error("UTF-8 decoding error: {0}")]
    Utf8(#[from] std::string::FromUtf8Error),
    /// Schema mismatch or conversion failure while coding schema-aware values.
    #[error("Schema error during encoding/decoding: {0}")]
    Schema(#[from] crate::schema::SchemaError),
    /// Wire format violation such as a negative length or out-of-range integer.
    #[error("Decoding format error: {0}")]
    Format(String),
    /// Error from a runner state stream backing a state-backed iterable.
    #[error("{0}")]
    StateStream(String),
}

/// Position of an element in the byte stream, which sets how it is delimited. In `Nested`
/// context (inside a tuple, a KV or a stream), a variable-length element must have a length
/// prefix. In `WholeStream` context, the element extends to the end of the stream.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Context {
    /// Element extends to the end of the byte stream without a length prefix.
    WholeStream,
    /// Element is self-delimited (for example with a varint length prefix) inside a stream.
    Nested,
}

/// Maps each reader schema field to its position in a writer schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldMap {
    /// The writer schema has the wire layout of the reader type.
    Same,
    /// For each reader field, the writer field index, or `None` for an absent nullable field.
    /// The `Arc` lets a lazy iterable decoder share the map with no copy.
    ByName(Arc<[Option<usize>]>),
}

/// Three-state result behind [`DefaultCoder::resolve_field_map_state`], keeping component
/// conflicts distinct from types with no field map.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldMapState {
    Unused,
    Single(FieldMap),
    Conflict,
}

impl FieldMapState {
    pub(crate) fn into_option(self) -> Option<FieldMap> {
        match self {
            Self::Single(map) => Some(map),
            Self::Unused | Self::Conflict => None,
        }
    }
}

/// Optional schema, field map and state stream reader passed during decoding.
#[derive(Clone, Copy, Default)]
pub struct DecodeContext<'a> {
    /// Writer schema for schema-aware types such as [`Row`](crate::schema::Row).
    pub schema: Option<&'a Arc<crate::schema::Schema>>,
    /// Pre-resolved [`FieldMap`] from [`DefaultCoder::resolve_field_map`] for `schema`.
    pub field_map: Option<&'a FieldMap>,
    /// Compiled wire plan for `schema` when decoding dynamic [`Row`](crate::schema::Row) values.
    pub(crate) row_plan: Option<&'a Arc<super::row::RowPlan>>,
    /// Runner state stream reader for state-backed iterables.
    pub state_reader: Option<&'a Arc<dyn super::iterable::StateStreamReader>>,
    /// True when the remaining bytes of the reader belong to this single element (no trailing
    /// sibling follows). Used by [`RowElement`](crate::schema::RowElement) to keep raw bytes.
    pub(crate) whole_element: bool,
}

impl<'a> DecodeContext<'a> {
    /// Creates an empty decode context with no schema, field map or state reader.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            schema: None,
            field_map: None,
            row_plan: None,
            state_reader: None,
            whole_element: false,
        }
    }

    /// Attaches a writer schema to this decode context.
    #[must_use]
    pub const fn with_schema(mut self, schema: &'a Arc<crate::schema::Schema>) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Attaches a pre-resolved field map to this decode context.
    #[must_use]
    pub const fn with_field_map(mut self, field_map: &'a FieldMap) -> Self {
        self.field_map = Some(field_map);
        self
    }

    /// Attaches a runner state stream reader to this decode context.
    #[must_use]
    pub const fn with_state_reader(
        mut self,
        state_reader: &'a Arc<dyn super::iterable::StateStreamReader>,
    ) -> Self {
        self.state_reader = Some(state_reader);
        self
    }

    /// Returns a copy with `whole_element` cleared for decoding a non-trailing component.
    pub(crate) const fn nested(mut self) -> Self {
        self.whole_element = false;
        self
    }

    /// Creates a decode context carrying an optional writer schema for one element slice.
    pub(crate) const fn from_optional_schema(
        schema: Option<&'a Arc<crate::schema::Schema>>,
    ) -> Self {
        Self {
            schema,
            field_map: None,
            row_plan: None,
            state_reader: None,
            whole_element: true,
        }
    }

    /// Decodes one element from a complete element slice.
    pub(crate) fn decode_bytes<T: DefaultCoder>(&self, mut bytes: &[u8]) -> Result<T, CoderError> {
        let cx = Self {
            whole_element: true,
            ..*self
        };
        T::decode_in_context(&mut bytes, Context::Nested, &cx)
    }
}

impl fmt::Debug for DecodeContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DecodeContext")
            .field("schema", &self.schema)
            .field("field_map", &self.field_map)
            .field("has_state_reader", &self.state_reader.is_some())
            .field("has_row_plan", &self.row_plan.is_some())
            .field("whole_element", &self.whole_element)
            .finish()
    }
}

/// Cached compilation state of a [`RowPlan`](super::row::RowPlan) for a writer schema.
#[derive(Clone, Debug)]
enum CachedRowPlan {
    Pending,
    Compiled(Arc<super::row::RowPlan>),
    Unsupported,
}

impl CachedRowPlan {
    fn as_ref(&self) -> Option<&Arc<super::row::RowPlan>> {
        match self {
            Self::Compiled(plan) => Some(plan),
            Self::Pending | Self::Unsupported => None,
        }
    }
}

/// Cached schema resolution for [`FieldMapCache`]: the writer schema, optional struct
/// [`FieldMap`], and compiled [`RowPlan`](super::row::RowPlan) when decoding dynamic rows.
#[derive(Clone, Debug)]
struct ResolvedSchema {
    schema: Arc<crate::schema::Schema>,
    field_map: Option<FieldMap>,
    row_plan: CachedRowPlan,
}

/// Keeps the [`FieldMap`] and compiled row plan of type `T` for the last writer schema. A hit
/// costs one pointer compare, so call [`get`](Self::get) or [`decode`](Self::decode) per element.
pub struct FieldMapCache<T> {
    resolved: Option<ResolvedSchema>,
    _marker: PhantomData<fn() -> T>,
}

// Bypasses a `T: Debug` bound because `PhantomData<fn() -> T>` holds no `T`.
impl<T> fmt::Debug for FieldMapCache<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FieldMapCache")
            .field("resolved", &self.resolved)
            .finish()
    }
}

// Bypasses a `T: Clone` bound because `PhantomData<fn() -> T>` holds no `T`.
impl<T> Clone for FieldMapCache<T> {
    fn clone(&self) -> Self {
        Self {
            resolved: self.resolved.clone(),
            _marker: PhantomData,
        }
    }
}

// Bypasses a `T: Default` bound because `PhantomData<fn() -> T>` holds no `T`.
impl<T> Default for FieldMapCache<T> {
    fn default() -> Self {
        Self {
            resolved: None,
            _marker: PhantomData,
        }
    }
}

impl<T> FieldMapCache<T> {
    /// Creates an empty field map cache for `T`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl<T: DefaultCoder> FieldMapCache<T> {
    fn resolve_entry(
        &mut self,
        schema: &Arc<crate::schema::Schema>,
    ) -> Result<&mut ResolvedSchema, crate::schema::SchemaError> {
        let hit = self
            .resolved
            .as_ref()
            .is_some_and(|cached| Arc::ptr_eq(&cached.schema, schema));
        if !hit {
            let field_map = T::resolve_field_map(schema)?;
            return Ok(self.resolved.insert(ResolvedSchema {
                schema: Arc::clone(schema),
                field_map,
                row_plan: CachedRowPlan::Pending,
            }));
        }
        #[expect(clippy::expect_used, reason = "hit confirmed self.resolved is Some")]
        Ok(self.resolved.as_mut().expect("cached schema present"))
    }

    /// Returns [`DefaultCoder::resolve_field_map`] of `T` for `schema`. Resolves again only
    /// when `schema` is a different `Arc`. Returns `Ok(None)` when `schema` is `None` or `T`
    /// has no field map.
    pub fn get(
        &mut self,
        schema: Option<&Arc<crate::schema::Schema>>,
    ) -> Result<Option<&FieldMap>, crate::schema::SchemaError> {
        match schema {
            Some(schema) => Ok(self.resolve_entry(schema)?.field_map.as_ref()),
            None => Ok(None),
        }
    }

    /// Builds a [`DecodeContext`] carrying the cached [`FieldMap`] and compiled row plan.
    pub(crate) fn decode_context<'a>(
        &'a mut self,
        schema: Option<&'a Arc<crate::schema::Schema>>,
        state_reader: Option<&'a Arc<dyn super::iterable::StateStreamReader>>,
    ) -> Result<DecodeContext<'a>, crate::schema::SchemaError> {
        let (field_map, row_plan) = match schema {
            Some(schema) => {
                let resolved = self.resolve_entry(schema)?;
                if resolved.field_map.is_none()
                    && matches!(resolved.row_plan, CachedRowPlan::Pending)
                {
                    resolved.row_plan = match super::row::RowPlan::compile(Arc::clone(schema)) {
                        Ok(plan) => CachedRowPlan::Compiled(Arc::new(plan)),
                        Err(_) => CachedRowPlan::Unsupported,
                    };
                }
                (resolved.field_map.as_ref(), resolved.row_plan.as_ref())
            }
            None => (None, None),
        };
        Ok(DecodeContext {
            schema,
            field_map,
            row_plan,
            state_reader,
            whole_element: true,
        })
    }

    /// Decodes one element of `T` from `bytes` with the field map for `schema`.
    pub fn decode(
        &mut self,
        bytes: &[u8],
        schema: Option<&Arc<crate::schema::Schema>>,
        state_reader: Option<&Arc<dyn super::iterable::StateStreamReader>>,
    ) -> Result<T, CoderError> {
        let cx = self.decode_context(schema, state_reader)?;
        cx.decode_bytes(bytes)
    }

    /// Converts `element` to `T`.
    ///
    /// Maps a [`Row`](crate::schema::Row) by its own schema and decodes encoded bytes with
    /// `schema`, rejecting trailing bytes.
    pub fn from_row_element(
        &mut self,
        element: RowElement,
        schema: Option<&Arc<crate::schema::Schema>>,
    ) -> Result<T, CoderError>
    where
        T: BeamRow,
    {
        match element {
            RowElement::Row(row) => match self.get(Some(row.schema()))? {
                Some(FieldMap::ByName(indices)) => Ok(T::from_row_mapped(&row, indices)?),
                Some(FieldMap::Same) => Ok(T::from_row(&row)?),
                None => match T::field_map(row.schema())? {
                    FieldMap::Same => Ok(T::from_row(&row)?),
                    FieldMap::ByName(indices) => Ok(T::from_row_mapped(&row, &indices)?),
                },
            },
            RowElement::Encoded(bytes) => {
                let mut input = bytes.as_slice();
                let field_map = self.get(schema)?;
                let value = derive_support::row_decode_element(&mut input, schema, field_map)?;
                if !input.is_empty() {
                    return Err(CoderError::Format(format!(
                        "Row bytes have {} trailing bytes",
                        input.len()
                    )));
                }
                Ok(value)
            }
        }
    }
}

/// Encodes and decodes values of type `T` in a Beam wire format.
pub trait Coder<T>: Send + Sync + 'static {
    /// Returns the Runner API coder URN, standard or custom.
    fn urn(&self) -> &'static str;

    /// Encodes `value` into `output` using the framing rules of `context`.
    fn encode(&self, value: &T, output: &mut Vec<u8>, context: Context) -> Result<(), CoderError>;

    /// Decodes a value from `input` using the framing rules of `context`.
    ///
    /// Return [`CoderError::Io`] with [`std::io::ErrorKind::UnexpectedEof`] only when `input`
    /// runs out of bytes mid-element. Paged state streams append more pages and retry on
    /// `UnexpectedEof`. Map bounded frame or nested state EOF to [`CoderError::Format`] or
    /// [`CoderError::StateStream`].
    fn decode(&self, input: &mut &[u8], context: Context) -> Result<T, CoderError>;
}

/// Records coders in the Runner API pipeline components.
pub trait CoderRegistry {
    /// Registers a coder with `urn`, component IDs and a spec `payload`, returning its ID.
    fn register_coder_with_payload(
        &self,
        urn: &str,
        component_coder_ids: Vec<String>,
        payload: Vec<u8>,
    ) -> String;

    /// Registers a coder with no payload, returning its coder ID.
    fn register_coder(&self, urn: &str, component_coder_ids: Vec<String>) -> String {
        self.register_coder_with_payload(urn, component_coder_ids, Vec::new())
    }
}

impl<T: ?Sized + CoderRegistry> CoderRegistry for &T {
    fn register_coder_with_payload(
        &self,
        urn: &str,
        component_coder_ids: Vec<String>,
        payload: Vec<u8>,
    ) -> String {
        (**self).register_coder_with_payload(urn, component_coder_ids, payload)
    }

    fn register_coder(&self, urn: &str, component_coder_ids: Vec<String>) -> String {
        (**self).register_coder(urn, component_coder_ids)
    }
}

/// Associates a pipeline type with its default coder and gives byte-level encode and decode.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot cross a Beam pipeline because it does not implement `DefaultCoder`",
    label = "`DefaultCoder` is not implemented for `{Self}`",
    note = "derive `BeamRow` or `BeamEnum` on your type, or implement `DefaultCoder`"
)]
pub trait DefaultCoder: Send + Sync + Sized + 'static {
    /// The [`Coder`] implementation for this type.
    type Coder: Coder<Self>;

    /// Returns an instance of the default coder for this type.
    fn coder() -> Self::Coder;

    /// Encodes this value to element bytes.
    fn encode(&self) -> Result<Vec<u8>, CoderError> {
        let mut buf = Vec::new();
        self.encode_element(&mut buf)?;
        Ok(buf)
    }

    /// Decodes an element from bytes.
    fn decode(mut bytes: &[u8]) -> Result<Self, CoderError> {
        Self::decode_element(&mut bytes)
    }

    /// True when equal values always encode to identical bytes in element context, without
    /// schema or state context.
    const CANONICAL_BYTES: bool = false;

    /// Encodes this value to `output` in the element context of the type.
    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError>;

    /// Decodes an element from `input` in the element context of the type.
    ///
    /// Follow the [`Coder::decode`] `UnexpectedEof` contract.
    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError>;

    /// Decodes a value from `input` in `context` with optional schema, field map and state
    /// stream context.
    ///
    /// Override for schema- or state-aware types, forward `decode_cx`, and follow the
    /// [`Coder::decode`] `UnexpectedEof` contract.
    fn decode_in_context(
        input: &mut &[u8],
        context: Context,
        _decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        match context {
            Context::Nested => Self::decode_element(input),
            Context::WholeStream => Self::coder().decode(input, Context::WholeStream),
        }
    }

    /// Advances `input` past one encoded value in element context without allocating when
    /// possible. Callers that must check the bytes (such as UTF-8) decode on a cache miss.
    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        Self::decode_element(input).map(|_| ())
    }

    /// Builds a [`FieldMap`] for decoding rows written with `schema`.
    ///
    /// Returns `Ok(None)` when the type does not map row fields by name.
    // Composite wrappers that delegate to inner `DefaultCoder` types must also override
    // `resolve_field_map_state` so nested conflicts propagate.
    fn resolve_field_map(
        _schema: &crate::schema::Schema,
    ) -> Result<Option<FieldMap>, crate::schema::SchemaError> {
        Ok(None)
    }

    /// Recursive helper behind [`Self::resolve_field_map`] that preserves conflicts across
    /// nested composites.
    ///
    /// Composite wrappers that delegate to inner [`DefaultCoder`] types must override this
    /// method alongside [`Self::resolve_field_map`] so nested conflicts propagate.
    #[doc(hidden)]
    fn resolve_field_map_state(
        schema: &crate::schema::Schema,
    ) -> Result<FieldMapState, crate::schema::SchemaError> {
        Ok(match Self::resolve_field_map(schema)? {
            Some(map) => FieldMapState::Single(map),
            None => FieldMapState::Unused,
        })
    }

    /// Registers the coder for this type in `registry` and returns its coder ID.
    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String;

    /// Registers the coder for this value and returns its coder ID. The default calls
    /// [`Self::register_coder`]. Override it for a type whose coder depends on the value, such
    /// as a row and its schema, or that holds such a value.
    fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
        Self::register_coder(registry)
    }
}
