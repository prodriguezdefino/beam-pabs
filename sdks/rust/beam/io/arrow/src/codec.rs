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

//! Element codecs: how a connector turns its element type into Arrow rows and back.
//!
//! A [`RowCodec`] gives the Beam schema of `T` and both conversions, so one reader and one
//! writer serve `#[derive(BeamRow)]` structs ([`BeamRowCodec`]) and dynamically typed rows
//! ([`SchemaRowCodec`]).

use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;
use beam::schema::{BeamRow, RowElement, Schema};
use beam::transforms::{Outputs, ProcessContext};

use crate::convert::{
    RowBatchBuilder, emit_encoded_batch, for_each_beam_row, for_each_encoded_row, for_each_row,
    record_batch_to_beam_rows, record_batch_to_encoded_rows, record_batch_to_rows,
};
use crate::error::Result;
use crate::schema::beam_to_arrow_schema;

/// Converts elements of type `T` to and from Arrow rows of a fixed Beam schema.
pub trait RowCodec<T>: Send + Sync + 'static {
    /// The Beam schema every element maps to.
    fn schema(&self) -> &Arc<Schema>;

    /// Adds `value` to `batch` as one row of [`schema`](Self::schema).
    fn append(&self, value: &T, batch: &mut RowBatchBuilder) -> Result<()>;

    /// Converts a record batch into elements, matching columns by name.
    fn decode_batch(&self, batch: &RecordBatch) -> Result<Vec<T>>;

    /// Decodes `batch` and passes each element to `emit` without collecting a `Vec`.
    ///
    /// Outer `Err` reports an Arrow conversion failure; inner `Err` reports an `emit` failure.
    /// Streaming overrides may invoke `emit` on earlier rows before returning an outer `Err`.
    fn for_each_row(
        &self,
        batch: &RecordBatch,
        emit: &mut dyn FnMut(T) -> beam::Result,
    ) -> Result<beam::Result> {
        for value in self.decode_batch(batch)? {
            if let Err(err) = emit(value) {
                return Ok(Err(err));
            }
        }
        Ok(Ok(()))
    }

    /// Decodes `batch` and emits each element directly to `ctx`.
    ///
    /// Outer `Err` reports an Arrow conversion failure; inner `Err` reports a `ctx.emit` failure.
    /// Streaming overrides may emit earlier rows before returning an outer `Err`.
    /// [`SchemaRowCodec`] with [`RowOutput::Encoded`] writes each row directly into the sink
    /// buffer without allocating a [`Row`](beam::schema::Row) or per-row byte buffer.
    fn emit_batch(
        &self,
        batch: &RecordBatch,
        ctx: &mut ProcessContext<'_, T>,
    ) -> Result<beam::Result>
    where
        T: Outputs,
    {
        self.for_each_row(batch, &mut |value| ctx.emit(value))
    }
}

/// [`RowCodec`] for `#[derive(BeamRow)]` types, using the derived schema.
pub struct BeamRowCodec<T> {
    schema: OnceLock<Arc<Schema>>,
    _marker: PhantomData<fn() -> T>,
}

impl<T> BeamRowCodec<T> {
    pub fn new() -> Self {
        Self {
            schema: OnceLock::new(),
            _marker: PhantomData,
        }
    }
}

impl<T> Default for BeamRowCodec<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for BeamRowCodec<T> {
    fn clone(&self) -> Self {
        Self {
            schema: self.schema.clone(),
            _marker: PhantomData,
        }
    }
}

impl<T> fmt::Debug for BeamRowCodec<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BeamRowCodec")
    }
}

impl<T: BeamRow + 'static> RowCodec<T> for BeamRowCodec<T> {
    fn schema(&self) -> &Arc<Schema> {
        self.schema.get_or_init(T::beam_schema)
    }

    fn append(&self, value: &T, batch: &mut RowBatchBuilder) -> Result<()> {
        batch.append_beam_row(value)
    }

    fn decode_batch(&self, batch: &RecordBatch) -> Result<Vec<T>> {
        record_batch_to_beam_rows(batch)
    }

    fn for_each_row(
        &self,
        batch: &RecordBatch,
        emit: &mut dyn FnMut(T) -> beam::Result,
    ) -> Result<beam::Result> {
        for_each_beam_row(batch, emit)
    }
}

/// The form of each row that [`SchemaRowCodec`] reads from a record batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RowOutput {
    /// [`RowElement::Row`]: a fused Rust step takes the row with no decode.
    #[default]
    Values,
    /// [`RowElement::Encoded`]: the row coder bytes, with no row between. Another SDK, or a
    /// step after a fusion break, takes the bytes with no encode.
    Encoded,
}

/// [`RowCodec`] for dynamically typed rows of an explicit schema.
///
/// It writes both forms of a [`RowElement`]: row coder bytes go to Arrow with no row
/// between. A written row must have as many values as the schema has fields.
#[derive(Clone, Debug)]
pub struct SchemaRowCodec {
    schema: Arc<Schema>,
    output: RowOutput,
}

impl SchemaRowCodec {
    pub fn new(schema: impl Into<Arc<Schema>>) -> Self {
        Self {
            schema: schema.into(),
            output: RowOutput::default(),
        }
    }

    /// Sets the form of each row read from a batch (default [`RowOutput::Values`]).
    pub fn with_output(mut self, output: RowOutput) -> Self {
        self.output = output;
        self
    }
}

impl RowCodec<RowElement> for SchemaRowCodec {
    fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    fn append(&self, value: &RowElement, batch: &mut RowBatchBuilder) -> Result<()> {
        batch.append(value)
    }

    fn decode_batch(&self, batch: &RecordBatch) -> Result<Vec<RowElement>> {
        Ok(match self.output {
            RowOutput::Values => record_batch_to_rows(batch, &self.schema)?
                .into_iter()
                .map(RowElement::Row)
                .collect(),
            RowOutput::Encoded => record_batch_to_encoded_rows(batch, &self.schema)?
                .into_iter()
                .map(RowElement::Encoded)
                .collect(),
        })
    }

    fn for_each_row(
        &self,
        batch: &RecordBatch,
        emit: &mut dyn FnMut(RowElement) -> beam::Result,
    ) -> Result<beam::Result> {
        match self.output {
            RowOutput::Values => {
                for_each_row(batch, &self.schema, |row| emit(RowElement::Row(row)))
            }
            RowOutput::Encoded => for_each_encoded_row(batch, &self.schema, |bytes| {
                emit(RowElement::Encoded(bytes.to_vec()))
            }),
        }
    }

    fn emit_batch(
        &self,
        batch: &RecordBatch,
        ctx: &mut ProcessContext<'_, RowElement>,
    ) -> Result<beam::Result> {
        match self.output {
            RowOutput::Values => {
                for_each_row(batch, &self.schema, |row| ctx.emit(RowElement::Row(row)))
            }
            RowOutput::Encoded => emit_encoded_batch(batch, &self.schema, ctx),
        }
    }
}

/// Buffers elements of type `T` with a [`RowCodec`] and flushes Arrow [`RecordBatch`]es
/// when `batch_size` rows accumulate.
pub struct RowBatcher<T> {
    codec: Arc<dyn RowCodec<T>>,
    builder: RowBatchBuilder,
    batch_size: usize,
}

impl<T: 'static> RowBatcher<T> {
    /// Creates a batcher for `codec` and returns it alongside the derived Arrow schema.
    pub fn new(codec: Arc<dyn RowCodec<T>>, batch_size: usize) -> Result<(Self, ArrowSchema)> {
        let schema = codec.schema();
        let arrow_schema = beam_to_arrow_schema(schema)?;
        let builder = RowBatchBuilder::new(schema)?;
        Ok((
            Self {
                codec,
                builder,
                batch_size: batch_size.max(1),
            },
            arrow_schema,
        ))
    }

    /// Appends `element`, calling `flush` once `batch_size` rows are buffered.
    pub fn push(
        &mut self,
        element: &T,
        flush: impl FnOnce(&RecordBatch) -> beam::Result,
    ) -> beam::Result {
        self.codec.append(element, &mut self.builder)?;
        if self.builder.len() >= self.batch_size {
            self.flush(flush)?;
        }
        Ok(())
    }

    /// Finishes any buffered rows and passes the batch to `flush`. Does nothing if empty.
    pub fn flush(&mut self, flush: impl FnOnce(&RecordBatch) -> beam::Result) -> beam::Result {
        if self.builder.is_empty() {
            return Ok(());
        }
        let batch = self.builder.finish()?;
        flush(&batch)
    }
}

/// Generates `Clone`, `new`, `Default`, `for_rows`, `with_options`, and `schema` for a
/// row-codec sink struct with `codec: Arc<dyn RowCodec<T>>` and `options: $Options` fields.
#[doc(hidden)]
#[macro_export]
macro_rules! impl_row_codec_sink {
    ($Sink:ident, $Options:ty) => {
        impl<T> Clone for $Sink<T> {
            fn clone(&self) -> Self {
                Self {
                    codec: ::std::sync::Arc::clone(&self.codec),
                    options: self.options.clone(),
                }
            }
        }

        impl<T: $crate::__beam::schema::BeamRow + 'static> $Sink<T> {
            /// A sink for `#[derive(BeamRow)]` values, using the derived schema.
            pub fn new() -> Self {
                Self::with_codec(::std::sync::Arc::new($crate::BeamRowCodec::<T>::new()))
            }
        }

        impl<T: $crate::__beam::schema::BeamRow + 'static> Default for $Sink<T> {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $Sink<$crate::__beam::schema::RowElement> {
            /// A sink for rows of `schema`, as row coder bytes or as [`Row`](beam::schema::Row)s.
            pub fn for_rows(
                schema: impl Into<::std::sync::Arc<$crate::__beam::schema::Schema>>,
            ) -> Self {
                Self::with_codec(::std::sync::Arc::new($crate::SchemaRowCodec::new(schema)))
            }
        }

        impl<T: 'static> $Sink<T> {
            /// A sink converting elements with a custom codec.
            fn with_codec(codec: ::std::sync::Arc<dyn $crate::RowCodec<T>>) -> Self {
                Self::with_options(codec, <$Options>::default())
            }

            pub(crate) fn with_options(
                codec: ::std::sync::Arc<dyn $crate::RowCodec<T>>,
                options: $Options,
            ) -> Self {
                Self { codec, options }
            }

            /// The Beam schema of the rows written.
            pub fn schema(&self) -> &::std::sync::Arc<$crate::__beam::schema::Schema> {
                self.codec.schema()
            }
        }
    };
}
