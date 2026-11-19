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

//! The rows of a batch that do not convert, for the error output of a read.

use std::marker::PhantomData;

use arrow_array::RecordBatch;
use beam::internals::PipelineInternals;
use beam::pipeline::Pipeline;
use beam::schema::{Row, Schema};
use beam::values::{IsBounded, PCollection};

/// A row of a batch that did not convert: its index in the batch, the batch of that one row,
/// and the reason.
pub type FailedRow<E> = (usize, RecordBatch, E);

/// Converts `batch` with `convert`. If the batch does not convert, converts each row alone,
/// so only the rows that fail become errors. Only a batch with a bad row takes this path.
pub fn convert_rows<T, E>(
    batch: &RecordBatch,
    convert: impl Fn(&RecordBatch) -> Result<Vec<T>, E>,
) -> Vec<Result<T, FailedRow<E>>> {
    if let Ok(rows) = convert(batch) {
        return rows.into_iter().map(Ok).collect();
    }
    (0..batch.num_rows())
        .filter_map(|index| {
            let row = batch.slice(index, 1);
            match convert(&row) {
                Ok(rows) => rows.into_iter().next().map(Ok),
                Err(error) => Some(Err((index, row, error))),
            }
        })
        .collect()
}

/// A read output that converts rows with a codec and keeps each row that does not convert
/// as a failure row.
pub struct WithFailureRows<C, T> {
    codec: C,
    _marker: PhantomData<fn() -> T>,
}

impl<C, T> WithFailureRows<C, T> {
    pub fn new(codec: C) -> Self {
        Self {
            codec,
            _marker: PhantomData,
        }
    }

    pub fn codec(&self) -> &C {
        &self.codec
    }
}

impl<C: Clone, T> Clone for WithFailureRows<C, T> {
    fn clone(&self) -> Self {
        Self::new(self.codec.clone())
    }
}

/// Converts `batch` with `convert`, as [`convert_rows`] does. Each row that does not convert
/// gives the failure row that `failure` builds.
pub fn failure_outputs<T, E>(
    batch: &RecordBatch,
    convert: impl Fn(&RecordBatch) -> Result<Vec<T>, E>,
    failure: impl Fn(FailedRow<E>) -> beam::Result<Row>,
) -> impl Iterator<Item = beam::Result<Result<T, Row>>> {
    convert_rows(batch, convert)
        .into_iter()
        .map(move |converted| match converted {
            Ok(value) => Ok(Ok(value)),
            Err(failed) => failure(failed).map(Err),
        })
}

/// A failure output with no producer and rows of `schema`, for a read that did not expand.
pub fn empty_failures(pipeline: &Pipeline, schema: &Schema) -> PCollection<Row> {
    pipeline.add_pcollection(
        &format!("{}.failures", pipeline.scope_name().unwrap_or_default()),
        &pipeline.register_row_coder(schema),
        IsBounded::Bounded,
    )
}

/// The values of a one-row batch as `name: value` pairs, in the debug format of Arrow.
pub fn render_row(row: &RecordBatch) -> String {
    let schema = row.schema();
    let fields = schema
        .fields()
        .iter()
        .zip(row.columns())
        .map(|(field, column)| format!("{}: {column:?}", field.name()))
        .collect::<Vec<_>>()
        .join(", ");
    // Arrow prints an array on several lines.
    format!(
        "{{{}}}",
        fields.split_whitespace().collect::<Vec<_>>().join(" ")
    )
}
