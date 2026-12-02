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

//! Shared error-handling configuration and failure output wiring for expansion providers.

use std::collections::HashMap;

use beam::schema::{BeamRow, Row};
use beam::transforms::{DoFn, ParDo, ProcessContext};
use beam::values::PCollection;

use crate::PCollectionId;

/// Where the rows that a connector rejects go: the output tag of the transform.
#[derive(Clone, Debug, Default, PartialEq, Eq, BeamRow)]
pub struct ErrorHandling {
    /// Output tag that receives rejected rows; empty fails the bundle on the first error.
    pub output: String,
}

impl ErrorHandling {
    /// Returns the output tag, or `None` when it is empty.
    pub fn into_output(self) -> Option<String> {
        (!self.output.is_empty()).then_some(self.output)
    }
}

/// Returns `value` when it is present and non-empty.
pub fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|s| !s.is_empty())
}

/// Fails the bundle on the first rejected row, so its output has no elements.
///
/// Providers attach this to a write's failure output when the caller did not configure
/// `error_handling`.
#[derive(Clone)]
pub struct FailOnErrorFn {
    prefix: String,
}

impl FailOnErrorFn {
    /// Creates a function whose error message starts with `prefix`.
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
        }
    }
}

impl DoFn for FailOnErrorFn {
    type In = Row;
    type Out = i32;

    fn process_element(&mut self, row: Row, _ctx: &mut ProcessContext<'_, i32>) -> beam::Result {
        let reason = row
            .get_string("error_message")
            .ok()
            .flatten()
            .unwrap_or_default();
        Err(beam::Error::msg(format!(
            "{}, and the write has no error_handling output: {reason}",
            self.prefix
        )))
    }
}

/// Returns the provider outputs for `failures`: `failures` under `output`, or an empty
/// `post_write` collection that fails on the first rejected row with `error_message`.
pub fn failure_outputs(
    failures: &PCollection<Row>,
    output: Option<String>,
    error_message: &str,
) -> HashMap<String, PCollectionId> {
    match output {
        Some(output) => HashMap::from([(output, failures.id().into())]),
        None => {
            let done = failures.apply("FailOnError", ParDo::new(FailOnErrorFn::new(error_message)));
            HashMap::from([("post_write".to_string(), done.id().into())])
        }
    }
}
