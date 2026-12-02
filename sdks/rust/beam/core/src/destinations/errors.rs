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

//! Errors of one destination, and what a routed write does with them.

use std::fmt;

/// What a routed write does when one destination fails for good.
///
/// A permanent error of a destination is an error that a retry does not fix, such as a
/// missing table or topic, a denied permission or a name that is not valid. Transient errors
/// always retry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DestinationErrors {
    /// Fail the bundle. The runner retries it, and the other destinations wait.
    #[default]
    Fail,
    /// Send the records of that destination to the failures output, with `destination` set.
    ToFailures,
}

/// A permanent error of one destination. Sinks return it so that a routed write can apply
/// [`DestinationErrors`].
#[derive(Debug)]
pub struct DestinationError {
    message: String,
}

impl DestinationError {
    /// Creates the error with `message`.
    pub fn new(message: impl fmt::Display) -> Self {
        Self {
            message: message.to_string(),
        }
    }
}

impl fmt::Display for DestinationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for DestinationError {}

/// Whether `error` comes from a [`DestinationError`].
pub fn is_destination_error(error: &crate::Error) -> bool {
    error
        .source()
        .is_some_and(|source| source.is::<DestinationError>())
}
