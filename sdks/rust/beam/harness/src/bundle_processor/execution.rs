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

//! Bundle operator lifecycle error type.

use thiserror::Error;

use crate::data::DataError;

/// Describes errors that occur during bundle execution.
#[derive(Error, Debug)]
pub enum BundleError {
    /// Indicates a missing DATA_SOURCE transform in the descriptor.
    #[error("Missing DATA_SOURCE transform in ProcessBundleDescriptor '{0}'")]
    MissingSource(String),
    /// Indicates a missing transform handler in the registry.
    #[error("Missing transform handler: {0}")]
    MissingHandler(String),
    /// Indicates payload decode failure.
    #[error("Failed to decode payload: {0}")]
    DecodePayload(#[from] prost::DecodeError),
    /// Indicates a failure on the data stream channel.
    #[error("Data streaming error: {0}")]
    Data(#[from] DataError),
    /// Indicates an element coder failure.
    #[error("Coder error: {0}")]
    Coder(String),
    /// Indicates a transform handler failure.
    #[error("Handler error: {0}")]
    Handler(String),
    /// Indicates a timer encoding failure.
    #[error("Timer encoding error: {0}")]
    TimerCoding(#[source] std::io::Error),
    /// Indicates an unsupported data sink coder.
    #[error("Unsupported data sink coder: {0}")]
    UnsupportedSinkCoder(String),
    /// A data port or timer family uses a coder version that the SDK does not decode.
    #[error(
        "Coder '{coder_id}' uses '{urn}'. The Rust SDK supports only \
         'beam:coder:windowed_value:v1' and 'beam:coder:timer:v1'."
    )]
    UnsupportedCoderVersion { coder_id: String, urn: String },
    /// Indicates that transform setup failed.
    #[error("Setup failed: {0}")]
    Setup(String),
    /// Indicates an invalid bundle operator graph.
    #[error("Invalid bundle graph: {0}")]
    InvalidGraph(String),
}
