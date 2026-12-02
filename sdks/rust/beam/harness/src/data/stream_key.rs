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

//! Managed `BeamFnData` stream keys with zero-allocation table lookup.

use std::borrow::{Borrow, Cow};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::grpc;

/// Identifies one `BeamFnData` stream by normalized endpoint URL and optional stream id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct StreamKey {
    endpoint: String,
    data_stream_id: String,
}

impl StreamKey {
    pub(super) fn new(endpoint: &str, data_stream_id: &str) -> Self {
        Self {
            endpoint: endpoint.to_string(),
            data_stream_id: data_stream_id.to_string(),
        }
    }

    pub(super) fn endpoint(&self) -> Option<&str> {
        (!self.endpoint.is_empty()).then_some(self.endpoint.as_str())
    }

    pub(super) fn data_stream_id(&self) -> &str {
        &self.data_stream_id
    }

    pub(super) fn matches(&self, (endpoint, data_stream_id): StreamKeyRef<'_>) -> bool {
        self.endpoint == endpoint && self.data_stream_id == data_stream_id
    }
}

impl fmt::Display for StreamKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.endpoint.is_empty(), self.data_stream_id.is_empty()) {
            (false, false) => write!(f, "{}[{}]", self.endpoint, self.data_stream_id),
            (false, true) => f.write_str(&self.endpoint),
            (true, false) => f.write_str(&self.data_stream_id),
            (true, true) => f.write_str("<default>"),
        }
    }
}

/// Borrowed view of a [`StreamKey`]: `(normalized_endpoint, data_stream_id)`.
pub(super) type StreamKeyRef<'a> = (&'a str, &'a str);

/// Shared view so maps keyed by [`SharedStreamKey`] can be probed with a [`StreamKeyRef`].
pub(super) trait StreamKeyParts {
    fn parts(&self) -> StreamKeyRef<'_>;
}

impl StreamKeyParts for StreamKey {
    fn parts(&self) -> StreamKeyRef<'_> {
        (&self.endpoint, &self.data_stream_id)
    }
}

impl StreamKeyParts for StreamKeyRef<'_> {
    fn parts(&self) -> StreamKeyRef<'_> {
        *self
    }
}

/// Shared handle to a [`StreamKey`] usable as a map key without cloning its strings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SharedStreamKey(pub(super) Arc<StreamKey>);

impl StreamKeyParts for SharedStreamKey {
    fn parts(&self) -> StreamKeyRef<'_> {
        self.0.parts()
    }
}

impl<'a> Borrow<dyn StreamKeyParts + 'a> for SharedStreamKey {
    fn borrow(&self) -> &(dyn StreamKeyParts + 'a) {
        self
    }
}

// Both sides hash through `parts()`, as `Borrow` requires.
impl Hash for SharedStreamKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl Hash for dyn StreamKeyParts + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl PartialEq for dyn StreamKeyParts + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn StreamKeyParts + '_ {}

/// Returns the normalized endpoint URL, borrowing when already normalized or empty.
pub(super) fn resolve_endpoint<'a>(
    endpoint: Option<&'a str>,
    default_endpoint: Option<&'a str>,
) -> Cow<'a, str> {
    endpoint
        .map(str::trim)
        .filter(|ep| !ep.is_empty())
        .or_else(|| default_endpoint.map(str::trim).filter(|ep| !ep.is_empty()))
        .map_or(Cow::Borrowed(""), grpc::with_scheme_cow)
}
