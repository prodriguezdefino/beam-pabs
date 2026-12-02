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

//! User state specifications and handles for stateful DoFns.
//!
//! Under the Beam portability model, state is scoped to one key and one window. Writes
//! and clears are buffered during the bundle and committed when the bundle completes.

mod backend;
mod bag;
mod bag_values;
mod map;
mod multimap;
mod ordered_list;
mod row_schemas;
mod set;
mod value;

use std::fmt;
use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::Arc;

use beam_model::pipeline as proto;

use crate::coders::{DecodeContext, DefaultCoder};
use crate::pipeline::Pipeline;
use crate::schema::Schema;

pub use backend::{StateBytesIter, UserStateBackend, UserStateError};
pub use bag::BagState;
pub(crate) use bag::BagStateSpec;
pub use bag_values::{StateBag, StateBagBytesIter, StateBagIter};
pub use map::MapState;
pub(crate) use map::MapStateSpec;
pub use multimap::MultimapState;
pub(crate) use multimap::MultimapStateSpec;
pub use ordered_list::OrderedListState;
pub(crate) use ordered_list::OrderedListStateSpec;
pub use row_schemas::StateRowSchemas;
use row_schemas::check_row_schema;
pub use set::SetState;
pub(crate) use set::SetStateSpec;
pub use value::ValueState;
pub(crate) use value::ValueStateSpec;

/// Identifier of a bound user state cell: a static literal or a shared owned string.
#[derive(Clone, Debug)]
pub(crate) enum StateId {
    Static(&'static str),
    Owned(Arc<str>),
}

impl Deref for StateId {
    type Target = str;

    fn deref(&self) -> &str {
        match self {
            Self::Static(id) => id,
            Self::Owned(id) => id,
        }
    }
}

impl fmt::Display for StateId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self)
    }
}

impl From<&'static str> for StateId {
    fn from(id: &'static str) -> Self {
        Self::Static(id)
    }
}

impl From<Arc<str>> for StateId {
    fn from(id: Arc<str>) -> Self {
        Self::Owned(id)
    }
}

/// Type-erased state specification for pipeline graph construction.
pub trait AnyStateSpec: Send + Sync {
    /// Returns the state ID, which is unique within the transform.
    fn name(&self) -> &str;

    /// Registers the state value coder in the pipeline and encodes the Runner API `StateSpec`.
    fn register_and_encode(&self, pipeline: &Pipeline) -> proto::StateSpec;
}

fn state_spec(spec: proto::state_spec::Spec, protocol_urn: &str) -> proto::StateSpec {
    proto::StateSpec {
        spec: Some(spec),
        protocol: Some(proto::FunctionSpec {
            urn: protocol_urn.to_string(),
            payload: Vec::new(),
        }),
    }
}

/// Lazy iterator that decodes elements from a paginated user state cell.
pub struct StateIter<'a, T> {
    bytes: StateBytesIter,
    schema: Option<&'a Arc<Schema>>,
    state_id: &'a str,
    label: &'static str,
    _marker: PhantomData<T>,
}

impl<'a, T: DefaultCoder> StateIter<'a, T> {
    pub(crate) fn new(
        bytes: StateBytesIter,
        schema: Option<&'a Arc<Schema>>,
        state_id: &'a str,
        label: &'static str,
    ) -> Self {
        Self {
            bytes,
            schema,
            state_id,
            label,
            _marker: PhantomData,
        }
    }
}

impl<T: DefaultCoder> Iterator for StateIter<'_, T> {
    type Item = crate::Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        let raw = match self.bytes.next()? {
            Ok(bytes) => bytes,
            Err(err) => return Some(Err(err.into())),
        };
        let decoded = DecodeContext::from_optional_schema(self.schema)
            .decode_bytes::<T>(&raw)
            .map_err(|e| {
                crate::Error::from(e).context(format!(
                    "Failed to decode {} for '{}'",
                    self.label, self.state_id
                ))
            });
        Some(decoded)
    }
}
