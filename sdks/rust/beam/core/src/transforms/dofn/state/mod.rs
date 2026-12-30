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
use std::ops::Deref;
use std::sync::Arc;

use beam_model::pipeline as proto;

use crate::pipeline::Pipeline;

pub use backend::{StateBytesIter, UserStateBackend, UserStateError};
pub use bag::BagState;
#[expect(unused_imports, reason = "StatefulDoFn of the next commit uses it")]
pub(crate) use bag::BagStateSpec;
pub use bag_values::{StateBag, StateBagBytesIter, StateBagIter};
pub use map::MapState;
#[expect(unused_imports, reason = "StatefulDoFn of the next commit uses it")]
pub(crate) use map::MapStateSpec;
pub use multimap::MultimapState;
#[expect(unused_imports, reason = "StatefulDoFn of the next commit uses it")]
pub(crate) use multimap::MultimapStateSpec;
pub use ordered_list::OrderedListState;
#[expect(unused_imports, reason = "StatefulDoFn of the next commit uses it")]
pub(crate) use ordered_list::OrderedListStateSpec;
pub use row_schemas::StateRowSchemas;
use row_schemas::check_row_schema;
pub use set::SetState;
#[expect(unused_imports, reason = "StatefulDoFn of the next commit uses it")]
pub(crate) use set::SetStateSpec;
pub use value::ValueState;
#[expect(unused_imports, reason = "StatefulDoFn of the next commit uses it")]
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

/// Which coder slot of a runner [`proto::StateSpec`] a coder ID belongs to.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StateCoderRole {
    /// Value or element coder of a bag, value, combining, ordered-list, or map/multimap value.
    Value,
    /// Key coder of a map or multimap, or element coder of a set.
    Key,
}

/// Visits each coder ID stored in `spec`, passing its [`StateCoderRole`] and mutable ID.
#[doc(hidden)]
pub fn visit_state_spec_coders_mut(
    spec: &mut proto::StateSpec,
    mut visit: impl FnMut(StateCoderRole, &mut String),
) {
    use proto::state_spec::Spec;
    match spec.spec.as_mut() {
        Some(Spec::ReadModifyWriteSpec(s)) => visit(StateCoderRole::Value, &mut s.coder_id),
        Some(Spec::BagSpec(s)) => visit(StateCoderRole::Value, &mut s.element_coder_id),
        Some(Spec::CombiningSpec(s)) => visit(StateCoderRole::Value, &mut s.accumulator_coder_id),
        Some(Spec::OrderedListSpec(s)) => visit(StateCoderRole::Value, &mut s.element_coder_id),
        Some(Spec::SetSpec(s)) => visit(StateCoderRole::Key, &mut s.element_coder_id),
        Some(Spec::MapSpec(s)) => {
            visit(StateCoderRole::Key, &mut s.key_coder_id);
            visit(StateCoderRole::Value, &mut s.value_coder_id);
        }
        Some(Spec::MultimapSpec(s)) => {
            visit(StateCoderRole::Key, &mut s.key_coder_id);
            visit(StateCoderRole::Value, &mut s.value_coder_id);
        }
        None => {}
    }
}

#[expect(dead_code, reason = "the DoFn handlers of the next commit use it")]
fn state_spec(spec: proto::state_spec::Spec, protocol_urn: &str) -> proto::StateSpec {
    proto::StateSpec {
        spec: Some(spec),
        protocol: Some(proto::FunctionSpec {
            urn: protocol_urn.to_string(),
            payload: Vec::new(),
        }),
    }
}
