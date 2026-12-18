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

//! PCollection boundedness marker.

use beam_model::pipeline as proto;

/// Whether a PCollection is bounded (finite) or unbounded (streaming). Pipeline
/// serialization translates it to the Runner API wire enum.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IsBounded {
    #[default]
    Bounded,
    Unbounded,
}

impl From<IsBounded> for proto::is_bounded::Enum {
    fn from(value: IsBounded) -> Self {
        match value {
            IsBounded::Bounded => proto::is_bounded::Enum::Bounded,
            IsBounded::Unbounded => proto::is_bounded::Enum::Unbounded,
        }
    }
}

/// An unspecified mark counts as bounded.
impl From<proto::is_bounded::Enum> for IsBounded {
    fn from(value: proto::is_bounded::Enum) -> Self {
        match value {
            proto::is_bounded::Enum::Unbounded => IsBounded::Unbounded,
            proto::is_bounded::Enum::Bounded | proto::is_bounded::Enum::Unspecified => {
                IsBounded::Bounded
            }
        }
    }
}
