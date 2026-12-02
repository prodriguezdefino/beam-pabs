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

//! The mock expansion service of the cross-language tests, and renderers that compare
//! schemas and rows with literal fixtures.
//!
//! One [`MockExpansionService`] covers every test. Its options select the behavior that a test
//! checks: which targets it expands ([`Route`]), whether it rejects unexpected requests
//! ([`strict`](MockExpansionService::strict)), and how it names the outputs ([`OutputIds`]).

mod mock_server;
mod render;

pub use mock_server::{
    MockExpansionServer, MockExpansionService, OutputIds, Route, SeenExpansion, assert_spliced,
    start_mock,
};
pub use render::{decode_payload, describe, fixture, string_array, string_value, values};

pub(crate) use render::{format_field_type, format_type_info};
