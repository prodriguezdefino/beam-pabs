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

//! Transforms that are one other transform.

use crate::transforms::PTransform;
use crate::values::PInput;

/// Expands `transform` in the current transform's scope so both share one graph node.
///
/// Records `transform`'s display data when the outer transform did not add any. Use this in
/// thin wrapper transforms (such as `Map` or format-specific I/O wrappers) that delegate to
/// one inner transform without adding a nesting level.
pub fn expand_as<I: PInput, T: PTransform<I>>(input: &I, transform: T) -> T::Output {
    let pipeline = input.pipeline();
    if pipeline.scope_has_display_data() {
        pipeline.lock_scope_display_data();
    } else {
        pipeline.record_scope_display_data(|builder| transform.populate_display_data(builder));
    }
    transform.expand(input)
}
