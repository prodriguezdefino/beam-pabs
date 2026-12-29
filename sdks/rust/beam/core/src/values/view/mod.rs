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

//! Side-input window mapping helpers.

mod windowing;

pub use windowing::SideInputWindowing;

/// Window mapping URN that maps every main-input window to the global window.
pub const URN_WINDOW_MAPPING_GLOBAL: &str = "beam:window_mapping_fn:global:v1";
/// Window mapping URN that maps each main-input window to itself.
pub const URN_WINDOW_MAPPING_IDENTITY: &str = "beam:window_mapping_fn:identity:v1";
/// Window mapping URN that maps each main-input window using a serialized window function.
pub const URN_WINDOW_MAPPING_WINDOW_FN: &str = "beam:window_mapping_fn:window_fn:v1";
