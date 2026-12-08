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

//! Side input reads of one bundle. [`specs`] holds the side inputs of a descriptor, [`memo`]
//! keeps recent single-page cells, [`framing`] reads the pages and elements of a cell, and
//! [`reader`] serves the reads of a bundle.

mod framing;
mod memo;
mod reader;
mod specs;

pub use reader::FnApiSideInputReader;
pub(crate) use specs::CellKind;
pub use specs::SideInputSpecs;

/// Maximum bytes of untokenized side input pages that one bundle keeps.
const SIDE_INPUT_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

/// The number of recent single-page cells kept per side input in one bundle. The pages of
/// all memos of a bundle count against [`SIDE_INPUT_CACHE_MAX_BYTES`].
const MEMO_SLOTS: usize = 8;
