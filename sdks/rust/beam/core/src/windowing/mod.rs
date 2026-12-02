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

//! Window functions, windowing strategies, and triggers.

pub(crate) mod error;
pub(crate) mod strategy;
pub(crate) mod transform;
pub(crate) mod trigger;
pub(crate) mod watermark;
pub(crate) mod window_fn;

pub use crate::coders::windowed::{GlobalWindow, IntervalWindow};
pub use error::*;
pub use strategy::*;
pub use transform::{KeepWindows, WindowInto};
pub use trigger::*;
pub use watermark::*;
pub use window_fn::{
    BoundedWindow, FixedWindows, GlobalWindows, MergeStatus, Sessions, SlidingWindows, WindowFn,
};
