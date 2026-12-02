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

//! ValidatesRunner integration test suite for the Apache Beam Rust SDK.

use beam::options::PipelineOptions;
use beam::testing::TestPipeline;

/// A [`TestPipeline`] for a builder, with default options: the runner is the one the
/// test hands to `run_with`, so the environment's runner selection is ignored, and
/// every `passert` assertion is verified to have run and passed.
pub fn test_pipeline() -> TestPipeline {
    TestPipeline::with_options(PipelineOptions::default())
}
