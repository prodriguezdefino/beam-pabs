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

//! Generic Apache Beam portable runner and shared JobService client.
//!
//! Defines [`PortableOptions`], [`EnvironmentType`], reverse `ArtifactStagingService` v2
//! staging, and in-process `LOOPBACK` worker pools for portable Beam runners.

pub(crate) mod environment;
pub(crate) mod options;
pub(crate) mod staging;
pub(crate) mod worker_pool;

#[doc(hidden)]
pub use environment::{
    URN_ENV_PROCESS, apply_container_image_overrides, bind_pipeline_environment,
    docker_environment_for, merge_identical_environments,
};
pub use options::{EnvironmentType, PortableOptions};
#[doc(hidden)]
pub use options::{docker_environment_for_portable, portable_pipeline_options};
pub use staging::StagingError;
#[doc(hidden)]
pub use staging::{declares_dependencies, localize_deferred_dependencies, stage_artifacts};
#[doc(hidden)]
pub use worker_pool::WorkerPool;
pub use worker_pool::WorkerPoolError;
