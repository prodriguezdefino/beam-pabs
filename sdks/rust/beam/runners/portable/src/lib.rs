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
//! Submits pipelines over the Beam Job Management API (`JobService`), serves local
//! dependencies over `ArtifactStagingService` v2, and manages in-process `LOOPBACK`
//! worker pools for any portable runner.

pub(crate) mod environment;
pub(crate) mod job;
pub(crate) mod options;
pub(crate) mod runner;
pub(crate) mod staging;
pub(crate) mod worker_pool;

#[doc(hidden)]
pub use environment::{
    URN_ENV_PROCESS, apply_container_image_overrides, bind_pipeline_environment,
    docker_environment_for, merge_identical_environments,
};
#[doc(hidden)]
pub use job::PortableJob;
pub use options::{EnvironmentType, PortableOptions};
#[doc(hidden)]
pub use options::{docker_environment_for_portable, portable_pipeline_options};
#[doc(hidden)]
pub use runner::{JobFollowMode, PreparedLaunch, SubmissionConfig, follow_job, terminal_outcome};
pub use runner::{PortableRunner, PortableRunnerError};
pub use staging::StagingError;
#[doc(hidden)]
pub use staging::{declares_dependencies, localize_deferred_dependencies, stage_artifacts};
#[doc(hidden)]
pub use worker_pool::WorkerPool;
pub use worker_pool::WorkerPoolError;
