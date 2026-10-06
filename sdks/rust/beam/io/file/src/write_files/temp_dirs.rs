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

//! The run ID of a file write and the temporary directory of each output prefix.

use std::sync::Arc;

use beam::destinations::ResolveBytesFn;
use beam::options::PipelineOptionGroup;
use beam::pipeline::Pipeline;
use serde::{Deserialize, Serialize};

use super::bundles::ResolvedDestination;
use super::writer::{self, validate_prefix};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
struct RunIdToken(String);

impl Default for RunIdToken {
    fn default() -> Self {
        Self(writer::unique_id())
    }
}

/// The random ID of a run, kept in the [`OptionsSnapshot`](beam::options::OptionsSnapshot).
#[derive(clap::Args, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct FileWriteRunId {
    #[arg(skip)]
    file_write_run_id: RunIdToken,
}

impl PipelineOptionGroup for FileWriteRunId {}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

fn sanitize_job_token(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// The token of the temporary directories of the write at `scope`. The random run ID of the
/// options snapshot makes it differ between two runs, and it is the same on all workers.
pub(super) fn job_token(pipeline: &Pipeline, scope: &str) -> String {
    let options = pipeline.options();
    let run_id = options
        .view_as::<FileWriteRunId>()
        .map(|g| g.file_write_run_id.0)
        .unwrap_or_else(|_| writer::unique_id());
    let scope_hash = fnv1a_64(scope.as_bytes());
    match options.job_name.as_deref().filter(|name| !name.is_empty()) {
        Some(name) => format!("{}-{run_id}-{scope_hash:016x}", sanitize_job_token(name)),
        None => format!("{run_id}-{scope_hash:016x}"),
    }
}

fn temp_dir_for_prefix(prefix: &str, token: &str) -> String {
    let dir = prefix.rfind('/').map_or("", |i| &prefix[..=i]);
    format!("{dir}.temp-beam-{token}")
}

/// Computes the default temporary directory for a `WriteFiles` transform at `scope`.
#[doc(hidden)]
pub fn default_temp_directory(pipeline: &Pipeline, scope: &str, prefix: &str) -> String {
    temp_dir_for_prefix(prefix, &job_token(pipeline, scope))
}

/// Gives the temporary directory of each output prefix of one write.
#[derive(Clone)]
pub(super) struct TempDirs {
    pub(super) explicit: Option<String>,
    pub(super) token: String,
}

impl TempDirs {
    pub(super) fn for_prefix(&self, prefix: &str) -> String {
        match &self.explicit {
            Some(dir) => dir.clone(),
            None => temp_dir_for_prefix(prefix, &self.token),
        }
    }
}

/// Resolves a key into its output prefix and temporary directory. A prefix that is not
/// valid fails the bundle.
pub(super) fn resolve_destinations(
    resolve: ResolveBytesFn<String>,
    temp_dirs: TempDirs,
) -> ResolveBytesFn<ResolvedDestination> {
    Arc::new(move |key| {
        let prefix = resolve(key)?;
        validate_prefix(&prefix)?;
        let temp_dir = temp_dirs.for_prefix(&prefix);
        Ok(ResolvedDestination { prefix, temp_dir })
    })
}
