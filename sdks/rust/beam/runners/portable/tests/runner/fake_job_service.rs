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

//! Small fixtures for portable runner tests built on [`beam_test_utils::mock_job_service`].

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process;

use beam::pipeline::Pipeline;
use beam::transforms::Create;
use beam_model::job_management::job_state;
use beam_test_utils::mock_job_service::{FakeJobServer, FakeJobServiceConfig};

pub(crate) struct TempFile(PathBuf);

impl TempFile {
    pub(crate) fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("beam_portable_runner_{name}_{}", process::id()));
        fs::write(&path, b"elf").unwrap();
        Self(path)
    }

    pub(crate) fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

pub(crate) async fn start_fake_job_service(
    final_state: job_state::Enum,
    drain_unimplemented: bool,
    keep_open: bool,
) -> FakeJobServer {
    FakeJobServer::start(FakeJobServiceConfig {
        final_state,
        drain_unimplemented,
        keep_open,
        ..FakeJobServiceConfig::default()
    })
    .await
}

pub(crate) fn seed_pipeline() -> Pipeline {
    let p = Pipeline::new();
    let _ = p.apply("Seed", Create::new(vec![1i64, 2, 3]));
    p
}
