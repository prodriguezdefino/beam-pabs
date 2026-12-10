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

//! Integration tests for `PortableRunner` and `PortableJob` against an in-process fake JobService.

use std::collections::HashMap;
use std::time::Duration;

use beam::options::PipelineOptions;
use beam::pipeline::{
    URN_ARTIFACT_TYPE_FILE, URN_ENV_DOCKER, URN_ENV_EXTERNAL, URN_RUST_ARTIFACT_ROLE_WORKER_BINARY,
};
use beam::runners::{
    JobHandle, JobState, PipelineRunner, RunnerError, registered_runners, runner_for,
};
use beam_model::job_management::job_state;
use beam_model::pipeline::{ArtifactFilePayload, DockerPayload, ExternalPayload, ProcessPayload};
use beam_runner_portable::{PortableRunner, PortableRunnerError, URN_ENV_PROCESS};
use prost::Message;
use prost_types::value::Kind;

use super::fake_job_service::{TempFile, seed_pipeline, start_fake_job_service};

#[test]
fn portable_runner_registers_in_inventory() {
    let runners = registered_runners();
    assert!(runners.contains(&"portable"), "{runners:?}");
    assert!(runners.contains(&"portablerunner"), "{runners:?}");

    assert!(runner_for(&PipelineOptions::parse_from(["app", "--runner=portable"])).is_ok());
    assert!(
        runner_for(&PipelineOptions::parse_from([
            "app",
            "--runner=PortableRunner"
        ]))
        .is_ok()
    );
}

#[tokio::test]
async fn portable_runner_binds_all_four_environments_and_forwards_options() {
    let binary = TempFile::new("all_envs");

    // 1. PROCESS environment with env map, os, arch, worker_binary, and --runner_option
    let server = start_fake_job_service(job_state::Enum::Done, false, false).await;
    let opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", server.endpoint),
        "--job_name=process_job",
        "--environment_type=PROCESS",
        r#"--environment_config={"os":"linux","arch":"amd64","command":"/opt/beam/boot","env":{"FOO":"bar"}}"#,
        &format!("--worker_binary={}", binary.path()),
        "--sdk_worker_parallelism=2",
        "--output_executable_path=/tmp/out.jar",
        "--runner_option=maxBundleTimeMills=2500",
    ]);
    let runner = PortableRunner::with_options(opts);
    let result = seed_pipeline()
        .run_with_runner(&runner)
        .await
        .expect("PROCESS run");
    assert_eq!(result.state, JobState::Done);

    let req = server
        .prepared
        .lock()
        .unwrap()
        .take()
        .expect("prepare called");
    assert_eq!(req.job_name, "process_job");
    let env = req
        .pipeline
        .unwrap()
        .components
        .unwrap()
        .environments
        .remove("env_portable_process")
        .expect("process environment bound");
    assert_eq!(env.urn, URN_ENV_PROCESS);
    let payload = ProcessPayload::decode(env.payload.as_slice()).unwrap();
    assert_eq!(payload.os, "linux");
    assert_eq!(payload.arch, "amd64");
    assert_eq!(payload.command, "/opt/beam/boot");
    assert_eq!(
        payload.env,
        HashMap::from([("FOO".to_string(), "bar".to_string())])
    );
    assert_eq!(env.dependencies.len(), 1);
    assert_eq!(env.dependencies[0].type_urn, URN_ARTIFACT_TYPE_FILE);
    assert_eq!(
        env.dependencies[0].role_urn,
        URN_RUST_ARTIFACT_ROLE_WORKER_BINARY
    );
    let dep = ArtifactFilePayload::decode(env.dependencies[0].type_payload.as_slice()).unwrap();
    assert_eq!(dep.path, binary.path());
    assert_eq!(
        *server.staged_bytes.lock().unwrap(),
        b"elf",
        "worker_binary must be streamed to the distinct artifact_staging_endpoint port"
    );

    let fields = req.pipeline_options.unwrap().fields;
    assert_eq!(
        fields["beam:option:output_executable_path:v1"].kind,
        Some(Kind::StringValue("/tmp/out.jar".to_string()))
    );
    assert_eq!(
        fields["beam:option:sdk_worker_parallelism:v1"].kind,
        Some(Kind::StringValue("2".to_string()))
    );
    assert_eq!(
        fields["beam:option:max_bundle_time_mills:v1"].kind,
        Some(Kind::StringValue("2500".to_string()))
    );
    assert!(!fields.contains_key("beam:option:runner_option:v1"));
    assert!(!fields.contains_key("beam:option:endpoint:v1"));
    assert_eq!(
        fields["beam:option:job_name:v1"].kind,
        Some(Kind::StringValue("process_job".to_string()))
    );

    // 1b. PROCESS JSON with explicit null optional fields succeeds.
    let process_null_opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", server.endpoint),
        "--environment_type=PROCESS",
        r#"--environment_config={"os":null,"arch":null,"command":"/opt/beam/boot","env":null}"#,
    ]);
    seed_pipeline()
        .run_with_runner(&PortableRunner::with_options(process_null_opts))
        .await
        .expect("PROCESS run with explicit null fields succeeds");
    let req = server.prepared.lock().unwrap().take().expect("prepare");
    let fields = req.pipeline_options.unwrap().fields;
    assert_eq!(
        fields["beam:option:job_name:v1"].kind,
        Some(Kind::StringValue("rust_beam_job".to_string()))
    );
    let env = req
        .pipeline
        .unwrap()
        .components
        .unwrap()
        .environments
        .remove("env_portable_process")
        .expect("process env");
    let payload = ProcessPayload::decode(env.payload.as_slice()).unwrap();
    assert_eq!(payload.os, "");
    assert_eq!(payload.arch, "");
    assert_eq!(payload.command, "/opt/beam/boot");
    assert!(payload.env.is_empty());

    // 2. DOCKER environment
    let docker_opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", server.endpoint),
        "--environment_type=DOCKER",
        "--environment_config=my/rust-sdk:v1",
        "--retain_docker_containers",
    ]);
    seed_pipeline()
        .run_with_runner(&PortableRunner::with_options(docker_opts))
        .await
        .expect("DOCKER run");
    let req = server
        .prepared
        .lock()
        .unwrap()
        .take()
        .expect("prepare called");
    let env = req
        .pipeline
        .unwrap()
        .components
        .unwrap()
        .environments
        .remove("env_portable_docker")
        .expect("docker environment bound");
    assert_eq!(env.urn, URN_ENV_DOCKER);
    assert_eq!(
        DockerPayload::decode(env.payload.as_slice())
            .unwrap()
            .container_image,
        "my/rust-sdk:v1"
    );
    assert_eq!(
        req.pipeline_options.unwrap().fields["beam:option:retain_docker_containers:v1"].kind,
        Some(Kind::BoolValue(true))
    );

    // 3. EXTERNAL environment with --async_job
    let ext_opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", server.endpoint),
        "--environment_type=EXTERNAL",
        "--environment_config=  worker-pool:50000  ",
        "--async_job",
    ]);
    let async_res = seed_pipeline()
        .run_with_runner(&PortableRunner::with_options(ext_opts))
        .await
        .expect("EXTERNAL async run");
    assert_eq!(async_res.state, JobState::Running);
    let req = server
        .prepared
        .lock()
        .unwrap()
        .take()
        .expect("prepare called");
    let env = req
        .pipeline
        .unwrap()
        .components
        .unwrap()
        .environments
        .remove("env_portable_external")
        .expect("external environment bound");
    assert_eq!(env.urn, URN_ENV_EXTERNAL);
    assert_eq!(
        ExternalPayload::decode(env.payload.as_slice())
            .unwrap()
            .endpoint
            .unwrap()
            .url,
        "worker-pool:50000"
    );

    // 4. LOOPBACK environment binds an in-process WorkerPool endpoint
    let loopback_opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", server.endpoint),
    ]);
    let lb_res = seed_pipeline()
        .run_with_runner(&PortableRunner::with_options(loopback_opts))
        .await
        .expect("LOOPBACK run");
    assert_eq!(lb_res.state, JobState::Done);
    let req = server
        .prepared
        .lock()
        .unwrap()
        .take()
        .expect("prepare called");
    let env = req
        .pipeline
        .unwrap()
        .components
        .unwrap()
        .environments
        .remove("env_portable_external")
        .expect("loopback binds external env pointing at local WorkerPool");
    let url = ExternalPayload::decode(env.payload.as_slice())
        .unwrap()
        .endpoint
        .unwrap()
        .url;
    assert!(url.starts_with("127.0.0.1:"), "{url}");
}

#[tokio::test]
async fn portable_job_handle_supports_state_cancel_drain_and_wait() {
    let server = start_fake_job_service(job_state::Enum::Done, true, false).await;
    let opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", server.endpoint),
        "--environment_type=EXTERNAL",
        "--environment_config=localhost:50000",
    ]);
    let runner = PortableRunner::with_options(opts);
    let handle: Box<dyn JobHandle> = runner.submit(&seed_pipeline()).await.expect("submit");
    assert_eq!(handle.job_id(), "job-1");
    assert_eq!(handle.state().await.unwrap(), JobState::Running);
    let _ = handle.metrics().await.unwrap();

    handle.cancel().await.unwrap();
    assert_eq!(*server.cancelled.lock().unwrap(), vec!["job-1".to_string()]);

    let drain_err = handle.drain().await.unwrap_err();
    assert!(
        matches!(
            drain_err,
            RunnerError::Unsupported {
                runner: "portable",
                operation: "drain"
            }
        ),
        "{drain_err:?}"
    );

    let done = handle.wait_until_finish(None).await.unwrap();
    assert_eq!(done.state, JobState::Done);

    // Implemented drain returns Ok(()) and wait_until_finish(Some(timeout)) returns Running.
    let open_server = start_fake_job_service(job_state::Enum::Running, false, true).await;
    let open_opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", open_server.endpoint),
        "--environment_type=EXTERNAL",
        "--environment_config=localhost:50000",
    ]);
    let open_handle = PortableRunner::with_options(open_opts)
        .submit(&seed_pipeline())
        .await
        .expect("submit");
    open_handle.drain().await.expect("drain succeeds");
    let timed_out = open_handle
        .wait_until_finish(Some(Duration::from_millis(50)))
        .await
        .expect("timeout returns non-terminal state");
    assert_eq!(timed_out.state, JobState::Running);

    // PortableRunner with --runner_option=attachedMode=false detaches on UNSPECIFIED without hang.
    let detached_server = start_fake_job_service(job_state::Enum::Unspecified, true, true).await;
    let detached_opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", detached_server.endpoint),
        "--environment_type=EXTERNAL",
        "--environment_config=localhost:50000",
        "--runner_option=attachedMode=false",
    ]);
    let detached_res = seed_pipeline()
        .run_with_runner(&PortableRunner::with_options(detached_opts))
        .await
        .expect("portable runner with attachedMode=false returns on UNSPECIFIED");
    assert_eq!(detached_res.state, JobState::Unknown);

    // PortableRunner::run maps Cancelled terminal state to an error.
    let cancel_server = start_fake_job_service(job_state::Enum::Cancelled, true, false).await;
    let cancel_opts = PipelineOptions::parse_from([
        "app",
        "--runner=portable",
        &format!("--endpoint={}", cancel_server.endpoint),
        "--environment_type=EXTERNAL",
        "--environment_config=localhost:50000",
    ]);
    let cancel_err = seed_pipeline()
        .run_with_runner(&PortableRunner::with_options(cancel_opts))
        .await
        .expect_err("cancelled run returns JobCancelled");
    assert!(cancel_err.to_string().contains("cancelled"), "{cancel_err}");
}

#[tokio::test]
async fn portable_runner_rejects_invalid_configurations() {
    let cases = [
        (vec!["app", "--runner=portable"], "--endpoint"),
        (
            vec!["app", "--runner=portable", "--endpoint=   "],
            "--endpoint",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--async_job",
            ],
            "LOOPBACK",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--output_executable_path=/tmp/out.jar",
            ],
            "LOOPBACK",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--runner_option=attachedMode=false",
            ],
            "LOOPBACK",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--environment_type=EXTERNAL",
            ],
            "--environment_config",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--environment_type=PROCESS",
            ],
            "PROCESS",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--environment_type=PROCESS",
                "--environment_config={not json}",
            ],
            "PROCESS",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--environment_type=PROCESS",
                r#"--environment_config={"command":"   "}"#,
            ],
            "command",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--job_name=   ",
            ],
            "--job_name",
        ),
        (
            vec![
                "app",
                "--runner=portable",
                "--endpoint=localhost:8099",
                "--environment_type=PROCESS",
                r#"--environment_config={"command":"/bin/boot","cmd":"typo"}"#,
            ],
            "unknown field",
        ),
    ];

    for (args, expected) in cases {
        let runner = PortableRunner::with_options(PipelineOptions::parse_from(args));
        let err = seed_pipeline()
            .run_with_runner(&runner)
            .await
            .expect_err("invalid PortableRunner options must fail");
        assert!(
            matches!(&err, RunnerError::Execution(src) if src.downcast_ref::<PortableRunnerError>().is_some()),
            "expected PortableRunnerError source, got: {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(expected),
            "expected error containing '{expected}', got: {msg}"
        );
    }
}
