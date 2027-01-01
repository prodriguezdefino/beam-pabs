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

use beam_core::options::{
    DebugOptions, OptionsError, PipelineOptionGroup, PipelineOptions, WorkerOptions,
    apply_container_image_overrides,
};
use beam_core::pipeline::{URN_ENV_ANYOF, URN_ENV_DOCKER};
use beam_model::pipeline as proto;
use clap::Args;
use prost::Message;
use serde::{Deserialize, Serialize};

#[test]
fn test_default_options() {
    let opts = PipelineOptions::default();
    assert_eq!(opts.runner, "prism");
    assert_eq!(opts.endpoint, None);
    assert_eq!(opts.job_name, None);
    assert!(!opts.streaming);
}

#[test]
fn test_with_runner() {
    let opts = PipelineOptions::with_runner("dataflow");
    assert_eq!(opts.runner, "dataflow");
    assert_eq!(opts.endpoint, None);
}

#[test]
fn test_parse_standard_options() {
    let opts = PipelineOptions::parse_from([
        "app",
        "--runner=prism",
        "--endpoint=http://localhost:8073",
        "--job_name=my-test-job",
    ]);
    assert_eq!(opts.runner, "prism");
    assert_eq!(opts.endpoint.as_deref(), Some("http://localhost:8073"));
    assert_eq!(opts.job_name.as_deref(), Some("my-test-job"));

    // Verify alias --jobName.
    let opts_alias = PipelineOptions::parse_from(["app", "--jobName=aliased-job"]);
    assert_eq!(opts_alias.job_name.as_deref(), Some("aliased-job"));
}

#[test]
fn test_downcast_to_worker_options() {
    let current_exe = std::env::current_exe().unwrap();
    let binary_str = current_exe.to_str().unwrap();
    let worker_arg = format!("--worker_binary={binary_str}");

    let opts = PipelineOptions::parse_from([
        "app",
        "--runner=prism",
        "--sdk_container_image=apache/beam_rust_sdk:latest",
        &worker_arg,
        "--num_workers=3",
        "--max_num_workers=10",
        "--sdk_harness_container_image_overrides=.*java.*,apache/beam_java21_sdk:latest",
        "--data_buffer_time_limit_ms=100",
        "--state_cache_size_mb=256",
    ]);

    let worker: WorkerOptions = opts.view_as().expect("WorkerOptions should parse");
    assert_eq!(
        worker.sdk_container_image.as_deref(),
        Some("apache/beam_rust_sdk:latest")
    );
    assert_eq!(worker.worker_binary.as_deref(), Some(binary_str));
    assert_eq!(worker.num_workers, Some(3));
    assert_eq!(worker.max_num_workers, Some(10));
    assert_eq!(
        worker.sdk_harness_container_image_overrides,
        vec![".*java.*,apache/beam_java21_sdk:latest".to_string()]
    );
    assert_eq!(worker.data_buffer_time_limit_ms, Some(100));
    assert_eq!(worker.state_cache_size_mb, Some(256));

    // Later reads return the same resolved group.
    let again: WorkerOptions = opts.view_as().expect("WorkerOptions should view");
    assert_eq!(again, worker);
}

#[test]
fn test_worker_options_validation() {
    let opts_invalid_workers =
        PipelineOptions::parse_from(["app", "--num_workers=10", "--max_num_workers=3"]);
    assert!(opts_invalid_workers.view_as::<WorkerOptions>().is_err());

    let opts_equal_workers =
        PipelineOptions::parse_from(["app", "--num_workers=3", "--max_num_workers=3"]);
    assert!(opts_equal_workers.view_as::<WorkerOptions>().is_ok());

    let opts_nonexistent_binary =
        PipelineOptions::parse_from(["app", "--worker_binary=/nonexistent/path/to/binary"]);
    assert!(opts_nonexistent_binary.view_as::<WorkerOptions>().is_err());
}

#[test]
fn worker_log_levels_parse_and_invalid_ones_fail_validation() {
    let valid = PipelineOptions::parse_from([
        "app",
        "--defaultSdkHarnessLogLevel=WARN",
        "--sdk_harness_log_level_overrides=beam_harness::data=debug,beam::io=trace",
    ])
    .view_as::<WorkerOptions>()
    .expect("valid log levels");
    assert_eq!(valid.default_sdk_harness_log_level.as_deref(), Some("WARN"));
    assert_eq!(
        valid.sdk_harness_log_level_overrides,
        ["beam_harness::data=debug", "beam::io=trace"]
    );

    for args in [
        ["app", "--default_sdk_harness_log_level=loud"],
        ["app", "--default_sdk_harness_log_level=   "],
        ["app", "--sdk_harness_log_level_overrides=beam_harness"],
        ["app", "--sdk_harness_log_level_overrides==debug"],
        ["app", "--sdk_harness_log_level_overrides=beam_harness=   "],
        ["app", "--sdk_harness_log_level_overrides=beam_harness=loud"],
    ] {
        let error = PipelineOptions::parse_from(args)
            .view_as::<WorkerOptions>()
            .expect_err("an invalid log level");
        assert!(error.to_string().contains("log_level"), "{args:?}: {error}");
    }
}

#[test]
fn test_resolve_container_image() {
    use beam_core::options::resolve_container_image;

    let overrides = vec![
        ".*java.*,apache/beam_java21_sdk:custom".to_string(),
        "python=apache/beam_python:v2".to_string(),
    ];

    assert_eq!(
        resolve_container_image("apache/beam_java21_sdk:1.2.3.dev", &overrides),
        "apache/beam_java21_sdk:custom"
    );
    assert_eq!(
        resolve_container_image("apache/beam_python3.11_sdk:latest", &overrides),
        "apache/beam_python:v2"
    );
    assert_eq!(
        resolve_container_image("apache/beam_rust_sdk:latest", &overrides),
        "apache/beam_rust_sdk:latest"
    );
    // Preserved when no override matches.
    assert_eq!(
        resolve_container_image("apache/beam_java21_sdk:1.2.3.dev", &[]),
        "apache/beam_java21_sdk:1.2.3.dev"
    );
}

#[test]
fn test_apply_container_image_overrides_docker_and_anyof() {
    let docker_env = |image: &str| proto::Environment {
        urn: URN_ENV_DOCKER.to_string(),
        payload: proto::DockerPayload {
            container_image: image.to_string(),
        }
        .encode_to_vec(),
        ..Default::default()
    };

    let any_of = proto::Environment {
        urn: URN_ENV_ANYOF.to_string(),
        payload: proto::AnyOfEnvironmentPayload {
            environments: vec![docker_env("apache/beam_java21_sdk:latest")],
        }
        .encode_to_vec(),
        ..Default::default()
    };

    let mut components = proto::Components::default();
    components.environments.insert(
        "docker".to_string(),
        docker_env("apache/beam_python3.11_sdk:1"),
    );
    components.environments.insert("anyof".to_string(), any_of);

    apply_container_image_overrides(
        &mut components,
        &[
            ".*java21.*,custom/java:dev".to_string(),
            "python=custom/python:dev".to_string(),
        ],
    );

    let docker =
        proto::DockerPayload::decode(components.environments["docker"].payload.as_slice()).unwrap();
    assert_eq!(docker.container_image, "custom/python:dev");

    let any_of =
        proto::AnyOfEnvironmentPayload::decode(components.environments["anyof"].payload.as_slice())
            .unwrap();
    let nested = proto::DockerPayload::decode(any_of.environments[0].payload.as_slice()).unwrap();
    assert_eq!(nested.container_image, "custom/java:dev");
}

#[test]
fn test_downcast_to_debug_options() {
    let opts = PipelineOptions::parse_from([
        "app",
        "--runner=prism",
        "--experiments=use_runner_v2,enable_metrics",
        "--async_job",
    ]);

    let debug: DebugOptions = opts.view_as().expect("DebugOptions should parse");
    assert_eq!(debug.experiments, vec!["use_runner_v2", "enable_metrics"]);
    assert!(debug.async_job);
}

#[test]
fn async_job_defaults_to_false_and_accepts_flag() {
    let should_wait = |args: &[&str]| {
        let opts = PipelineOptions::parse_from(std::iter::once("app").chain(args.iter().copied()));
        opts.view_as::<DebugOptions>()
            .expect("DebugOptions")
            .should_wait_until_finish()
    };
    assert!(should_wait(&[]));
    assert!(!should_wait(&["--async_job"]));
}

#[derive(Args, Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Default)]
struct CustomRunnerOptions {
    #[arg(long)]
    parallelism: Option<usize>,

    #[arg(long)]
    checkpoint_interval_ms: Option<u64>,
}

impl PipelineOptionGroup for CustomRunnerOptions {
    fn group_name() -> &'static str {
        "CustomRunnerOptions"
    }

    fn validate(&self) -> Result<(), OptionsError> {
        if let Some(p) = self.parallelism
            && p == 0
        {
            return Err(OptionsError::Validation {
                group: Self::group_name(),
                message: "parallelism must be greater than 0".to_string(),
            });
        }
        Ok(())
    }
}

#[test]
fn test_custom_runner_options_dynamic_downcast() {
    let opts = PipelineOptions::parse_from([
        "app",
        "--runner=custom",
        "--parallelism=4",
        "--checkpoint_interval_ms=5000",
    ]);

    let custom: CustomRunnerOptions = opts.view_as().expect("CustomRunnerOptions should downcast");
    assert_eq!(custom.parallelism, Some(4));
    assert_eq!(custom.checkpoint_interval_ms, Some(5000));
}

#[test]
fn test_custom_runner_options_validation_failure() {
    let opts = PipelineOptions::parse_from(["app", "--runner=custom", "--parallelism=0"]);

    let err = opts
        .view_as::<CustomRunnerOptions>()
        .expect_err("parallelism=0 must fail validation");

    match err {
        OptionsError::Validation { group, message } => {
            assert_eq!(group, "CustomRunnerOptions");
            assert!(message.contains("parallelism must be greater than 0"));
        }
        other => panic!("expected Validation error, got: {other:?}"),
    }
}

#[test]
fn test_programmatic_options_injection() {
    let opts = PipelineOptions::with_runner("custom");
    opts.set(CustomRunnerOptions {
        parallelism: Some(8),
        checkpoint_interval_ms: Some(1000),
    })
    .expect("valid options are accepted");

    assert!(opts.contains::<CustomRunnerOptions>());

    let retrieved: CustomRunnerOptions = opts
        .view_as()
        .expect("programmatically set options should be retrieved");
    assert_eq!(retrieved.parallelism, Some(8));
    assert_eq!(retrieved.checkpoint_interval_ms, Some(1000));
}

#[test]
fn a_set_on_a_clone_changes_the_original_but_not_a_fork() {
    let custom = |parallelism| CustomRunnerOptions {
        parallelism: Some(parallelism),
        checkpoint_interval_ms: None,
    };
    let parallelism = |opts: &PipelineOptions| {
        opts.view_as::<CustomRunnerOptions>()
            .expect("set")
            .parallelism
    };
    let original = PipelineOptions::with_runner("custom");
    original.set(custom(1)).expect("valid");

    let fork = original.fork();
    assert_eq!(parallelism(&fork), Some(1));
    fork.set(custom(2)).expect("valid");
    assert_eq!(parallelism(&fork), Some(2));
    assert_eq!(parallelism(&original), Some(1));

    let clone = original.clone();
    clone.set(custom(3)).expect("valid");
    assert_eq!(parallelism(&original), Some(3));
    assert_eq!(parallelism(&fork), Some(2));
}

#[test]
fn test_programmatic_options_are_validated() {
    let opts = PipelineOptions::with_runner("custom");
    let err = opts
        .set(CustomRunnerOptions {
            parallelism: Some(0),
            checkpoint_interval_ms: None,
        })
        .expect_err("invalid options are rejected");

    assert!(matches!(err, OptionsError::Validation { .. }));
    assert!(!opts.contains::<CustomRunnerOptions>());
}

#[test]
fn test_groups_default_without_arguments() {
    let opts = PipelineOptions::default();

    let worker: WorkerOptions = opts.view_as().expect("defaults parse");
    assert_eq!(worker, WorkerOptions::default());

    let debug: DebugOptions = opts.view_as().expect("defaults parse");
    assert!(debug.experiments.is_empty());
    assert!(!debug.async_job);
}

#[test]
fn test_resolved_groups_are_shared_by_clones() {
    let opts = PipelineOptions::parse_from(["app", "--parallelism=4"]);
    let clone = opts.clone();

    let _: CustomRunnerOptions = opts.view_as().expect("parses");
    assert!(clone.contains::<CustomRunnerOptions>());
}

#[test]
fn test_pipeline_options_equality_and_inequality() {
    let opt1 = PipelineOptions::parse_from(["app", "--runner=prism"]);
    let opt2 = PipelineOptions::parse_from(["app", "--runner=prism"]);
    assert_eq!(opt1, opt2);

    let opt_diff_runner = PipelineOptions::parse_from(["app", "--runner=dataflow"]);
    assert_ne!(opt1, opt_diff_runner);

    let opt_diff_args = PipelineOptions::parse_from(["app", "--runner=prism", "--num_workers=2"]);
    assert_ne!(opt1, opt_diff_args);

    let mut opt_streaming = opt1.clone();
    opt_streaming.streaming = true;
    assert_ne!(opt1, opt_streaming);

    let mut opt_endpoint = opt1.clone();
    opt_endpoint.endpoint = Some("localhost:1234".to_string());
    assert_ne!(opt1, opt_endpoint);

    let mut opt_job_name = opt1.clone();
    opt_job_name.job_name = Some("job-xyz".to_string());
    assert_ne!(opt1, opt_job_name);
}

/// The flags of the test binary belong to no option group. Every entry point that reads the
/// process command line ignores them and does not fail.
#[test]
fn process_command_line_entry_points_ignore_undeclared_flags() {
    let _ = PipelineOptions::parse();
    PipelineOptions::try_parse().expect("PipelineOptions::try_parse");
    beam_core::options::try_parse::<WorkerOptions>().expect("try_parse");
    beam_core::options::try_parse_args::<PipelineOptions>().expect("try_parse_args");
}

#[test]
fn a_worker_reads_a_group_that_was_added_to_a_snapshot() {
    use beam_core::options::{HarnessOptions, OptionsSnapshot};

    let worker = WorkerOptions {
        default_sdk_harness_log_level: Some("warn".to_string()),
        element_processing_timeout_minutes: Some(5),
        ..WorkerOptions::default()
    };
    let snapshot = OptionsSnapshot::default()
        .with_group(&worker)
        .expect("a serializable group");
    let decoded = OptionsSnapshot::decode(&snapshot.encode()).expect("decode");
    let options = PipelineOptions::from_snapshot(decoded, HarnessOptions::default())
        .expect("options from the snapshot");

    assert_eq!(
        options.view_as::<WorkerOptions>().expect("worker options"),
        worker
    );
}
