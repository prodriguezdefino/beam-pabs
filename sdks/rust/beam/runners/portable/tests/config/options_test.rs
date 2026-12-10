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

//! Pure unit tests for `PortableOptions`, `EnvironmentType`, and `portable_pipeline_options`.

use std::iter;

use beam::options::{OptionsError, PipelineOptions, WorkerOptions};
use beam::pipeline::DockerEnvironment;
use beam_runner_portable::{
    EnvironmentType, PortableOptions, docker_environment_for_portable, portable_pipeline_options,
};
use prost_types::value::Kind;

fn options(args: &[&str]) -> PipelineOptions {
    let argv = iter::once("app").chain(args.iter().copied());
    PipelineOptions::parse_from(argv)
}

fn portable(
    environment_type: Option<EnvironmentType>,
    environment_config: Option<&str>,
) -> PortableOptions {
    PortableOptions {
        environment_type,
        environment_config: environment_config.map(str::to_string),
        ..PortableOptions::default()
    }
}

fn worker(sdk_container_image: Option<&str>, worker_binary: Option<&str>) -> WorkerOptions {
    WorkerOptions {
        sdk_container_image: sdk_container_image.map(str::to_string),
        worker_binary: worker_binary.map(str::to_string),
        ..WorkerOptions::default()
    }
}

fn docker(image: &str, worker_binary: Option<&str>) -> DockerEnvironment {
    DockerEnvironment {
        image: image.to_string(),
        worker_binary: worker_binary.map(str::to_string),
    }
}

#[test]
fn portable_options_defaults_predicates_and_cli_parsing() {
    let defaults = PortableOptions::default();
    assert_eq!(defaults.environment_type, None);
    assert_eq!(defaults.environment_config, None);
    assert_eq!(defaults.output_executable_path, None);
    assert_eq!(defaults.sdk_worker_parallelism, None);
    assert_eq!(defaults.environment_cache_millis, None);
    assert_eq!(defaults.environment_expiration_millis, None);
    assert_eq!(defaults.load_balance_bundles, None);
    assert_eq!(defaults.retain_docker_containers, None);
    assert!(defaults.runner_option.is_empty());
    assert!(!defaults.is_docker());
    assert!(!defaults.is_loopback());
    assert_eq!(
        defaults.container_image("fallback:latest"),
        "fallback:latest"
    );

    let docker_env = portable(Some(EnvironmentType::Docker), Some("my-image:v1"));
    assert!(docker_env.is_docker());
    assert!(!docker_env.is_loopback());
    assert_eq!(docker_env.container_image("fallback:latest"), "my-image:v1");

    let blank = portable(Some(EnvironmentType::Docker), Some("   "));
    assert_eq!(blank.container_image("fallback:latest"), "fallback:latest");

    let loopback = portable(Some(EnvironmentType::Loopback), None);
    assert!(loopback.is_loopback());
    assert!(!loopback.is_docker());

    let parsed: PortableOptions = options(&[
        "--runner=portable",
        "--environment_type=docker",
        "--environment_config=apache/beam_rust_sdk:custom",
        "--output_executable_path=/tmp/job.jar",
        "--sdk_worker_parallelism=4",
        "--environment_cache_millis=60000",
        "--environment_expiration_millis=120000",
        "--load_balance_bundles",
        "--retain_docker_containers=false",
        "--runner_option=maxBundleTimeMills=5000",
        "--runnerOption=flink-conf-dir=/etc/flink",
    ])
    .view_as()
    .expect("PortableOptions parses");
    assert_eq!(parsed.environment_type, Some(EnvironmentType::Docker));
    assert_eq!(
        parsed.environment_config.as_deref(),
        Some("apache/beam_rust_sdk:custom")
    );
    assert_eq!(
        parsed.output_executable_path.as_deref(),
        Some("/tmp/job.jar")
    );
    assert_eq!(parsed.sdk_worker_parallelism, Some(4));
    assert_eq!(parsed.environment_cache_millis, Some(60_000));
    assert_eq!(parsed.environment_expiration_millis, Some(120_000));
    assert_eq!(parsed.load_balance_bundles, Some(true));
    assert_eq!(parsed.retain_docker_containers, Some(false));
    assert_eq!(
        parsed.runner_option,
        vec![
            "maxBundleTimeMills=5000".to_string(),
            "flink-conf-dir=/etc/flink".to_string(),
        ]
    );

    // camelCase aliases parse identically to snake_case flags.
    let camel: PortableOptions = options(&[
        "--outputExecutablePath=/tmp/camel.jar",
        "--sdkWorkerParallelism=3",
        "--environmentCacheMillis=30000",
        "--environmentExpirationMillis=90000",
        "--loadBalanceBundles=true",
        "--retainDockerContainers=true",
        "--runnerOption=foo=bar",
    ])
    .view_as()
    .expect("camelCase PortableOptions parses");
    assert_eq!(
        camel.output_executable_path.as_deref(),
        Some("/tmp/camel.jar")
    );
    assert_eq!(camel.sdk_worker_parallelism, Some(3));
    assert_eq!(camel.environment_cache_millis, Some(30_000));
    assert_eq!(camel.environment_expiration_millis, Some(90_000));
    assert_eq!(camel.load_balance_bundles, Some(true));
    assert_eq!(camel.retain_docker_containers, Some(true));
    assert_eq!(camel.runner_option, vec!["foo=bar".to_string()]);
}

#[test]
fn optional_bool_flags_support_absent_bare_and_explicit_values() {
    let absent: PortableOptions = options(&[]).view_as().unwrap();
    assert_eq!(absent.retain_docker_containers, None);
    assert_eq!(absent.load_balance_bundles, None);

    let bare: PortableOptions = options(&[
        "--retain_docker_containers",
        "--load_balance_bundles",
        "--job_name=after_bare",
    ])
    .view_as()
    .unwrap();
    assert_eq!(bare.retain_docker_containers, Some(true));
    assert_eq!(bare.load_balance_bundles, Some(true));

    let explicit_false: PortableOptions = options(&[
        "--retain_docker_containers=false",
        "--load_balance_bundles",
        "false",
    ])
    .view_as()
    .unwrap();
    assert_eq!(explicit_false.retain_docker_containers, Some(false));
    assert_eq!(explicit_false.load_balance_bundles, Some(false));
}

#[test]
fn portable_options_validation_enforces_bounds_and_formats() {
    let cases = [
        vec!["--output_executable_path=   "],
        vec!["--output_executable_path= /tmp/job.jar "],
        vec!["--sdk_worker_parallelism=2147483648"],
        vec!["--environment_cache_millis=2147483648"],
        vec!["--environment_expiration_millis=2147483648"],
        vec!["--runner_option=missing_equals"],
        vec!["--runner_option==val"],
        vec!["--runner_option=1bad=val"],
        vec!["--runner_option= bad=val"],
        vec!["--runner_option=bad!=val"],
        vec!["--runner_option=foo--bar=val"],
        vec!["--runner_option=foo_=val"],
        vec!["--runner_option=foo-=val"],
        vec!["--runner_option=runner=flink"],
        vec!["--runner_option=runnerOption=x"],
        vec!["--runner_option=endpoint=http://localhost:8099"],
        vec!["--runner_option=rustOptions=x"],
        vec!["--runner_option=rebuild_graph=x"],
    ];
    for args in cases {
        let err = options(&args).view_as::<PortableOptions>().unwrap_err();
        assert!(
            matches!(err, OptionsError::Validation { .. }),
            "{args:?}: {err:?}"
        );
    }

    // Internal keys and CLI keys get accurate reserved-key hints.
    let internal_err = options(&["--runner_option=rustOptions=x"])
        .view_as::<PortableOptions>()
        .unwrap_err()
        .to_string();
    assert!(internal_err.contains("internal SDK use"), "{internal_err}");
    let cli_err = options(&["--runner_option=endpoint=http://localhost:8099"])
        .view_as::<PortableOptions>()
        .unwrap_err()
        .to_string();
    assert!(cli_err.contains("pass --endpoint instead"), "{cli_err}");

    // Zero is valid for sdk_worker_parallelism ("auto") and cache/expiration millis ("disabled").
    let zeros: PortableOptions = options(&[
        "--sdk_worker_parallelism=0",
        "--environment_cache_millis=0",
        "--environment_expiration_millis=0",
    ])
    .view_as()
    .unwrap();
    assert_eq!(zeros.sdk_worker_parallelism, Some(0));

    // Duplicate --runner_option with conflicting values fails with OptionsError::Conflict.
    let err = options(&[
        "--runner_option=maxBundleSize=1000",
        "--runner_option=max_bundle_size=2000",
    ])
    .view_as::<PortableOptions>()
    .unwrap_err();
    assert!(
        matches!(err, OptionsError::Conflict { ref key, .. } if key == "max_bundle_size"),
        "{err:?}"
    );
}

#[test]
fn portable_pipeline_options_expands_runner_options_and_rejects_conflicts() {
    let opts = options(&[
        "--runner=portable",
        "--endpoint=127.0.0.1:8099",
        "--sdk_worker_parallelism=2",
        "--retain_docker_containers",
        "--runner_option=maxBundleTimeMills=5000",
        "--runner_option=flink-conf-dir=/etc/flink",
        "--runner_option=fileInputSplitMaxSizeMB=64",
        "--runner_option=max_bundle_time_mills=5000",
    ]);
    let portable_opts: PortableOptions = opts.view_as().unwrap();
    let snapshot = opts.snapshot().unwrap();
    let proto = portable_pipeline_options(&snapshot, &portable_opts.runner_option).unwrap();

    assert!(
        !proto.fields.contains_key("beam:option:runner_option:v1"),
        "raw runner_option list must not be sent as a portable option"
    );
    assert!(
        !proto.fields.contains_key("beam:option:endpoint:v1"),
        "endpoint must be stripped so Java job servers do not parse it as AwsOptions.endpoint"
    );
    assert!(
        !proto.fields.contains_key("beam:option:runner:v1"),
        "runner must remain omitted from portable flat options"
    );
    assert_eq!(
        proto.fields["beam:option:sdk_worker_parallelism:v1"].kind,
        Some(Kind::StringValue("2".to_string()))
    );
    assert_eq!(
        proto.fields["beam:option:retain_docker_containers:v1"].kind,
        Some(Kind::BoolValue(true))
    );
    assert_eq!(
        proto.fields["beam:option:max_bundle_time_mills:v1"].kind,
        Some(Kind::StringValue("5000".to_string()))
    );
    assert_eq!(
        proto.fields["beam:option:flink_conf_dir:v1"].kind,
        Some(Kind::StringValue("/etc/flink".to_string()))
    );
    assert_eq!(
        proto.fields["beam:option:file_input_split_max_size_m_b:v1"].kind,
        Some(Kind::StringValue("64".to_string()))
    );

    // Colliding with a set typed option at a different value fails with Conflict.
    let err =
        portable_pipeline_options(&snapshot, &["sdkWorkerParallelism=4".to_string()]).unwrap_err();
    assert!(
        matches!(err, OptionsError::Conflict { ref key, .. } if key == "sdk_worker_parallelism"),
        "{err:?}"
    );

    // Repeating a set typed option at the same value fails with a clear Validation error.
    let err =
        portable_pipeline_options(&snapshot, &["sdkWorkerParallelism=2".to_string()]).unwrap_err();
    assert!(matches!(err, OptionsError::Validation { .. }), "{err:?}");

    // Supplying an unset declared typed option through --runner_option also fails Validation.
    let err = portable_pipeline_options(
        &snapshot,
        &["outputExecutablePath=/tmp/out.jar".to_string()],
    )
    .unwrap_err();
    assert!(matches!(err, OptionsError::Validation { .. }), "{err:?}");

    // Colliding with a list-valued typed option returns Validation without leaking prost Debug.
    let list_opts = options(&["--experiments=use_runner_v2"]);
    let list_snapshot = list_opts.snapshot().unwrap();
    let err = portable_pipeline_options(&list_snapshot, &["experiments=beam_fn_api".to_string()])
        .unwrap_err();
    assert!(matches!(err, OptionsError::Validation { .. }), "{err:?}");
    assert!(!err.to_string().contains("ListValue"), "{err}");
}

#[test]
fn portable_docker_resolution_rules() {
    assert_eq!(
        docker_environment_for_portable(&portable(None, None), &worker(None, None)),
        Ok(None)
    );
    assert_eq!(
        docker_environment_for_portable(&portable(None, Some("   ")), &worker(Some("  "), None)),
        Ok(None)
    );
    assert_eq!(
        docker_environment_for_portable(&portable(None, None), &worker(None, Some("/out/bin"))),
        Ok(None)
    );
    assert_eq!(
        docker_environment_for_portable(
            &portable(None, Some("registry/rust:1")),
            &worker(Some("registry/rust:1"), None)
        ),
        Ok(Some(docker("registry/rust:1", None)))
    );
    assert_eq!(
        docker_environment_for_portable(
            &portable(Some(EnvironmentType::External), Some("localhost:50000")),
            &worker(Some("registry/rust:1"), None)
        ),
        Ok(None)
    );
    let err = docker_environment_for_portable(
        &portable(None, Some("registry/a:1")),
        &worker(Some("registry/b:2"), Some("/out/bin")),
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("registry/a:1") && err.contains("registry/b:2"),
        "{err}"
    );
}
