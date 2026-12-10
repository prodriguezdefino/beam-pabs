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

//! Execution environment and portable JobService options.

use std::collections::{HashMap, HashSet};
use std::fmt;

use beam::options::{
    OptionGroupRegistration, OptionsError, OptionsSnapshot, PipelineOptionGroup,
    SDK_OPTIONS_OPTION, WorkerOptions,
};
use beam::pipeline::DockerEnvironment;
use clap::{Args, ValueEnum};
use prost_types::{Struct, Value as ProtoValue, value::Kind};
use serde::{Deserialize, Serialize};
use tracing::warn;

/// Display data namespace for portable runner options.
const OPTION_NAMESPACE_PORTABLE: &str = "beam:option:portable:v1";

/// Prefix and suffix of portable pipeline option URNs in `PrepareJobRequest.pipeline_options`.
const OPTION_URN_PREFIX: &str = "beam:option:";
const OPTION_URN_SUFFIX: &str = ":v1";

/// Maximum value accepted by Java `int` fields on portable job servers.
const MAX_JAVA_INT: u32 = i32::MAX as u32;

/// Execution environment type for portable runners.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[value(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EnvironmentType {
    /// Worker runs inside a Docker container.
    Docker,
    /// Worker runs in the submitting process over loopback.
    Loopback,
    /// Worker runs as an external subprocess.
    Process,
    /// Worker runs in an external worker pool service.
    External,
}

impl EnvironmentType {
    /// Returns the uppercase name used in Beam Runner API conventions.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Docker => "DOCKER",
            Self::Loopback => "LOOPBACK",
            Self::Process => "PROCESS",
            Self::External => "EXTERNAL",
        }
    }
}

impl fmt::Display for EnvironmentType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Execution environment and JobService options for portable runners.
#[derive(Args, Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PortableOptions {
    /// Environment type that runs worker bundles: `LOOPBACK`, `DOCKER`, `PROCESS`, or `EXTERNAL`.
    #[arg(long, value_enum, ignore_case = true)]
    pub environment_type: Option<EnvironmentType>,

    /// Environment configuration payload: a container image URL, external pool address, or
    /// `PROCESS` JSON.
    #[arg(long)]
    pub environment_config: Option<String>,

    /// Path where the job server writes a self-contained executable JAR instead of running the job.
    #[arg(long, alias = "outputExecutablePath")]
    pub output_executable_path: Option<String>,

    /// Number of SDK worker processes per worker node (`0` lets the runner choose).
    #[arg(long, alias = "sdkWorkerParallelism")]
    pub sdk_worker_parallelism: Option<u32>,

    /// Environment cache duration in milliseconds (`0` disables caching).
    #[arg(long, alias = "environmentCacheMillis")]
    pub environment_cache_millis: Option<u32>,

    /// Environment expiration duration in milliseconds (`0` disables expiration).
    #[arg(long, alias = "environmentExpirationMillis")]
    pub environment_expiration_millis: Option<u32>,

    /// Distribute bundles across free SDK workers instead of pinning workers to runner tasks.
    #[arg(
        long,
        alias = "loadBalanceBundles",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub load_balance_bundles: Option<bool>,

    /// Keep worker Docker containers after the job finishes for post-run inspection.
    #[arg(
        long,
        alias = "retainDockerContainers",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub retain_docker_containers: Option<bool>,

    /// Extra runner option as `key=value` forwarded as `beam:option:<snake_key>:v1`.
    #[arg(long, alias = "runnerOption")]
    #[serde(default)]
    pub runner_option: Vec<String>,
}

impl PortableOptions {
    /// Returns `true` if the environment type is `DOCKER`.
    pub fn is_docker(&self) -> bool {
        self.environment_type == Some(EnvironmentType::Docker)
    }

    /// Returns `true` if the environment type is `LOOPBACK`.
    pub fn is_loopback(&self) -> bool {
        self.environment_type == Some(EnvironmentType::Loopback)
    }

    /// Returns the environment configuration as container image, or `default` if blank.
    pub fn container_image<'a>(&'a self, default: &'a str) -> &'a str {
        self.environment_config
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default)
    }

    /// Returns `--output_executable_path`, if set and non-empty.
    pub(crate) fn output_executable_path(&self) -> Option<&str> {
        self.output_executable_path
            .as_deref()
            .filter(|s| !s.is_empty())
    }
}

inventory::submit! { OptionGroupRegistration::of::<PortableOptions>() }

impl PipelineOptionGroup for PortableOptions {
    const NAMESPACE: &'static str = OPTION_NAMESPACE_PORTABLE;

    fn group_name() -> &'static str {
        "PortableOptions"
    }

    fn validate(&self) -> Result<(), OptionsError> {
        if let Some(path) = &self.output_executable_path {
            if path.trim().is_empty() {
                return Err(validation_error("--output_executable_path cannot be blank"));
            }
            if path != path.trim() {
                return Err(validation_error(
                    "--output_executable_path cannot have leading or trailing whitespace",
                ));
            }
        }
        check_java_int("--sdk_worker_parallelism", self.sdk_worker_parallelism)?;
        check_java_int("--environment_cache_millis", self.environment_cache_millis)?;
        check_java_int(
            "--environment_expiration_millis",
            self.environment_expiration_millis,
        )?;
        let _ = parse_runner_options(&self.runner_option)?;
        Ok(())
    }
}

fn validation_error(message: impl Into<String>) -> OptionsError {
    OptionsError::Validation {
        group: PortableOptions::group_name(),
        message: message.into(),
    }
}

fn check_java_int(flag: &str, value: Option<u32>) -> Result<(), OptionsError> {
    if let Some(n) = value
        && n > MAX_JAVA_INT
    {
        return Err(validation_error(format!(
            "{flag} ({n}) exceeds maximum Java 32-bit integer ({MAX_JAVA_INT})"
        )));
    }
    Ok(())
}

/// Parses and deduplicates `--runner_option key=value` entries into normalized `(key, value)` pairs.
fn parse_runner_options(entries: &[String]) -> Result<Vec<(String, String)>, OptionsError> {
    let mut seen: HashMap<String, String> = HashMap::with_capacity(entries.len());
    let mut parsed = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some((raw_key, raw_value)) = entry.split_once('=') else {
            return Err(validation_error(format!(
                "--runner_option '{entry}' must have the form key=value"
            )));
        };
        let key = normalize_runner_option_key(raw_key)?;
        match seen.get(&key) {
            Some(existing) if existing != raw_value => {
                return Err(OptionsError::Conflict {
                    key,
                    first: existing.clone(),
                    second: raw_value.to_string(),
                });
            }
            Some(_) => {}
            None => {
                seen.insert(key.clone(), raw_value.to_string());
                parsed.push((key, raw_value.to_string()));
            }
        }
    }
    Ok(parsed)
}

/// Normalizes a `--runner_option` key to `lower_snake_case` matching Guava `CaseFormat`
/// so Java `PipelineOptionsTranslation.fromProto` reconstructs camelCase names (including
/// uppercase acronyms like `fileInputSplitMaxSizeMB`).
fn normalize_runner_option_key(raw: &str) -> Result<String, OptionsError> {
    let valid_chars = raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    let no_double_sep = !raw
        .as_bytes()
        .windows(2)
        .any(|w| matches!(w[0], b'_' | b'-') && matches!(w[1], b'_' | b'-'));
    if !raw.starts_with(|c: char| c.is_ascii_alphabetic())
        || !raw.ends_with(|c: char| c.is_ascii_alphanumeric())
        || !valid_chars
        || !no_double_sep
    {
        return Err(validation_error(format!(
            "--runner_option key '{raw}' must start with an ASCII letter, end with an ASCII \
             letter or digit, and contain only ASCII letters, digits, or single '_'/'-' separators"
        )));
    }
    let mut normalized = String::with_capacity(raw.len() + 4);
    for (idx, ch) in raw.chars().enumerate() {
        if ch == '-' {
            normalized.push('_');
        } else if ch.is_ascii_uppercase() {
            if idx > 0 && !normalized.ends_with('_') {
                normalized.push('_');
            }
            normalized.push(ch.to_ascii_lowercase());
        } else {
            normalized.push(ch);
        }
    }
    match normalized.as_str() {
        "runner" | "endpoint" => Err(validation_error(format!(
            "--runner_option key '{raw}' is reserved; pass --{normalized} instead"
        ))),
        "runner_option" | "rebuild_graph" | SDK_OPTIONS_OPTION => Err(validation_error(format!(
            "--runner_option key '{raw}' is reserved for internal SDK use"
        ))),
        _ => Ok(normalized),
    }
}

fn option_urn(key: &str) -> String {
    format!("{OPTION_URN_PREFIX}{key}{OPTION_URN_SUFFIX}")
}

fn scalar_proto_value(value: &ProtoValue) -> Option<String> {
    match &value.kind {
        Some(Kind::StringValue(s)) => Some(s.clone()),
        Some(Kind::BoolValue(b)) => Some(b.to_string()),
        Some(Kind::NumberValue(n)) => Some(n.to_string()),
        Some(Kind::NullValue(_)) | None => Some("null".to_string()),
        Some(Kind::ListValue(_) | Kind::StructValue(_)) => None,
    }
}

/// Builds the protobuf `Struct` for `PrepareJobRequest.pipeline_options` from `snapshot` and
/// any `--runner_option` overrides.
///
/// Removes `beam:option:runner_option:v1` and `beam:option:endpoint:v1` from the top-level
/// portable struct (they stay inside `rust_options`), and expands each `key=value` into
/// `beam:option:<snake_key>:v1`. Rejects keys already declared by any typed option group in
/// `snapshot`.
pub fn portable_pipeline_options(
    snapshot: &OptionsSnapshot,
    runner_options: &[String],
) -> Result<Struct, OptionsError> {
    let mut proto = snapshot.to_proto_struct()?;
    proto.fields.remove(&option_urn("runner_option"));
    // Strip Beam's JobService endpoint so Java job servers do not parse it as AwsOptions.endpoint.
    proto.fields.remove(&option_urn("endpoint"));
    let declared_keys: HashSet<&str> = snapshot
        .groups()
        .flat_map(|(_, group)| group.values().keys().map(String::as_str))
        .collect();
    for (key, value) in parse_runner_options(runner_options)? {
        let urn = option_urn(&key);
        if let Some(existing) = proto.fields.get(&urn) {
            if let Some(existing_str) = scalar_proto_value(existing)
                && existing_str != value
            {
                return Err(OptionsError::Conflict {
                    key,
                    first: existing_str,
                    second: value,
                });
            }
            return Err(validation_error(format!(
                "--runner_option key '{key}' is already set as a typed option; pass --{key} \
                 only once"
            )));
        }
        if declared_keys.contains(key.as_str()) {
            return Err(validation_error(format!(
                "--runner_option key '{key}' is a typed option; pass --{key} instead"
            )));
        }
        proto.fields.insert(
            urn,
            ProtoValue {
                kind: Some(Kind::StringValue(value)),
            },
        );
    }
    Ok(proto)
}

/// Resolves the Docker container for a portable runner, or `None` when workers do not run in one.
///
/// An explicit `--environment_type` decides. Without one, an image flag
/// (`--environment_config` or `--sdk_container_image`) selects `DOCKER`; otherwise `LOOPBACK`.
/// Both image flags must name the same image. Other environment types ignore image flags with a
/// warning.
pub fn docker_environment_for_portable(
    portable: &PortableOptions,
    worker: &WorkerOptions,
) -> Result<Option<DockerEnvironment>, OptionsError> {
    let config = portable
        .environment_config
        .as_deref()
        .map(str::trim)
        .filter(|config| !config.is_empty());
    let sdk_image = worker
        .sdk_container_image
        .as_deref()
        .map(str::trim)
        .filter(|image| !image.is_empty());

    let docker = match portable.environment_type {
        None => config.or(sdk_image).is_some(),
        Some(EnvironmentType::Docker) => true,
        Some(kind) => {
            // Other types read --environment_config as an endpoint or command; it names an image
            // only for LOOPBACK.
            let loopback = matches!(kind, EnvironmentType::Loopback);
            if let Some(image) = sdk_image.or(config.filter(|_| loopback)) {
                warn!(
                    "Skip container image '{image}': --environment_type={kind} does not run \
                     workers in a container"
                );
            }
            false
        }
    };

    docker
        .then(|| match (config, sdk_image) {
            (Some(config), Some(sdk_image)) if config != sdk_image => {
                Err(validation_error(format!(
                    "--environment_config ('{config}') and --sdk_container_image \
                     ('{sdk_image}') name different images; pass only one of them"
                )))
            }
            (config, sdk_image) => {
                DockerEnvironment::resolve(config.or(sdk_image), worker.worker_binary.as_deref())
            }
        })
        .transpose()
}
