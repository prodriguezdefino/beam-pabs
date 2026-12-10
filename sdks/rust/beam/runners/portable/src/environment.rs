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

//! Portable execution environment resolution, binding, and deduplication.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use beam::options::{OptionsError, PipelineOptions, WorkerOptions, resolve_container_image};
use beam::pipeline::{
    DockerEnvironment, URN_ARTIFACT_TYPE_FILE, URN_ENV_DEFAULT, URN_ENV_DOCKER, URN_FLATTEN,
    URN_GROUP_BY_KEY, URN_IMPULSE, URN_RUST_ARTIFACT_ROLE_WORKER_BINARY, URN_TEST_STREAM,
    standard_capabilities,
};
use beam_model::pipeline::{
    AnyOfEnvironmentPayload, ArtifactFilePayload, ArtifactInformation, Components, DockerPayload,
    Environment, PTransform,
};
use prost::Message;
use tracing::info;

use crate::options::{PortableOptions, docker_environment_for_portable};

/// An environment whose worker runs as an external subprocess.
pub const URN_ENV_PROCESS: &str = "beam:env:process:v1";

/// Environment URN wrapping alternative sub-environments with their own dependencies and images.
pub(crate) const URN_ENV_ANYOF: &str = "beam:env:anyof:v1";

/// True for transforms the runner executes itself rather than in an SDK environment.
fn is_runner_transform(transform: &PTransform) -> bool {
    transform.spec.as_ref().is_some_and(|spec| {
        matches!(
            spec.urn.as_str(),
            URN_IMPULSE | URN_GROUP_BY_KEY | URN_FLATTEN | URN_TEST_STREAM
        )
    })
}

/// Declares `path` as the pipeline binary for the container or process boot program.
fn worker_binary_dependency(path: &str) -> ArtifactInformation {
    ArtifactInformation {
        type_urn: URN_ARTIFACT_TYPE_FILE.to_string(),
        type_payload: ArtifactFilePayload {
            path: path.to_string(),
            sha256: String::new(),
        }
        .encode_to_vec(),
        role_urn: URN_RUST_ARTIFACT_ROLE_WORKER_BINARY.to_string(),
        role_payload: Vec::new(),
    }
}

/// Constructs an `Environment` definition for execution inside a Docker container.
fn docker_environment(
    container_image: impl Into<String>,
    dependencies: Vec<ArtifactInformation>,
) -> Environment {
    Environment {
        urn: URN_ENV_DOCKER.to_string(),
        payload: DockerPayload {
            container_image: container_image.into(),
        }
        .encode_to_vec(),
        display_data: Vec::new(),
        capabilities: standard_capabilities(),
        resource_hints: HashMap::new(),
        dependencies,
    }
}

fn build_docker_environment(docker: DockerEnvironment) -> Environment {
    info!(
        "Portable runner configuring DOCKER environment with image: {}",
        docker.image
    );
    // Without a staged binary the image must have one pre-baked.
    let dependencies = docker
        .worker_binary
        .as_deref()
        .map(worker_binary_dependency)
        .into_iter()
        .collect();
    docker_environment(docker.image, dependencies)
}

/// Builds the Docker environment to bind, or `None` for non-Docker runs.
#[doc(hidden)]
pub fn docker_environment_for(
    options: &PipelineOptions,
) -> Result<Option<Environment>, OptionsError> {
    let portable: PortableOptions = options.view_as()?;
    let worker: WorkerOptions = options.view_as()?;
    Ok(docker_environment_for_portable(&portable, &worker)?.map(build_docker_environment))
}

/// Swaps the SDK's default environment for `environment`, leaving foreign environments intact.
#[doc(hidden)]
pub fn bind_pipeline_environment(
    components: &mut Components,
    default_environment_id: &str,
    env_id: &str,
    mut environment: Environment,
) {
    if let Some(removed) = components.environments.remove(default_environment_id)
        && environment.resource_hints.is_empty()
    {
        environment.resource_hints = removed.resource_hints;
    }
    components
        .environments
        .insert(env_id.to_string(), environment.clone());

    // Bind any hint-derived Rust environments that still carry URN_ENV_DEFAULT.
    for (id, env) in &mut components.environments {
        if id != env_id && env.urn == URN_ENV_DEFAULT {
            env.urn = environment.urn.clone();
            env.payload = environment.payload.clone();
            env.capabilities = environment.capabilities.clone();
            env.dependencies = environment.dependencies.clone();
        }
    }

    let is_this_sdks = |id: &str| id.is_empty() || id == default_environment_id;

    components.transforms.values_mut().for_each(|transform| {
        if is_runner_transform(transform) {
            transform.environment_id = String::new();
        } else if is_this_sdks(&transform.environment_id) {
            transform.environment_id = env_id.to_string();
        }
    });

    components
        .windowing_strategies
        .values_mut()
        .filter(|ws| is_this_sdks(&ws.environment_id))
        .for_each(|ws| ws.environment_id = env_id.to_string());
}

fn apply_overrides_to_environment(env: &mut Environment, overrides: &[String]) -> bool {
    if env.urn == URN_ENV_DOCKER
        && !env.payload.is_empty()
        && let Ok(mut payload) = DockerPayload::decode(env.payload.as_slice())
    {
        let resolved = resolve_container_image(&payload.container_image, overrides);
        if resolved != payload.container_image {
            info!(
                "Overriding environment container image '{}' -> '{}'",
                payload.container_image, resolved
            );
            payload.container_image = resolved;
            env.payload = payload.encode_to_vec();
            return true;
        }
        return false;
    }
    if env.urn == URN_ENV_ANYOF
        && let Ok(mut any_of) = AnyOfEnvironmentPayload::decode(env.payload.as_slice())
    {
        let mut changed = false;
        for sub_env in &mut any_of.environments {
            changed |= apply_overrides_to_environment(sub_env, overrides);
        }
        if changed {
            env.payload = any_of.encode_to_vec();
        }
        return changed;
    }
    false
}

/// Applies caller-configured container image overrides to Docker environments, including
/// Docker alternatives inside `beam:env:anyof:v1`.
#[doc(hidden)]
pub fn apply_container_image_overrides(components: &mut Components, overrides: &[String]) {
    if overrides.is_empty() {
        return;
    }
    for env in components.environments.values_mut() {
        let _ = apply_overrides_to_environment(env, overrides);
    }
}

/// Fields that determine whether two environments are interchangeable.
#[derive(PartialEq, Eq, Hash)]
struct EnvironmentIdentity {
    urn: String,
    payload: Vec<u8>,
    capabilities: Vec<String>,
    resource_hints: Vec<(String, Vec<u8>)>,
    dependencies: Vec<(String, Vec<u8>, String, Vec<u8>)>,
}

impl EnvironmentIdentity {
    fn of(environment: &Environment) -> Self {
        let mut capabilities = environment.capabilities.clone();
        capabilities.sort();

        let mut resource_hints: Vec<_> = environment
            .resource_hints
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        resource_hints.sort();

        let mut dependencies: Vec<_> = environment
            .dependencies
            .iter()
            .map(|dependency| {
                (
                    dependency.type_urn.clone(),
                    dependency.type_payload.clone(),
                    dependency.role_urn.clone(),
                    dependency.role_payload.clone(),
                )
            })
            .collect();
        dependencies.sort();

        Self {
            urn: environment.urn.clone(),
            payload: environment.payload.clone(),
            capabilities,
            resource_hints,
            dependencies,
        }
    }
}

/// Collapses identical environments into one so duplicate foreign expansions share one worker.
#[doc(hidden)]
pub fn merge_identical_environments(components: &mut Components) {
    // Sorted so the surviving id is deterministic across runs.
    let mut environment_ids: Vec<String> = components.environments.keys().cloned().collect();
    environment_ids.sort();

    let (_, replacements) = environment_ids.into_iter().fold(
        (
            HashMap::<EnvironmentIdentity, String>::new(),
            HashMap::<String, String>::new(),
        ),
        |(mut canonical, mut replacements), id| {
            let identity = EnvironmentIdentity::of(&components.environments[&id]);
            match canonical.entry(identity) {
                Entry::Occupied(kept) => {
                    info!("Merging environment '{id}' into identical '{}'", kept.get());
                    components.environments.remove(&id);
                    replacements.insert(id, kept.get().clone());
                }
                Entry::Vacant(slot) => {
                    slot.insert(id);
                }
            }
            (canonical, replacements)
        },
    );

    if replacements.is_empty() {
        return;
    }

    let resolve = |id: &mut String| {
        if let Some(kept) = replacements.get(id.as_str()) {
            *id = kept.clone();
        }
    };
    components
        .transforms
        .values_mut()
        .for_each(|transform| resolve(&mut transform.environment_id));
    components
        .windowing_strategies
        .values_mut()
        .for_each(|strategy| resolve(&mut strategy.environment_id));
}
