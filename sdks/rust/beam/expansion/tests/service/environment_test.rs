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

//! Environment assignment tests for the expansion service.

use std::collections::{HashMap, HashSet};

use beam::internals::PipelineInternals;
use beam::pipeline::{Pipeline, ResourceHints, URN_PAR_DO, URN_RESOURCE_CPU_COUNT};
use beam::schema::{Row, Schema};
use beam::transforms::{Create, Map, WithResourceHintsExt};
use beam_expansion::{
    ExpansionServiceServer, PCollectionId, SchemaTransformProvider, TransformInputs,
};
use beam_model::expansion::ExpansionRequest;
use beam_model::pipeline as proto;
use prost::Message;

use super::expansion_service_test::{GENERATE_SEQUENCE_URN, expand, request, transform_with_spec};

const ENVIRONMENTS_URN: &str = "beam:schematransform:test:environments:v1";
/// The environment of the `Foreign` step of [`EnvironmentsProvider`].
const FOREIGN_ENV: &str = "foreign_env";

/// An environment of another SDK, as a nested cross-language expansion adds.
fn foreign_environment() -> proto::Environment {
    proto::Environment {
        urn: beam::pipeline::URN_ENV_DOCKER.to_string(),
        payload: proto::DockerPayload {
            container_image: "apache/beam_java_sdk:test".to_string(),
        }
        .encode_to_vec(),
        ..Default::default()
    }
}

/// Provider with three steps: `Plain` in the default environment, `Hinted` with a resource
/// hint, and `Foreign` in [`foreign_environment`].
#[derive(Default)]
struct EnvironmentsProvider;

impl SchemaTransformProvider for EnvironmentsProvider {
    fn identifier(&self) -> &'static str {
        ENVIRONMENTS_URN
    }
    fn description(&self) -> &'static str {
        "steps in three environments"
    }
    fn config_schema(&self) -> Schema {
        Schema::builder().build()
    }
    fn input_tags(&self) -> Vec<String> {
        Vec::new()
    }
    fn build_transform(
        &self,
        _config: Row,
        _inputs: TransformInputs,
        pipeline: &mut Pipeline,
    ) -> beam::Result<HashMap<String, PCollectionId>> {
        let hints = ResourceHints::new().with_cpu_count(2);
        let output = pipeline
            .apply("Create", Create::new(vec![1i64]))
            .apply("Plain", Map::new(|x: i64| x))
            .apply("Hinted", Map::new(|x: i64| x).with_resource_hints(hints))
            .apply("Foreign", Map::new(|x: i64| x));
        {
            let mut inner = pipeline.lock();
            let components = &mut inner.components;
            components
                .environments
                .insert(FOREIGN_ENV.to_string(), foreign_environment());
            components
                .transforms
                .values_mut()
                .filter(|t| t.unique_name.starts_with("Foreign") && !t.environment_id.is_empty())
                .for_each(|t| t.environment_id = FOREIGN_ENV.to_string());
        }
        Ok(HashMap::from([(
            "output".to_string(),
            PCollectionId::from(output.id()),
        )]))
    }
}
beam_expansion::register_schema_transform!(EnvironmentsProvider);

#[tokio::test]
async fn expand_assigns_service_environment_to_sdk_transforms() {
    let transform = transform_with_spec(GENERATE_SEQUENCE_URN, Vec::new());
    let resp = expand(&ExpansionServiceServer::new(), request(Some(transform))).await;
    assert_eq!(resp.error, "");
    let components = resp.components.unwrap();

    assert_eq!(components.environments.len(), 1);
    let env = &components.environments["rust_environment"];
    assert_eq!(env.urn, beam::pipeline::URN_ENV_DEFAULT);
    assert!(env.payload.is_empty());
    assert_eq!(env.capabilities, beam::pipeline::standard_capabilities());
    // SDK transforms use the service environment. Runner primitives such as Impulse and
    // composites have none, so the runner runs them.
    assert!(!components.transforms.is_empty());
    for (id, t) in &components.transforms {
        let urn = t.spec.as_ref().map_or("", |s| s.urn.as_str());
        if urn == URN_PAR_DO {
            assert_eq!(t.environment_id, "rust_environment", "transform {id}");
        } else {
            assert!(
                t.environment_id.is_empty(),
                "transform {id} ({urn}) has an env"
            );
        }
    }
}

/// Expands [`EnvironmentsProvider`] in the namespace `ns`, on a service with a Docker
/// environment of `image`.
async fn expand_environments(image: &str) -> proto::Components {
    let service = ExpansionServiceServer::new().with_docker_environment(image);
    let req = ExpansionRequest {
        transform: Some(transform_with_spec(ENVIRONMENTS_URN, Vec::new())),
        namespace: "ns".to_string(),
        ..Default::default()
    };
    let resp = expand(&service, req).await;
    assert_eq!(resp.error, "");
    resp.components.expect("components")
}

/// The environments of the SDK transforms whose name contains `step`.
fn step_environments<'a>(components: &'a proto::Components, step: &str) -> HashSet<&'a str> {
    components
        .transforms
        .values()
        .filter(|t| t.unique_name.contains(step) && !t.environment_id.is_empty())
        .map(|t| t.environment_id.as_str())
        .collect()
}

/// A step with a resource hint keeps an environment of its own. That environment has the
/// URN and the payload of the service environment, and the hint.
#[tokio::test]
async fn expand_keeps_the_environment_of_a_resource_hint() {
    let components = expand_environments("custom/beam_sdk:v1").await;

    assert_eq!(
        step_environments(&components, "Plain"),
        HashSet::from(["nsrust_environment"])
    );
    let hinted: Vec<&str> = step_environments(&components, "Hinted")
        .into_iter()
        .collect();
    let [hinted_id] = hinted.as_slice() else {
        panic!("one environment for the hinted step, got {hinted:?}");
    };
    assert_ne!(*hinted_id, "nsrust_environment");
    assert!(hinted_id.starts_with("ns"), "{hinted_id}");
    let env = &components.environments[*hinted_id];
    assert_eq!(env.urn, beam::pipeline::URN_ENV_DOCKER);
    let payload = proto::DockerPayload::decode(env.payload.as_slice()).unwrap();
    assert_eq!(payload.container_image, "custom/beam_sdk:v1");
    assert_eq!(env.capabilities, beam::pipeline::standard_capabilities());
    assert_eq!(
        env.resource_hints
            .get(URN_RESOURCE_CPU_COUNT)
            .map(|b| std::str::from_utf8(b).unwrap()),
        Some("2")
    );
    assert!(
        !components.environments["nsrust_environment"]
            .resource_hints
            .contains_key(URN_RESOURCE_CPU_COUNT)
    );
}

/// A transform in the environment of another SDK keeps that environment.
#[tokio::test]
async fn expand_keeps_a_foreign_environment() {
    let components = expand_environments("custom/beam_sdk:v1").await;

    assert_eq!(
        step_environments(&components, "Foreign"),
        HashSet::from(["nsforeign_env"])
    );
    assert_eq!(
        components.environments["nsforeign_env"],
        foreign_environment()
    );
}

#[tokio::test]
async fn expand_windowing_strategies_name_known_environments_table() {
    for namespace in ["", "ns7"] {
        let req = ExpansionRequest {
            transform: Some(transform_with_spec(GENERATE_SEQUENCE_URN, Vec::new())),
            namespace: namespace.to_string(),
            ..Default::default()
        };
        let resp = expand(&ExpansionServiceServer::new(), req).await;
        assert_eq!(resp.error, "", "namespace {namespace:?}");
        let components = resp.components.unwrap();
        assert!(
            components
                .windowing_strategies
                .values()
                .any(|ws| !ws.environment_id.is_empty()),
            "namespace {namespace:?}: no strategy names an environment"
        );
        for (id, ws) in &components.windowing_strategies {
            assert!(
                ws.environment_id.is_empty()
                    || components.environments.contains_key(&ws.environment_id),
                "namespace {namespace:?}: strategy {id} names unknown environment {}",
                ws.environment_id
            );
        }
    }
}

#[tokio::test]
async fn expand_with_docker_environment_table() {
    for image in ["apache/beam_rust_sdk:x", "custom/beam_sdk:v1"] {
        let service = ExpansionServiceServer::new().with_docker_environment(image);
        let transform = transform_with_spec(GENERATE_SEQUENCE_URN, Vec::new());
        let resp = expand(&service, request(Some(transform))).await;
        assert_eq!(resp.error, "");
        let env = &resp.components.unwrap().environments["rust_environment"];
        assert_eq!(env.urn, beam::pipeline::URN_ENV_DOCKER);
        let payload = proto::DockerPayload::decode(env.payload.as_slice()).unwrap();
        assert_eq!(payload.container_image, image);
    }
}

#[tokio::test]
async fn expand_prefixes_service_environment_id_with_request_namespace() {
    let service = ExpansionServiceServer::new().with_docker_environment("custom/beam_sdk:v1");
    let resp = expand(
        &service,
        ExpansionRequest {
            transform: Some(transform_with_spec(GENERATE_SEQUENCE_URN, Vec::new())),
            namespace: "External_0".to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(resp.error, "");
    let components = resp.components.unwrap();
    assert_eq!(components.environments.len(), 1);
    assert!(
        components
            .environments
            .contains_key("External_0rust_environment")
    );
    for (id, t) in &components.transforms {
        assert!(
            t.environment_id.is_empty() || t.environment_id == "External_0rust_environment",
            "transform {id}"
        );
    }
}

#[tokio::test]
async fn expand_with_external_environment_encodes_endpoint() {
    let service = ExpansionServiceServer::new().with_external_environment("localhost:50000");
    let transform = transform_with_spec(GENERATE_SEQUENCE_URN, Vec::new());
    let resp = expand(&service, request(Some(transform))).await;
    assert_eq!(resp.error, "");
    let envs = resp.components.unwrap().environments;
    assert_eq!(envs.len(), 1);
    let env = envs.values().next().expect("external env");
    assert_eq!(env.urn, beam::pipeline::URN_ENV_EXTERNAL);
    let payload = proto::ExternalPayload::decode(env.payload.as_slice()).unwrap();
    assert_eq!(payload.endpoint.unwrap().url, "localhost:50000");
    assert!(payload.params.is_empty());
}
