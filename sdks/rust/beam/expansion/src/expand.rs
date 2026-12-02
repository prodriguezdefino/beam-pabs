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

//! gRPC `ExpansionService` implementation for [`ExpansionServiceServer`].

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use tonic::{Request, Response, Status};

use beam::internals::PipelineInternals;
use beam_harness::replay::ReplayEntry;
use beam_model::expansion::expansion_service_server::ExpansionService as ExpansionServiceGrpc;
use beam_model::expansion::{
    DiscoverSchemaTransformRequest, DiscoverSchemaTransformResponse, ExpansionRequest,
    ExpansionResponse, SchemaTransformConfig,
};
use beam_model::pipeline as proto;

use crate::{
    ExpansionServiceServer, SchemaTransformRegistration, managed, naming, replay, request,
};

#[async_trait]
impl ExpansionServiceGrpc for ExpansionServiceServer {
    async fn discover_schema_transform(
        &self,
        _request: Request<DiscoverSchemaTransformRequest>,
    ) -> Result<Response<DiscoverSchemaTransformResponse>, Status> {
        let configs = inventory::iter::<SchemaTransformRegistration>
            .into_iter()
            .map(|reg| {
                let provider = (reg.provider)();
                let id = provider.identifier().to_string();
                let config = SchemaTransformConfig {
                    config_schema: Some(provider.config_schema().into()),
                    input_pcollection_names: provider.input_tags(),
                    output_pcollection_names: provider.output_tags(),
                    description: provider.description().to_string(),
                };
                (id, config)
            })
            .chain(std::iter::once(managed::discovery_entry()))
            .collect();

        Ok(Response::new(DiscoverSchemaTransformResponse {
            schema_transform_configs: configs,
            error: String::new(),
        }))
    }

    async fn expand(
        &self,
        request: Request<ExpansionRequest>,
    ) -> Result<Response<ExpansionResponse>, Status> {
        let req = request.into_inner();
        let Some(transform_proto) = req.transform else {
            return Ok(Response::new(ExpansionResponse {
                components: None,
                transform: None,
                requirements: Vec::new(),
                error: "ExpansionRequest missing transform".to_string(),
            }));
        };

        let Some(spec) = transform_proto.spec.clone() else {
            return Ok(Response::new(ExpansionResponse {
                components: None,
                transform: None,
                requirements: Vec::new(),
                error: "PTransform missing spec".to_string(),
            }));
        };

        let request::Resolved {
            provider,
            config: config_row,
            annotations,
            spec: rewritten_spec,
        } = match tokio::task::spawn_blocking(move || request::resolve_request(&spec)).await {
            Ok(Ok(resolved)) => resolved,
            Ok(Err(error)) => {
                return Ok(Response::new(ExpansionResponse {
                    components: None,
                    transform: None,
                    requirements: Vec::new(),
                    error,
                }));
            }
            Err(error) => {
                return Ok(Response::new(ExpansionResponse {
                    components: None,
                    transform: None,
                    requirements: Vec::new(),
                    error: format!("Request resolution task failed: {error}"),
                }));
            }
        };
        let identifier = provider.identifier();
        let inputs = request::provider_inputs(&provider.input_tags(), &transform_proto.inputs);
        let seed = request::input_components(req.components.as_ref(), &inputs);
        let replay = match config_row.to_row_bytes() {
            Ok(config_row_bytes) => ReplayEntry {
                provider: identifier.to_string(),
                config_schema: Some(provider.config_schema().into()),
                config_row: config_row_bytes,
                namespace: req.namespace.clone(),
                inputs: inputs
                    .iter()
                    .map(|(k, v)| (k.clone(), v.to_string()))
                    .collect(),
                components: Some(seed.clone()),
                expansion_id: naming::new_expansion_id(),
            },
            Err(e) => {
                return Ok(Response::new(ExpansionResponse {
                    components: None,
                    transform: None,
                    requirements: Vec::new(),
                    error: format!("Failed to encode config row for '{identifier}': {e}"),
                }));
            }
        };

        let (pipeline, output_ids) =
            match replay::build_expansion(provider.as_ref(), config_row, &replay) {
                Ok(built) => built,
                Err(e) => {
                    return Ok(Response::new(ExpansionResponse {
                        components: None,
                        transform: None,
                        requirements: Vec::new(),
                        error: format!("Failed to expand '{identifier}': {e}"),
                    }));
                }
            };

        // The seed components belong to the caller. They keep their ids.
        let caller_pcoll_ids: HashSet<&str> = seed
            .pcollections
            .keys()
            .chain(transform_proto.inputs.values())
            .map(String::as_str)
            .collect();
        let caller_coder_ids: HashSet<&str> = seed.coders.keys().map(String::as_str).collect();
        let caller_ws_ids: HashSet<&str> = seed
            .windowing_strategies
            .keys()
            .map(String::as_str)
            .collect();

        let default_env_id = pipeline.default_environment_id();
        let default_env = pipeline.default_environment();

        // Sub-pipeline roots become the subtransforms of the expanded composite. The caller
        // adds the requirements to its pipeline, and a caller can reject a transform that
        // needs a feature, for example splittable DoFns, that the requirements do not list.
        let (mut components, root_ids, requirements) = {
            let mut inner = pipeline.lock();
            let root_ids = inner.compute_root_transform_ids();
            let requirements = inner.requirements();
            let components = std::mem::take(&mut inner.components);
            (components, root_ids, requirements)
        };

        let namespace = req.namespace;
        let prefix_id = |id: &str, is_caller: bool| -> String {
            if is_caller || id.is_empty() || namespace.is_empty() {
                id.to_string()
            } else {
                format!("{namespace}{id}")
            }
        };

        let prefix_pcoll = |id: &str| prefix_id(id, caller_pcoll_ids.contains(id));
        let prefix_transform = |id: &str| prefix_id(id, false);
        let prefix_coder = |id: &str| prefix_id(id, caller_coder_ids.contains(id));
        let prefix_ws = |id: &str| prefix_id(id, caller_ws_ids.contains(id));
        let prefix_env = |id: &str| prefix_id(id, false);

        // Service environments use a content-based ID so repeated expansions share one
        // worker container. Foreign environments keep their namespaced IDs.
        // Prefix every environment ID with the request namespace; callers such as Java's
        // ExternalTranslation drop environments whose keys do not start with it.
        let env_id = prefix_env("rust_environment");
        let env_ref = |id: &str| {
            if id == default_env_id {
                env_id.clone()
            } else {
                prefix_env(id)
            }
        };
        let service_env = |resource_hints| proto::Environment {
            urn: self.environment_urn.clone(),
            payload: self.environment_payload.clone(),
            display_data: Vec::new(),
            capabilities: beam::pipeline::standard_capabilities(),
            resource_hints,
            dependencies: Vec::new(),
        };
        components.environments.remove(&default_env_id);
        components.environments = components
            .environments
            .into_iter()
            .map(|(id, env)| {
                // Resource-hinted copies of the default environment run in the service image.
                let copies_default = env.urn == default_env.urn
                    && env.payload == default_env.payload
                    && env.capabilities == default_env.capabilities
                    && env.dependencies == default_env.dependencies;
                let env = if copies_default {
                    service_env(env.resource_hints)
                } else {
                    env
                };
                (prefix_env(&id), env)
            })
            .collect();
        components
            .environments
            .insert(env_id.clone(), service_env(default_env.resource_hints));

        components.coders = components
            .coders
            .into_iter()
            .map(|(k, mut coder)| {
                coder.component_coder_ids = coder
                    .component_coder_ids
                    .into_iter()
                    .map(|id| prefix_coder(&id))
                    .collect();
                (prefix_coder(&k), coder)
            })
            .collect();

        components.windowing_strategies = components
            .windowing_strategies
            .into_iter()
            .map(|(k, mut ws)| {
                if caller_ws_ids.contains(k.as_str()) {
                    return (k, ws);
                }
                if !ws.window_coder_id.is_empty() {
                    ws.window_coder_id = prefix_coder(&ws.window_coder_id);
                }
                if !ws.environment_id.is_empty() {
                    ws.environment_id = env_ref(&ws.environment_id);
                }
                (prefix_ws(&k), ws)
            })
            .collect();

        components.pcollections = components
            .pcollections
            .into_iter()
            .map(|(k, mut pcoll)| {
                if !pcoll.coder_id.is_empty() {
                    pcoll.coder_id = prefix_coder(&pcoll.coder_id);
                }
                if !pcoll.windowing_strategy_id.is_empty() {
                    pcoll.windowing_strategy_id = prefix_ws(&pcoll.windowing_strategy_id);
                }
                (prefix_pcoll(&k), pcoll)
            })
            .collect();

        let transforms: Result<HashMap<String, proto::PTransform>, String> = components
            .transforms
            .into_iter()
            .map(|(k, mut transform)| {
                // Runner primitives and composites have no environment.
                if !transform.environment_id.is_empty() {
                    transform.environment_id = env_ref(&transform.environment_id);
                }
                // Unique names must stay unique in the caller pipeline, which can expand
                // the same provider many times.
                if !transform_proto.unique_name.is_empty() {
                    transform.unique_name =
                        format!("{}/{}", transform_proto.unique_name, transform.unique_name);
                }
                if let Some(spec) = transform.spec.as_mut() {
                    replay::rewrite_payload(spec, &replay, &prefix_coder)?;
                }
                transform.subtransforms = transform
                    .subtransforms
                    .into_iter()
                    .map(|id| prefix_transform(&id))
                    .collect();
                transform.inputs = transform
                    .inputs
                    .into_iter()
                    .map(|(tag, id)| (tag, prefix_pcoll(&id)))
                    .collect();
                transform.outputs = transform
                    .outputs
                    .into_iter()
                    .map(|(tag, id)| (tag, prefix_pcoll(&id)))
                    .collect();
                Ok((prefix_transform(&k), transform))
            })
            .collect();

        components.transforms = match transforms {
            Ok(t) => t,
            Err(e) => {
                return Ok(Response::new(ExpansionResponse {
                    components: None,
                    transform: None,
                    requirements: Vec::new(),
                    error: format!("Failed to rewrite payload during expansion: {e}"),
                }));
            }
        };

        let mut expanded_transform = transform_proto.clone();
        if let Some(spec) = rewritten_spec {
            expanded_transform.spec = Some(spec);
        }
        expanded_transform.annotations.extend(annotations);
        expanded_transform.subtransforms = root_ids.iter().map(|id| prefix_transform(id)).collect();
        // Replace any placeholder outputs from the request with the outputs that the provider
        // built.
        expanded_transform.outputs = output_ids
            .into_iter()
            .map(|(tag, pcoll_id)| (tag, prefix_pcoll(pcoll_id.as_str())))
            .collect();

        Ok(Response::new(ExpansionResponse {
            components: Some(components),
            transform: Some(expanded_transform),
            requirements,
            error: String::new(),
        }))
    }
}
