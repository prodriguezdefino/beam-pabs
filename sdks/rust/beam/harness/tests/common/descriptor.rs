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

//! Shared `ProcessBundleDescriptor` fixtures and coder helpers for harness integration tests.

#![allow(
    dead_code,
    reason = "shared by several test binaries, each using a different subset"
)]

use std::collections::HashMap;
use std::iter;

use prost::Message;

use beam::coders::{URN_BYTES, URN_GLOBAL_WINDOW, URN_STRING_UTF8, URN_WINDOWED_VALUE};
use beam_harness::bundle_processor::{URN_DATA_SINK, URN_DATA_SOURCE};
use beam_model::fn_execution::{ProcessBundleDescriptor, RemoteGrpcPort};
use beam_model::pipeline as proto_pipeline;

/// URN the harness dispatches on to recognise a user transform.
pub(crate) const URN_PARDO: &str = "beam:transform:pardo:v1";

/// Coder id for `WindowedValue<String, GlobalWindow>`, defined by [`windowed_string_coders`].
pub(crate) const CODER_WINDOWED_STRING: &str = "coder_windowed_string";
/// Coder id for opaque bytes, defined by [`bytes_coder`].
pub(crate) const CODER_RAW: &str = "coder_raw";

/// Default transform ids, so tests and fixtures cannot disagree about the wiring.
pub(crate) const SOURCE_ID: &str = "source_transform";
pub(crate) const STAGE_ID: &str = "transform";
pub(crate) const SINK_ID: &str = "sink_transform";

fn function_spec(urn: &str, payload: Vec<u8>) -> Option<proto_pipeline::FunctionSpec> {
    Some(proto_pipeline::FunctionSpec {
        urn: urn.to_string(),
        payload,
    })
}

/// A `ParDo` spec whose `do_fn` carries `key`, the handler key the harness resolves.
pub(crate) fn pardo_spec(key: &str) -> Option<proto_pipeline::FunctionSpec> {
    let payload = proto_pipeline::ParDoPayload {
        do_fn: function_spec("beam:dofn:rust:v1", key.as_bytes().to_vec()),
        ..Default::default()
    }
    .encode_to_vec();
    function_spec(URN_PARDO, payload)
}

/// As [`pardo_spec`], but the payload also declares the user states `state_ids`.
pub(crate) fn stateful_pardo_spec(
    key: &str,
    state_ids: &[String],
) -> Option<proto_pipeline::FunctionSpec> {
    let payload = proto_pipeline::ParDoPayload {
        do_fn: function_spec("beam:dofn:rust:v1", key.as_bytes().to_vec()),
        state_specs: state_ids
            .iter()
            .map(|id| (id.clone(), proto_pipeline::StateSpec::default()))
            .collect(),
        ..Default::default()
    }
    .encode_to_vec();
    function_spec(URN_PARDO, payload)
}

fn coder(urn: &str, components: &[&str]) -> proto_pipeline::Coder {
    proto_pipeline::Coder {
        spec: function_spec(urn, Vec::new()),
        component_coder_ids: components.iter().map(|c| c.to_string()).collect(),
    }
}

fn transform(
    unique_name: &str,
    spec: Option<proto_pipeline::FunctionSpec>,
    inputs: HashMap<String, String>,
    outputs: HashMap<String, String>,
) -> proto_pipeline::PTransform {
    proto_pipeline::PTransform {
        unique_name: unique_name.to_string(),
        spec,
        subtransforms: Vec::new(),
        inputs,
        outputs,
        display_data: Vec::new(),
        environment_id: "env_default".to_string(),
        annotations: HashMap::new(),
    }
}

fn port(name: &str, coder_id: &str) -> HashMap<String, String> {
    HashMap::from([(name.to_string(), coder_id.to_string())])
}

/// Serialized `RemoteGrpcPort` payload for a DATA_SOURCE or DATA_SINK spec.
fn port_payload(coder_id: &str) -> Vec<u8> {
    let mut payload = Vec::new();
    RemoteGrpcPort {
        api_service_descriptor: None,
        coder_id: coder_id.to_string(),
    }
    .encode(&mut payload)
    .expect("encoding a RemoteGrpcPort into a fresh Vec cannot fail");
    payload
}

/// The three coders making up `WindowedValue<String, GlobalWindow>`.
pub(crate) fn windowed_string_coders() -> HashMap<String, proto_pipeline::Coder> {
    HashMap::from([
        (
            CODER_WINDOWED_STRING.to_string(),
            coder(URN_WINDOWED_VALUE, &["coder_string", "coder_global_window"]),
        ),
        ("coder_string".to_string(), coder(URN_STRING_UTF8, &[])),
        (
            "coder_global_window".to_string(),
            coder(URN_GLOBAL_WINDOW, &[]),
        ),
    ])
}

/// A single opaque-bytes coder. Read in the outer context, so one inbound chunk decodes
/// as exactly one element.
pub(crate) fn bytes_coder() -> HashMap<String, proto_pipeline::Coder> {
    HashMap::from([(CODER_RAW.to_string(), coder(URN_BYTES, &[]))])
}

struct Stage {
    id: String,
    input: String,
    /// Output tag -> PCollection id.
    outputs: Vec<(String, String)>,
    /// User state ids its `ParDoPayload` declares; none for a stateless stage.
    state_ids: Vec<String>,
}

struct Sink {
    id: String,
    input: String,
    coder_id: String,
}

/// Builds `ProcessBundleDescriptor`s for harness tests. Starts as a DATA_SOURCE alone;
/// [`Self::stage`] and [`Self::sink`] extend it. Default: `WindowedValue<String, GlobalWindow>`.
pub(crate) struct DescriptorBuilder {
    id: String,
    source_coder_id: String,
    source_output: String,
    stages: Vec<Stage>,
    sinks: Vec<Sink>,
    coders: HashMap<String, proto_pipeline::Coder>,
    pcollections: HashMap<String, proto_pipeline::PCollection>,
    windowing_strategies: HashMap<String, proto_pipeline::WindowingStrategy>,
}

impl DescriptorBuilder {
    pub(crate) fn new(id: &str) -> Self {
        Self {
            id: id.to_string(),
            source_coder_id: CODER_WINDOWED_STRING.to_string(),
            source_output: "pcoll_input".to_string(),
            stages: Vec::new(),
            sinks: Vec::new(),
            coders: windowed_string_coders(),
            pcollections: HashMap::new(),
            windowing_strategies: HashMap::new(),
        }
    }

    /// Replaces the coder set and points the source port at `source_coder_id`.
    pub(crate) fn with_coders(
        self,
        source_coder_id: &str,
        coders: HashMap<String, proto_pipeline::Coder>,
    ) -> Self {
        Self {
            source_coder_id: source_coder_id.to_string(),
            coders,
            ..self
        }
    }

    /// Adds one coder to the existing set, e.g. a sink port coder the source does not share.
    pub(crate) fn with_coder(mut self, id: &str, urn: &str, components: &[&str]) -> Self {
        self.coders.insert(id.to_string(), coder(urn, components));
        self
    }

    /// Points the source port at `coder_id`, keeping the coder set as it is.
    pub(crate) fn with_source_coder(self, coder_id: &str) -> Self {
        Self {
            source_coder_id: coder_id.to_string(),
            ..self
        }
    }

    /// Appends a user transform reading `input` and writing `output`.
    pub(crate) fn stage(self, id: &str, input: &str, output: &str) -> Self {
        self.stage_with_outputs(id, input, &[("out", output)])
    }

    /// Appends a user transform reading `input` and writing each `(tag, pcollection)`.
    pub(crate) fn stage_with_outputs(
        mut self,
        id: &str,
        input: &str,
        outputs: &[(&str, &str)],
    ) -> Self {
        self.stages.push(Stage {
            id: id.to_string(),
            input: input.to_string(),
            outputs: outputs
                .iter()
                .map(|(tag, pcoll)| (tag.to_string(), pcoll.to_string()))
                .collect(),
            state_ids: Vec::new(),
        });
        self
    }

    /// Appends a user transform whose `ParDoPayload` declares the user states
    /// `state_ids`, so the harness treats it as keyed.
    pub(crate) fn stateful_stage(
        mut self,
        id: &str,
        input: &str,
        output: &str,
        state_ids: &[&str],
    ) -> Self {
        self.stages.push(Stage {
            id: id.to_string(),
            input: input.to_string(),
            outputs: vec![("out".to_string(), output.to_string())],
            state_ids: state_ids.iter().map(|s| s.to_string()).collect(),
        });
        self
    }

    /// Declares PCollection `id` with element coder `coder_id`, windowed by the
    /// strategy `windowing_strategy_id` (empty for none).
    pub(crate) fn pcollection(
        mut self,
        id: &str,
        coder_id: &str,
        windowing_strategy_id: &str,
    ) -> Self {
        self.pcollections.insert(
            id.to_string(),
            proto_pipeline::PCollection {
                unique_name: id.to_string(),
                coder_id: coder_id.to_string(),
                windowing_strategy_id: windowing_strategy_id.to_string(),
                ..Default::default()
            },
        );
        self
    }

    /// Declares windowing strategy `id`, whose windows are encoded by `window_coder_id`.
    pub(crate) fn windowing_strategy(mut self, id: &str, window_coder_id: &str) -> Self {
        self.windowing_strategies.insert(
            id.to_string(),
            proto_pipeline::WindowingStrategy {
                window_coder_id: window_coder_id.to_string(),
                ..Default::default()
            },
        );
        self
    }

    /// Appends a DATA_SINK reading `input`, using the source's port coder.
    pub(crate) fn sink(mut self, id: &str, input: &str) -> Self {
        let coder_id = self.source_coder_id.clone();
        self.sinks.push(Sink {
            id: id.to_string(),
            input: input.to_string(),
            coder_id,
        });
        self
    }

    /// Appends a DATA_SINK reading `input` with a port coder of its own.
    pub(crate) fn sink_with_coder(mut self, id: &str, input: &str, coder_id: &str) -> Self {
        self.sinks.push(Sink {
            id: id.to_string(),
            input: input.to_string(),
            coder_id: coder_id.to_string(),
        });
        self
    }

    fn assemble(self) -> ProcessBundleDescriptor {
        let source = (
            SOURCE_ID.to_string(),
            transform(
                "Source",
                function_spec(URN_DATA_SOURCE, port_payload(&self.source_coder_id)),
                HashMap::new(),
                port("out", &self.source_output),
            ),
        );

        let stages = self.stages.into_iter().map(|stage| {
            let name = stage.id.clone();
            let spec = if stage.state_ids.is_empty() {
                pardo_spec(&name)
            } else {
                stateful_pardo_spec(&name, &stage.state_ids)
            };
            (
                stage.id,
                transform(
                    &name,
                    spec,
                    port("in", &stage.input),
                    stage.outputs.into_iter().collect(),
                ),
            )
        });

        let sinks = self.sinks.into_iter().map(|sink| {
            let name = sink.id.clone();
            (
                sink.id,
                transform(
                    &name,
                    function_spec(URN_DATA_SINK, port_payload(&sink.coder_id)),
                    port("in", &sink.input),
                    HashMap::new(),
                ),
            )
        });

        ProcessBundleDescriptor {
            id: self.id,
            transforms: iter::once(source).chain(stages).chain(sinks).collect(),
            pcollections: self.pcollections,
            windowing_strategies: self.windowing_strategies,
            coders: self.coders,
            environments: HashMap::new(),
            state_api_service_descriptor: None,
            timer_api_service_descriptor: None,
        }
    }

    /// Builds a descriptor that exercises the operator graph. Panics without a stage or a sink,
    /// or if a port references an undefined coder.
    pub(crate) fn build(self) -> ProcessBundleDescriptor {
        assert!(
            !self.stages.is_empty(),
            "descriptor '{}' has no intermediate transform: the bundle processor would take \
             its raw-forwarding path and invoke no handler. Add a stage.",
            self.id
        );
        assert!(
            !self.sinks.is_empty(),
            "descriptor '{}' has no sink",
            self.id
        );
        self.checked()
    }

    /// Builds a descriptor without a sink: its stages emit to PCollections that nothing
    /// consumes, like a terminal ParDo. Panics without a stage.
    pub(crate) fn build_terminal(self) -> ProcessBundleDescriptor {
        assert!(
            !self.stages.is_empty(),
            "descriptor '{}' has no intermediate transform",
            self.id
        );
        self.checked()
    }

    fn checked(self) -> ProcessBundleDescriptor {
        let referenced: Vec<String> = iter::once(self.source_coder_id.clone())
            .chain(self.sinks.iter().map(|s| s.coder_id.clone()))
            .collect();
        let id = self.id.clone();
        let descriptor = self.assemble();

        referenced.iter().for_each(|coder_id| {
            assert!(
                descriptor.coders.contains_key(coder_id),
                "descriptor '{id}' references coder '{coder_id}' but does not define it"
            );
        });
        descriptor
    }
}

/// A source -> `STAGE_ID` -> sink descriptor over opaque bytes: one chunk in, one element
/// out. Pair with [`super::identity_handlers`] unless the test registers its own [`STAGE_ID`]
/// handler.
pub(crate) fn linear_descriptor(id: &str) -> ProcessBundleDescriptor {
    DescriptorBuilder::new(id)
        .with_coders(CODER_RAW, bytes_coder())
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_ID, "pcoll_output")
        .build()
}

/// As [`linear_descriptor`], but over `WindowedValue<String, GlobalWindow>`.
pub(crate) fn windowed_linear_descriptor(id: &str) -> ProcessBundleDescriptor {
    DescriptorBuilder::new(id)
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_ID, "pcoll_output")
        .build()
}
