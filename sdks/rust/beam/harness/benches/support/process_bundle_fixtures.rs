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

//! DoFn fixtures, coders, and descriptors for the `process_bundle` benchmark.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;

use beam::coders::{
    Coder, Context, DefaultCoder, IntervalWindowCoder, PaneInfo, URN_INTERVAL_WINDOW,
    URN_WINDOWED_VALUE, WindowedValue, WindowedValueCoder,
};
use beam::internals::{DoFnHandler, PipelineInternals, TransformFn};
use beam::pipeline::Pipeline;
use beam::transforms::{
    BagState, Create, DoFn, NoTimers, ParDo, ProcessContext, State, StatefulContext, StatefulDoFn,
    Timers,
};
use beam::values::{AnySideInput, SingletonView};
use beam::windowing::{FixedWindows, IntervalWindow, WindowInto};
use beam_model::fn_execution::{ProcessBundleDescriptor, RemoteGrpcPort};
use beam_model::pipeline::{self as proto, FunctionSpec};

use super::common::{DescriptorBuilder, SINK_ID, SOURCE_ID};
use super::runner::BenchRunner;

#[derive(Clone)]
pub(crate) struct OutputZeroOneTwo;

impl DoFn for OutputZeroOneTwo {
    type In = Vec<u8>;
    type Out = String;

    fn process_element(&mut self, _: Vec<u8>, out: &mut ProcessContext<String>) -> beam::Result {
        ["zero", "one", "two"]
            .into_iter()
            .try_for_each(|word| out.emit(word.to_string()))
    }
}

#[derive(Clone)]
pub(crate) struct ConvertLength;

impl DoFn for ConvertLength {
    type In = String;
    type Out = i64;

    fn process_element(&mut self, word: String, out: &mut ProcessContext<i64>) -> beam::Result {
        out.emit(word.len() as i64)
    }
}

#[derive(Clone)]
pub(crate) struct AddKeys;

impl DoFn for AddKeys {
    type In = i64;
    type Out = (String, i64);

    fn process_element(&mut self, n: i64, out: &mut ProcessContext<(String, i64)>) -> beam::Result {
        out.emit(("foo".to_string(), n))
    }
}

#[derive(State)]
pub(crate) struct Bag {
    values: BagState<String>,
}

/// Buffers three values of a key, then emits them on the fourth and clears the bag.
#[derive(Clone)]
pub(crate) struct StatefulOutputZeroOneTwo;

impl StatefulDoFn for StatefulOutputZeroOneTwo {
    type Key = String;
    type Value = String;
    type Out = (String, String);
    type State = Bag;
    type Timer = NoTimers;

    fn process_element(
        &mut self,
        key: &String,
        value: String,
        state: &mut Bag,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> beam::Result {
        let values = state.values.read()?;
        if values.len() == 3 {
            values
                .into_iter()
                .try_for_each(|v| ctx.emit((key.clone(), v)))?;
            state.values.clear()
        } else {
            state.values.append(&value)
        }
    }
}

#[derive(Clone)]
pub(crate) struct StreamIncrement;

impl DoFn for StreamIncrement {
    type In = (String, i64);
    type Out = (String, i64);

    fn process_element(
        &mut self,
        (key, n): (String, i64),
        out: &mut ProcessContext<(String, i64)>,
    ) -> beam::Result {
        out.emit((key, n + 1))
    }
}

#[derive(State)]
pub(crate) struct CombinedState {
    acc: BagState<i64>,
}

#[derive(Timers)]
pub(crate) enum CombinedTimer {
    #[timer(event_time, id = "flush")]
    Flush,
}

/// Reads a singleton side input, appends to bag state, sets an event-time timer, and emits
/// the accumulated sum when the timer fires.
#[derive(Clone)]
pub(crate) struct CombinedDoFn {
    pub(crate) threshold: SingletonView<i64>,
}

impl StatefulDoFn for CombinedDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = CombinedState;
    type Timer = CombinedTimer;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        vec![&self.threshold]
    }

    fn process_element(
        &mut self,
        _key: &String,
        value: i64,
        state: &mut CombinedState,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> beam::Result {
        let limit = ctx.side_input(&self.threshold)?;
        state.acc.append(&value)?;
        if value < limit {
            ctx.timer(CombinedTimer::Flush)
                .at(beam::Instant::from_millis(19_999))?;
        }
        Ok(())
    }

    fn on_timer(
        &mut self,
        _timer: CombinedTimer,
        key: &String,
        state: &mut CombinedState,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> beam::Result {
        let limit = ctx.side_input(&self.threshold)?;
        let sum: i64 = state.acc.read()?.into_iter().sum();
        state.acc.clear()?;
        ctx.emit((key.clone(), sum + limit))
    }
}

pub(crate) fn handler<F: DoFn>(f: F) -> TransformFn {
    Arc::new(DoFnHandler::new(f))
}

/// Counts the windowed values of type `T` in `bytes`.
pub(crate) fn count<T: DefaultCoder>(bytes: &[u8]) -> usize {
    let coder = WindowedValueCoder::new(T::coder());
    let mut reader = bytes;
    let mut n = 0;
    while !reader.is_empty() {
        coder
            .decode(&mut reader, Context::Nested)
            .expect("decoding an output element");
        n += 1;
    }
    n
}

pub(crate) fn encode<T: DefaultCoder>(values: impl IntoIterator<Item = T>) -> Vec<u8> {
    let coder = WindowedValueCoder::new(T::coder());
    let mut bytes = Vec::new();
    for value in values {
        coder
            .encode(
                &WindowedValue::global(value, 0),
                &mut bytes,
                Context::Nested,
            )
            .expect("encoding an input element");
    }
    bytes
}

pub(crate) fn encode_interval<T: DefaultCoder + Send + Sync + 'static>(
    values: impl IntoIterator<Item = T>,
    window: IntervalWindow,
    timestamp_ms: i64,
) -> Vec<u8> {
    let coder = WindowedValueCoder::with_window_coder(T::coder(), IntervalWindowCoder);
    let mut bytes = Vec::new();
    for value in values {
        let wv = WindowedValue::new(value, timestamp_ms, vec![window], PaneInfo::NO_FIRING);
        coder
            .encode(&wv, &mut bytes, Context::Nested)
            .expect("encoding an interval-windowed element");
    }
    bytes
}

pub(crate) fn count_interval<T: DefaultCoder + Send + Sync + 'static>(bytes: &[u8]) -> usize {
    let coder = WindowedValueCoder::with_window_coder(T::coder(), IntervalWindowCoder);
    let mut reader = bytes;
    let mut n = 0;
    while !reader.is_empty() {
        coder
            .decode(&mut reader, Context::Nested)
            .expect("decoding an interval-windowed output element");
        n += 1;
    }
    n
}

pub(crate) struct CombinedFixture {
    pub(crate) descriptor: ProcessBundleDescriptor,
    pub(crate) transform_id: String,
    pub(crate) side_input_id: String,
    pub(crate) handler_key: String,
    pub(crate) handler: TransformFn,
}

pub(crate) fn build_combined_fixture() -> CombinedFixture {
    let p = Pipeline::new();
    let threshold = p
        .apply("Threshold", Create::new(vec![100i64]))
        .apply(
            "ThresholdWin",
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        )
        .as_singleton();
    let main_in = p
        .apply("MainIn", Create::new(vec![("k".to_string(), 1i64)]))
        .apply(
            "MainWin",
            WindowInto::new(FixedWindows::of(Duration::from_secs(10))),
        );
    let main_out = main_in.apply("CombinedStage", ParDo::new(CombinedDoFn { threshold }));
    let in_pcoll = main_in.id().to_string();
    let out_pcoll = main_out.id().to_string();

    let proto = p.to_proto();
    let mut components = proto.components.expect("pipeline components");
    let (transform_id, stage_transform) = components
        .transforms
        .into_iter()
        .find(|(_, t)| {
            t.unique_name.contains("CombinedStage")
                && t.spec
                    .as_ref()
                    .is_some_and(|s| s.urn == "beam:transform:pardo:v1")
        })
        .expect("CombinedStage ParDo transform");
    let pardo = proto::ParDoPayload::decode(
        stage_transform
            .spec
            .as_ref()
            .expect("spec")
            .payload
            .as_slice(),
    )
    .expect("ParDoPayload");
    let side_input_id = pardo
        .side_inputs
        .keys()
        .next()
        .expect("side input tag")
        .clone();
    let handler_key = String::from_utf8(pardo.do_fn.expect("do_fn").payload).expect("handler key");
    let handler = p
        .transform_handlers()
        .remove(&handler_key)
        .expect("CombinedDoFn handler");

    let in_elem_coder = components.pcollections[&in_pcoll].coder_id.clone();
    let out_elem_coder = components.pcollections[&out_pcoll].coder_id.clone();
    let ws_id = components.pcollections[&in_pcoll]
        .windowing_strategy_id
        .clone();
    let win_coder = components.windowing_strategies[&ws_id]
        .window_coder_id
        .clone();

    components.coders.insert(
        "bench_w_in".to_string(),
        proto::Coder {
            spec: Some(FunctionSpec {
                urn: URN_WINDOWED_VALUE.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: vec![in_elem_coder, win_coder.clone()],
        },
    );
    components.coders.insert(
        "bench_w_out".to_string(),
        proto::Coder {
            spec: Some(FunctionSpec {
                urn: URN_WINDOWED_VALUE.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: vec![out_elem_coder, win_coder],
        },
    );

    let port = |coder_id: &str| {
        RemoteGrpcPort {
            api_service_descriptor: None,
            coder_id: coder_id.to_string(),
        }
        .encode_to_vec()
    };
    let transforms = HashMap::from([
        (
            SOURCE_ID.to_string(),
            proto::PTransform {
                unique_name: "Source".to_string(),
                spec: Some(FunctionSpec {
                    urn: beam_harness::bundle_processor::URN_DATA_SOURCE.to_string(),
                    payload: port("bench_w_in"),
                }),
                outputs: HashMap::from([("out".to_string(), in_pcoll)]),
                ..Default::default()
            },
        ),
        (transform_id.clone(), stage_transform),
        (
            SINK_ID.to_string(),
            proto::PTransform {
                unique_name: "Sink".to_string(),
                spec: Some(FunctionSpec {
                    urn: beam_harness::bundle_processor::URN_DATA_SINK.to_string(),
                    payload: port("bench_w_out"),
                }),
                inputs: HashMap::from([("in".to_string(), out_pcoll)]),
                ..Default::default()
            },
        ),
    ]);

    let descriptor = ProcessBundleDescriptor {
        id: "combined".to_string(),
        transforms,
        pcollections: components.pcollections,
        windowing_strategies: components.windowing_strategies,
        coders: components.coders,
        environments: components.environments,
        state_api_service_descriptor: None,
        timer_api_service_descriptor: None,
    };
    CombinedFixture {
        descriptor,
        transform_id,
        side_input_id,
        handler_key,
        handler,
    }
}

/// The coders of the ports: windowed bytes in, windowed KV<string, varint> or
/// KV<string, string> out.
fn with_port_coders(builder: DescriptorBuilder) -> DescriptorBuilder {
    builder
        .with_coder("bytes", "beam:coder:bytes:v1", &[])
        .with_coder("string", "beam:coder:string_utf8:v1", &[])
        .with_coder("varint", "beam:coder:varint:v1", &[])
        .with_coder("kv_long", "beam:coder:kv:v1", &["string", "varint"])
        .with_coder("kv_string", "beam:coder:kv:v1", &["string", "string"])
        .with_coder("window", "beam:coder:global_window:v1", &[])
        .with_coder(
            "w_bytes",
            "beam:coder:windowed_value:v1",
            &["bytes", "window"],
        )
        .with_coder(
            "w_kv_long",
            "beam:coder:windowed_value:v1",
            &["kv_long", "window"],
        )
        .with_coder(
            "w_kv_string",
            "beam:coder:windowed_value:v1",
            &["kv_string", "window"],
        )
}

pub(crate) fn descriptors(
    runner: &BenchRunner,
    mut combined: ProcessBundleDescriptor,
) -> Vec<ProcessBundleDescriptor> {
    let trivial = with_port_coders(DescriptorBuilder::new("trivial"))
        .with_source_coder("w_bytes")
        .stage("create", "pcoll_input", "words")
        .stage("len", "words", "lengths")
        .stage("addKeys", "lengths", "keyed")
        .sink_with_coder(SINK_ID, "keyed", "w_kv_long")
        .build();
    let mut stateful = with_port_coders(DescriptorBuilder::new("stateful"))
        .with_source_coder("w_kv_string")
        .stateful_stage("stateful", "pcoll_input", "outputs", &["values"])
        .sink_with_coder(SINK_ID, "outputs", "w_kv_string")
        .build();
    let bag = proto::StateSpec {
        protocol: Some(FunctionSpec {
            urn: "beam:user_state:bag:v1".to_string(),
            payload: Vec::new(),
        }),
        spec: Some(proto::state_spec::Spec::BagSpec(proto::BagStateSpec {
            element_coder_id: "string".to_string(),
        })),
    };
    let transform = stateful
        .transforms
        .get_mut("stateful")
        .expect("the stateful transform");
    let spec = transform.spec.as_mut().expect("a ParDo spec");
    let mut payload = proto::ParDoPayload::decode(spec.payload.as_slice()).expect("ParDoPayload");
    payload.state_specs = HashMap::from([("values".to_string(), bag)]);
    spec.payload = payload.encode_to_vec();
    let endpoint = runner.api_service_descriptor();
    stateful.state_api_service_descriptor = Some(endpoint.clone());
    combined.state_api_service_descriptor = Some(endpoint.clone());
    combined.timer_api_service_descriptor = Some(endpoint.clone());
    let streaming = with_port_coders(DescriptorBuilder::new("streaming"))
        .with_coder("iwindow", URN_INTERVAL_WINDOW, &[])
        .with_coder("w_stream_kv", URN_WINDOWED_VALUE, &["kv_long", "iwindow"])
        .with_source_coder("w_stream_kv")
        .pcollection("pcoll_input", "kv_long", "ws_interval")
        .pcollection("stream_out", "kv_long", "ws_interval")
        .windowing_strategy("ws_interval", "iwindow")
        .stage("stream_inc", "pcoll_input", "stream_out")
        .sink_with_coder(SINK_ID, "stream_out", "w_stream_kv")
        .build();
    let mut descriptors = vec![trivial, stateful, streaming, combined];
    for descriptor in &mut descriptors {
        for transform in descriptor.transforms.values_mut() {
            let Some(spec) = transform.spec.as_mut() else {
                continue;
            };
            if let Ok(mut port) = RemoteGrpcPort::decode(spec.payload.as_slice())
                && (spec.urn == beam_harness::bundle_processor::URN_DATA_SOURCE
                    || spec.urn == beam_harness::bundle_processor::URN_DATA_SINK)
            {
                port.api_service_descriptor = Some(endpoint.clone());
                spec.payload = port.encode_to_vec();
            }
        }
    }
    descriptors
}
