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

//! Integration tests for port coder validation and length-prefix framing at source and sink ports.

use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;

use prost::Message;
use tokio::sync::mpsc;

use beam::coders::{
    Coder, Context, PaneInfo, StringUtf8Coder, URN_KV, URN_LENGTH_PREFIX, URN_NULLABLE, URN_TIMER,
    URN_TIMER_V2, URN_WINDOWED_VALUE, URN_WINDOWED_VALUE_V2, VarIntCoder, WindowedHeader,
    WindowedValue, WindowedValueCoder,
};
use beam_harness::bundle_processor::{BundleProcessor, URN_DATA_SINK};
use beam_harness::control::ControlClient;
use beam_harness::data::DataManager;
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleDescriptor, ProcessBundleRequest, RegisterRequest,
    RemoteGrpcPort, elements, instruction_request::Request,
};
use beam_model::pipeline as proto_pipeline;

use crate::common::{
    DescriptorBuilder, Observer, SINK_ID, SOURCE_ID, STAGE_ID, identity_handlers, run_bundle,
    windowed_string_coders, within,
};

/// A source -> stage -> sink descriptor whose sink port coder wraps the element in `element_urn`.
fn descriptor_with_sink_element_coder(
    descriptor_id: &str,
    element_urn: &str,
) -> ProcessBundleDescriptor {
    DescriptorBuilder::new(descriptor_id)
        .with_coder("coder_sink_element", element_urn, &["coder_string"])
        .with_coder(
            "coder_windowed_sink",
            URN_WINDOWED_VALUE,
            &["coder_sink_element", "coder_global_window"],
        )
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink_with_coder(SINK_ID, "pcoll_out", "coder_windowed_sink")
        .build()
}

/// Registers `descriptor`, processes one bundle and returns the response error. An accepted
/// graph blocks until its input ends, so an empty final chunk is pushed in the background.
async fn bundle_error_for(descriptor: ProcessBundleDescriptor) -> String {
    let descriptor_id = descriptor.id.clone();
    let instruction_id = format!("inst_{descriptor_id}");

    let (data_out_tx, _data_out_rx) = mpsc::channel::<Elements>(64);
    let data_manager = DataManager::new(data_out_tx);
    let control_client = ControlClient::new(Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        identity_handlers(&[STAGE_ID]),
    )));

    control_client
        .handle_instruction(InstructionRequest {
            instruction_id: format!("reg_{descriptor_id}"),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![descriptor],
            })),
        })
        .await;

    tokio::spawn({
        let dm = data_manager.clone();
        let instruction_id = instruction_id.clone();
        async move {
            dm.handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id,
                    transform_id: SOURCE_ID.to_string(),
                    data: Vec::new(),
                    is_last: true,
                }],
                timers: Vec::new(),
            })
            .await;
        }
    });

    within(
        "the bundle response",
        control_client.handle_instruction(InstructionRequest {
            instruction_id,
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: descriptor_id,
                cache_tokens: Vec::new(),
                elements: None,
                has_no_state: false,
                only_bundle_for_keys: false,
                data_stream_id: String::new(),
            })),
        }),
    )
    .await
    .error
}

/// A length-prefixed and a nullable element coder are accepted. A runner length prefix
/// around a KV key that the SDK cannot measure is rejected before the first element.
#[tokio::test]
async fn a_sink_rejects_a_length_prefix_around_a_value_it_cannot_measure() {
    for urn in [URN_LENGTH_PREFIX, URN_NULLABLE] {
        let accepted =
            bundle_error_for(descriptor_with_sink_element_coder("desc_framed_sink", urn)).await;
        assert!(
            accepted.is_empty(),
            "{urn} is supported, but got: {accepted}"
        );
    }

    let descriptor = DescriptorBuilder::new("desc_unmeasured_key_sink")
        .with_coder("coder_sdk_only", "beam:coder:rust:test_only:v1", &[])
        .with_coder("coder_prefixed_key", URN_LENGTH_PREFIX, &["coder_sdk_only"])
        .with_coder("coder_kv", URN_KV, &["coder_prefixed_key", "coder_string"])
        .with_coder(
            "coder_windowed_sink",
            URN_WINDOWED_VALUE,
            &["coder_kv", "coder_global_window"],
        )
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink_with_coder(SINK_ID, "pcoll_out", "coder_windowed_sink")
        .build();
    let error = bundle_error_for(descriptor).await;
    assert!(
        error.contains("coder_sdk_only") && error.contains("coder_windowed_sink"),
        "error must name the unmeasured coder and the sink coder, got: {error}"
    );
}

/// Asserts that `error` rejects coder `coder_id` with `urn` and names the v1 coders.
fn assert_rejects_v2(error: &str, coder_id: &str, urn: &str) {
    assert!(
        error.contains(&format!("'{coder_id}'"))
            && error.contains(urn)
            && error.contains(URN_WINDOWED_VALUE)
            && error.contains(URN_TIMER),
        "error must name coder '{coder_id}', {urn} and the v1 coders, got: {error}"
    );
}

/// A v2 windowed value coder at the source, at a sink, or below a runner length prefix
/// stops the bundle before the first element.
#[tokio::test]
async fn a_windowed_value_v2_port_coder_is_rejected() {
    let v2 = |id: &str| {
        DescriptorBuilder::new(id).with_coder(
            "coder_wv2",
            URN_WINDOWED_VALUE_V2,
            &["coder_string", "coder_global_window"],
        )
    };
    let source = v2("desc_wv2_source")
        .with_source_coder("coder_wv2")
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink(SINK_ID, "pcoll_out")
        .build();
    let sink = v2("desc_wv2_sink")
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink_with_coder(SINK_ID, "pcoll_out", "coder_wv2")
        .build();
    let prefixed = v2("desc_wv2_prefixed")
        .with_coder("coder_lp", URN_LENGTH_PREFIX, &["coder_wv2"])
        .with_source_coder("coder_lp")
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink(SINK_ID, "pcoll_out")
        .build();
    for descriptor in [source, sink, prefixed] {
        let id = descriptor.id.clone();
        let error = bundle_error_for(descriptor).await;
        assert!(!error.is_empty(), "{id}: the bundle must fail");
        assert_rejects_v2(&error, "coder_wv2", URN_WINDOWED_VALUE_V2);
    }
}

/// A timer family with a v2 timer coder stops the bundle before the first element.
#[tokio::test]
async fn a_timer_v2_family_coder_is_rejected() {
    let mut descriptor = DescriptorBuilder::new("desc_timer_v2")
        .with_coder(
            "coder_timer_v2",
            URN_TIMER_V2,
            &["coder_string", "coder_global_window"],
        )
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink(SINK_ID, "pcoll_out")
        .build();
    let spec = descriptor
        .transforms
        .get_mut(STAGE_ID)
        .and_then(|stage| stage.spec.as_mut())
        .expect("stage spec");
    let pardo = proto_pipeline::ParDoPayload {
        timer_family_specs: HashMap::from([(
            "fam".to_string(),
            proto_pipeline::TimerFamilySpec {
                timer_family_coder_id: "coder_timer_v2".to_string(),
                ..Default::default()
            },
        )]),
        ..proto_pipeline::ParDoPayload::decode(spec.payload.as_slice()).expect("ParDoPayload")
    };
    spec.payload = pardo.encode_to_vec();

    let error = bundle_error_for(descriptor).await;
    assert_rejects_v2(&error, "coder_timer_v2", URN_TIMER_V2);
}

#[tokio::test]
async fn test_sink_with_length_prefix_coder_wire_format() {
    let (data_out_tx, mut data_out_rx) = mpsc::channel::<Elements>(64);
    let data_manager = DataManager::new(data_out_tx);

    let bundle_processor = Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        identity_handlers(&[STAGE_ID]),
    ));
    let control_client = ControlClient::new(bundle_processor);

    let descriptor_id = "desc_sink_lp";
    let mut coders = windowed_string_coders();
    coders.insert(
        "coder_lp".to_string(),
        proto_pipeline::Coder {
            spec: Some(proto_pipeline::FunctionSpec {
                urn: URN_LENGTH_PREFIX.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: vec!["coder_string".to_string()],
        },
    );
    coders.insert(
        "coder_sink_wv".to_string(),
        proto_pipeline::Coder {
            spec: Some(proto_pipeline::FunctionSpec {
                urn: URN_WINDOWED_VALUE.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: vec!["coder_lp".to_string(), "coder_global_window".to_string()],
        },
    );

    let mut pbd = DescriptorBuilder::new(descriptor_id)
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_ID, "pcoll_output")
        .build();
    pbd.coders = coders;
    if let Some(sink_t) = pbd.transforms.get_mut(SINK_ID) {
        let mut port_payload = Vec::new();
        RemoteGrpcPort {
            api_service_descriptor: None,
            coder_id: "coder_sink_wv".to_string(),
        }
        .encode(&mut port_payload)
        .unwrap();
        sink_t.spec = Some(proto_pipeline::FunctionSpec {
            urn: URN_DATA_SINK.to_string(),
            payload: port_payload,
        });
    }

    let reg_req = InstructionRequest {
        instruction_id: "inst_reg_lp".to_string(),
        request: Some(Request::Register(RegisterRequest {
            process_bundle_descriptor: vec![pbd],
        })),
    };
    let reg_resp = control_client.handle_instruction(reg_req).await;
    assert!(reg_resp.error.is_empty());

    let wv = WindowedValue::global("hello beam".to_string(), 12345);
    let mut input_data = Vec::new();
    let wv_coder = WindowedValueCoder::new(StringUtf8Coder);
    wv_coder
        .encode(&wv, &mut input_data, Context::Nested)
        .unwrap();

    tokio::spawn({
        let dm = data_manager.clone();
        let chunk = input_data.clone();
        async move {
            dm.handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: "inst_pb_lp".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: chunk,
                    is_last: false,
                }],
                timers: Vec::new(),
            })
            .await;
            dm.handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: "inst_pb_lp".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: Vec::new(),
                    is_last: true,
                }],
                timers: Vec::new(),
            })
            .await;
        }
    });

    let pb_req = InstructionRequest {
        instruction_id: "inst_pb_lp".to_string(),
        request: Some(Request::ProcessBundle(ProcessBundleRequest {
            process_bundle_descriptor_id: descriptor_id.to_string(),
            cache_tokens: Vec::new(),
            elements: None,
            has_no_state: false,
            only_bundle_for_keys: false,
            data_stream_id: String::new(),
        })),
    };

    let pb_resp = within(
        "the bundle response",
        control_client.handle_instruction(pb_req),
    )
    .await;
    assert!(pb_resp.error.is_empty(), "Bundle failed: {}", pb_resp.error);

    let mut sink_bytes = Vec::new();
    while let Ok(elements) = data_out_rx.try_recv() {
        for d in elements.data {
            if d.transform_id == SINK_ID && !d.data.is_empty() {
                sink_bytes.extend_from_slice(&d.data);
            }
        }
    }

    let mut cursor = sink_bytes.as_slice();
    let mut ts = [0u8; 8];
    cursor.read_exact(&mut ts).unwrap();
    let mut wc = [0u8; 4];
    cursor.read_exact(&mut wc).unwrap();
    let mut pane = [0u8; 1];
    cursor.read_exact(&mut pane).unwrap();

    let elem_len = VarIntCoder::decode_varint(&mut cursor).unwrap();
    assert_eq!(
        elem_len, 11,
        "Element length prefix must match string encoding length"
    );
    let str_len = VarIntCoder::decode_varint(&mut cursor).unwrap();
    assert_eq!(str_len, 10);
    let mut str_bytes = vec![0u8; str_len as usize];
    cursor.read_exact(&mut str_bytes).unwrap();
    assert_eq!(str_bytes, b"hello beam");
}

/// Source -> `STAGE_ID` -> sink over `WindowedValue<length_prefix<string>, GlobalWindow>`.
fn length_prefixed_string_descriptor(id: &str) -> ProcessBundleDescriptor {
    DescriptorBuilder::new(id)
        .with_coder(
            "coder_prefixed_string",
            URN_LENGTH_PREFIX,
            &["coder_string"],
        )
        .with_coder(
            "coder_windowed_prefixed_string",
            URN_WINDOWED_VALUE,
            &["coder_prefixed_string", "coder_global_window"],
        )
        .with_source_coder("coder_windowed_prefixed_string")
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_ID, "pcoll_output")
        .build()
}

/// Covers every element of the chunk, not only the first.
#[tokio::test]
async fn length_prefixed_inbound_elements_reach_the_handler_without_their_prefix() {
    let observer = Observer::default();
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let mut chunk = Vec::new();
    for value in ["hello", "world!"] {
        chunk.extend_from_slice(header.as_bytes());
        VarIntCoder::encode_varint(value.len() as i64, &mut chunk).unwrap();
        chunk.extend_from_slice(value.as_bytes());
    }

    let run = run_bundle(
        HashMap::from([(STAGE_ID.to_string(), observer.handler())]),
        length_prefixed_string_descriptor("desc_prefixed_inbound"),
        vec![chunk],
    )
    .await;
    run.bundle_response();

    let delivered: Vec<Vec<u8>> = observer.seen().into_iter().map(|o| o.element).collect();
    assert_eq!(delivered, vec![b"hello".to_vec(), b"world!".to_vec()]);
}
