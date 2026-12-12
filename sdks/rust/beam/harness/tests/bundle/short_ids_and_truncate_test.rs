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

//! Integration tests for monitoring short IDs and SDF sized-restriction truncation.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use prost::Message;
use tokio::sync::mpsc;

use beam::coders::{
    Coder, Context, DefaultCoder, StringUtf8Coder, VarIntCoder, WindowedValue, WindowedValueCoder,
};
use beam::internals::{ElementSink, SplittableDoFnHandler, TransformFn};
use beam::metrics::{
    PROTOCOL_MONITORING_INFO_SHORT_IDS, URN_DATA_CHANNEL_READ_INDEX, URN_ELEMENT_COUNT,
    URN_SAMPLED_BYTE_SIZE,
};
use beam::pipeline::URN_SDF_TRUNCATE_SIZED_RESTRICTIONS;
use beam::transforms::ProcessContext;
use beam::transforms::sdf::{OffsetRange, OffsetRangeTracker, ProcessContinuation, SplittableDoFn};
use beam_harness::bundle_processor::BundleProcessor;
use beam_harness::control::ControlClient;
use beam_harness::data::DataManager;
use beam_model::fn_execution::{
    Elements, InstructionRequest, MonitoringInfosMetadataRequest, ProcessBundleProgressRequest,
    ProcessBundleRequest, RegisterRequest, elements, instruction_request::Request,
    instruction_response::Response,
};
use beam_model::pipeline::{FunctionSpec, ParDoPayload};

use crate::common::{
    CODER_RAW, DescriptorBuilder, Gate, SINK_ID, SOURCE_ID, STAGE_ID, TestBundle, bytes_coder,
    identity_handlers, linear_descriptor, run_bundle, within,
};

#[derive(Clone)]
pub(crate) struct TruncateTestSdf;

impl SplittableDoFn for TruncateTestSdf {
    type In = String;
    type Out = String;
    type Restriction = OffsetRange;
    type Tracker = OffsetRangeTracker;

    fn initial_restriction(&self, _element: &Self::In) -> beam::Result<Self::Restriction> {
        Ok(OffsetRange::new(0, 10))
    }

    fn create_tracker(&self, restriction: &Self::Restriction) -> Self::Tracker {
        OffsetRangeTracker::new(*restriction)
    }

    fn process_element(
        &mut self,
        _element: Self::In,
        _tracker: &Self::Tracker,
        _ctx: &mut ProcessContext<Self::Out>,
    ) -> Result<ProcessContinuation, beam::Error> {
        Ok(ProcessContinuation::Stop)
    }

    fn restriction_size(&self, _element: &Self::In, restriction: &Self::Restriction) -> f64 {
        (restriction.end - restriction.start) as f64
    }

    fn truncate_restriction(
        &self,
        element: &Self::In,
        restriction: &Self::Restriction,
    ) -> Option<Self::Restriction> {
        if element == "keep" {
            Some(OffsetRange::new(restriction.start, restriction.start + 5))
        } else {
            None
        }
    }
}

pub(crate) fn truncate_transform_spec(key: &str) -> FunctionSpec {
    let payload = ParDoPayload {
        do_fn: Some(FunctionSpec {
            urn: "beam:dofn:rust:v1".to_string(),
            payload: key.as_bytes().to_vec(),
        }),
        ..Default::default()
    }
    .encode_to_vec();

    FunctionSpec {
        urn: URN_SDF_TRUNCATE_SIZED_RESTRICTIONS.to_string(),
        payload,
    }
}

/// Runs a bundle holding an element in a gate, checks progress read index, and resolves short ids.
pub(crate) async fn check_progress_and_short_ids(check_short_ids: bool) {
    let (data_out_tx, _data_out_rx) = mpsc::channel::<Elements>(64);
    let data_manager = DataManager::new(data_out_tx);

    let entered = Gate::new();
    let gate = Gate::new();
    let _release_on_exit = gate.open_on_drop();
    let handler_entered = Arc::clone(&entered);
    let handler_gate = Arc::clone(&gate);

    let handlers: HashMap<String, TransformFn> = HashMap::from([(
        "gated_transform".to_string(),
        Arc::new(move |in_bytes: &[u8], sink: &mut dyn ElementSink| {
            handler_entered.open();
            handler_gate.wait("test to release gate");
            sink.push(in_bytes.to_vec())
        }) as TransformFn,
    )]);

    let capabilities = if check_short_ids {
        PROTOCOL_MONITORING_INFO_SHORT_IDS
    } else {
        ""
    };
    let Ok(capabilities) = capabilities.parse();
    let bundle_processor = Arc::new(
        BundleProcessor::with_handlers(data_manager.clone(), handlers)
            .with_runner_capabilities(capabilities),
    );
    let control_client = ControlClient::new(bundle_processor);

    let descriptor = DescriptorBuilder::new("desc_prog_test")
        .stage("gated_transform", "pcoll_input", "pcoll_out")
        .sink(SINK_ID, "pcoll_out")
        .build();

    let reg_resp = control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "inst_reg_prog".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![descriptor],
            })),
        })
        .await;
    assert!(
        reg_resp.error.is_empty(),
        "registration failed: {}",
        reg_resp.error
    );

    let coder = WindowedValueCoder::new(StringUtf8Coder);
    let mut payload = Vec::new();
    let wv = WindowedValue::global("elem_1".to_string(), 1000);
    coder
        .encode(&wv, &mut payload, Context::Nested)
        .expect("encoding windowed value succeeds");

    let instruction_id = "inst_bundle_prog_active";
    data_manager
        .handle_inbound_elements(Elements {
            data: vec![
                elements::Data {
                    instruction_id: instruction_id.to_string(),
                    transform_id: SOURCE_ID.to_string(),
                    data: payload,
                    is_last: false,
                },
                elements::Data {
                    instruction_id: instruction_id.to_string(),
                    transform_id: SOURCE_ID.to_string(),
                    data: Vec::new(),
                    is_last: true,
                },
            ],
            timers: Vec::new(),
        })
        .await;

    let cc = control_client.clone();
    let bundle_handle = tokio::spawn(async move {
        cc.handle_instruction(InstructionRequest {
            instruction_id: instruction_id.to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_prog_test".to_string(),
                ..Default::default()
            })),
        })
        .await
    });

    // Wait until the bundle enters the handler.
    within(
        "bundle to enter handler",
        tokio::task::spawn_blocking(move || entered.wait("bundle to enter handler")),
    )
    .await
    .expect("blocking wait task panicked");

    let progress_resp = control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "req_progress".to_string(),
            request: Some(Request::ProcessBundleProgress(
                ProcessBundleProgressRequest {
                    instruction_id: instruction_id.to_string(),
                },
            )),
        })
        .await;

    let Some(Response::ProcessBundleProgress(prog)) = progress_resp.response else {
        panic!("expected ProcessBundleProgressResponse");
    };

    // A runner gets the metrics either by short id or as complete infos, never both.
    let read_index_urns: Vec<String> = if check_short_ids {
        assert!(prog.monitoring_infos.is_empty());
        let short_ids: Vec<String> = prog.monitoring_data.keys().cloned().collect();
        let meta_resp = control_client
            .handle_instruction(InstructionRequest {
                instruction_id: "req_short_id_meta".to_string(),
                request: Some(Request::MonitoringInfos(MonitoringInfosMetadataRequest {
                    monitoring_info_id: short_ids.clone(),
                })),
            })
            .await;
        let Some(Response::MonitoringInfos(info_meta)) = meta_resp.response else {
            panic!("expected MonitoringInfosMetadataResponse");
        };
        short_ids
            .iter()
            .map(|short_id| {
                info_meta
                    .monitoring_info
                    .get(short_id)
                    .unwrap_or_else(|| panic!("metadata must resolve short id '{short_id}'"))
                    .urn
                    .clone()
            })
            .collect()
    } else {
        assert!(prog.monitoring_data.is_empty());
        prog.monitoring_infos
            .iter()
            .map(|info| info.urn.clone())
            .collect()
    };
    assert!(
        read_index_urns
            .iter()
            .any(|urn| urn == URN_DATA_CHANNEL_READ_INDEX),
        "a running bundle must report data_channel_read_index"
    );

    gate.open();
    let bundle_resp = bundle_handle.await.expect("bundle completes");
    assert!(bundle_resp.error.is_empty());
    let Some(Response::ProcessBundle(done)) = bundle_resp.response else {
        panic!("expected ProcessBundleResponse");
    };
    assert_eq!(done.monitoring_infos.is_empty(), check_short_ids);
    assert_eq!(done.monitoring_data.is_empty(), !check_short_ids);
}

/// Runs a bundle through an SDF truncate transform and checks re-computed restriction sizes.
#[tokio::test]
async fn test_sdf_truncate_sized_restrictions_bundle_execution() {
    let mut descriptor = DescriptorBuilder::new("desc_truncate")
        .with_coders(CODER_RAW, bytes_coder())
        .stage("my_sdf", "pcoll_input", "pcoll_out")
        .sink(SINK_ID, "pcoll_out")
        .build();

    descriptor.transforms.get_mut("my_sdf").unwrap().spec = Some(truncate_transform_spec("my_sdf"));

    let sdf_handler: TransformFn = Arc::new(SplittableDoFnHandler::new(TruncateTestSdf));
    let handlers = HashMap::from([("my_sdf".to_string(), sdf_handler)]);

    let elem_keep = (
        (
            "keep".to_string(),
            (OffsetRange::new(0, 10), Vec::<u8>::new()),
        ),
        10.0_f64,
    )
        .encode()
        .expect("encoding keep element succeeds");
    let elem_drop = (
        (
            "drop".to_string(),
            (OffsetRange::new(0, 10), Vec::<u8>::new()),
        ),
        10.0_f64,
    )
        .encode()
        .expect("encoding drop element succeeds");

    let run = run_bundle(handlers, descriptor, vec![elem_keep, elem_drop]).await;
    let _resp = run.bundle_response();

    let out_bytes = run.sink_bytes.get(SINK_ID).expect("sink output exists");
    let decoded: ((String, (OffsetRange, Vec<u8>)), f64) =
        <((String, (OffsetRange, Vec<u8>)), f64)>::decode(out_bytes)
            .expect("decoding output element succeeds");

    assert_eq!(decoded.0.0, "keep", "element value must be 'keep'");
    assert_eq!(
        decoded.0.1,
        (OffsetRange::new(0, 5), Vec::new()),
        "restriction must be truncated to [0, 5)"
    );
    assert_eq!(decoded.1, 5.0, "size must be re-computed to 5.0");

    let expected_encoded = (
        (
            "keep".to_string(),
            (OffsetRange::new(0, 5), Vec::<u8>::new()),
        ),
        5.0_f64,
    )
        .encode()
        .expect("encoding expected element succeeds");
    assert_eq!(
        out_bytes.as_slice(),
        expected_encoded.as_slice(),
        "dropped element must produce no output"
    );
}

/// Checks that `PlanMetrics` registers short IDs lazily on first use and reuses them across
/// bundles of the same descriptor.
#[tokio::test]
async fn plan_short_ids_register_lazily_and_reuse_across_bundles() {
    let TestBundle {
        processor,
        data_manager,
        control_client,
        data_out_rx: _data_out_rx,
    } = TestBundle::builder()
        .capabilities(PROTOCOL_MONITORING_INFO_SHORT_IDS)
        .handlers(identity_handlers(&[STAGE_ID]))
        .build();

    let descriptor_id = "desc_plan_short_ids";
    let reg = control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "reg_plan_short_ids".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![linear_descriptor(descriptor_id)],
            })),
        })
        .await;
    assert!(reg.error.is_empty(), "registration failed: {}", reg.error);
    assert_eq!(processor.short_id_count(), 0);

    let run_one = |instruction_id: &str, chunks: Vec<Vec<u8>>| {
        let data_manager = data_manager.clone();
        let control_client = control_client.clone();
        let instruction_id = instruction_id.to_string();
        async move {
            let mut data: Vec<elements::Data> = chunks
                .into_iter()
                .map(|chunk| elements::Data {
                    instruction_id: instruction_id.clone(),
                    transform_id: SOURCE_ID.to_string(),
                    data: chunk,
                    is_last: false,
                })
                .collect();
            data.push(elements::Data {
                instruction_id: instruction_id.clone(),
                transform_id: SOURCE_ID.to_string(),
                data: Vec::new(),
                is_last: true,
            });
            data_manager
                .handle_inbound_elements(Elements {
                    data,
                    timers: Vec::new(),
                })
                .await;
            let resp = control_client
                .handle_instruction(InstructionRequest {
                    instruction_id,
                    request: Some(Request::ProcessBundle(ProcessBundleRequest {
                        process_bundle_descriptor_id: descriptor_id.to_string(),
                        ..Default::default()
                    })),
                })
                .await;
            assert!(resp.error.is_empty(), "bundle failed: {}", resp.error);
            let Some(Response::ProcessBundle(done)) = resp.response else {
                panic!("expected ProcessBundleResponse");
            };
            assert!(done.monitoring_infos.is_empty());
            done.monitoring_data
        }
    };

    let resolve_meta = |ids: Vec<String>| {
        let control_client = control_client.clone();
        async move {
            let resp = control_client
                .handle_instruction(InstructionRequest {
                    instruction_id: "meta_plan_short_ids".to_string(),
                    request: Some(Request::MonitoringInfos(MonitoringInfosMetadataRequest {
                        monitoring_info_id: ids,
                    })),
                })
                .await;
            let Some(Response::MonitoringInfos(meta)) = resp.response else {
                panic!("expected MonitoringInfosMetadataResponse");
            };
            meta.monitoring_info
        }
    };

    // Bundle 1 (empty): registers read_index, never registers element_count or sampled_byte_size.
    let data_empty = run_one("inst_short_empty", Vec::new()).await;
    let meta_empty = resolve_meta(data_empty.keys().cloned().collect()).await;
    assert_eq!(processor.short_id_count(), data_empty.len());
    assert!(
        meta_empty
            .values()
            .all(|info| info.urn != URN_ELEMENT_COUNT && info.urn != URN_SAMPLED_BYTE_SIZE),
        "an empty bundle must not register PCollection metric short IDs: {meta_empty:?}"
    );
    let read_index_id = meta_empty
        .iter()
        .find_map(|(id, info)| (info.urn == URN_DATA_CHANNEL_READ_INDEX).then(|| id.clone()))
        .expect("read_index short ID");
    assert_eq!(
        VarIntCoder::decode_varint(&mut data_empty[&read_index_id].as_slice()).unwrap(),
        0
    );

    // Bundle 2 (2 elements): lazily registers PCollection count and byte-size short IDs.
    let data_two = run_one("inst_short_two", vec![b"aa".to_vec(), b"bbb".to_vec()]).await;
    let meta_two = resolve_meta(data_two.keys().cloned().collect()).await;
    let count_ids: Vec<String> = meta_two
        .iter()
        .filter(|(_, info)| info.urn == URN_ELEMENT_COUNT)
        .map(|(id, _)| id.clone())
        .collect();
    assert_eq!(count_ids.len(), 2, "two PCollections report element counts");
    assert_eq!(
        VarIntCoder::decode_varint(&mut data_two[&read_index_id].as_slice()).unwrap(),
        2
    );
    for id in &count_ids {
        assert_eq!(
            VarIntCoder::decode_varint(&mut data_two[id].as_slice()).unwrap(),
            2
        );
    }

    // Bundle 3 (3 elements, reused processor): reuses the exact same short IDs.
    let data_three = run_one(
        "inst_short_three",
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
    )
    .await;
    assert_eq!(
        VarIntCoder::decode_varint(&mut data_three[&read_index_id].as_slice()).unwrap(),
        3
    );
    for id in &count_ids {
        assert_eq!(
            VarIntCoder::decode_varint(&mut data_three[id].as_slice()).unwrap(),
            3
        );
    }
    let seen_ids: HashSet<&String> = data_empty
        .keys()
        .chain(data_two.keys())
        .chain(data_three.keys())
        .collect();
    assert_eq!(
        processor.short_id_count(),
        seen_ids.len(),
        "short_id_count matches the exact set of emitted metric descriptors"
    );
}
