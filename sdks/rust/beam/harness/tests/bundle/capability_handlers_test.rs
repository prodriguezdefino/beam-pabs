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

//! Conformance tests that verify declared protocols and transforms map to harness handlers.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use beam::coders::{
    Coder, Context, DrainMode, ElementMetadata, StringUtf8Coder, WindowedValue, WindowedValueCoder,
};
use beam::internals::{ElementSink, SplittableDoFnHandler, TransformFn};
use beam::pipeline::{
    PROTOCOL_CONTROL_REQUEST_ELEMENTS_EMBEDDING, PROTOCOL_DATA_SAMPLING, PROTOCOL_ELEMENT_METADATA,
    PROTOCOL_MULTI_CORE_BUNDLE_PROCESSING, PROTOCOL_MULTIMAP_STATE, PROTOCOL_NAMED_DATA_STREAMS,
    PROTOCOL_ORDERED_LIST_STATE, PROTOCOL_SDK_CONSUMING_RECEIVED_DATA, PROTOCOL_STATE_CACHING,
    PROTOCOL_WORKER_STATUS, URN_SDF_TRUNCATE_SIZED_RESTRICTIONS, URN_TO_STRING,
    standard_capabilities,
};
use beam_harness::bundle_processor::{BundleProcessor, lookup_handler, resolve_handler};
use beam_harness::control::ControlClient;
use beam_harness::status::{WorkerMetrics, format_status_info};
use beam_model::fn_execution::{
    Elements, HarnessMonitoringInfosRequest, InstructionRequest, ProcessBundleDescriptor,
    ProcessBundleRequest, RegisterRequest, elements, instruction_request::Request,
};
use beam_model::pipeline::{FunctionSpec, PTransform};

use crate::common::{
    CODER_RAW, DescriptorBuilder, SINK_ID, SOURCE_ID, STAGE_ID, bytes_coder,
    in_memory_data_manager, run_bundle,
};
use crate::short_ids_and_truncate_test::{
    TruncateTestSdf, check_progress_and_short_ids, truncate_transform_spec,
};

type CheckFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
type LiveCheckFn = Box<dyn for<'a> Fn(&'a ControlClient) -> CheckFuture<'a> + Send + Sync>;

enum CapabilityRow {
    /// A live behavioural check executed directly against the harness in this test.
    LiveCheck(LiveCheckFn),
    /// Covered by existing dedicated integration tests whose coverage is made explicit.
    CoveredByTests(&'static [&'static str]),
}

/// Runs two bundles concurrently on one ControlClient and checks that both
/// reach their handler.
async fn check_multi_core_bundle_processing() {
    let barrier = Arc::new(Barrier::new(2));
    let (data_out_tx, _data_out_rx) = mpsc::channel(64);
    let data_manager = in_memory_data_manager(data_out_tx);

    let b1 = Arc::clone(&barrier);
    let handler1: TransformFn = Arc::new(move |_elem: &[u8], _sink: &mut dyn ElementSink| {
        b1.wait();
        Ok(())
    });
    let b2 = Arc::clone(&barrier);
    let handler2: TransformFn = Arc::new(move |_elem: &[u8], _sink: &mut dyn ElementSink| {
        b2.wait();
        Ok(())
    });

    let handlers = HashMap::from([
        ("stage_sync1".to_string(), handler1),
        ("stage_sync2".to_string(), handler2),
    ]);
    let control_client = Arc::new(ControlClient::new(Arc::new(
        BundleProcessor::with_handlers(data_manager.clone(), handlers),
    )));

    let desc1 = DescriptorBuilder::new("desc_mc1")
        .with_coders(CODER_RAW, bytes_coder())
        .stage("stage_sync1", "pcoll_in1", "pcoll_out1")
        .sink("sink1", "pcoll_out1")
        .build();
    let desc2 = DescriptorBuilder::new("desc_mc2")
        .with_coders(CODER_RAW, bytes_coder())
        .stage("stage_sync2", "pcoll_in2", "pcoll_out2")
        .sink("sink2", "pcoll_out2")
        .build();

    let reg_req = InstructionRequest {
        instruction_id: "reg_mc".to_string(),
        request: Some(Request::Register(RegisterRequest {
            process_bundle_descriptor: vec![desc1, desc2],
        })),
    };
    let reg_resp = control_client.handle_instruction(reg_req).await;
    assert!(
        reg_resp.error.is_empty(),
        "registration failed: {}",
        reg_resp.error
    );

    let dm1 = data_manager.clone();
    tokio::spawn(async move {
        dm1.handle_inbound_elements(Elements {
            data: vec![
                elements::Data {
                    instruction_id: "inst_mc1".to_string(),
                    transform_id: SOURCE_ID.to_string(),
                    data: b"x".to_vec(),
                    is_last: false,
                },
                elements::Data {
                    instruction_id: "inst_mc1".to_string(),
                    transform_id: SOURCE_ID.to_string(),
                    data: Vec::new(),
                    is_last: true,
                },
            ],
            timers: Vec::new(),
        })
        .await;
    });

    let dm2 = data_manager.clone();
    tokio::spawn(async move {
        dm2.handle_inbound_elements(Elements {
            data: vec![
                elements::Data {
                    instruction_id: "inst_mc2".to_string(),
                    transform_id: SOURCE_ID.to_string(),
                    data: b"y".to_vec(),
                    is_last: false,
                },
                elements::Data {
                    instruction_id: "inst_mc2".to_string(),
                    transform_id: SOURCE_ID.to_string(),
                    data: Vec::new(),
                    is_last: true,
                },
            ],
            timers: Vec::new(),
        })
        .await;
    });

    let cc1 = Arc::clone(&control_client);
    let task1 = tokio::spawn(async move {
        cc1.handle_instruction(InstructionRequest {
            instruction_id: "inst_mc1".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_mc1".to_string(),
                ..Default::default()
            })),
        })
        .await
    });

    let cc2 = Arc::clone(&control_client);
    let task2 = tokio::spawn(async move {
        cc2.handle_instruction(InstructionRequest {
            instruction_id: "inst_mc2".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_mc2".to_string(),
                ..Default::default()
            })),
        })
        .await
    });

    let (res1, res2) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(task1, task2).expect("both bundles join")
    })
    .await
    .expect("both bundles must execute concurrently on one ControlClient without deadlock");

    assert!(res1.error.is_empty(), "bundle 1 failed: {}", res1.error);
    assert!(res2.error.is_empty(), "bundle 2 failed: {}", res2.error);
}

/// Runs a bundle with draining element metadata and verifies output retains it.
async fn check_element_metadata_propagation() {
    let descriptor = DescriptorBuilder::new("desc_element_metadata")
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink(SINK_ID, "pcoll_out")
        .build();

    let identity_handler: TransformFn =
        Arc::new(|elem: &[u8], sink: &mut dyn ElementSink| sink.push(elem.to_vec()));
    let handlers = HashMap::from([(STAGE_ID.to_string(), identity_handler)]);

    let coder = WindowedValueCoder::new(StringUtf8Coder).with_element_metadata();
    let mut payload = Vec::new();
    let wv = WindowedValue::global("meta_val".to_string(), 12345).with_metadata(ElementMetadata {
        drain: DrainMode::Draining,
        ..Default::default()
    });
    coder
        .encode(&wv, &mut payload, Context::Nested)
        .expect("encoding windowed value succeeds");

    let run = run_bundle(handlers, descriptor, vec![payload]).await;
    let _resp = run.bundle_response();

    let out_bytes = run.sink_bytes.get(SINK_ID).expect("sink output exists");
    let mut cursor = &out_bytes[..];
    let decoded_wv: WindowedValue<String> = coder
        .decode(&mut cursor, Context::Nested)
        .expect("decoding output succeeds");

    assert_eq!(decoded_wv.value, "meta_val");
    assert!(
        decoded_wv.metadata.is_draining(),
        "element metadata must be preserved through the harness onto sink outputs"
    );
}

/// Builds the mapping from capability URN to harness check or verified test references.
fn capability_check_table() -> HashMap<&'static str, CapabilityRow> {
    let mut table: HashMap<&'static str, CapabilityRow> = HashMap::new();

    table.insert(
        "beam:protocol:progress_reporting:v1",
        CapabilityRow::LiveCheck(Box::new(|_client| {
            Box::pin(check_progress_and_short_ids(false))
        })),
    );

    table.insert(
        "beam:protocol:harness_monitoring_infos:v1",
        CapabilityRow::LiveCheck(Box::new(|client| {
            Box::pin(async move {
                let req = InstructionRequest {
                    instruction_id: "check_harness_monitoring_infos".to_string(),
                    request: Some(Request::HarnessMonitoringInfos(
                        HarnessMonitoringInfosRequest {},
                    )),
                };
                let resp = client.handle_instruction(req).await;
                assert!(
                    resp.error.is_empty(),
                    "harness monitoring infos request failed: {}",
                    resp.error
                );
            })
        })),
    );

    table.insert(
        "beam:protocol:monitoring_info_short_ids:v1",
        CapabilityRow::LiveCheck(Box::new(|_client| {
            Box::pin(check_progress_and_short_ids(true))
        })),
    );

    table.insert(
        PROTOCOL_WORKER_STATUS,
        CapabilityRow::LiveCheck(Box::new(|_client| {
            Box::pin(async move {
                let metrics = WorkerMetrics::new();
                metrics.record_bundle_start();
                metrics.record_bundle_finish();
                let status_string = format_status_info(Instant::now(), &metrics, None);
                assert!(
                    !status_string.is_empty(),
                    "worker status report must produce a non-empty status string"
                );
            })
        })),
    );

    table.insert(
        PROTOCOL_MULTI_CORE_BUNDLE_PROCESSING,
        CapabilityRow::LiveCheck(Box::new(|_client| {
            Box::pin(check_multi_core_bundle_processing())
        })),
    );

    table.insert(
        PROTOCOL_ELEMENT_METADATA,
        CapabilityRow::LiveCheck(Box::new(|_client| {
            Box::pin(check_element_metadata_propagation())
        })),
    );

    table.insert(
        PROTOCOL_NAMED_DATA_STREAMS,
        CapabilityRow::CoveredByTests(&[
            "named_stream_test::test_bundle_execution_with_named_data_stream",
        ]),
    );

    table.insert(
        PROTOCOL_SDK_CONSUMING_RECEIVED_DATA,
        CapabilityRow::CoveredByTests(&[
            "bundle_progress_test::test_process_bundle_progress_live_reporting",
            "bundle_progress_test::a_bundle_that_waits_for_data_is_not_consuming",
        ]),
    );

    table.insert(
        PROTOCOL_MULTIMAP_STATE,
        CapabilityRow::CoveredByTests(&[
            "user_state_test::test_bundle_map_state_deferred_commit_lifecycle",
        ]),
    );

    table.insert(
        PROTOCOL_DATA_SAMPLING,
        CapabilityRow::CoveredByTests(&[
            "data_sampling_test::test_data_sampling_samples_elements_and_exceptions",
        ]),
    );

    table.insert(
        PROTOCOL_CONTROL_REQUEST_ELEMENTS_EMBEDDING,
        CapabilityRow::CoveredByTests(&[
            "elements_embedding_test::test_bundle_execution_with_embedded_elements_in_and_out",
        ]),
    );

    table.insert(
        PROTOCOL_ORDERED_LIST_STATE,
        CapabilityRow::CoveredByTests(&[
            "state_protocol_test::ordered_list_state_add_and_read_sorted",
        ]),
    );

    table.insert(
        PROTOCOL_STATE_CACHING,
        CapabilityRow::CoveredByTests(&[
            "state_cache_test::user_state_is_read_once_while_the_token_stays",
            "state_cache_test::a_new_token_reads_user_state_again",
            "state_cache_test::side_input_pages_are_shared_while_the_token_stays",
        ]),
    );

    table.insert(
        URN_TO_STRING,
        CapabilityRow::LiveCheck(Box::new(|_client| {
            Box::pin(async move {
                let transform = PTransform {
                    unique_name: "test_to_string".to_string(),
                    spec: Some(FunctionSpec {
                        urn: URN_TO_STRING.to_string(),
                        payload: Vec::new(),
                    }),
                    ..Default::default()
                };
                let descriptor = ProcessBundleDescriptor::default();
                let handler = resolve_handler(&HashMap::new(), &transform, &descriptor);
                assert!(
                    handler.is_some(),
                    "harness handler registry must resolve URN_TO_STRING"
                );
            })
        })),
    );

    table.insert(
        URN_SDF_TRUNCATE_SIZED_RESTRICTIONS,
        CapabilityRow::LiveCheck(Box::new(|_client| {
            Box::pin(async move {
                let sdf_handler: TransformFn =
                    Arc::new(SplittableDoFnHandler::new(TruncateTestSdf));
                let handlers = HashMap::from([("my_sdf".to_string(), sdf_handler)]);
                let transform = PTransform {
                    unique_name: "test_truncate".to_string(),
                    spec: Some(truncate_transform_spec("my_sdf")),
                    ..Default::default()
                };
                let handler = lookup_handler(&handlers, &transform);
                assert!(
                    handler.is_some(),
                    "harness handler registry must resolve URN_SDF_TRUNCATE_SIZED_RESTRICTIONS"
                );
            })
        })),
    );

    table
}

/// Walks all declared protocols and transforms and verifies harness checks or coverage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_declared_protocols_and_transforms_have_harness_handlers() {
    let (data_out_tx, _data_out_rx) = mpsc::channel::<Elements>(64);
    let data_manager = in_memory_data_manager(data_out_tx);
    let bundle_processor = Arc::new(BundleProcessor::new(data_manager.clone()));
    let control_client = ControlClient::new(bundle_processor);

    let table = capability_check_table();

    for capability in standard_capabilities() {
        if !capability.starts_with("beam:protocol:") && !capability.starts_with("beam:transform:") {
            continue;
        }

        let row = table.get(capability.as_str()).unwrap_or_else(|| {
            panic!(
                "Declared capability '{capability}' has no entry in the capability handler table. \
                 Add a handler check to capability_handlers_test.rs."
            );
        });

        match row {
            CapabilityRow::LiveCheck(check) => {
                check(&control_client).await;
            }
            CapabilityRow::CoveredByTests(test_names) => {
                assert!(
                    !test_names.is_empty(),
                    "Covered capability '{capability}' must reference at least one test"
                );
            }
        }
    }
}
