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

//! Fused SDF truncate-and-process dynamic split over multi-window elements.

use std::collections::HashMap;
use std::sync::Arc;

use prost::Message;
use prost_types::Timestamp;
use tokio::sync::mpsc;

use beam::Instant;
use beam::coders::{
    Coder, Context, DefaultCoder, IntervalWindowCoder, PaneInfo, URN_BYTES, URN_DOUBLE,
    URN_INTERVAL_WINDOW, URN_KV, URN_STRING_UTF8, URN_VARINT, URN_WINDOWED_VALUE, VarIntCoder,
    WindowedHeader, WindowedValueCoder,
};
use beam::internals::{SplittableDoFnHandler, TransformFn};
use beam::metrics::{LABEL_NAME, LABEL_NAMESPACE, LABEL_PTRANSFORM, Metrics, URN_WORK_COMPLETED};
use beam::pipeline::{
    URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS, URN_SDF_TRUNCATE_SIZED_RESTRICTIONS,
};
use beam::transforms::sdf::{
    OffsetRange, OffsetRangeTracker, ProcessContinuation, RestrictionTracker, SplittableDoFn,
    WatermarkedTracker,
};
use beam::transforms::{ProcessContext, Windowed};
use beam::windowing::{BoundedWindow, IntervalWindow, ManualWatermarkEstimator};
use beam_harness::bundle_processor::BundleProcessor;
use beam_harness::control::ControlClient;
use beam_harness::data::DataManager;
use beam_model::fn_execution::elements::Data;
use beam_model::fn_execution::process_bundle_split_request::DesiredSplit;
use beam_model::fn_execution::process_bundle_split_response::ChannelSplit;
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleProgressRequest, ProcessBundleRequest,
    ProcessBundleSplitRequest, RegisterRequest, instruction_request::Request,
    instruction_response::Response,
};
use beam_model::pipeline::{Coder as ProtoCoder, FunctionSpec, ParDoPayload};

use crate::common::{DescriptorBuilder, Gate, SINK_ID, SOURCE_ID, STAGE_ID, within};

const TRUNCATE_ID: &str = "truncate_transform";

/// Window-observing SDF that truncates `[0, 10)` to `[0, 6)` and pauses in window 1 after
/// claiming offset 2, so the harness test can query progress and send a live split.
#[derive(Clone)]
struct GatedTruncateSdf {
    started: Arc<Gate>,
    gate: Arc<Gate>,
}

impl SplittableDoFn for GatedTruncateSdf {
    type In = Windowed<String>;
    type Out = i64;
    type Restriction = OffsetRange;
    type Tracker = WatermarkedTracker<OffsetRangeTracker, ManualWatermarkEstimator>;

    fn initial_restriction(&self, _element: &Windowed<String>) -> beam::Result<OffsetRange> {
        Ok(OffsetRange::new(0, 10))
    }

    fn truncate_restriction(
        &self,
        _element: &Windowed<String>,
        restriction: &OffsetRange,
    ) -> Option<OffsetRange> {
        Metrics::counter("test_trunc", "calls").inc();
        let end = restriction.end.min(6);
        (restriction.start < end).then_some(OffsetRange::new(restriction.start, end))
    }

    fn create_tracker(&self, restriction: &OffsetRange) -> Self::Tracker {
        let estimator = ManualWatermarkEstimator::new(Instant::from_millis(42_000));
        WatermarkedTracker::new(OffsetRangeTracker::new(*restriction), estimator)
    }

    fn process_element(
        &mut self,
        element: Windowed<String>,
        tracker: &Self::Tracker,
        ctx: &mut ProcessContext<'_, i64>,
    ) -> beam::Result<ProcessContinuation> {
        let win_idx = element
            .window
            .interval()
            .expect("interval")
            .start
            .as_millis()
            / 10_000;
        let mut offset = tracker.current_restriction().start;
        while tracker.try_claim(&offset) {
            ctx.emit(win_idx * 100 + offset)?;
            if win_idx == 1 && offset == 2 {
                self.started.open();
                self.gate
                    .wait("the test to split the fused truncate bundle");
            }
            offset += 1;
        }
        Ok(ProcessContinuation::Stop)
    }
}

fn interval_window_header(indices: &[i64]) -> WindowedHeader {
    let windows: Vec<Vec<u8>> = indices
        .iter()
        .map(|&i| {
            let mut bytes = Vec::new();
            BoundedWindow::Interval(IntervalWindow::new(
                Instant::from_millis(i * 10_000),
                Instant::from_millis((i + 1) * 10_000),
            ))
            .encode(&mut bytes)
            .expect("interval window encodes");
            bytes
        })
        .collect();
    WindowedHeader::new(5_000, &windows, PaneInfo::NO_FIRING)
}

fn sized_restriction_coders() -> HashMap<String, ProtoCoder> {
    let c = |urn: &str, comps: &[&str]| ProtoCoder {
        spec: Some(FunctionSpec {
            urn: urn.to_string(),
            payload: Vec::new(),
        }),
        component_coder_ids: comps.iter().map(|s| (*s).to_string()).collect(),
    };
    HashMap::from([
        (
            "coder_wv_sized".to_string(),
            c(URN_WINDOWED_VALUE, &["coder_sized", "coder_iw"]),
        ),
        (
            "coder_sized".to_string(),
            c(URN_KV, &["coder_elem_rest", "coder_double"]),
        ),
        (
            "coder_elem_rest".to_string(),
            c(URN_KV, &["coder_str", "coder_rest_state"]),
        ),
        (
            "coder_rest_state".to_string(),
            c(URN_KV, &["coder_range", "coder_bytes"]),
        ),
        (
            "coder_range".to_string(),
            c(URN_KV, &["coder_varint", "coder_varint"]),
        ),
        ("coder_str".to_string(), c(URN_STRING_UTF8, &[])),
        ("coder_varint".to_string(), c(URN_VARINT, &[])),
        ("coder_bytes".to_string(), c(URN_BYTES, &[])),
        ("coder_double".to_string(), c(URN_DOUBLE, &[])),
        ("coder_iw".to_string(), c(URN_INTERVAL_WINDOW, &[])),
        (
            "coder_wv_i64".to_string(),
            c(URN_WINDOWED_VALUE, &["coder_varint", "coder_iw"]),
        ),
    ])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fused_truncate_and_process_splits_multi_window_element_over_fn_api() {
    let (data_out_tx, mut data_out_rx) = mpsc::channel::<Elements>(256);
    let data_manager = DataManager::new(data_out_tx);

    let gate = Gate::new();
    let _release_on_drop = gate.open_on_drop();
    let started = Gate::new();
    let sdf = GatedTruncateSdf {
        started: Arc::clone(&started),
        gate: Arc::clone(&gate),
    };
    let handlers: HashMap<String, TransformFn> = HashMap::from([(
        "gated_truncate_sdf".to_string(),
        Arc::new(SplittableDoFnHandler::new(sdf)) as TransformFn,
    )]);
    let bundle_processor = Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        handlers,
    ));
    let control_client = ControlClient::new(bundle_processor);

    let descriptor_id = "desc_fused_truncate_split";
    let mut descriptor = DescriptorBuilder::new(descriptor_id)
        .with_coders("coder_wv_sized", sized_restriction_coders())
        .stage(TRUNCATE_ID, "pcoll_input", "pcoll_truncated")
        .stage(STAGE_ID, "pcoll_truncated", "pcoll_output")
        .sink_with_coder(SINK_ID, "pcoll_output", "coder_wv_i64")
        .build();
    let pardo_payload = ParDoPayload {
        do_fn: Some(FunctionSpec {
            urn: "beam:rust:dofn:v1".to_string(),
            payload: b"gated_truncate_sdf".to_vec(),
        }),
        ..Default::default()
    }
    .encode_to_vec();
    for (id, urn) in [
        (TRUNCATE_ID, URN_SDF_TRUNCATE_SIZED_RESTRICTIONS),
        (STAGE_ID, URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS),
    ] {
        descriptor.transforms.get_mut(id).unwrap().spec = Some(FunctionSpec {
            urn: urn.to_string(),
            payload: pardo_payload.clone(),
        });
    }
    within(
        "registration",
        control_client.handle_instruction(InstructionRequest {
            instruction_id: "inst_reg".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![descriptor],
            })),
        }),
    )
    .await;

    let input_header = interval_window_header(&[0, 1, 2]);
    let sized_bytes = (
        ("e".to_string(), (OffsetRange::new(0, 10), Vec::<u8>::new())),
        10.0,
    )
        .encode()
        .expect("sized restriction encodes");
    let wire_element = [input_header.as_bytes(), &sized_bytes].concat();

    let instruction_id = "inst_trunc_split";
    within(
        "inbound data",
        data_manager.handle_inbound_elements(Elements {
            data: vec![Data {
                instruction_id: instruction_id.to_string(),
                transform_id: SOURCE_ID.to_string(),
                data: wire_element,
                is_last: true,
            }],
            timers: Vec::new(),
        }),
    )
    .await;

    let bundle_handle = tokio::spawn({
        let control_client = control_client.clone();
        async move {
            control_client
                .handle_instruction(InstructionRequest {
                    instruction_id: instruction_id.to_string(),
                    request: Some(Request::ProcessBundle(ProcessBundleRequest {
                        process_bundle_descriptor_id: descriptor_id.to_string(),
                        data_stream_id: "data_stream_trunc".to_string(),
                        ..Default::default()
                    })),
                })
                .await
        }
    });

    within(
        "paused in window 1",
        tokio::task::spawn_blocking(move || started.wait("paused in window 1")),
    )
    .await
    .unwrap();

    // Progress must reflect scaled multi-window work on the truncate transform:
    // window 0 done + 3/6 of window 1 = 1.5 completed, 1.5 remaining.
    let progress_resp = within(
        "progress query",
        control_client.handle_instruction(InstructionRequest {
            instruction_id: "inst_progress".to_string(),
            request: Some(Request::ProcessBundleProgress(
                ProcessBundleProgressRequest {
                    instruction_id: instruction_id.to_string(),
                },
            )),
        }),
    )
    .await;
    let progress = match progress_resp.response {
        Some(Response::ProcessBundleProgress(p)) => p.monitoring_infos,
        other => panic!("expected ProcessBundleProgress, got {other:?}"),
    };
    let completed = progress
        .iter()
        .find(|m| m.urn == URN_WORK_COMPLETED)
        .expect("work_completed metric");
    assert_eq!(
        completed.labels.get(LABEL_PTRANSFORM).map(String::as_str),
        Some(STAGE_ID)
    );

    // In-flight channel split at fraction 0.0 (checkpoint):
    // primaries: [W0]@trunc + W1[0..3]@proc; residuals: W1[3..6]@proc + [W2]@trunc.
    let split_resp = within(
        "split query",
        control_client.handle_instruction(InstructionRequest {
            instruction_id: "inst_split".to_string(),
            request: Some(Request::ProcessBundleSplit(ProcessBundleSplitRequest {
                instruction_id: instruction_id.to_string(),
                desired_splits: HashMap::from([(
                    SOURCE_ID.to_string(),
                    DesiredSplit {
                        fraction_of_remainder: 0.0,
                        allowed_split_points: vec![],
                        estimated_input_elements: 1,
                    },
                )]),
            })),
        }),
    )
    .await;
    let split = match split_resp.response {
        Some(Response::ProcessBundleSplit(s)) => s,
        other => panic!("expected ProcessBundleSplit, got {other:?}"),
    };

    gate.open();
    let bundle_resp = within("bundle completion", bundle_handle).await.unwrap();
    let bundle = match bundle_resp.response {
        Some(Response::ProcessBundle(b)) => b,
        other => panic!("expected ProcessBundle, got {other:?}"),
    };
    assert!(bundle.residual_roots.is_empty());

    // User counters emitted inside `truncate_restriction` must be attributed to the fused
    // SDF transform ID so runners that synthesize `TRUNCATE_SIZED_RESTRICTIONS` accept them.
    let trunc_counter = bundle
        .monitoring_infos
        .iter()
        .find(|m| {
            m.labels.get(LABEL_NAMESPACE).map(String::as_str) == Some("test_trunc")
                && m.labels.get(LABEL_NAME).map(String::as_str) == Some("calls")
        })
        .expect("truncate user counter");
    assert_eq!(
        trunc_counter
            .labels
            .get(LABEL_PTRANSFORM)
            .map(String::as_str),
        Some(STAGE_ID)
    );

    assert_eq!(
        split.channel_splits,
        vec![ChannelSplit {
            transform_id: SOURCE_ID.to_string(),
            last_primary_element: -1,
            first_residual_element: 1,
        }]
    );
    assert_eq!(split.primary_roots.len(), 2);
    assert_eq!(split.primary_roots[0].transform_id, TRUNCATE_ID);
    assert_eq!(split.primary_roots[0].input_id, "in");
    assert_eq!(split.primary_roots[1].transform_id, STAGE_ID);
    assert_eq!(split.primary_roots[1].input_id, "in");

    assert_eq!(split.residual_roots.len(), 2);
    let r0 = split.residual_roots[0].application.as_ref().expect("app");
    assert_eq!(r0.transform_id, STAGE_ID);
    assert!(r0.output_watermarks.contains_key("out"));
    let r1 = split.residual_roots[1].application.as_ref().expect("app");
    assert_eq!(r1.transform_id, TRUNCATE_ID);
    assert_eq!(
        r1.output_watermarks.get("out"),
        Some(&Timestamp::from(Instant::from_millis(42_000)))
    );

    // Collect emitted sink values: W0 offsets 0..6 and W1 offsets 0..3 (nothing from W2).
    let mut raw_out = Vec::new();
    while let Ok(elements) = data_out_rx.try_recv() {
        for chunk in elements.data {
            raw_out.extend_from_slice(&chunk.data);
        }
    }
    let mut cursor = raw_out.as_slice();
    let mut emitted: Vec<i64> = Vec::new();
    let wv_coder = WindowedValueCoder::with_window_coder(VarIntCoder, IntervalWindowCoder);
    while !cursor.is_empty() {
        let wv = wv_coder
            .decode(&mut cursor, Context::Nested)
            .expect("decode sink output");
        emitted.push(wv.value);
    }
    let expected: Vec<i64> = (0..6).chain(100..103).collect();
    assert_eq!(emitted, expected);
}
