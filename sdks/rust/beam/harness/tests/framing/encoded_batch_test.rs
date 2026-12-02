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

//! Tests for `ElementSink::push_encoded_batch` direct-to-outbound framing, flushing, stats,
//! error truncation, and fallback paths.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use beam::coders::{
    PaneInfo, URN_INTERVAL_WINDOW, URN_LENGTH_PREFIX, URN_WINDOWED_VALUE, VarIntCoder,
    WindowedHeader,
};
use beam::internals::{BundleHandler, HandlerContext, HandlerInstance, TransformFn};
use beam_harness::bundle_processor::{BundleProcessor, DataSampler, SamplingMode};
use beam_harness::control::ControlClient;
use beam_harness::data::FlushLimits;
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleDescriptor, ProcessBundleRequest, RegisterRequest,
    SampleDataRequest, elements, instruction_request::Request, instruction_response::Response,
};

use crate::common::{
    DescriptorBuilder, Observer, SINK_ID, SOURCE_ID, STAGE_ID, SampledSizes, element_counts,
    in_memory_data_manager, run_bundle, sampled_byte_sizes, within,
};

/// Emits each batch in `batches` through `push_encoded_batch`, optionally failing on `fail_at`
/// after writing partial bytes into the sink buffer.
#[derive(Clone)]
struct BatchEmitter {
    batches: Arc<[Vec<Vec<u8>>]>,
    fail_at: Option<usize>,
    swallow_error: bool,
    header_override: Option<WindowedHeader>,
}

impl BatchEmitter {
    fn single(payloads: Vec<Vec<u8>>) -> Self {
        Self {
            batches: Arc::from([payloads]),
            fail_at: None,
            swallow_error: false,
            header_override: None,
        }
    }
}

impl BundleHandler for BatchEmitter {
    fn process(&mut self, _element: &[u8], ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        let fail_at = self.fail_at;
        for batch in self.batches.iter() {
            let res = ctx.sink.push_encoded_batch(
                self.header_override.as_ref(),
                batch.len(),
                &mut |index, buf| {
                    if fail_at == Some(index) {
                        buf.extend_from_slice(b"corrupt-partial-row-bytes");
                        return Err(format!("encode failed at row {index}"));
                    }
                    buf.extend_from_slice(&batch[index]);
                    Ok(())
                },
            );
            if self.swallow_error {
                assert!(res.is_err(), "expected push_encoded_batch to fail");
            } else {
                res?;
            }
        }
        Ok(())
    }

    fn instantiate(&self) -> HandlerInstance {
        Box::new(self.clone())
    }
}

fn trigger_chunk(timestamp: i64) -> Vec<u8> {
    let mut chunk = WindowedHeader::global(timestamp, PaneInfo::NO_FIRING)
        .as_bytes()
        .to_vec();
    VarIntCoder::encode_varint_to_vec(1, &mut chunk);
    chunk.push(b'x');
    chunk
}

fn length_prefixed_sink_descriptor(id: &str) -> ProcessBundleDescriptor {
    DescriptorBuilder::new(id)
        .with_coder("coder_lp", URN_LENGTH_PREFIX, &["coder_string"])
        .with_coder(
            "coder_sink_wv",
            URN_WINDOWED_VALUE,
            &["coder_lp", "coder_global_window"],
        )
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink_with_coder(SINK_ID, "pcoll_out", "coder_sink_wv")
        .build()
}

fn raw_sink_descriptor(id: &str) -> ProcessBundleDescriptor {
    DescriptorBuilder::new(id)
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .sink(SINK_ID, "pcoll_out")
        .build()
}

fn decode_length_prefixed(mut wire: &[u8], expected_header: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while !wire.is_empty() {
        assert!(wire.starts_with(expected_header));
        wire = &wire[expected_header.len()..];
        let len = VarIntCoder::decode_varint(&mut wire).expect("valid varint length") as usize;
        assert!(wire.len() >= len);
        out.push(wire[..len].to_vec());
        wire = &wire[len..];
    }
    out
}

fn decode_raw_fixed(mut wire: &[u8], expected_header: &[u8], payload_len: usize) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while !wire.is_empty() {
        assert!(wire.starts_with(expected_header));
        wire = &wire[expected_header.len()..];
        assert!(wire.len() >= payload_len);
        out.push(wire[..payload_len].to_vec());
        wire = &wire[payload_len..];
    }
    out
}

/// Runs one bundle with custom flush limits and optional sampler, returning
/// `(non_empty_messages, sink_wire, control)`.
async fn run_custom_bundle(
    descriptor: ProcessBundleDescriptor,
    emitter: TransformFn,
    ts: i64,
    flush: FlushLimits,
    sampler: Option<Arc<DataSampler>>,
) -> (usize, Vec<u8>, ControlClient) {
    let descriptor_id = descriptor.id.clone();
    let instruction_id = format!("inst_{descriptor_id}");
    let (tx, mut rx) = mpsc::channel::<Elements>(64);
    let data_manager = in_memory_data_manager(tx).with_flush_limits(flush);
    let mut processor = BundleProcessor::with_handlers(
        data_manager.clone(),
        HashMap::from([(STAGE_ID.to_string(), emitter)]),
    );
    if let Some(sampler) = sampler {
        processor = processor.with_data_sampler(Some(sampler));
    }
    let control = ControlClient::new(Arc::new(processor));

    let reg = control
        .handle_instruction(InstructionRequest {
            instruction_id: format!("reg_{descriptor_id}"),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![descriptor],
            })),
        })
        .await;
    assert!(reg.error.is_empty(), "{}", reg.error);

    tokio::spawn({
        let dm = data_manager.clone();
        let inst = instruction_id.clone();
        async move {
            dm.handle_inbound_elements(Elements {
                data: vec![
                    elements::Data {
                        instruction_id: inst.clone(),
                        transform_id: SOURCE_ID.to_string(),
                        data: trigger_chunk(ts),
                        is_last: false,
                    },
                    elements::Data {
                        instruction_id: inst,
                        transform_id: SOURCE_ID.to_string(),
                        data: Vec::new(),
                        is_last: true,
                    },
                ],
                timers: Vec::new(),
            })
            .await;
        }
    });

    let resp = within(
        "bundle response",
        control.handle_instruction(InstructionRequest {
            instruction_id,
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: descriptor_id,
                ..Default::default()
            })),
        }),
    )
    .await;
    assert!(resp.error.is_empty(), "bundle failed: {}", resp.error);

    let (mut non_empty, mut wire) = (0usize, Vec::new());
    while let Ok(elements) = rx.try_recv() {
        for data in elements.data {
            if data.transform_id == SINK_ID && !data.data.is_empty() {
                non_empty += 1;
                wire.extend_from_slice(&data.data);
            }
        }
    }
    (non_empty, wire, control)
}

#[tokio::test]
async fn direct_length_prefixed_batch_handles_all_varint_widths_and_merges_stats() {
    // Exercise 1->1, 1->2, 2->2, 2->3, 3->1, 1->2, 2->1, 1->2 varint prefix width changes
    // across two batches to verify stats min/max merging too.
    let batch1: Vec<Vec<u8>> = [50usize, 127, 128, 300, 16_384]
        .iter()
        .enumerate()
        .map(|(i, &len)| vec![(i as u8) + 1; len])
        .collect();
    let batch2: Vec<Vec<u8>> = [0usize, 1, 256, 127, 128]
        .iter()
        .enumerate()
        .map(|(i, &len)| vec![(i as u8) + 20; len])
        .collect();
    let expected: Vec<Vec<u8>> = batch1.iter().chain(&batch2).cloned().collect();
    let expected_sum: i64 = expected.iter().map(|b| b.len() as i64).sum();

    let emitter: TransformFn = Arc::new(BatchEmitter {
        batches: Arc::from([batch1, batch2]),
        fail_at: None,
        swallow_error: false,
        header_override: None,
    });
    let ts = 77_000;
    let run = run_bundle(
        HashMap::from([(STAGE_ID.to_string(), emitter)]),
        length_prefixed_sink_descriptor("desc_batch_lp_widths"),
        vec![trigger_chunk(ts)],
    )
    .await;
    let resp = run.bundle_response();

    let header = WindowedHeader::global(ts, PaneInfo::NO_FIRING);
    assert_eq!(
        decode_length_prefixed(run.sink_bytes.get(SINK_ID).unwrap(), header.as_bytes()),
        expected
    );
    assert_eq!(
        element_counts(&resp.monitoring_infos)
            .get("pcoll_out")
            .copied(),
        Some(expected.len() as i64)
    );
    assert_eq!(
        sampled_byte_sizes(&resp.monitoring_infos)
            .get("pcoll_out")
            .copied(),
        Some(SampledSizes {
            count: expected.len() as i64,
            sum: expected_sum,
            min: 0,
            max: 16_384,
        })
    );
}

#[tokio::test]
async fn direct_raw_batch_flushes_on_byte_and_time_limits() {
    let payloads: Vec<Vec<u8>> = (0..8u8).map(|i| vec![i + 10; 24]).collect();
    let emitter: TransformFn = Arc::new(BatchEmitter::single(payloads.clone()));
    let ts = 12_345;
    let header = WindowedHeader::global(ts, PaneInfo::NO_FIRING);

    for (id, flush, min_msgs) in [
        (
            "desc_batch_byte_flush",
            FlushLimits {
                bytes: 64,
                time: None,
            },
            3,
        ),
        (
            "desc_batch_time_flush",
            FlushLimits {
                bytes: 1_000_000,
                time: Some(Duration::ZERO),
            },
            2,
        ),
    ] {
        let (non_empty, wire, _) = run_custom_bundle(
            raw_sink_descriptor(id),
            Arc::clone(&emitter),
            ts,
            flush,
            None,
        )
        .await;
        assert!(non_empty >= min_msgs, "{id}: got {non_empty} messages");
        assert_eq!(decode_raw_fixed(&wire, header.as_bytes(), 24), payloads);
    }
}

#[tokio::test]
async fn direct_batch_truncates_partial_bytes_and_skips_failed_row_stats() {
    let payloads = vec![vec![1u8; 10], vec![2u8; 200], vec![3u8; 30]];
    let ts = 99_000;
    let header = WindowedHeader::global(ts, PaneInfo::NO_FIRING);

    // Mid-batch failure (row 2) leaves rows 0..2 intact and drops row 2's partial bytes.
    let mid_err = BatchEmitter {
        fail_at: Some(2),
        swallow_error: true,
        ..BatchEmitter::single(payloads.clone())
    };
    let run = run_bundle(
        HashMap::from([(STAGE_ID.to_string(), Arc::new(mid_err) as TransformFn)]),
        length_prefixed_sink_descriptor("desc_batch_truncate"),
        vec![trigger_chunk(ts)],
    )
    .await;
    let resp = run.bundle_response();
    assert_eq!(
        decode_length_prefixed(run.sink_bytes.get(SINK_ID).unwrap(), header.as_bytes()),
        payloads[..2].to_vec()
    );
    assert_eq!(
        sampled_byte_sizes(&resp.monitoring_infos)
            .get("pcoll_out")
            .copied(),
        Some(SampledSizes {
            count: 2,
            sum: 210,
            min: 10,
            max: 200,
        })
    );

    // Row 0 failure leaves zero bytes and does not leak i64::MAX/MIN sentinels into stats.
    let row0_err = BatchEmitter {
        fail_at: Some(0),
        swallow_error: true,
        ..BatchEmitter::single(payloads.clone())
    };
    let row0_run = run_bundle(
        HashMap::from([(STAGE_ID.to_string(), Arc::new(row0_err) as TransformFn)]),
        length_prefixed_sink_descriptor("desc_batch_row0_err"),
        vec![trigger_chunk(ts)],
    )
    .await;
    let row0_resp = row0_run.bundle_response();
    assert!(row0_run.sink_bytes.get(SINK_ID).is_none_or(Vec::is_empty));
    assert!(!sampled_byte_sizes(&row0_resp.monitoring_infos).contains_key("pcoll_out"));

    // Unswallowed error fails the bundle.
    let failing = BatchEmitter {
        fail_at: Some(2),
        ..BatchEmitter::single(payloads)
    };
    let failed = run_bundle(
        HashMap::from([(STAGE_ID.to_string(), Arc::new(failing) as TransformFn)]),
        length_prefixed_sink_descriptor("desc_batch_fail"),
        vec![trigger_chunk(ts)],
    )
    .await;
    assert!(failed.response.error.contains("encode failed at row 2"));
}

#[tokio::test]
async fn batch_falls_back_for_downstream_consumer_and_data_sampler() {
    let payloads = vec![b"alpha".to_vec(), vec![b'b'; 140]];
    let ts = 5_000;
    let header = WindowedHeader::global(ts, PaneInfo::NO_FIRING);
    let emitter: TransformFn = Arc::new(BatchEmitter::single(payloads.clone()));

    // 1. Downstream fused consumer + sink: delivers every element to both.
    let observer = Observer::default();
    let descriptor = DescriptorBuilder::new("desc_batch_consumer")
        .with_coder("coder_lp", URN_LENGTH_PREFIX, &["coder_string"])
        .with_coder(
            "coder_sink_wv",
            URN_WINDOWED_VALUE,
            &["coder_lp", "coder_global_window"],
        )
        .stage(STAGE_ID, "pcoll_input", "pcoll_out")
        .stage("stage_consumer", "pcoll_out", "pcoll_unused")
        .sink_with_coder(SINK_ID, "pcoll_out", "coder_sink_wv")
        .build();
    let run = run_bundle(
        HashMap::from([
            (STAGE_ID.to_string(), Arc::clone(&emitter)),
            ("stage_consumer".to_string(), observer.handler()),
        ]),
        descriptor,
        vec![trigger_chunk(ts)],
    )
    .await;
    run.bundle_response();
    let seen: Vec<Vec<u8>> = observer.seen().into_iter().map(|o| o.element).collect();
    assert_eq!(seen, payloads);
    assert_eq!(
        decode_length_prefixed(run.sink_bytes.get(SINK_ID).unwrap(), header.as_bytes()),
        payloads
    );

    // 2. Data sampling enabled: records every element while preserving sink wire format.
    let sampler = Arc::new(DataSampler::new(10, 0, SamplingMode::All));
    let (_, wire, control) = run_custom_bundle(
        length_prefixed_sink_descriptor("desc_batch_sampler"),
        emitter,
        ts,
        FlushLimits::default(),
        Some(sampler),
    )
    .await;
    assert_eq!(decode_length_prefixed(&wire, header.as_bytes()), payloads);
    let sample_resp = control
        .handle_instruction(InstructionRequest {
            instruction_id: "sample_batch".to_string(),
            request: Some(Request::SampleData(SampleDataRequest {
                pcollection_ids: vec!["pcoll_out".to_string()],
            })),
        })
        .await;
    let Some(Response::SampleData(data)) = sample_resp.response else {
        panic!("expected SampleData response");
    };
    assert_eq!(
        data.element_samples
            .get("pcoll_out")
            .map(|s| s.elements.len()),
        Some(payloads.len())
    );
}

#[tokio::test]
async fn direct_batch_rejects_missing_interval_window_and_skips_empty_batch() {
    let interval_descriptor = |id: &str| {
        DescriptorBuilder::new(id)
            .with_coder("coder_interval", URN_INTERVAL_WINDOW, &[])
            .windowing_strategy("ws_interval", "coder_interval")
            .with_coder(
                "coder_sink_wv",
                URN_WINDOWED_VALUE,
                &["coder_string", "coder_interval"],
            )
            .stage(STAGE_ID, "pcoll_input", "pcoll_out")
            .pcollection("pcoll_out", "coder_string", "ws_interval")
            .sink_with_coder(SINK_ID, "pcoll_out", "coder_sink_wv")
            .build()
    };

    let empty = BatchEmitter {
        header_override: Some(WindowedHeader::global(0, PaneInfo::NO_FIRING)),
        ..BatchEmitter::single(Vec::new())
    };
    run_bundle(
        HashMap::from([(STAGE_ID.to_string(), Arc::new(empty) as TransformFn)]),
        interval_descriptor("desc_batch_empty_interval"),
        vec![trigger_chunk(0)],
    )
    .await
    .bundle_response();

    let missing_window = BatchEmitter {
        header_override: Some(WindowedHeader::global(0, PaneInfo::NO_FIRING)),
        ..BatchEmitter::single(vec![b"row".to_vec()])
    };
    let bad = run_bundle(
        HashMap::from([(
            STAGE_ID.to_string(),
            Arc::new(missing_window) as TransformFn,
        )]),
        interval_descriptor("desc_batch_missing_interval"),
        vec![trigger_chunk(0)],
    )
    .await;
    assert!(
        bad.response.error.contains("pcoll_out")
            && bad.response.error.contains("carries no encoded window"),
        "unexpected error: {}",
        bad.response.error
    );
}
