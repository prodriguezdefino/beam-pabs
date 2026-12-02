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

//! Integration tests for windowed and param-windowed coders, windows, and panes at the data plane.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::mpsc;

use beam::coders::{
    Coder, Context, PaneInfo, StringUtf8Coder, Timing, URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW,
    URN_KV, URN_LENGTH_PREFIX, URN_PARAM_WINDOWED_VALUE, URN_WINDOWED_VALUE, VarIntCoder,
    WindowedHeader, WindowedValue, WindowedValueCoder, encode_timestamp,
};
use beam::internals::{ElementSink, TransformFn};
use beam::windowing::GlobalWindow;
use beam_harness::bundle_processor::BundleProcessor;
use beam_harness::control::ControlClient;
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleDescriptor, ProcessBundleRequest, RegisterRequest,
    elements, instruction_request::Request,
};
use beam_model::pipeline as proto_pipeline;

use crate::common::{
    CODER_RAW, CODER_WINDOWED_STRING, DescriptorBuilder, Observed, Observer, SINK_ID, STAGE_ID,
    bytes_coder, identity_handlers, in_memory_data_manager, run_bundle, windowed_linear_descriptor,
    windowed_string_coders, within,
};

#[tokio::test]
async fn test_windowed_value_coder_bundle_execution() {
    let (data_out_tx, mut data_out_rx) = mpsc::channel(64);
    let data_manager = in_memory_data_manager(data_out_tx);

    let coder = WindowedValueCoder::new(StringUtf8Coder);

    // The harness strips the windowed-value header, dispatches the bare element (Nested
    // context) and re-attaches the header to what the handler emits.
    let mut handlers: HashMap<String, TransformFn> = HashMap::new();
    handlers.insert(
        STAGE_ID.to_string(),
        Arc::new(move |in_bytes: &[u8], sink: &mut dyn ElementSink| {
            let value = StringUtf8Coder
                .decode(&mut &in_bytes[..], Context::Nested)
                .map_err(|e| beam::Error::from(e).context("Decode failed"))?;

            let mut out_bytes = Vec::new();
            StringUtf8Coder
                .encode(
                    &format!("{value}_transformed"),
                    &mut out_bytes,
                    Context::Nested,
                )
                .map_err(|e| beam::Error::from(e).context("Encode failed"))?;

            sink.push(out_bytes)
        }),
    );

    let bundle_processor = Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        handlers,
    ));
    let control_client = ControlClient::new(bundle_processor);

    let desc = windowed_linear_descriptor("desc_windowed");
    control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "reg_windowed".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![desc],
            })),
        })
        .await;

    let original_element = WindowedValue::global("apache_beam_rust".to_string(), 1700000000);
    let mut encoded_input = Vec::new();
    coder
        .encode(&original_element, &mut encoded_input, Context::Nested)
        .unwrap();

    tokio::spawn({
        let dm = data_manager.clone();
        let payload = encoded_input.clone();
        async move {
            dm.handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: "inst_windowed_1".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: payload,
                    is_last: true,
                }],
                timers: Vec::new(),
            })
            .await;
        }
    });

    let resp = within(
        "the bundle response",
        control_client.handle_instruction(InstructionRequest {
            instruction_id: "inst_windowed_1".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_windowed".to_string(),
                cache_tokens: Vec::new(),
                elements: None,
                has_no_state: false,
                only_bundle_for_keys: false,
                data_stream_id: String::new(),
            })),
        }),
    )
    .await;

    assert!(resp.error.is_empty(), "Bundle failed: {}", resp.error);

    let mut sink_bytes = Vec::new();
    while let Ok(elems) = data_out_rx.try_recv() {
        for d in elems.data {
            if !d.data.is_empty() {
                sink_bytes.extend_from_slice(&d.data);
            }
        }
    }

    assert!(!sink_bytes.is_empty(), "Must receive encoded output");

    let mut cursor = &sink_bytes[..];
    let decoded_output = coder.decode(&mut cursor, Context::Nested).unwrap();

    assert_eq!(decoded_output.value, "apache_beam_rust_transformed");
    assert_eq!(decoded_output.timestamp_millis, 1700000000);
    assert_eq!(decoded_output.windows, vec![GlobalWindow]);
    assert_eq!(decoded_output.pane, PaneInfo::NO_FIRING);
}

#[tokio::test]
async fn test_param_windowed_value_input_bundle_execution() {
    let (data_out_tx, mut data_out_rx) = mpsc::channel(64);
    let data_manager = in_memory_data_manager(data_out_tx);

    let mut handlers: HashMap<String, TransformFn> = HashMap::new();
    handlers.insert(
        STAGE_ID.to_string(),
        Arc::new(move |in_bytes: &[u8], sink: &mut dyn ElementSink| {
            let value = StringUtf8Coder
                .decode(&mut &in_bytes[..], Context::Nested)
                .map_err(|e| beam::Error::from(e).context("Decode failed"))?;

            let mut out_bytes = Vec::new();
            StringUtf8Coder
                .encode(
                    &format!("{value}_from_param"),
                    &mut out_bytes,
                    Context::Nested,
                )
                .map_err(|e| beam::Error::from(e).context("Encode failed"))?;

            sink.push(out_bytes)
        }),
    );

    let bundle_processor = Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        handlers,
    ));
    let control_client = ControlClient::new(bundle_processor);

    // The param_windowed_value payload holds timestamp 1700000000, GlobalWindow and NO_FIRING.
    let mut payload = Vec::new();
    let shifted = (1700000000u64 ^ (1u64 << 63)).to_be_bytes();
    payload.extend_from_slice(&shifted);
    payload.extend_from_slice(&1i32.to_be_bytes()); // 1 window
    // GlobalWindow encodes to 0 bytes
    PaneInfo::NO_FIRING.encode(false, &mut payload).unwrap();
    payload.push(0); // Empty value: a zero length prefix.

    let mut coders = windowed_string_coders();
    coders.insert(
        "coder_param_windowed_string".to_string(),
        proto_pipeline::Coder {
            spec: Some(proto_pipeline::FunctionSpec {
                urn: URN_PARAM_WINDOWED_VALUE.to_string(),
                payload,
            }),
            component_coder_ids: vec![
                "coder_string".to_string(),
                "coder_global_window".to_string(),
            ],
        },
    );

    let desc = DescriptorBuilder::new("desc_param_windowed")
        .with_coders("coder_param_windowed_string", coders)
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink_with_coder(SINK_ID, "pcoll_output", CODER_WINDOWED_STRING)
        .build();

    control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "reg_param_windowed".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![desc],
            })),
        })
        .await;

    // With param_windowed_value, the data stream carries only the bare string, in Nested context.
    let mut encoded_input = Vec::new();
    StringUtf8Coder
        .encode(
            &"test_word".to_string(),
            &mut encoded_input,
            Context::Nested,
        )
        .unwrap();

    tokio::spawn({
        let dm = data_manager.clone();
        async move {
            dm.handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: "inst_param_windowed_1".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: encoded_input,
                    is_last: true,
                }],
                timers: Vec::new(),
            })
            .await;
        }
    });

    let resp = within(
        "the bundle response",
        control_client.handle_instruction(InstructionRequest {
            instruction_id: "inst_param_windowed_1".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_param_windowed".to_string(),
                cache_tokens: Vec::new(),
                elements: None,
                has_no_state: false,
                only_bundle_for_keys: false,
                data_stream_id: String::new(),
            })),
        }),
    )
    .await;

    assert!(resp.error.is_empty(), "Bundle failed: {}", resp.error);

    let mut sink_bytes = Vec::new();
    while let Ok(elems) = data_out_rx.try_recv() {
        for d in elems.data {
            if !d.data.is_empty() {
                sink_bytes.extend_from_slice(&d.data);
            }
        }
    }

    assert!(!sink_bytes.is_empty(), "Must receive encoded output");

    let sink_coder = WindowedValueCoder::new(StringUtf8Coder);
    let mut cursor = &sink_bytes[..];
    let decoded_output = sink_coder.decode(&mut cursor, Context::Nested).unwrap();

    assert_eq!(decoded_output.value, "test_word_from_param");
    assert_eq!(decoded_output.timestamp_millis, 1700000000);
    assert_eq!(decoded_output.windows, vec![GlobalWindow]);
    assert_eq!(decoded_output.pane, PaneInfo::NO_FIRING);
}

#[tokio::test]
async fn test_unwindowed_element_emitted_to_windowed_sink() {
    let (data_out_tx, mut data_out_rx) = mpsc::channel(64);
    let data_manager = in_memory_data_manager(data_out_tx);

    let mut handlers: HashMap<String, TransformFn> = HashMap::new();
    handlers.insert(
        STAGE_ID.to_string(),
        Arc::new(move |_in_bytes: &[u8], sink: &mut dyn ElementSink| {
            let mut out_bytes = Vec::new();
            StringUtf8Coder
                .encode(
                    &"bare_to_windowed".to_string(),
                    &mut out_bytes,
                    Context::Nested,
                )
                .map_err(|e| beam::Error::from(e).context("Encode failed"))?;
            sink.push(out_bytes)
        }),
    );

    let bundle_processor = Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        handlers,
    ));
    let control_client = ControlClient::new(bundle_processor);

    let mut coders = windowed_string_coders();
    coders.extend(bytes_coder());

    let desc = DescriptorBuilder::new("desc_unwindowed_to_windowed")
        .with_coders(CODER_RAW, coders)
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink_with_coder(SINK_ID, "pcoll_output", CODER_WINDOWED_STRING)
        .build();

    control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "reg_unwindowed_to_windowed".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![desc],
            })),
        })
        .await;

    tokio::spawn({
        let dm = data_manager.clone();
        async move {
            dm.handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: "inst_u2w_1".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: b"any_raw_bytes".to_vec(),
                    is_last: true,
                }],
                timers: Vec::new(),
            })
            .await;
        }
    });

    let resp = within(
        "the bundle response",
        control_client.handle_instruction(InstructionRequest {
            instruction_id: "inst_u2w_1".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_unwindowed_to_windowed".to_string(),
                cache_tokens: Vec::new(),
                elements: None,
                has_no_state: false,
                only_bundle_for_keys: false,
                data_stream_id: String::new(),
            })),
        }),
    )
    .await;

    assert!(resp.error.is_empty(), "Bundle failed: {}", resp.error);

    let mut sink_bytes = Vec::new();
    while let Ok(elems) = data_out_rx.try_recv() {
        for d in elems.data {
            if !d.data.is_empty() {
                sink_bytes.extend_from_slice(&d.data);
            }
        }
    }

    assert!(!sink_bytes.is_empty(), "Must receive encoded output");

    let sink_coder = WindowedValueCoder::new(StringUtf8Coder);
    let mut cursor = &sink_bytes[..];
    let decoded_output = sink_coder.decode(&mut cursor, Context::Nested).unwrap();

    assert_eq!(decoded_output.value, "bare_to_windowed");
    assert_eq!(decoded_output.timestamp_millis, 0);
    assert_eq!(decoded_output.windows, vec![GlobalWindow]);
    assert_eq!(decoded_output.pane, PaneInfo::NO_FIRING);
}

/// A raw-bytes source -> identity -> sink descriptor whose output windows use `window_coder_id`.
fn declared_window_descriptor(id: &str, window_coder_id: &str) -> ProcessBundleDescriptor {
    DescriptorBuilder::new(id)
        .with_coders(CODER_RAW, bytes_coder())
        .with_coder("coder_interval_window", URN_INTERVAL_WINDOW, &[])
        .with_coder(
            "coder_prefixed_interval_window",
            URN_LENGTH_PREFIX,
            &["coder_interval_window"],
        )
        .with_coder("coder_global_window", URN_GLOBAL_WINDOW, &[])
        .windowing_strategy("windowing", window_coder_id)
        .pcollection("pcoll_output", CODER_RAW, "windowing")
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_ID, "pcoll_output")
        .build()
}

/// The error names the collection, including when the window coder is length-prefixed.
#[tokio::test]
async fn an_element_without_window_bytes_into_an_interval_windowed_pcollection_fails_the_bundle() {
    for window_coder in ["coder_interval_window", "coder_prefixed_interval_window"] {
        let run = run_bundle(
            identity_handlers(&[STAGE_ID]),
            declared_window_descriptor("desc_interval_windowed", window_coder),
            vec![b"payload".to_vec()],
        )
        .await;

        let error = run.response.error;
        assert!(
            error.contains("pcoll_output") && error.contains(URN_INTERVAL_WINDOW),
            "{window_coder}: {error}"
        );
    }
}

/// The global window encodes to nothing, so missing window bytes are valid here.
#[tokio::test]
async fn a_globally_windowed_declared_pcollection_accepts_elements() {
    let run = run_bundle(
        identity_handlers(&[STAGE_ID]),
        declared_window_descriptor("desc_globally_windowed", "coder_global_window"),
        vec![b"payload".to_vec()],
    )
    .await;
    run.bundle_response();

    assert_eq!(run.sink_bytes.get(SINK_ID), Some(&b"payload".to_vec()));
}

/// An encoded interval window: end instant (sign bit flipped, big-endian), then span as VarInt.
fn interval_window(end_millis: i64, span_millis: i64) -> Vec<u8> {
    let mut window = ((end_millis as u64) ^ (1 << 63)).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(span_millis, &mut window).expect("encoding into a Vec cannot fail");
    window
}

/// Later headers start part-way into the chunk, so pane offsets are relative to each header.
#[tokio::test]
async fn a_later_element_in_a_chunk_keeps_its_own_window_and_pane() {
    let observer = Observer::default();
    let descriptor = DescriptorBuilder::new("desc_later_element_header")
        .with_coder("coder_interval_window", URN_INTERVAL_WINDOW, &[])
        .with_coder(
            "coder_windowed_interval_string",
            URN_WINDOWED_VALUE,
            &["coder_string", "coder_interval_window"],
        )
        .with_source_coder("coder_windowed_interval_string")
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_ID, "pcoll_output")
        .build();
    let headers = [
        WindowedHeader::new(
            1_000,
            &[interval_window(10_000, 10_000)],
            PaneInfo::NO_FIRING,
        ),
        WindowedHeader::new(
            25_000,
            &[interval_window(30_000, 10_000)],
            PaneInfo::new(false, true, Timing::Late, Some(3), Some(2)),
        ),
    ];
    let mut chunk = Vec::new();
    for (header, value) in headers.iter().zip(["first", "second"]) {
        chunk.extend_from_slice(header.as_bytes());
        StringUtf8Coder
            .encode(&value.to_string(), &mut chunk, Context::Nested)
            .unwrap();
    }

    let run = run_bundle(
        HashMap::from([(STAGE_ID.to_string(), observer.handler())]),
        descriptor,
        vec![chunk],
    )
    .await;
    run.bundle_response();

    let seen = observer.seen();
    let panes: Vec<PaneInfo> = seen.iter().map(Observed::pane).collect();
    assert_eq!(
        panes,
        headers.iter().map(WindowedHeader::pane).collect::<Vec<_>>()
    );
    let windows: Vec<&[u8]> = seen.iter().map(|o| o.header.window_bytes()).collect();
    assert_eq!(
        windows,
        headers
            .iter()
            .map(WindowedHeader::window_bytes)
            .collect::<Vec<_>>()
    );
    let delivered: Vec<WindowedHeader> = seen.into_iter().map(|o| o.header).collect();
    assert_eq!(delivered, headers);
}

#[tokio::test]
async fn chunked_window_headers_decode_across_elements_and_split_chunks() {
    for (name, window_urn, window_bytes) in [
        ("global", URN_GLOBAL_WINDOW, Vec::new()),
        (
            "interval",
            URN_INTERVAL_WINDOW,
            interval_window(20_000, 10_000),
        ),
    ] {
        let make_descriptor = |id: &str| {
            DescriptorBuilder::new(id)
                .with_coder("coder_win", window_urn, &[])
                .with_coder(
                    "coder_wv",
                    URN_WINDOWED_VALUE,
                    &["coder_string", "coder_win"],
                )
                .with_source_coder("coder_wv")
                .stage(STAGE_ID, "pcoll_input", "pcoll_output")
                .sink(SINK_ID, "pcoll_output")
                .build()
        };
        let build_element = |ts: i64, text: &str| {
            let mut header_bytes = Vec::new();
            header_bytes.extend_from_slice(&encode_timestamp(ts));
            header_bytes.extend_from_slice(&(-1i32).to_be_bytes());
            VarIntCoder::encode_varint(1, &mut header_bytes).unwrap();
            header_bytes.extend_from_slice(&window_bytes);
            VarIntCoder::encode_varint(0, &mut header_bytes).unwrap();
            let pane_start = header_bytes.len();
            PaneInfo::NO_FIRING
                .encode(false, &mut header_bytes)
                .unwrap();

            let mut element = header_bytes.clone();
            StringUtf8Coder
                .encode(&text.to_string(), &mut element, Context::Nested)
                .unwrap();
            (
                WindowedHeader::from_wire(&header_bytes, pane_start),
                element,
            )
        };

        let (hdr1, elem1) = build_element(5_000, "first");
        let (hdr2, elem2) = build_element(9_000, "second");

        // Two consecutive elements in one chunk cover `start > 0` in `read_wire_header`.
        let mut combined = elem1.clone();
        combined.extend_from_slice(&elem2);
        let observer = Observer::default();
        let run = run_bundle(
            HashMap::from([(STAGE_ID.to_string(), observer.handler())]),
            make_descriptor(&format!("desc_chunked_multi_{name}")),
            vec![combined],
        )
        .await;
        run.bundle_response();
        let headers: Vec<WindowedHeader> = observer.seen().into_iter().map(|o| o.header).collect();
        assert_eq!(headers, vec![hdr1.clone(), hdr2], "{name} multi-element");

        // Splitting inside the chunked window section (mid-i32 count and after chunk count)
        // exercises `partial.rs` header resumption.
        for split_pos in [10, 13] {
            let (part1, part2) = elem1.split_at(split_pos);
            let split_observer = Observer::default();
            let split_run = run_bundle(
                HashMap::from([(STAGE_ID.to_string(), split_observer.handler())]),
                make_descriptor(&format!("desc_chunked_split_{name}_{split_pos}")),
                vec![part1.to_vec(), part2.to_vec()],
            )
            .await;
            split_run.bundle_response();
            let split_headers: Vec<WindowedHeader> = split_observer
                .seen()
                .into_iter()
                .map(|o| o.header)
                .collect();
            assert_eq!(
                split_headers,
                vec![hdr1.clone()],
                "{name} split {split_pos}"
            );
        }
    }
}

#[tokio::test]
async fn invalid_and_hostile_empty_window_counts_fail_the_bundle() {
    let make_chunk = |count: i32| {
        let mut chunk = Vec::new();
        chunk.extend_from_slice(&encode_timestamp(1_000));
        chunk.extend_from_slice(&count.to_be_bytes());
        PaneInfo::NO_FIRING.encode(false, &mut chunk).unwrap();
        StringUtf8Coder
            .encode(&"payload".to_string(), &mut chunk, Context::Nested)
            .unwrap();
        chunk
    };

    for (label, count, expected_substring) in [
        ("negative count", -2i32, "Invalid iterable count: -2"),
        ("hostile i32::MAX", i32::MAX, "1024"),
    ] {
        let run = run_bundle(
            identity_handlers(&[STAGE_ID]),
            windowed_linear_descriptor(&format!("desc_bad_win_{count}")),
            vec![make_chunk(count)],
        )
        .await;
        assert!(
            run.response.error.contains(expected_substring),
            "{label}: expected {expected_substring:?} in {:?}",
            run.response.error
        );
    }

    // Composite empty window coders (KV<GlobalWindow, GlobalWindow>) accept valid counts and
    // enforce the empty-element cap on hostile counts.
    let composite_desc = |id: &str| {
        DescriptorBuilder::new(id)
            .with_coder("coder_gw", URN_GLOBAL_WINDOW, &[])
            .with_coder("coder_empty_kv", URN_KV, &["coder_gw", "coder_gw"])
            .with_coder(
                "coder_wv",
                URN_WINDOWED_VALUE,
                &["coder_string", "coder_empty_kv"],
            )
            .with_source_coder("coder_wv")
            .stage(STAGE_ID, "pcoll_input", "pcoll_output")
            .sink(SINK_ID, "pcoll_output")
            .build()
    };
    let ok_run = run_bundle(
        identity_handlers(&[STAGE_ID]),
        composite_desc("desc_ok_composite_empty_win"),
        vec![make_chunk(1)],
    )
    .await;
    ok_run.bundle_response();

    let bad_run = run_bundle(
        identity_handlers(&[STAGE_ID]),
        composite_desc("desc_bad_composite_empty_win"),
        vec![make_chunk(i32::MAX)],
    )
    .await;
    assert!(
        bad_run.response.error.contains("1024"),
        "hostile composite empty window count: {:?}",
        bad_run.response.error
    );
}
