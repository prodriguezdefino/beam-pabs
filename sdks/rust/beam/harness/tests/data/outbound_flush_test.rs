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

//! Integration tests for outbound timer streaming, flush limits, and explicit output flushing.

use std::iter;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use beam::coders::{Coder, Context, DefaultCoder, WindowedValue, WindowedValueCoder};
use beam::internals::DoFnHandler;
use beam::pipeline::PROTOCOL_CONTROL_RESPONSE_ELEMENTS_EMBEDDING;
use beam::transforms::{DoFn, ProcessContext};
use beam_harness::data::{FlushLimits, OUTBOUND_FLUSH_BYTES};
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleRequest, RegisterRequest, elements,
    instruction_request::Request, instruction_response::Response,
};

use crate::common::{
    DescriptorBuilder, SINK_ID, SOURCE_ID, STAGE_ID, TestBundle, default_outbound,
    open_data_manager, within,
};
use crate::outbound_test::{INSTRUCTION, queued, summarise, write};

#[tokio::test]
async fn outbound_streams_timers_and_flushes_at_a_megabyte() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = open_data_manager(tx).await;
    let mut out = default_outbound(&dm, "inst", iter::empty(), [("t_id", "f_id")]);

    let mut peak_buffered = 0;
    for _ in 0..2_000_000 {
        out.write_timer(0, |buf| {
            buf.extend_from_slice(b"t"); // 1 byte timer for test
            Ok(())
        })
        .unwrap();
        if out.buffered_bytes() > peak_buffered {
            peak_buffered = out.buffered_bytes();
        }
    }
    assert!(peak_buffered <= OUTBOUND_FLUSH_BYTES + 1); // Peak buffered never goes over limit + timer size
    out.finish().await.unwrap();
    let messages = queued(&mut rx);
    assert!(messages.len() > 1);

    let mut total_timers = 0;
    let mut last_marker_received = false;
    for m in messages {
        for t in m.timers {
            total_timers += t.timers.len();
            if t.is_last {
                last_marker_received = true;
                assert!(t.timers.is_empty());
            }
        }
    }
    assert_eq!(total_timers, 2_000_000);
    assert!(last_marker_received);
}

#[tokio::test]
async fn outbound_time_based_flush() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = open_data_manager(tx).await.with_flush_limits(FlushLimits {
        time: Some(Duration::from_millis(50)),
        ..FlushLimits::default()
    });
    let mut out = default_outbound(&dm, "inst", iter::empty(), [("t_id", "f_id")]);

    out.write_timer(0, |buf| {
        buf.push(1);
        Ok(())
    })
    .unwrap();

    // Wait for the timeout
    tokio::time::sleep(Duration::from_millis(60)).await;

    assert_eq!(out.time_until_flush(), Some(Duration::ZERO));
    out.flush().unwrap();

    let messages = queued(&mut rx);
    assert_eq!(messages.len(), 1);
}

/// Writes during one long element call (such as a streaming read) send their output once the
/// oldest buffered byte is older than the time limit, without waiting for a megabyte.
#[tokio::test]
async fn a_write_after_the_time_limit_flushes_the_buffer() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = open_data_manager(tx).await.with_flush_limits(FlushLimits {
        time: Some(Duration::from_millis(50)),
        ..FlushLimits::default()
    });
    let mut out = default_outbound(&dm, INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());

    write(&mut out, 0, 100, 1);
    assert!(queued(&mut rx).is_empty(), "the first write stays buffered");

    tokio::time::sleep(Duration::from_millis(60)).await;
    write(&mut out, 0, 100, 2);

    let messages = queued(&mut rx);
    assert_eq!(
        summarise(&messages),
        vec![vec![("sink".to_string(), 200, vec![1, 2], false)]]
    );
    assert_eq!(out.buffered_bytes(), 0);
}

/// Without a time limit, writes flush only at a megabyte.
#[tokio::test]
async fn without_a_time_limit_a_late_write_stays_buffered() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = open_data_manager(tx).await;
    let mut out = default_outbound(&dm, INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());

    write(&mut out, 0, 100, 1);
    tokio::time::sleep(Duration::from_millis(60)).await;
    write(&mut out, 0, 100, 2);

    assert!(queued(&mut rx).is_empty());
    assert_eq!(out.buffered_bytes(), 200);
}

/// A worker can lower the size at which a bundle sends its buffer.
#[tokio::test]
async fn a_smaller_byte_limit_flushes_earlier() {
    let (tx, mut rx) = mpsc::channel(100);
    let dm = open_data_manager(tx).await.with_flush_limits(FlushLimits {
        bytes: 10,
        time: None,
    });
    let mut out = default_outbound(&dm, INSTRUCTION, ["sink"], iter::empty::<(&str, &str)>());
    write(&mut out, 0, 9, 1);
    assert!(queued(&mut rx).is_empty(), "9 bytes stay buffered");
    write(&mut out, 0, 1, 2);
    assert_eq!(queued(&mut rx).len(), 1, "the 10th byte sends the buffer");
}

#[derive(Clone)]
struct FlushThenSleep {
    flushed_at: Arc<OnceLock<Instant>>,
    sleep: Duration,
}

impl DoFn for FlushThenSleep {
    type In = Vec<u8>;
    type Out = Vec<u8>;

    fn process_element(&mut self, _: Vec<u8>, ctx: &mut ProcessContext<Vec<u8>>) -> beam::Result {
        ctx.emit(vec![7u8; 64])?;
        let _ = self.flushed_at.set(Instant::now());
        ctx.flush_output()?;
        std::thread::sleep(self.sleep);
        Ok(())
    }
}

/// Emitting one 64-byte element and calling `flush_output` delivers it before a 50 ms sleep
/// finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_output_sends_before_blocking_wait() {
    let flushed_at = Arc::new(OnceLock::new());
    let TestBundle {
        mut data_out_rx,
        data_manager,
        control_client,
        ..
    } = TestBundle::builder()
        .handler(
            STAGE_ID,
            Arc::new(DoFnHandler::new(FlushThenSleep {
                flushed_at: Arc::clone(&flushed_at),
                sleep: Duration::from_millis(50),
            })),
        )
        .build();

    let descriptor = DescriptorBuilder::new("desc_flush_before_wait")
        .with_coder("bytes", "beam:coder:bytes:v1", &[])
        .with_coder("window", "beam:coder:global_window:v1", &[])
        .with_coder(
            "w_bytes",
            "beam:coder:windowed_value:v1",
            &["bytes", "window"],
        )
        .with_source_coder("w_bytes")
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink_with_coder(SINK_ID, "pcoll_output", "w_bytes")
        .build();

    let reg = control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "reg_flush_before_wait".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![descriptor],
            })),
        })
        .await;
    assert!(reg.error.is_empty(), "register: {}", reg.error);

    let coder = WindowedValueCoder::new(Vec::<u8>::coder());
    let mut encoded_in = Vec::new();
    coder
        .encode(
            &WindowedValue::global(Vec::new(), 0),
            &mut encoded_in,
            Context::Nested,
        )
        .expect("encode input");
    data_manager
        .handle_inbound_elements(Elements {
            data: vec![elements::Data {
                instruction_id: "inst_flush_before_wait".to_string(),
                transform_id: SOURCE_ID.to_string(),
                data: encoded_in,
                is_last: true,
            }],
            timers: Vec::new(),
        })
        .await;

    let bundle = tokio::spawn(async move {
        control_client
            .handle_instruction(InstructionRequest {
                instruction_id: "inst_flush_before_wait".to_string(),
                request: Some(Request::ProcessBundle(ProcessBundleRequest {
                    process_bundle_descriptor_id: "desc_flush_before_wait".to_string(),
                    ..Default::default()
                })),
            })
            .await
    });

    let first = within("the flushed element", data_out_rx.recv())
        .await
        .expect("flushed chunk");
    let received_at = Instant::now();
    let flushed_at = *flushed_at.get().expect("handler recorded flush time");
    let elapsed = received_at.saturating_duration_since(flushed_at);
    assert!(
        elapsed < Duration::from_millis(20),
        "flushed element arrived in {elapsed:?}, expected < 20 ms"
    );
    assert_eq!(first.data.len(), 1);
    assert!(!first.data[0].is_last);
    let mut reader = first.data[0].data.as_slice();
    let decoded = coder
        .decode(&mut reader, Context::Nested)
        .expect("decode output");
    assert_eq!(decoded.value, vec![7u8; 64]);
    assert!(reader.is_empty());

    let resp = within("bundle completion", bundle)
        .await
        .expect("bundle task");
    assert!(resp.error.is_empty(), "bundle failed: {}", resp.error);

    let eof = within("outbound EOF", data_out_rx.recv())
        .await
        .expect("EOF chunk");
    assert_eq!(eof.data.len(), 1);
    assert!(eof.data[0].data.is_empty());
    assert!(eof.data[0].is_last);
}

#[derive(Clone)]
struct EmptyFlushThenEmit;

impl DoFn for EmptyFlushThenEmit {
    type In = Vec<u8>;
    type Out = Vec<u8>;

    fn process_element(&mut self, _: Vec<u8>, ctx: &mut ProcessContext<Vec<u8>>) -> beam::Result {
        ctx.flush_output()?;
        ctx.emit(vec![9u8; 64])
    }
}

/// Flushing an empty outbound buffer leaves `has_flushed` false, sends no chunks, and keeps
/// response element embedding available.
#[tokio::test]
async fn empty_flush_does_not_mark_flushed_or_send_chunks() {
    let (tx, mut rx) = mpsc::channel(16);
    let dm = open_data_manager(tx).await;
    let mut out = default_outbound(&dm, INSTRUCTION, ["sink"], [("t_id", "f_id")]);

    out.flush().expect("empty flush succeeds");
    assert!(!out.has_flushed());
    assert!(queued(&mut rx).is_empty());

    // After a real flush, a second flush on the now-empty buffer sends no empty chunk.
    write(&mut out, 0, 64, 5);
    out.flush().expect("non-empty flush succeeds");
    assert!(out.has_flushed());
    assert_eq!(
        summarise(&queued(&mut rx)),
        [[("sink".to_string(), 64, vec![5], false)]]
    );
    out.flush().expect("second empty flush succeeds");
    assert!(queued(&mut rx).is_empty());

    let TestBundle {
        mut data_out_rx,
        control_client,
        ..
    } = TestBundle::builder()
        .capabilities(PROTOCOL_CONTROL_RESPONSE_ELEMENTS_EMBEDDING)
        .handler(STAGE_ID, Arc::new(DoFnHandler::new(EmptyFlushThenEmit)))
        .build();

    let descriptor = DescriptorBuilder::new("desc_empty_flush")
        .with_coder("bytes", "beam:coder:bytes:v1", &[])
        .with_coder("window", "beam:coder:global_window:v1", &[])
        .with_coder(
            "w_bytes",
            "beam:coder:windowed_value:v1",
            &["bytes", "window"],
        )
        .with_source_coder("w_bytes")
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink_with_coder(SINK_ID, "pcoll_output", "w_bytes")
        .build();

    let reg = control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "reg_empty_flush".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![descriptor],
            })),
        })
        .await;
    assert!(reg.error.is_empty(), "register: {}", reg.error);

    let coder = WindowedValueCoder::new(Vec::<u8>::coder());
    let mut encoded_in = Vec::new();
    coder
        .encode(
            &WindowedValue::global(Vec::new(), 0),
            &mut encoded_in,
            Context::Nested,
        )
        .expect("encode input");
    let resp = control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "inst_empty_flush".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_empty_flush".to_string(),
                elements: Some(Elements {
                    data: vec![elements::Data {
                        instruction_id: "inst_empty_flush".to_string(),
                        transform_id: SOURCE_ID.to_string(),
                        data: encoded_in,
                        is_last: true,
                    }],
                    timers: Vec::new(),
                }),
                ..Default::default()
            })),
        })
        .await;
    assert!(resp.error.is_empty(), "bundle failed: {}", resp.error);
    assert!(
        queued(&mut data_out_rx).is_empty(),
        "empty flush must not send anything on the data stream"
    );
    let pb_resp = match resp.response {
        Some(Response::ProcessBundle(pb_resp)) => pb_resp,
        other => panic!("expected ProcessBundle response, got {other:?}"),
    };
    let embedded = pb_resp
        .elements
        .expect("output stays embedded because empty flush did not set has_flushed");
    assert_eq!(embedded.data.len(), 2);
    assert!(!embedded.data[0].is_last);
    assert!(embedded.data[1].is_last);
}
