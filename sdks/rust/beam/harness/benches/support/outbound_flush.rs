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

//! Outbound flush latency benchmark (`outbound_flush_latency`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use criterion::Criterion;

use beam::coders::{Coder, Context, DefaultCoder, WindowedValue, WindowedValueCoder};
use beam::internals::DoFnHandler;
use beam::transforms::{DoFn, ProcessContext};
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleRequest, RegisterRequest, elements,
    instruction_request::Request,
};

#[path = "../../tests/common/bundle.rs"]
mod common;
use common::{DescriptorBuilder, SINK_ID, SOURCE_ID, STAGE_ID, TestBundle};

const MAX_WORKER_THREADS: usize = 16;
const CALLER_THREADS: usize = 2;

/// Blocks a handler for up to its timeout unless the receiver wakes it after reading the
/// flushed chunk.
#[derive(Default)]
struct WaitLatch {
    done: Mutex<bool>,
    changed: Condvar,
}

impl WaitLatch {
    fn reset(&self) {
        *self.done.lock().expect("latch lock") = false;
    }

    fn wake(&self) {
        *self.done.lock().expect("latch lock") = true;
        self.changed.notify_all();
    }

    fn wait_timeout(&self, timeout: Duration) {
        let guard = self.done.lock().expect("latch lock");
        let _ = self
            .changed
            .wait_timeout_while(guard, timeout, |done| !*done)
            .expect("latch wait");
    }
}

/// Emits one 64-byte element, optionally flushes outbound buffers, and waits up to `wait`.
#[derive(Clone)]
struct EmitBeforeWait {
    flush: bool,
    wait: Duration,
    latch: Arc<WaitLatch>,
}

impl DoFn for EmitBeforeWait {
    type In = Vec<u8>;
    type Out = Vec<u8>;

    fn process_element(&mut self, _: Vec<u8>, out: &mut ProcessContext<Vec<u8>>) -> beam::Result {
        out.emit(vec![7u8; 64])?;
        if self.flush {
            out.flush_output()?;
        }
        self.latch.wait_timeout(self.wait);
        Ok(())
    }
}

/// Compares time to first byte on the outbound receiver when emitting a 64-byte element
/// before a 5 ms blocking wait, with and without [`ProcessContext::flush_output`].
pub(crate) fn outbound_flush_latency(c: &mut Criterion) {
    let worker_threads = std::thread::available_parallelism().map_or(MAX_WORKER_THREADS, |cores| {
        cores.get().min(MAX_WORKER_THREADS)
    });
    let worker_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()
        .expect("worker runtime");
    let callers_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(CALLER_THREADS)
        .enable_all()
        .build()
        .expect("callers runtime");

    let wait = Duration::from_millis(5);
    let mut encoded = Vec::new();
    WindowedValueCoder::new(Vec::<u8>::coder())
        .encode(
            &WindowedValue::global(Vec::<u8>::new(), 0),
            &mut encoded,
            Context::Nested,
        )
        .expect("encode input");
    let input = Arc::new(encoded);
    let next_id = Arc::new(AtomicU64::new(0));

    let mut group = c.benchmark_group("outbound_flush_latency");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(1));

    for (name, flush) in [("with_flush", true), ("without_flush", false)] {
        let latch = Arc::new(WaitLatch::default());
        let TestBundle {
            data_out_rx,
            data_manager,
            control_client,
            ..
        } = TestBundle::builder()
            .handler(
                STAGE_ID,
                Arc::new(DoFnHandler::new(EmitBeforeWait {
                    flush,
                    wait,
                    latch: Arc::clone(&latch),
                })),
            )
            .build();
        let descriptor = DescriptorBuilder::new(name)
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
        worker_rt.block_on(async {
            let reg = control_client
                .handle_instruction(InstructionRequest {
                    instruction_id: format!("reg-{name}"),
                    request: Some(Request::Register(RegisterRequest {
                        process_bundle_descriptor: vec![descriptor],
                    })),
                })
                .await;
            assert!(reg.error.is_empty(), "register: {}", reg.error);
        });

        let data_out_rx = Arc::new(tokio::sync::Mutex::new(data_out_rx));
        let worker_handle = worker_rt.handle().clone();
        group.bench_function(name, |b| {
            b.to_async(&callers_rt).iter_custom(|iterations| {
                let data_out_rx = Arc::clone(&data_out_rx);
                let data_manager = data_manager.clone();
                let control_client = control_client.clone();
                let input = Arc::clone(&input);
                let latch = Arc::clone(&latch);
                let next_id = Arc::clone(&next_id);
                let worker_handle = worker_handle.clone();
                async move {
                    let mut rx = data_out_rx.lock().await;
                    let mut total = Duration::ZERO;
                    for _ in 0..iterations {
                        let instruction_id =
                            format!("flush-{name}-{}", next_id.fetch_add(1, Ordering::Relaxed));
                        latch.reset();
                        data_manager
                            .handle_inbound_elements(Elements {
                                data: vec![elements::Data {
                                    instruction_id: instruction_id.clone(),
                                    transform_id: SOURCE_ID.to_string(),
                                    data: input.to_vec(),
                                    is_last: true,
                                }],
                                timers: Vec::new(),
                            })
                            .await;

                        let started = Instant::now();
                        let bundle = worker_handle.spawn({
                            let control_client = control_client.clone();
                            async move {
                                control_client
                                    .handle_instruction(InstructionRequest {
                                        instruction_id,
                                        request: Some(Request::ProcessBundle(
                                            ProcessBundleRequest {
                                                process_bundle_descriptor_id: name.to_string(),
                                                ..Default::default()
                                            },
                                        )),
                                    })
                                    .await
                            }
                        });

                        let first = rx.recv().await.expect("first outbound chunk");
                        total += started.elapsed();
                        latch.wake();

                        let mut saw_last = first.data.iter().any(|d| d.is_last);
                        let mut saw_bytes: usize = first.data.iter().map(|d| d.data.len()).sum();
                        while !saw_last {
                            let next = rx.recv().await.expect("outbound EOF chunk");
                            saw_bytes += next.data.iter().map(|d| d.data.len()).sum::<usize>();
                            saw_last = next.data.iter().any(|d| d.is_last);
                        }
                        assert!(saw_bytes >= 64);
                        let resp = bundle.await.expect("bundle task");
                        assert!(resp.error.is_empty(), "bundle failed: {}", resp.error);
                    }
                    total
                }
            });
        });
    }
    group.finish();
}
