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

//! Bundles end to end through a worker and an in-process runner over gRPC, as Java's
//! `ProcessBundleBenchmark` (sdks/java/harness/jmh). Each benchmark id names the Java method it
//! matches. Like JMH with `@Threads(16)`, 16 tasks send operations at the same time, and the
//! reported time is per operation, so 1 / time is JMH's ops/s.
//!
//! - `tiny_bundle`, `large_bundle`: one bundle of 1 or 1,000 empty byte arrays through
//!   [three outputs, length, key "foo"], as `testTinyBundle` and `testLargeBundle`.
//! - `state_without_caching`, `state_with_caching`: four bundles of one element each through a
//!   bag state DoFn, as `testStateWithoutCaching` and `testStateWithCaching`.
//! - `tiny_bundle_latency`: one task, so the time is one bundle's round trip.
//! - `small_bundle`, `small_bundle_oversubscribed`: bundles of 10 elements from 16 or 256
//!   tasks, as the small bundles of a streaming runner. With 256 tasks, more bundles run at
//!   the same time than the machine has CPUs.
//! - `streaming_bundle_cost/{1,4,16,256}`: per-element cost of interval-windowed streaming
//!   bundles across bundle sizes 1, 4, 16, and 256.
//! - `combined_bundle/{uncached,cached}`: one keyed streaming bundle that reads a singleton
//!   side input, appends and clears bag state, sets an event-time timer, and fires it.
//!
//! The `process_bundle_cpu` group runs the same benchmarks and reports the CPU time of the
//! process per operation.
//!
//! The `process_bundle_parity` and `process_bundle_parity_cpu` groups run the four Java
//! `ProcessBundleBenchmark` cases (`tiny_bundle`, `large_bundle`, `state_without_caching`,
//! `state_with_caching`) while encoding runner inputs and decoding runner outputs inside every
//! iteration, matching the work Java JMH measures.
//!
//! The callers run on their own runtime, and the worker and the runner services run on a
//! runtime bounded to `min(available_parallelism, 16)` threads.
//!
//! ```text
//! ./gradlew :sdks:rust:harnessBenchmark -Pbench=process_bundle
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use criterion::measurement::{Measurement, WallTime};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use futures::future::join_all;

use beam::coders::{
    Coder, Context, DefaultCoder, IntervalWindowCoder, PaneInfo, TimerAction, TimerCoder,
    TimerRecord,
};
use beam::transforms::IntoParDoFn;
use beam::windowing::IntervalWindow;
use beam_model::fn_execution::process_bundle_request::{CacheToken, cache_token};

#[path = "../tests/common/bundle.rs"]
mod common;
use common::SOURCE_ID;

#[path = "support/cpu_time.rs"]
mod cpu_time;
use cpu_time::CpuTime;

#[path = "support/process_bundle_fixtures.rs"]
mod fixtures;
use fixtures::{
    AddKeys, ConvertLength, OutputZeroOneTwo, StatefulOutputZeroOneTwo, StreamIncrement,
    build_combined_fixture, count, count_interval, descriptors, encode, encode_interval, handler,
};

#[path = "support/runner.rs"]
mod runner;
use runner::{BenchRunner, InboundTimers};

const THREADS: usize = 16;
/// Threads of the runtime that runs the callers. The callers mostly wait, so two are enough.
const CALLER_THREADS: usize = 2;

/// Runs `op` `iterations` times split over `tasks` concurrent tasks, and returns what
/// `measurement` reads over the run. Each task is spawned on the runtime of the callers.
async fn concurrently<M, F, Fut>(measurement: &M, tasks: usize, iterations: u64, op: F) -> Duration
where
    M: Measurement<Value = Duration>,
    F: Fn(usize) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let per_task = iterations.div_ceil(tasks as u64);
    let started = measurement.start();
    let callers: Vec<_> = (0..tasks)
        .map(|task| {
            let op = op.clone();
            tokio::spawn(async move {
                for _ in 0..per_task {
                    op(task).await;
                }
            })
        })
        .collect();
    for caller in join_all(callers).await {
        caller.expect("a bench caller panicked");
    }
    // Scale to the requested count: the last round may run a few extra operations.
    measurement
        .end(started)
        .mul_f64(iterations as f64 / (per_task * tasks as u64) as f64)
}

fn worker_thread_count() -> usize {
    std::thread::available_parallelism().map_or(THREADS, |cores| cores.get().min(THREADS))
}

fn process_bundle<M: Measurement<Value = Duration>>(
    c: &mut Criterion<M>,
    group_name: &str,
    parity_group_name: &str,
    measurement: &'static M,
) {
    // The worker and the runner services have their own bounded runtime, so the callers do not
    // take the threads of the worker and 64-core hosts do not spawn excess Tokio workers.
    let worker_threads = worker_thread_count();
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
    let combined_fixture = build_combined_fixture();
    let mut threshold_bytes = Vec::new();
    100i64
        .encode_element(&mut threshold_bytes)
        .expect("encode side input i64");
    let side_inputs = HashMap::from([(
        (
            combined_fixture.transform_id.clone(),
            combined_fixture.side_input_id.clone(),
        ),
        threshold_bytes,
    )]);

    let handlers = HashMap::from([
        ("create".to_string(), handler(OutputZeroOneTwo)),
        ("len".to_string(), handler(ConvertLength)),
        ("addKeys".to_string(), handler(AddKeys)),
        ("stream_inc".to_string(), handler(StreamIncrement)),
        (
            "stateful".to_string(),
            StatefulOutputZeroOneTwo.into_handler(),
        ),
        (combined_fixture.handler_key, combined_fixture.handler),
    ]);
    let combined_transform_id = combined_fixture.transform_id;
    let combined_side_id = combined_fixture.side_input_id;
    let combined_descriptor = combined_fixture.descriptor;
    let runner = worker_rt.block_on(async {
        let runner = BenchRunner::start_with_side_inputs(handlers, side_inputs).await;
        runner
            .register(descriptors(&runner, combined_descriptor))
            .await;
        runner
    });
    let tiny = Arc::new(encode([Vec::<u8>::new()]));
    let large = Arc::new(encode(vec![Vec::<u8>::new(); 1_000]));
    let small = Arc::new(encode(vec![Vec::<u8>::new(); 10]));

    let mut group = c.benchmark_group(group_name);
    group.throughput(Throughput::Elements(1));
    for (name, input, outputs, tasks) in [
        ("tiny_bundle", &tiny, 3, THREADS),
        ("large_bundle", &large, 3_000, THREADS),
        ("tiny_bundle_latency", &tiny, 3, 1),
        ("small_bundle", &small, 30, THREADS),
        ("small_bundle_oversubscribed", &small, 30, 256),
    ] {
        // Decode the output once here. The measured loop compares only its length.
        let output_len = callers_rt.block_on(async {
            let output = runner
                .process_bundle("trivial", SOURCE_ID, input.to_vec(), false)
                .await;
            assert_eq!(count::<(String, i64)>(&output), outputs);
            output.len()
        });
        group.bench_function(name, |b| {
            b.to_async(&callers_rt).iter_custom(|iterations| {
                let (runner, input) = (Arc::clone(&runner), Arc::clone(input));
                concurrently(measurement, tasks, iterations, move |_| {
                    let (runner, input) = (Arc::clone(&runner), Arc::clone(&input));
                    async move {
                        let output = runner
                            .process_bundle("trivial", SOURCE_ID, input.to_vec(), false)
                            .await;
                        assert_eq!(output.len(), output_len);
                    }
                })
            });
        });
    }
    // The four inputs of each task, encoded before the measurement.
    let state_inputs: Arc<Vec<[Vec<u8>; 4]>> = Arc::new(
        (0..THREADS)
            .map(|task| {
                let key = format!("{task:016x}");
                ["zero", "one", "two", "flush"]
                    .map(|value| encode([(key.clone(), value.to_string())]))
            })
            .collect(),
    );
    for (name, cache_state) in [
        ("state_without_caching", false),
        ("state_with_caching", true),
    ] {
        let run_task = {
            let (runner, state_inputs) = (Arc::clone(&runner), Arc::clone(&state_inputs));
            move |task: usize| {
                let (runner, state_inputs) = (Arc::clone(&runner), Arc::clone(&state_inputs));
                async move {
                    let mut outputs = Vec::new();
                    for input in &state_inputs[task] {
                        let output = runner
                            .process_bundle("stateful", SOURCE_ID, input.clone(), cache_state)
                            .await;
                        outputs.extend(output);
                    }
                    outputs
                }
            }
        };
        // Every task emits three values of a 16-character key, so all outputs have one length.
        let output_len = callers_rt.block_on(async {
            let output = run_task(0).await;
            assert_eq!(count::<(String, String)>(&output), 3);
            output.len()
        });
        group.bench_function(name, |b| {
            b.to_async(&callers_rt).iter_custom(|iterations| {
                let run_task = run_task.clone();
                concurrently(measurement, THREADS, iterations, move |task| {
                    let run_task = run_task.clone();
                    async move {
                        assert_eq!(run_task(task).await.len(), output_len);
                    }
                })
            });
        });
    }

    let interval = IntervalWindow::new(
        beam::Instant::from_millis(10_000),
        beam::Instant::from_millis(20_000),
    );
    for bundle_size in [1usize, 4, 16, 256] {
        let stream_input = Arc::new(encode_interval(
            (0..bundle_size).map(|i| (format!("k-{:04}", i & 63), i as i64)),
            interval,
            12_000,
        ));
        let output_len = callers_rt.block_on(async {
            let output = runner
                .process_bundle("streaming", SOURCE_ID, stream_input.to_vec(), false)
                .await;
            assert_eq!(count_interval::<(String, i64)>(&output), bundle_size);
            output.len()
        });
        group.throughput(Throughput::Elements(bundle_size as u64));
        group.bench_function(
            BenchmarkId::new("streaming_bundle_cost", bundle_size),
            |b| {
                b.to_async(&callers_rt).iter_custom(|iterations| {
                    let (runner, stream_input) = (Arc::clone(&runner), Arc::clone(&stream_input));
                    concurrently(measurement, THREADS, iterations, move |_| {
                        let (runner, stream_input) =
                            (Arc::clone(&runner), Arc::clone(&stream_input));
                        async move {
                            let output = runner
                                .process_bundle(
                                    "streaming",
                                    SOURCE_ID,
                                    stream_input.to_vec(),
                                    false,
                                )
                                .await;
                            assert_eq!(output.len(), output_len);
                        }
                    })
                });
            },
        );
    }

    let mut win_bytes = Vec::new();
    IntervalWindowCoder
        .encode(&interval, &mut win_bytes, Context::Nested)
        .expect("encode interval window");
    let combined_tasks: Arc<Vec<(Vec<u8>, InboundTimers)>> = Arc::new(
        (0..THREADS)
            .map(|task| {
                let key = format!("comb-{task:08x}");
                let elem = encode_interval([(key.clone(), 25i64)], interval, 12_000);
                let mut key_bytes = Vec::new();
                key.encode_element(&mut key_bytes).expect("encode key");
                let mut timer_bytes = Vec::new();
                TimerCoder::encode(
                    &TimerRecord {
                        user_key: key_bytes,
                        dynamic_tag: String::new(),
                        windows: vec![win_bytes.clone()],
                        action: TimerAction::Set {
                            fire_timestamp: beam::Instant::from_millis(20_000),
                            hold_timestamp: beam::Instant::from_millis(20_000),
                            pane: PaneInfo::NO_FIRING,
                        },
                    },
                    &mut timer_bytes,
                )
                .expect("encode timer record");
                (
                    elem,
                    InboundTimers {
                        transform_id: combined_transform_id.clone(),
                        timer_family_id: "flush".to_string(),
                        timers: timer_bytes,
                    },
                )
            })
            .collect(),
    );
    group.throughput(Throughput::Elements(1));
    for (label, cached) in [("uncached", false), ("cached", true)] {
        let tokens: Arc<Vec<CacheToken>> = Arc::new(if cached {
            vec![
                CacheToken {
                    token: b"combUserState".to_vec(),
                    r#type: Some(cache_token::Type::UserState(cache_token::UserState {})),
                },
                CacheToken {
                    token: b"combSideInput".to_vec(),
                    r#type: Some(cache_token::Type::SideInput(cache_token::SideInput {
                        transform_id: combined_transform_id.clone(),
                        side_input_id: combined_side_id.clone(),
                    })),
                },
            ]
        } else {
            Vec::new()
        });
        let output_min_len = callers_rt.block_on(async {
            let (ref elem, ref timers) = combined_tasks[0];
            let output = runner
                .process_bundle_ext(
                    "combined",
                    SOURCE_ID,
                    elem.clone(),
                    Some(timers.clone()),
                    tokens.to_vec(),
                )
                .await;
            assert_eq!(count_interval::<(String, i64)>(&output), 1);
            output.len().saturating_sub(4)
        });
        group.bench_function(BenchmarkId::new("combined_bundle", label), |b| {
            b.to_async(&callers_rt).iter_custom(|iterations| {
                let runner = Arc::clone(&runner);
                let combined_tasks = Arc::clone(&combined_tasks);
                let tokens = Arc::clone(&tokens);
                concurrently(measurement, THREADS, iterations, move |task| {
                    let runner = Arc::clone(&runner);
                    let combined_tasks = Arc::clone(&combined_tasks);
                    let tokens = Arc::clone(&tokens);
                    async move {
                        let (ref elem, ref timers) = combined_tasks[task];
                        let output = runner
                            .process_bundle_ext(
                                "combined",
                                SOURCE_ID,
                                elem.clone(),
                                Some(timers.clone()),
                                tokens.to_vec(),
                            )
                            .await;
                        assert!(output.len() >= output_min_len);
                    }
                })
            });
        });
    }
    group.finish();

    let parity_callers_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()
        .expect("parity callers runtime");
    let mut parity = c.benchmark_group(parity_group_name);
    parity.throughput(Throughput::Elements(1));
    for (name, input_count, outputs) in [("tiny_bundle", 1usize, 3), ("large_bundle", 1_000, 3_000)]
    {
        parity.bench_function(name, |b| {
            b.to_async(&parity_callers_rt).iter_custom(|iterations| {
                let runner = Arc::clone(&runner);
                concurrently(measurement, THREADS, iterations, move |_| {
                    let runner = Arc::clone(&runner);
                    async move {
                        let input = encode((0..input_count).map(|_| Vec::<u8>::new()));
                        let output = runner
                            .process_bundle("trivial", SOURCE_ID, input, false)
                            .await;
                        assert_eq!(count::<(String, i64)>(&output), outputs);
                    }
                })
            });
        });
    }
    let parity_keys: Arc<Vec<String>> =
        Arc::new((0..THREADS).map(|task| format!("{task:016x}")).collect());
    for (name, cache_state) in [
        ("state_without_caching", false),
        ("state_with_caching", true),
    ] {
        parity.bench_function(name, |b| {
            b.to_async(&parity_callers_rt).iter_custom(|iterations| {
                let (runner, parity_keys) = (Arc::clone(&runner), Arc::clone(&parity_keys));
                concurrently(measurement, THREADS, iterations, move |task| {
                    let (runner, parity_keys) = (Arc::clone(&runner), Arc::clone(&parity_keys));
                    async move {
                        let key = &parity_keys[task];
                        let mut emitted = 0;
                        for value in ["zero", "one", "two", "flush"] {
                            let input = encode([(key.clone(), value.to_string())]);
                            let output = runner
                                .process_bundle("stateful", SOURCE_ID, input, cache_state)
                                .await;
                            emitted += count::<(String, String)>(&output);
                        }
                        assert_eq!(emitted, 3);
                    }
                })
            });
        });
    }
    parity.finish();
}

fn wall_time(c: &mut Criterion) {
    process_bundle(c, "process_bundle", "process_bundle_parity", &WallTime);
}

fn cpu_time(c: &mut Criterion<CpuTime>) {
    process_bundle(
        c,
        "process_bundle_cpu",
        "process_bundle_parity_cpu",
        &CpuTime,
    );
}

criterion_group!(benches, wall_time);
criterion_group! {
    name = cpu_benches;
    config = Criterion::default().with_measurement(CpuTime);
    targets = cpu_time
}
criterion_main!(benches, cpu_benches);
