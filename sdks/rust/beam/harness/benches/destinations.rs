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

//! Criterion benchmarks for [`RoutedState`] and [`RowTemplate`] across 1, 20, and 1,000 keys.

use std::borrow::Cow;
use std::hint::black_box;
use std::sync::Arc;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

use beam::coders::{PaneInfo, WindowedHeader};
use beam::destinations::{
    DestinationSink, DestinationWriter, RoutedState, RowTemplate, WriterLimits, encode_key_bytes,
    resolve_decoded, resolve_static,
};
use beam::schema::{BeamRow, FieldValue, Row};

const ELEMENTS_PER_BUNDLE: usize = 4_000;

struct CountingSink {
    limits: WriterLimits,
}

struct CountingWriter {
    count: i64,
}

impl DestinationSink for CountingSink {
    type Name = String;
    type Writer = CountingWriter;

    fn open(&self, _name: &Self::Name, _window: &[u8]) -> beam::Result<Self::Writer> {
        Ok(CountingWriter { count: 0 })
    }

    fn label(name: &Self::Name) -> Cow<'_, str> {
        Cow::Borrowed(name.as_str())
    }

    fn limits(&self) -> WriterLimits {
        self.limits
    }
}

impl DestinationWriter for CountingWriter {
    type Record = i64;
    type Output = i64;

    fn write(&mut self, record: Self::Record, _failures: &mut Vec<Row>) -> beam::Result {
        self.count = self.count.wrapping_add(record);
        Ok(())
    }

    fn close(self, _failures: &mut Vec<Row>) -> beam::Result<Option<Self::Output>> {
        Ok((self.count > 0).then_some(self.count))
    }
}

#[derive(Clone, Debug, BeamRow)]
struct BenchEvent {
    tenant: String,
    region: String,
    amount: i64,
}

fn bench_write_routed(c: &mut Criterion) {
    let header = WindowedHeader::global(1_700_000_000_000, PaneInfo::NO_FIRING);
    let mut group = c.benchmark_group("write_routed");
    group.throughput(Throughput::Elements(ELEMENTS_PER_BUNDLE as u64));

    let static_sink = Arc::new(CountingSink {
        limits: WriterLimits::default(),
    });
    let mut static_state = RoutedState::new(
        static_sink,
        resolve_static("project.dataset.events".to_string()),
        None,
    );
    group.bench_function("static_empty_key", |b| {
        let mut outputs = Vec::with_capacity(4);
        let mut failures = Vec::new();
        b.iter(|| {
            outputs.clear();
            failures.clear();
            static_state.start_bundle();
            for i in 0..ELEMENTS_PER_BUNDLE {
                static_state
                    .process_record(
                        b"",
                        i as i64,
                        &header,
                        |v| Ok(FieldValue::Int64(v)),
                        &mut outputs,
                        &mut failures,
                    )
                    .expect("static write");
            }
            static_state
                .finish_bundle(&mut outputs, &mut failures)
                .expect("static finish");
            black_box(outputs.len())
        });
    });

    for num_keys in [1usize, 20, 1_000] {
        let keys: Vec<Vec<u8>> = (0..num_keys)
            .map(|k| {
                let mut buf = Vec::new();
                encode_key_bytes(&format!("tenant-{k:04}"), &mut buf).expect("encode key");
                buf
            })
            .collect();
        let sink = Arc::new(CountingSink {
            limits: WriterLimits::default(),
        });
        let resolve = resolve_decoded(
            "project.dataset.events".to_string(),
            |tenant: &String, base: &String| Ok(format!("{base}_{tenant}")),
        );
        let mut state = RoutedState::new(sink, resolve, None);
        group.bench_with_input(BenchmarkId::new("keys", num_keys), &keys, |b, keys| {
            let mut outputs = Vec::with_capacity(ELEMENTS_PER_BUNDLE);
            let mut failures = Vec::new();
            b.iter(|| {
                outputs.clear();
                failures.clear();
                state.start_bundle();
                for i in 0..ELEMENTS_PER_BUNDLE {
                    state
                        .process_record(
                            &keys[i % keys.len()],
                            1,
                            &header,
                            |v| Ok(FieldValue::Int64(v)),
                            &mut outputs,
                            &mut failures,
                        )
                        .expect("routed write");
                }
                state
                    .finish_bundle(&mut outputs, &mut failures)
                    .expect("routed finish");
                black_box(outputs.len())
            });
        });
    }

    let schema = BenchEvent::beam_schema();
    let template =
        RowTemplate::new("analytics.events_{region}_{tenant}_{$YYYY}_{$MM}", &schema).unwrap();
    let sample = BenchEvent {
        tenant: "acme".to_string(),
        region: "us".to_string(),
        amount: 42,
    };
    let mut encoded = Vec::new();
    sample.encode_row_bytes(&mut encoded).unwrap();
    group.throughput(Throughput::Elements(1));
    group.bench_function("row_template_encoded", |b| {
        let mut name = Vec::with_capacity(64);
        b.iter(|| {
            name.clear();
            template
                .write_bytes(black_box(&encoded), &header, &mut name)
                .expect("interpolate");
            black_box(name.len())
        });
    });

    group.finish();
}

criterion_group!(benches, bench_write_routed);
criterion_main!(benches);
