<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Rust SDK

A library for writing [Apache Beam](https://beam.apache.org/) pipelines in Rust.

The SDK is under active development. [SDK parity](docs/sdk-parity.md) compares the SDK with the Java, Python, Go and TypeScript SDKs, and lists the planned and missing features. The design and its review are in the RFC shared on the dev@beam.apache.org mailing list.

## Quickstart

Add one dependency. The `apache-beam` crate exposes the `beam` library directly, so you do not need to rename it. The default features include the Prism runner, the fluent transforms, the file I/O and the schema derive. Connectors and `mimalloc` are opt-in features. Enable `mimalloc` in pipeline binaries for faster multi-threaded allocation. The SDK is not on crates.io. Depend on this repository by path. The crates follow the Beam repository version, use edition 2024 and need Rust 1.100.1 or later:

```toml
[dependencies]
apache-beam = { path = "../beam/sdks/rust/beam", features = ["gcp-gcs", "mimalloc"] }
tokio = { version = "1", features = ["full"] }
```

WordCount with `beam::prelude::*`:

```rust
use beam::prelude::*;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let options = PipelineOptions::parse();
    let p = Pipeline::create(&options);

    p.apply("ReadLines", textio::Read::new("gs://apache-beam-samples/shakespeare/kinglear.txt"))
        .flat_map("ExtractWords", |line: String| {
            line.split_whitespace().map(String::from).collect::<Vec<_>>()
        })
        .count_per_element("CountWords")
        .map("FormatCounts", |(word, count): (String, i64)| format!("{word}: {count}"))
        .apply("WriteLines", textio::Write::new("/tmp/kinglear_counts.txt"));

    p.run().await?; // runs on --runner (default: prism)
    Ok(())
}
```

Full example: [examples/minimal_wordcount](examples/minimal_wordcount/src/main.rs) (it uses `Pipeline::new()`, which has the default options).

For a pipeline with its own flags, use `beam::options::parse::<MyArgs>()`. It returns the core `PipelineOptions` and the user option group. See [examples/wordcount](examples/wordcount/src/main.rs).

### Feature flags

| Feature | Default | Brings in |
|---|---|---|
| `fluent` | yes | Method-style transforms (`map`, `filter`, `group_by_key`, `inner_join`, …) |
| `io-file` | yes | `beam::io`: local filesystem, `textio`, `fileio`, `WriteFiles` |
| `gcp-gcs` | no | `gs://` filesystem (`beam::io::gcp::gcs`); implies `io-file` |
| `gcp-bigquery` | no | BigQuery Storage Read and Storage Write (`beam::io::gcp::bigquery`) |
| `gcp-bigtable` | no | Bigtable read and write (`beam::io::gcp::bigtable`) |
| `gcp-pubsub` | no | Pub/Sub I/O (`beam::io::gcp::pubsub`); implies `external` |
| `derive` | yes | `#[derive(BeamRow)]`, `#[derive(BeamEnum)]`, `#[derive(Outputs)]`, `#[derive(State)]`, `#[derive(Timers)]`, `#[derive(Register)]` |
| `external` | no | `beam::external`: cross-language expansion client, which starts Java expansion services on demand |
| `mimalloc` | no | Opt-in `mimalloc` as the process-wide `#[global_allocator]` for worker binaries; leave off in libraries |
| `prism` | yes | Local portable runner, plus the worker harness |
| `dataflow` | no | Cloud Dataflow runner, plus the worker harness |
| `harness` | no | Fn API worker harness and `beam::logging`; enabled by `prism` and `dataflow` |
| `expansion` | no | `beam::expansion`: expansion server that serves Rust transforms to other SDKs |
| `testing` | no | `beam::testing`: in-graph assertions (`passert`), `TestStream`, `TestPipeline` |
| `arrow` | no | `beam::io::arrow`: Beam schema/`Row` ⇄ Arrow `RecordBatch` bridge |
| `parquet` | no | `beam::io::parquet::parquetio` (splittable Parquet read, sharded write); implies `arrow` and `io-file` |
| `avro` | no | `beam::io::avro::avroio` (splittable Avro OCF read, sharded write); implies `arrow` and `io-file` |
| `kafka` | no | `beam::io::kafka`: Kafka read and write on librdkafka; implies `avro`, `json` and `proto` |
| `iceberg` | no | `beam::io::iceberg`: Iceberg batch read and write on a REST catalog |
| `json` | no | `beam::io::json`: Beam schema/`Row` ⇄ JSON |
| `proto` | no | `beam::io::proto`: Beam schema/`Row` ⇄ Protocol Buffers |
| `tfrecord` | no | `beam::io::tfrecord::tfrecordio` (TFRecord read and write); implies `io-file` |
| `managed` | no | `beam::io::managed`: Managed I/O (Iceberg, Kafka, BigQuery, JDBC, Delta Lake), cross-language; implies `external` |
| `ml` | no | `beam::ml`: `RunInference`, `ModelHandler`, micro-batching (implied by all `ml-*` features) |
| `ml-candle` | no | Hugging Face Candle transformer and embedding inference (pure Rust, CPU) |
| `ml-candle-cuda` | no | Candle with NVIDIA CUDA; implies `ml-candle` |
| `ml-candle-metal` | no | Candle with Apple Silicon Metal; implies `ml-candle` |
| `ml-onnx` | no | ONNX Runtime inference |
| `ml-onnx-dynamic` | no | ONNX Runtime loaded dynamically at run time (`ort/load-dynamic`); implies `ml-onnx` |
| `ml-onnx-download` | no | ONNX Runtime with downloaded prebuilt binaries (`ort/download-binaries`); implies `ml-onnx` |
| `ml-onnx-cuda` | no | ONNX Runtime with NVIDIA CUDA; implies `ml-onnx` |
| `ml-onnx-tensorrt` | no | ONNX Runtime with NVIDIA TensorRT; implies `ml-onnx` |
| `ml-onnx-coreml` | no | ONNX Runtime with Apple Silicon CoreML; implies `ml-onnx` |
| `ml-remote` | no | Micro-batched remote LLM inference (Vertex AI Gemini) |

Prism is the default runner. Add `dataflow` to run on Dataflow with `--runner=dataflow`, plus the connector features you use. Enable `mimalloc` in pipeline binaries:

```toml
apache-beam = { path = "../beam/sdks/rust/beam", features = ["dataflow", "gcp-gcs", "mimalloc"] }
```

## Documentation

| Document | Contents |
|---|---|
| [Programming guide](docs/programming-guide.md) | Transforms, side inputs, state, timers, SDF, windowing, schemas, resource hints, testing |
| [Machine learning and vectorized execution](docs/accelerated-workloads.md) | `RunInference`, `ModelHandler`, `WorkerModelCache`, Candle, ONNX Runtime, remote LLMs, `BatchElements`, Arrow batches |
| [Examples](examples/README.md) | Runnable example pipelines and their commands |
| [Running pipelines](docs/runners.md) | Prism and Dataflow submission, worker binaries |
| [Worker containers](docs/containers.md) | Base image, staged binaries, pre-baked images, Classic and Flex Templates |
| [ValidatesRunner conformance](docs/validates-runner.md) | Conformance test architecture, registry, and Prism / Dataflow Runner V2 results |
| [SDK parity](docs/sdk-parity.md) | Feature-by-feature comparison against the other Beam SDKs |
| [Metrics and telemetry](docs/metrics.md) | Fn API monitoring protocol and supported metrics |
| [Native I/O connectors](docs/native-connectors.md) | Reading and writing with BigQuery, Bigtable, Kafka, Iceberg, GCS and file formats |
| [Native I/O architecture and providers](docs/rust-native-io-providers.md) | Connector internals, library choices, benchmarks and cross-language `SchemaTransform` providers |
| [Static registration](docs/static-registration.md) | How workers find user code: registered functions in the pipeline graph, closures by a pipeline rebuild |
| [Contributing](docs/contributing.md) | Rules for public API, code style, tests and documentation |
| [Building and testing](docs/build.md) | Gradle tasks, testing, linting, coverage, mutation testing, complexity scorecard |
| [Benchmarks and profiling](benchmarks/README.md) | Local profiles on Prism, harness benchmarks, Dataflow and I/O benchmarks |

The API reference is in the rustdoc: `cargo doc --open -p apache-beam`.

## Where the Rust SDK stands

This table is a summary of [docs/sdk-parity.md](docs/sdk-parity.md). ✅ supported · 🟡 partial · 🔜 planned for Rust · ❌ not supported.

| Area | Rust | Notes |
|---|:--:|---|
| Core transforms (ParDo, GBK, CoGBK, Combine, Flatten, Partition) | ✅ | Includes `Redistribute` and `WithTimestamps`; 🔜 `Deduplicate` |
| Side inputs (singleton, iterable, multimap, map, list) | ✅ | Includes `as_map` and multimap keys |
| Windowing, triggers, allowed lateness | ✅ | Custom `WindowFn` limited to the two standard window encodings |
| State (Value, Bag, Combining, Map, Multimap, Set, OrderedList) and timers | ✅ | Includes `on_window_expiration`, dynamic timer families, and timer `align` / `offset` |
| Splittable DoFn + watermark estimators | ✅ | |
| Schemas, Row coder, logical types | ✅ | `#[derive(BeamRow)]` infers schemas from native types |
| Metrics, worker status, structured logging | ✅ | |
| Portable Fn API harness | ✅ | |
| Prism and Dataflow runners | ✅ | Flink/Spark are not tested; they can work through portability |
| Cross-language: consume *and* provide | ✅ | Ships a bidirectional expansion service |
| I/O: TextIO, FileIO, Parquet, Avro, TFRecord, local FS, GCS | ✅ | Sharded, rolling writes; dynamic destinations; `ReadMatches`; splittable columnar reads |
| I/O in Rust: BigQuery, Bigtable, Kafka, Iceberg | ✅ | BigQuery Storage Read/Write, Bigtable data API, Kafka on librdkafka, Iceberg REST batch read and write ([guide](docs/native-connectors.md)) |
| I/O through cross-language: Pub/Sub | ✅ | Java SchemaTransforms through the auto-started expansion service |
| Managed I/O: Iceberg, JDBC, Delta Lake, Kafka, BigQuery | ✅ | `ManagedRead` and `ManagedWrite` |
| In-graph assertions (`beam::testing::passert`) | ✅ | `testing` feature |
| `TestStream` | ✅ | Runner-executed; supported on Prism |
| `TestPipeline` | ✅ | Options from `BEAM_TEST_PIPELINE_OPTIONS`; checks assertions ran |
| Resource hints (`beam:resources:*`) | ✅ | Pipeline and transform level |
| ML & Hardware Acceleration (Candle, ONNX, Remote LLMs, Arrow) | ✅ | CUDA, Metal, CoreML, Vertex AI Gemini, RunInference ([guide](docs/accelerated-workloads.md)) |
| Lineage reporting | ✅ | `beam::metrics::Lineage` on native connectors |
| Published to crates.io | ❌ | Build from this repo |

## Crate Layout

The SDK is a Cargo workspace with its root at `sdks/rust`:

| Crate | Path | Contents |
| :--- | :--- | :--- |
| `apache-beam` | `beam/` | Facade crate exposing the unified `beam::prelude::*`. |
| `apache-beam-model` | `beam/model/` | Protobuf and gRPC bindings generated from the standard Beam model protos. |
| `apache-beam-core` | `beam/core/` | The pipeline model: `DoFn` and `ProcessContext`, core transforms, coders, windowing, state and timers, schemas, options, and the runner/filesystem registries. |
| `apache-beam-fluent` | `beam/fluent/` | Fluent combinators over the core transforms (`map`, `filter`, `group_by_key`, `co_group_by_key`, the join family, side-input helpers). |
| `apache-beam-derive` | `beam/derive/` | `#[derive(BeamRow)]`, `#[derive(BeamEnum)]`, `#[derive(Outputs)]`, `#[derive(State)]`, `#[derive(Timers)]`, and `#[derive(Register)]` proc-macros. `apache-beam-core` re-exports them. Do not depend on this crate directly. |
| `apache-beam-harness` | `beam/harness/` | Worker harness: Fn API control/data/state/logging dispatch and bundle execution. |
| `apache-beam-io-file` | `beam/io/file/` | Generic file-based sources and sinks (`FileBasedSource`, `WriteFiles`, `FileSink`, `TextIO`, `FileIO`). |
| `apache-beam-gcp-core` | `beam/io/gcp/core/` | Shared Google Cloud Application Default Credentials, async client runtime, gRPC transport and transient-error classification. |
| `apache-beam-io-gcp-googleapis` | `beam/io/gcp/googleapis/` | Generated `prost` message types for the vendored Google Cloud Bigtable and BigQuery Storage protos. |
| `apache-beam-io-gcp` | `beam/io/gcp/` | GCS filesystem, Secret Manager, BigQuery (Storage Read and Storage Write APIs) and Bigtable connectors, and cross-language Pub/Sub. The `gcp-*` features expose it as `beam::io::gcp`. |
| `apache-beam-io-gcp-expansion-service` | `beam/io/gcp/expansion-service/` | `beam-gcp-expansion-service` binary: serves the GCP connectors (BigQuery Storage Read and Write, Bigtable) to other SDKs as SchemaTransforms (also under Managed URNs). |
| `apache-beam-io-arrow` | `beam/io/arrow/` | Beam schema/`Row` ⇄ Arrow `Schema`/`RecordBatch` conversion and the `RowCodec` abstraction shared by columnar I/O. |
| `apache-beam-io-parquet` | `beam/io/parquet/` | `parquetio`: row-group-splittable Parquet reads and sharded Parquet writes on arrow-rs. |
| `apache-beam-io-tfrecord` | `beam/io/tfrecord/` | `tfrecordio`: TFRecord reads and writes. The `tfrecord` feature exposes it as `beam::io::tfrecord`. |
| `apache-beam-io-avro` | `beam/io/avro/` | `avroio`: block-splittable Avro OCF reads, sharded Avro writes and single-record datum codecs on `arrow-avro`. |
| `apache-beam-io-json` | `beam/io/json/` | Beam schema/`Row` ⇄ JSON: Beam schemas from JSON Schemas, a reader that decodes each object straight into a row, and a writer. The `json` feature exposes it as `beam::io::json`. |
| `apache-beam-io-proto` | `beam/io/proto/` | Beam schema/`Row` ⇄ Protocol Buffers: Beam schemas from message descriptors, and rows straight to and from the wire format. The `proto` feature exposes it as `beam::io::proto`. |
| `apache-beam-io-kafka` | `beam/io/kafka/` | The native Kafka connector on librdkafka: read, write and the RAW, UTF-8, JSON, Avro (with a Confluent schema registry) and PROTO formats. The `kafka` feature exposes it as `beam::io::kafka`. For a Kafka feature that it does not have, use Managed Kafka (`apache-beam-io-managed`). |
| `apache-beam-io-kafka-expansion-service` | `beam/io/kafka/expansion-service/` | `beam-kafka-expansion-service` binary: serves the Kafka connector to other SDKs as SchemaTransforms (also under Managed URNs). |
| `apache-beam-io-iceberg` | `beam/io/iceberg/` | Native Apache Iceberg connector (REST catalog, batch snapshot reads, partitioned Parquet writes, snapshot commits). The `iceberg` feature exposes it as `beam::io::iceberg`. |
| `apache-beam-io-iceberg-expansion-service` | `beam/io/iceberg/expansion-service/` | `beam-iceberg-expansion-service` binary: serves the Iceberg read and write connectors to other SDKs as SchemaTransforms (also under Managed URNs). |
| `apache-beam-io-managed` | `beam/io/managed/` | Managed I/O: `ManagedRead` and `ManagedWrite` over Java's `beam:transform:managed:v1`, plus the `Row`-to-config bridge typed connectors use. The `managed` feature exposes it as `beam::io::managed`. |
| `apache-beam-ml` | `beam/ml/` | Machine learning inference framework (`RunInference`, `ModelHandler`, micro-batching, DLQ) and acceleration backends (Candle, ONNX Runtime, Vertex AI remote LLMs). The `ml` feature exposes it as `beam::ml`. |
| `apache-beam-external` | `beam/external/` | Cross-language expansion *client* and automated Java expansion service management. |
| `apache-beam-expansion` | `beam/expansion/` | Cross-language expansion *server*, so other SDKs can call Rust transforms. |
| `apache-beam-runner-prism` | `beam/runners/prism/` | Portable runner backed by the Prism job service. |
| `apache-beam-runner-dataflow` | `beam/runners/dataflow/` | Google Cloud Dataflow runner. |
| `apache-beam-testing` | `beam/testing/` | Pipeline test tooling: in-graph assertions (`passert`), `TestStream` and `TestPipeline`. The `testing` feature exposes it as `beam::testing`. |
| `apache-beam-test-utils` | `beam/test-utils/` | Test doubles such as `InMemoryFileSystem`. Not for publication. |
| `apache-beam-runner-tests` | `beam/runner-tests/` | ValidatesRunner suite that runs against each runner. Not for publication. |
| — | `container/` | The SDK base container image, which holds only `boot`. |
| — | `examples/*` | Example pipelines; see [examples/README.md](examples/README.md). |

### Layering

Dependencies go in one direction only. The diagram shows the normal dependencies from each `Cargo.toml`. It does not show dev-dependencies.

```text
apache-beam-derive (proc-macro, optional) ─┐
apache-beam-model ─────────────────────────┴─> apache-beam-core
apache-beam-core ─> apache-beam-fluent, apache-beam-harness, apache-beam-io-file,
                    apache-beam-gcp-core, apache-beam-io-arrow, apache-beam-io-json,
                    apache-beam-io-proto, apache-beam-external, apache-beam-expansion,
                    apache-beam-ml, apache-beam-testing
apache-beam-gcp-core + io-file (optional) ─> apache-beam-ml
apache-beam-harness                       ─> apache-beam-runner-prism, apache-beam-expansion,
                                             apache-beam-testing (optional, with prism)
apache-beam-external                      ─> apache-beam-io-managed
apache-beam-io-file + io-managed          ─> apache-beam-expansion
apache-beam-io-file + io-arrow            ─> apache-beam-io-parquet, apache-beam-io-avro
apache-beam-io-file                       ─> apache-beam-io-tfrecord
apache-beam-io-json + io-avro + io-proto + gcp-core ─> apache-beam-io-kafka
apache-beam-io-file + io-arrow (opt) + external + gcp-core + googleapis ─> apache-beam-io-gcp
apache-beam-io-file + io-arrow + gcp-core (opt) + io-gcp (opt) ─> apache-beam-io-iceberg
apache-beam-io-file + io-gcp + gcp-core + testing ─> apache-beam-runner-dataflow
all of the above (optional features)      ─> apache-beam (facade) ─> apache-beam-runner-tests
apache-beam (facade) + expansion          ─> apache-beam-io-gcp-expansion-service,
                                             apache-beam-io-kafka-expansion-service,
                                             apache-beam-io-iceberg-expansion-service
```

`apache-beam-core` and `apache-beam-fluent` do not depend on a runner or an I/O implementation. Runners and filesystems register themselves with the registries in `apache-beam-core` through the `inventory` crate. A runner or a filesystem is available when the binary *links* its crate.

Rust drops rlibs that nothing references, so some code must name each crate to keep its registrations. The `apache-beam` facade does this. It re-exports each optional crate that its enabled features add. Its private `link` module holds a `use ... as _;` for each crate that registers through `inventory` (file, GCP, harness, Prism, Dataflow, expansion, ML). Pipeline authors depend only on `beam` and do not write these imports.

## Building and Testing

Run builds through Gradle. Gradle caches incremental builds, and the rest of the Beam repository uses it too:

```bash
./gradlew :sdks:rust:build   # Compile all crates
./gradlew :sdks:rust:test    # Run all tests (one crate: -Ppkg=<crate>)
./gradlew :sdks:rust:check   # rustfmt --check, clippy -D warnings, and benchmark tool tests
./gradlew :sdks:rust:fmt     # Apply formatting
```

[BeamRustPlugin.groovy](../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/BeamRustPlugin.groovy) wires `build` and `check`, [RustLintTasks.groovy](../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/workspace/RustLintTasks.groovy) defines `buildWorkspace`, `fmt`, `fmtCheck` and `clippy`, and [RustTestTasks.groovy](../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/workspace/RustTestTasks.groovy) defines `test`.

For the full task reference, coverage and caching, see [docs/build.md](docs/build.md).

## Contributing

See the [Beam Contribution Guide](https://beam.apache.org/contribute/) and the [Rust SDK rules](docs/contributing.md). Each new file must have the standard Apache 2.0 license header; the repository-wide `./gradlew rat` task checks it. Before you open a PR, run `./gradlew :sdks:rust:check` (formatting and clippy).
