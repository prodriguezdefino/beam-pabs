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

# Rust SDK benchmarks and profiling

This page gives the tasks that measure the performance of the SDK: local profiles on Prism, criterion benchmarks of the harness, and benchmarks on Dataflow. Run them from the repository root. [docs/build.md](../docs/build.md) gives the build and test tasks.

## Tasks

```bash
./gradlew :sdks:rust:wordcountBenchmark        # WordCount benchmark on Dataflow (-Pshards=100|300 [-Pbaseline=<ref>] [-Pruns=3])
./gradlew :sdks:rust:nexmarkPrism              # Launch Nexmark on PrismRunner ([-Psuite=SMOKE] [-Pquery=0] [-Pstreaming])
./gradlew :sdks:rust:nexmarkDataflow           # Launch Nexmark on Dataflow ([-Psuite=DEFAULT] [-Pquery=0] [-Pstreaming])
./gradlew :sdks:rust:nexmarkBenchmark          # Multi-round Nexmark benchmark on Dataflow (-Pquery=0 -PnumEvents=1000000 [-Pstreaming] [-Pbaseline=<ref>])
./gradlew :sdks:rust:watermarkLatencyPrism     # Launch WatermarkLatency on PrismRunner ([-PnumShuffles=3] [-PinputRatePerSec=1000] [-PmaxReadTimeSecs=5])
./gradlew :sdks:rust:watermarkLatencyDataflow  # Launch WatermarkLatency on Dataflow ([-PnumShuffles=3] [-PinputRatePerSec=1000] [-PmaxReadTimeSecs=180])
./gradlew :sdks:rust:watermarkLatencyBenchmark # WatermarkLatency benchmark on Dataflow ([-Psdks=rust|java,rust] [-PnumShuffles=3] [-PrunSeconds=240] [-Pbaseline=<ref>])
./gradlew :sdks:rust:profilePrism              # Profile locally on Prism (-Pexample=wordcount [-Pmode=cpu|memory|both] ...)
./gradlew :sdks:rust:profileCompare            # Compare local Prism profiles against a baseline (-Pbaseline=<ref>)
./gradlew :sdks:rust:harnessBenchmark          # Local criterion benchmark (-Pbench=row_coder [-Ppkg=<crate>] [-PcargoProfile=worker])
./gradlew :sdks:rust:buildIoBenchmarkWorkers   # Build all four Linux I/O benchmark worker binaries over one shared .rlib cache
./gradlew :sdks:rust:kafkaCopyBenchmark        # Local Kafka copy bench on Prism against a broker (-Precords=1000000 -Pruns=3)
./gradlew :sdks:rust:bigQueryBenchmark         # BigQuery benchmark on Dataflow ([-Ppipeline=python|java|rust] [-Pshape=count|per_key|copy] -Preader=...|-Preaders=a,b [-Pwriter=...] [-PnumWorkers=4] [-PmaxNumWorkers=<n>] [-Pruns=1] [-PdryRun])
./gradlew :sdks:rust:bigtableBenchmark         # Bigtable benchmark on Dataflow ([-Ppipeline=python|java|rust] [-Pshape=bt_to_gcs|gcs_to_bt] -Preader=...|-Pwriter=... [-Pruns=1] [-PdryRun])
./gradlew :sdks:rust:kafkaBenchmark            # Kafka benchmark on Dataflow ([-Ppipeline=python|java|rust] [-Pshape=load|copy|produce] [-Pformat=JSON|RAW|BYTES] [-Pruns=1] [-PdryRun])
./gradlew :sdks:rust:icebergBenchmark          # Iceberg benchmark on Dataflow ([-Ppipeline=python|java|rust] [-Pshape=ingest|load|count] [-Preader=...|-Preaders=...] [-Pwriter=...|-Pwriters=...] [-Pruns=1] [-PdryRun])
./gradlew :sdks:rust:setupBenchmarkPythonEnv   # Python virtualenv with a released SDK for Dataflow I/O benchmarks
./gradlew :sdks:rust:benchmarkRereport         # Read the Monitoring series of earlier Dataflow jobs again (-PreportDir=<dir> | -PjobIds=<file>)
```

## Profiling

The `profilePrism` task runs a pipeline on the local Prism runner and records a CPU profile, a memory profile, or both. It runs on the host, so `-Pdocker` does not apply. CPU profiles need `samply` (`cargo install --locked samply`). The task writes the profile, the `time` output and a summary to `build/reports/profile/<binary>-<timestamp>/`.

```bash
./gradlew :sdks:rust:profilePrism -Pexample=wordcount -PextraArgs="--input=... --output=..." -Prows=5000000
```

- `-Pexample=<name>` runs an example. `-Ppkg=<crate> -Pbin=<binary>` runs another binary of the workspace.
- `-Ppkg=<crate> -PcargoExample=<name>` runs a Cargo example of a crate (a file in its `examples` directory), for example a program that profiles one connector.
- `-Ppkg=<crate> -PcargoBench=<name>` runs a Cargo bench of a crate (`harness = false`), for example `-Ppkg=apache-beam-harness -PcargoBench=chain_throughput`. A criterion bench gets `--bench --profile-time 10` and `-PextraArgs`, not the pipeline flags. It runs for a fixed time, so compare its hot frames, not its CPU seconds. For the Kafka copy bench, use `-Ppkg=apache-beam-io-kafka -PcargoBench=copy_throughput`, and `-PextraArgs="--runs=1 --formats=bytes"` for one copy.
- `-Pmode=cpu` records with samply, `memory` runs `/usr/bin/time` (`-l` on macOS, `-v` on Linux), and `both` (the default) does both. With `both`, the pipeline runs two times.
- `-PextraArgs="<pipeline flags>"` passes flags to the pipeline.
- `-Prows=<n>` adds the CPU seconds for each 1M rows to the summary.
- `-PcargoProfile=worker` (the default) builds with the `worker` Cargo profile: fat LTO and one codegen unit, as the binaries that run on a runner. The inlining then matches the fleet. `-PcargoProfile=release` links faster, but its inlining differs, so use it only to find hot functions, not to compare two builds.
- `-PpgoGenerate=<dir>` instruments the `profilePrism` build to write `.profraw` files to `<dir>`, and `-PpgoProfile=<path>` rebuilds with a merged `.profdata` file from `llvm-profdata merge`. Pass only one of the two properties. A PGO build uses `--target <host triple>`, so it has its own target directory and does not rebuild the shared `target/<profile>`. Linux worker builds take only `-PpgoProfile`.

Compare two builds only with profiles from the same session: run them one after the other, three times each. Results from different sessions differ by more than most code changes.

The summary splits the CPU time between the Rust process and Prism. It also gives the CPU share of each stage and the hottest functions of the Rust process. When samply records the CPU time of each thread, each sample counts its CPU time. A thread that waits in a system call, for example in `poll()`, then counts as idle. To open the profile in the Firefox profiler, run `samply load <dir>/profile.json.gz`. Keep `profile.json.syms.json` in the same directory: it holds the function names.

## Benchmarks

[RustBenchmarkTasks.groovy](../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/benchmark/RustBenchmarkTasks.groovy) defines the benchmarks. [RustProfilingTasks.groovy](../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/benchmark/RustProfilingTasks.groovy) defines local profiling. [RustNexmarkTasks.groovy](../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/benchmark/RustNexmarkTasks.groovy) defines the Nexmark tasks. [RustWatermarkLatencyTasks.groovy](../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/benchmark/RustWatermarkLatencyTasks.groovy) defines the WatermarkLatency tasks. [RustIoBenchmarkSupport.groovy](../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/benchmark/io/RustIoBenchmarkSupport.groovy) (with `Rust*Benchmark.groovy`) defines the I/O benchmarks. Each benchmark runs some rounds (`-Pruns`, default 3 for WordCount and Nexmark, 1 for I/O and WatermarkLatency), one after the other. It writes `results.json` and `report.md` to `build/reports/benchmarks/<task>-<timestamp>/`. The report gives each run and the medians. The scripts are in [benchmarks/tools/](tools/).

A benchmark runs the current checkout. With `-Pbaseline=<git ref>`, it also runs that ref from a git worktree at `build/benchmarks/baseline` and gives the change against it. The worktree gets a copy of `.local/`. It stays between runs (about 10 GB with its builds), so the next baseline builds only what changed. To get the disk space back, delete it and run `git worktree prune`. `-PcompareTo=<results.json>` also compares with an earlier result. `-PdryRun` prints the commands and runs nothing.

```bash
# Wordcount on Dataflow, 100 or 300 Wikipedia shards.
./gradlew :sdks:rust:wordcountBenchmark -Pshards=100
./gradlew :sdks:rust:wordcountBenchmark -Pbaseline=origin/master -Pruns=3

# Nexmark on Prism or Dataflow (`benchmarks/nexmark`).
./gradlew :sdks:rust:nexmarkPrism -Psuite=SMOKE -PextraArgs="--num_events=500"
./gradlew :sdks:rust:nexmarkDataflow -Pquery=0 -PextraArgs="--num_events=1000000"
./gradlew :sdks:rust:nexmarkBenchmark -Pquery=0 -PnumEvents=1000000 -Pbaseline=origin/master

# A Rust example or bench on Prism with profilePrism (worker profile, CPU mode).
gcloud storage cp gs://apache-beam-samples/wikipedia_edits/wiki_data-000000000000.json build/bench-input/
./gradlew :sdks:rust:profileCompare -Pinput='build/bench-input/*.json' -Pbaseline=HEAD~1
./gradlew :sdks:rust:profileCompare -Ppkg=apache-beam-harness -PcargoBench=chain_throughput

# Criterion benchmarks of the harness crate, on this machine.
./gradlew :sdks:rust:harnessBenchmark -Pbench=data_plane -PsaveBaseline=before
./gradlew :sdks:rust:harnessBenchmark -Pbench=data_plane -PbaselineName=before
```

- `nexmarkPrism` and `nexmarkDataflow` run the [Nexmark suite](nexmark/README.md) (`-Psuite=DEFAULT|SMOKE|STRESS|FULL_THROTTLE`, `-Pquery=0..16`, `-Pstreaming`, `-PextraArgs`). `nexmarkBenchmark` runs one query across rounds on Dataflow (`-Pquery=0`, `-PnumEvents=1000000`, `-Pstreaming`, `-Pbaseline=<git ref>`) and reports CPU and `events.elements` throughput.
- `watermarkLatencyPrism` and `watermarkLatencyDataflow` run [`apache-beam-watermark-latency`](watermark_latency), a streaming pipeline that chains `GroupByKey` shuffles over 1 s fixed windows. It records the distributions of the processing-time delay between the outputs of two consecutive `GroupByKey` stages (`-PnumShuffles=3`, `-PinputRatePerSec=1000`, `-PnumKeys=1000`). `-PmaxReadTimeSecs` stops the source: `watermarkLatencyPrism` defaults to `5`, while `watermarkLatencyDataflow` has no default and runs until you cancel it. `watermarkLatencyBenchmark` runs Rust or unmodified Java (`sdks/java/testing/watermarks` on Runner v2) and Rust side by side on Dataflow (`-Psdks=java,rust`, `-PrunSeconds=240`, `-Pruns=1`, `-PmaxNumWorkers=<numWorkers>`) and drains each job after the same `JOB_STATE_RUNNING` window.
- `harnessBenchmark` runs the criterion benches in [harness/benches/](../beam/harness/benches/). `-Ppkg=<crate> -Pbench=<name>` runs a bench of another crate: `row_bridge` of `apache-beam-io-arrow`, `typed_codec` of `apache-beam-io-gcp`, `read` of `apache-beam-io-iceberg`, `typed_encode` of `apache-beam-io-kafka`, or `onnx_pool` of `apache-beam-ml`, which runs ONNX inference with 1, 2 and 4 pooled sessions. `process_bundle` runs bundles through a worker and an in-process runner over gRPC. It uses the pipelines and the 16 concurrent callers of Java's `ProcessBundleBenchmark` (`sdks/java/harness/jmh`), plus streaming small-bundle amortization (`1`, `4`, `16`, and `256` interval-windowed elements) and a combined bundle that exercises bag state, event-time timers, and a singleton side input together. Its times are per operation, so 1 / time compares with the ops/s of JMH. `data_plane` measures inbound routing, outbound buffering, outbound backpressure above 80 MB, large `GroupByKey` iterables, small-element chunks and nested rows across an SDK boundary, and the wait one slow bundle causes another on the same stream. `user_state` measures bag, value, multimap, set, and ordered-list user state against an in-process state server, and `side_input` measures reads of singleton and map side inputs. `row_coder` encodes and decodes a `#[derive(BeamRow)]` struct. `logging` measures the per-event cost of the Fn API logging layer. `combine` runs the precombine and merge stages of a registered `CombinePerKey(Sum<i64>)` on 10 hot `String` or `i64` keys. `timers` measures setting and firing event-time timers in a `StatefulDoFn`. `window_into` measures the `WindowInto` handler on fixed, sliding and session windows. `chain_throughput` runs a fused WordCount chain with `WindowInto`, `Result` output, data sink, read loop, and metric cases. `join` runs the direct `InnerJoin` and `LeftJoin` handlers on many small keys and on one hot key, next to a `CoGroupByKey` baseline. `async_rpc` compares a serial `block_on_io` call, an `InFlightWindow` and `MapAsync` at some concurrency levels, against a fake RPC of 0 ms and 10 ms. `state_cache` measures `StateCache` throughput across 1, 4, 8 and 16 threads under uniform hits, hot keys, mixed updates and eviction churn. `destinations` measures `RoutedState` on the static empty-key fast path and with 1, 20 and 1,000 destination keys per bundle, plus `RowTemplate` interpolation on encoded rows. `-Pfilter` selects benchmark ids, and `-PsmokeTest` runs each once. `-PcargoProfile=worker` builds with the fat LTO of the binaries that run on a runner. Compare with other SDKs only in that profile. Reports and baselines are in `target/criterion/`.
- A Dataflow benchmark first builds the worker and the launcher of each variant, so the jobs of a round start together. The report flags a round whose jobs started more than 60 s apart. It takes `-PnumWorkers` (1), `-PmaxNumWorkers` (10), `-PworkerMachineType` (`n2-standard-4`), `-PminCpuPlatform`, `-PextraArgs` and the GCP properties of the `dataflow` task. It finds each job by its name and gives it the labels `benchmark`, `variant`, `round` and `run_id`. `-PprepareOnly` runs only the builds, without jobs.
- The report gives the vCPU·s, the counted elements per vCPU·s, memory, PD and shuffle. It also gives the ProcessElement time of each step, the memory of each container and the pipeline memory of each worker. The other values are peak workers, CPU platform, warnings, and the start and end times. Cloud Monitoring gives the used vCPU·s, the container memory and the counter rate. It can be some minutes late. The script waits up to 6 minutes for it, then marks the missing values. `-PmonitoringWait=<seconds>` changes the wait.
- A memory value has three levels across the workers and the minutes of a job. `typical` and `sustained` are the p50 and p90 of the (worker, minute) points of all workers, so a worker weighs only its minutes. `peak` is the largest point, with its worker (the last 4 characters) and its minute from the job start. A spike minute is a point above 1.5 times the p50 of its worker. A spike on one worker changes only the peak and the spike minutes.
- The pipeline memory of a worker is the sum of its SDK containers (`sdk-*`) at each minute. It is the main memory value of the pipeline. The sum of the container peaks is larger when the containers peak at different minutes. The name of each SDK container gives its SDK, for example `sdk-1-0 (rust)`.
- The report also gives the workers over time (for example `4w 6m → 2w 34m`) and the steady worker count, the mean CPU of each worker and the imbalance (largest mean over smallest mean), the p10, p50 and p90 of the counter rate of each minute, and one sparkline for each container and for the pipeline memory of each worker. `results.json` keeps the compact series of each run in `series`, so a later analysis needs no Monitoring query.
- The right-sized machine is the smallest of `n2-highcpu-4`, `n2-custom-4-8192`, `n2-custom-4-12288`, `n2-standard-4` and `n2-highmem-4` that holds the sustained pipeline memory and the other containers (such as `harness`) of a worker with 20% headroom. The report gives it for jobs on an N2 machine type, with `rightsized_memory_gib`. `machine_to_sustained_memory_ratio` is the memory of the actual machine over the sustained memory of a worker: how many times larger the machine is than what the pipeline holds. See [reporting/rightsize.py](tools/reporting/rightsize.py).
- With `-PkafkaCluster` (or `example.benchmark.kafkaCluster`), `kafkaBenchmark -Pshape=load|copy` and `icebergBenchmark -Pshape=ingest` also read the load of the Managed Kafka cluster over the job window: the CPU of all brokers over the CPU limit (`kafka_cluster_cpu_mean_pct`, `kafka_cluster_cpu_max_pct`) and the bytes in and out (`kafka_cluster_in_mib_s`, `kafka_cluster_out_mib_s`). `series` holds the values of each minute. The report flags a run whose cluster CPU passes 60%, because the cluster can then limit the throughput. See [gcp/kafka_cluster.py](tools/gcp/kafka_cluster.py).
- `benchmarkRereport` runs [rereport.py](tools/rereport.py). `benchmarkRereport -PreportDir=<dir>` reads the `results.json` of a report directory, reads the Monitoring series of each job again and computes the Monitoring values again. It writes `results.json` and `report.md` to `<dir>/rereport/`. The values from the Dataflow API stay. Cloud Monitoring keeps the series for 6 weeks.
- `benchmarkRereport -PjobIds=<file>` does the same for a list of jobs. Each line of the file is `<label>\t<job_id>[\t<host>\t<io>\t<workload>\t<kafka_cluster>]`, with tabs, and `#` starts a comment. With `kafka_cluster`, the record also has the load of that Managed Kafka cluster. The task reads the job, its metrics, its worker logs and its Monitoring series. It writes `index.json` (one record for each job, with the metrics and the series) and `index.md` to `build/reports/benchmarks/rereport-<timestamp>/`. The jobs must be in the region of `gcpRegion`.
- The total vCPU·s includes worker startup and idle autoscaled workers. The used vCPU·s does not. Step wall time (`ExecutionTime_ProcessElement`) counts time spent waiting in `poll()`. Cloud Monitoring reports VM-level CPU and container memory, not CPU for each container. Use `profilePrism` to compare two builds.
- The CPU platform of the workers changes the results by about 20% (for example, Cascade Lake or Ice Lake on `n2`). The report flags a round whose jobs ran on different platforms. It also flags a job that autoscaled beyond its initial workers, and stockout or quota warnings. Do not pin a platform with `-PminCpuPlatform` unless necessary: a pinned platform can stock out.
- To add a Dataflow benchmark of a Rust example, call `registerRustBenchmark` (see `wordcountBenchmark`). For other launchers, give launch commands to `runDataflowBenchmark` (see `nexmarkBenchmark`).
- The I/O benchmarks are `bigQueryBenchmark`, `bigtableBenchmark`, `kafkaBenchmark` and `icebergBenchmark` (see [RustIoBenchmarkSupport.groovy](../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/benchmark/io/RustIoBenchmarkSupport.groovy)). They run one variant for each reader of `-Preaders=a,b` (or `-Preader`). They also run one variant for each writer of `-Pwriters` (or `-Pwriter`). All variants use the pipeline of `-Ppipeline`. `buildIoBenchmarkWorkers` builds all four Linux worker binaries over one shared `.rlib` cache. `-Ppipeline=rust` supports `-Pbaseline=<git ref>`. They run 1 round by default. Every Python, Java and Rust launcher submits its job, prints `JOB_ID=<id>` and exits. Then `gcp/job_wait.py` polls and drains the jobs of all SDKs in the same way. It uses `-PexpectedRows`, `-PdrainAfterSeconds`, or `-PidleAfterLoadSeconds` with a companion producer job. The report (`reporting/io.py`) compares the last variant with the others. It gives processing time, rows per vCPU·s, latency and streaming backlog. See [rust-native-io-providers.md](../docs/rust-native-io-providers.md#4-benchmarks).
- The companion producer of `kafkaBenchmark -Pshape=copy` and `icebergBenchmark` starts with `-PsamplePath`, `-Prate`, `-PloadSeconds` or `-PsharedProducer`. Each benchmark has its own sample key: `example.benchmark.kafkaSamplePath` or `example.benchmark.icebergSamplePath`. `icebergBenchmark` defaults to 100000 records/s for 1800 s and 270 s idle, and needs `example.benchmark.kafkaCluster`. The producer takes `-PproducerExtraArgs`, not `-PextraArgs`. `results.json` holds its job, state and rows. The medians do not include a round whose producer fails. Tasks that run at the same time with the same `-PsharedProducer=<id>` share one producer per round. An example is a Rust and a Java copy of one topic. `-PsharedProducerTasks` (default 2) sets the number of these tasks.
- `profileCompare` takes `-Pexample` (`wordcount`) or the target properties of `profilePrism`. It alternates the order of the variants in each round. `profilePrism` builds before it records, so the profile does not include the build. The report gives the Rust and Prism CPU seconds, the Rust CPU seconds per 1M rows and the hottest frames. `-Pinput` gives the pipeline `--input` and `--output`. `-Prows` sets the rows. The default is the number of lines of the input.

### BigQuery benchmark

`bigQueryBenchmark` has three shapes. `count` and `per_key` only read. `copy` reads and passes each row through a step in the pipeline language. Then it writes the rows to a new table in `-Pdataset` (or `example.benchmark.dataset`). After each `copy` job, the task checks the rows and drops the table.

The readers depend on the pipeline:

- `-Ppipeline=python` (the default): `python`, `java` or `rust`.
- `-Ppipeline=java`: `java-native`, `java-managed` or `rust`.
- `-Ppipeline=rust`: `rust`.

The default reader is `rust`. `-Preaders=java,rust` runs one job for each reader in each round. `copy` also needs `-Pwriter` (or `-Pwriters`). The writers are `java` or `rust` for `-Ppipeline=python`, `java-native`, `java-managed` or `rust` for `-Ppipeline=java`, and `rust` for `-Ppipeline=rust`. The Rust pipeline ([`apache-beam-benchmark-bigquery`](io/bigquery/rust)) runs `count` and `copy` in one Rust SDK harness. Its `count` adds the total to the `e2e/rows` counter, and the script checks `-PexpectedRows` against it. `-ProwRestriction` limits the rows for a smoke run. Every shape runs on fixed workers (`-PnumWorkers=4`) or with autoscaling (`-PnumWorkers=1 -PmaxNumWorkers=10`). See [`RustBigQueryBenchmark.groovy`](../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/benchmark/io/RustBigQueryBenchmark.groovy) for the other properties.

### Iceberg benchmark

`icebergBenchmark` has three shapes on a BigLake REST Iceberg table. `ingest` streams from a Kafka topic to Iceberg and checks the committed table rows against the Kafka offsets (dropping the table unless `-PkeepTable` is set). `load` (`-Ppipeline=rust` only) copies a BigQuery table into Iceberg in batch. `count` reads an Iceberg table in batch and counts its rows.

The readers (`count`) and writers (`ingest`; `load` on Rust only) depend on the pipeline:

- `-Ppipeline=python` (the default): `java` (Managed Kafka/Iceberg) or `rust` (`rust:kafka_read:v1`, `rust:iceberg_read:v1`, and `rust:iceberg_write:v1` served from `icebergBenchmarkExpansionServiceDataflowImage`).
- `-Ppipeline=java`: `java-native` (`KafkaIO` and `IcebergIO`), `java-managed` (Managed Kafka and Managed Iceberg), or `rust` (`rust:*` providers; pass `-Pexperiments=data_buffer_size_limit=10000000` when a Java step sits between Rust steps).
- `-Ppipeline=rust`: `rust` (`apache-beam-benchmark-iceberg` in one Rust SDK harness).

See [`RustIcebergBenchmark.groovy`](../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/benchmark/io/RustIcebergBenchmark.groovy) for the other properties.

## Fairness rules

Follow these rules when you run or report a comparison between variants. Each variant uses the default or recommended settings of its SDK for the connector. The report prints variant settings side by side and flags mismatches within a round.

- **Equal row shape.** Compare variants that read and emit the same row shape. Examples are flattened Bigtable rows (`-Pflatten=true`) and BigQuery Beam rows (`-PnativeOutput=row`; Java defaults to `-PnativeFormat=avro` because Java `BigQueryStorageArrowReader` leaks off-heap direct memory per batch and round-trips through Avro `GenericRecord`).
- **Equal element count at each SDK crossing.** Pass the same number of elements across each SDK boundary. Check that each variant sends the same element count over the Fn API data plane.
- **Equal worker and scaling settings in one round.** Use the same machine type, worker count and scaling mode for all variants in one round.
- **One vCPU denominator per table.** Use either total vCPU·s or used vCPU·s for all rows of a table. Do not mix the two.
- **Note each service-capped row.** Mark each row where a quota, cluster or backend limit caps the job instead of worker CPU.
