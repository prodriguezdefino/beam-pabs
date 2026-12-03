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

# Running Rust Pipelines

This page tells you how to submit Rust pipelines to each supported runner. For the pipelines, see the [examples catalogue](../examples/README.md).

You select a runner at two levels. The two levels must agree:

- **Link time**: enable the runner as a feature of the `apache-beam` dependency (`apache-beam = { ..., features = ["prism", "dataflow"] }`). Runners register themselves, so only linked runners are available. A runner feature also links the worker harness.
- **Run time**: `--runner=prism` / `--runner=dataflow` selects one of the linked runners. The names are not case sensitive, and `PrismRunner` and `DataflowRunner` also work. The default is `prism`.

## Portable Prism Runner

Prism is the local portable runner and needs no cloud resources. It is the default target for development and for the ValidatesRunner suite:

```bash
./gradlew :sdks:rust:prism -Pexample=wordcount
```

## Google Cloud Dataflow

Dataflow workers run in a container, so each launch must name the worker image. By default, the build compiles and stages the Linux worker binary of the pipeline. To put the binary in the image instead, use `:sdks:rust:prebakedImage`.

```bash
./gradlew :sdks:rust:dataflow \
  -Pexample=gaming \
  -PgcpProject=<your-gcp-project> \
  -PgcpTempLocation=gs://<your-bucket>/temp \
  -PsdkContainerImage=<registry>/beam_rust_sdk:<sdk version> \
  -PextraArgs="--output=gs://<your-bucket>/gaming"
```

`gcpProject` falls back to `gcloud config get-value project`. `gcpRegion` defaults to `us-central1`.

You can also keep settings in a local `sdks/rust/.local/sdk.properties` file. Do not commit it:

```properties
gcpProject=my-gcp-project
gcpRegion=us-central1
gcpTempLocation=gs://my-bucket/temp
sdkContainerImage=us-central1-docker.pkg.dev/my-gcp-project/beam/beam_rust_sdk:<sdk version>
workerMachineType=e2-standard-4
example.wordcount.workerMachineType=e2-standard-4
```

For each setting, the task uses the first value that it finds, in this order:

1. `-P<name>`.
2. `example.<example>.<name>` in the file.
3. `<name>` in the file.
4. An environment variable, for example `GCP_PROJECT`, `GCP_TEMP_LOCATION` or `SDK_CONTAINER_IMAGE`.

The task passes these settings to the pipeline as flags:

| Property | Pipeline flag |
|---|---|
| `gcpProject`, `gcpRegion`, `gcpTempLocation` | `--project`, `--region`, `--temp_location` |
| `sdkContainerImage` | `--sdk_container_image` |
| `sdkHarnessContainerImageOverrides` | `--sdk_harness_container_image_overrides` |
| `workerBinary` | `--worker_binary` (see below) |
| `numWorkers`, `maxNumWorkers` | `--num_workers`, `--max_num_workers` |
| `workerMachineType`, `diskSizeGb` | `--worker_machine_type`, `--disk_size_gb` |
| `workerDiskType` | `--disk_type` |
| `usePublicIps` | `--no_use_public_ips` when the value is `false` |
| `network`, `subnetwork`, `serviceAccountEmail` (`serviceAccount`) | `--network`, `--subnetwork`, `--service_account_email` |
| `experiments`, `dataflowServiceOptions` | `--experiments`, `--dataflow_service_options` |
| `autoscalingAlgorithm` | `--autoscaling_algorithm` (`NONE` or `THROUGHPUT_BASED`) |
| `input`, `output` | `--input`, `--output` (`output` defaults to `<gcpTempLocation>/output/<example>-<ts>/out` unless `none`) |
| `exampleFeatures`, `cargoProfile` | Cargo features (`--features`) and profile (`worker` by default) of the example |
| `extraArgs`, `extraArgsFile` | Added to the pipeline arguments as they are (file holds one flag per line) |

The task also maps `numberOfWorkerHarnessThreads`, but the Rust SDK does not declare that flag, so it drops it with a warning.

```bash
./gradlew :sdks:rust:dataflow \
  -Pexample=wordcount \
  -PnumWorkers=3 \
  -PmaxNumWorkers=10 \
  -PextraArgs="--input=gs://my-bucket/input.txt --output=gs://my-bucket/output.txt"
```

### Building Linux worker binaries

A Rust pipeline is a compiled binary, so the worker needs a Linux build of it. These commands cross-compile binaries for container execution (Docker or Dataflow):

```bash
# Build worker binary for wordcount (linux/amd64 by default)
./gradlew :sdks:rust:buildWorker -Pexample=wordcount

# Build worker binary for any example and target architecture
./gradlew :sdks:rust:buildWorker -Pexample=join -PexampleArch=amd64
```

`-PworkerBinary=<path>` stages a binary that you built elsewhere. `-PworkerBinary=none` stages no binary. Use it for an image that contains the binary. You can scope this setting to one example in `sdks/rust/.local/sdk.properties` (`example.<name>.workerBinary`), as with other settings.

## Controlling a running job

`p.run()` waits until the job ends. On Dataflow, `--async_job` makes it return after the submission, with the first job state. To control a job while it runs, call `p.submit()` (or `beam::runners::submit`). It returns a `JobHandle` when the runner accepts the job:

```rust
let job = p.submit().await?;
let live = job.metrics().await?; // the values change while the job runs
let result = job.wait_until_finish(Some(Duration::from_secs(600))).await?;
if !result.state.is_terminal() {
    job.cancel().await?;
}
```

| Operation | Prism | Dataflow |
|---|---|---|
| `state`, `metrics`, `cancel` | job service | `jobs.get`, `jobs.getMetrics`, `jobs.update` |
| `drain` | `RunnerError::Unsupported` | streaming jobs only |
| `wait_until_finish(timeout)` | message stream | polls the job state |

- A failed job gives an error. A cancelled or drained job gives its state.
- At the timeout, `wait_until_finish` gives the current state and leaves the job running.
- On Prism, the Prism process and the LOOPBACK workers stay alive until the handle drops.
- Other runners run the job to the end in `submit` and return a handle to the finished job.

## Other portable runners

Flink and Spark use the same portable Fn API as Prism, so a Rust pipeline should run on them without changes. CI does not test this. Treat these runners as untested, not supported.
