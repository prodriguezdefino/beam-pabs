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

# SDK Feature Parity

This page compares the Rust SDK with the other Beam SDKs.

**Legend:** ✅ supported (native or `✅ xlang`) · 🟡 partial · 🔜 planned for Rust · ❌ not supported

> [!NOTE]
> Each cell comes from the source code in this repository, not from documentation. If the source does not show a capability, the cell is "?".

---

## Core model

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| Batch execution | ✅ | ✅ | ✅ | ✅ | ✅ |
| Streaming execution | ✅ | ✅ | ✅ | 🟡 | ✅ |
| ParDo / DoFn | ✅ | ✅ | ✅ | ✅ | ✅ |
| GroupByKey | ✅ | ✅ | ✅ | ✅ | ✅ |
| CoGroupByKey | ✅ | ✅ | ✅ | ✅ | ✅ |
| Combine (global + per-key) | ✅ | ✅ | ✅ | ✅ | ✅ |
| Reshuffle (random keys, fixed number of key buckets) | ✅ | ✅ | 🟡 (no buckets) | ❌ | ✅ |
| Redistribute (arbitrarily, by key) | ✅ | ❌ | ❌ | ❌ | ✅ |
| WithTimestamps (standalone transform) | ✅ | ❌ | ❌ | ✅ | ✅ |
| Allowed timestamp skew (check of output timestamps) | ✅ | ❌ | ❌ | ❌ | ✅ |
| Flatten / Partition | ✅ | ✅ | ✅ | ✅ | ✅ |
| Flatten of an empty list (gives an empty collection) | ✅ | ✅ | ❌ | ✅ | ✅ |
| Distinct | ✅ | ✅ | ✅ | ❌ | ✅ |
| Keys / Values / Latest / Reify | ✅ | ✅ | 🟡 | ❌ | 🔜 |
| Deduplicate (in a time interval) | ✅ | ✅ | ❌ | ❌ | 🔜 |
| GroupIntoBatches (size, byte size, buffering time, sharded keys) | ✅ | 🟡 (no bytes) | ✅ | ❌ | ✅ |
| Set operations (union / intersect / except, distinct and all) | ✅ | ❌ | ❌ | ❌ | ✅ |
| Composite transforms | ✅ | ✅ | ✅ | ✅ | ✅ |
| Hierarchical transform names (composite scopes, duplicate sibling names rejected) | ✅ | ✅ | ✅ (Scope) | ✅ | ✅ |
| Side inputs (singleton / iterable / multimap) | ✅ | ✅ | ✅ | 🟡 | ✅ |
| List side input with index access | ✅ | ✅ | ✅ | ❌ | ✅ |
| Singleton side input with a default value | ✅ | ✅ | ❌ | ✅ | ✅ |
| Map side input that rejects duplicate keys (`as_map`) | ✅ | ✅ | ❌ | ❌ | ✅ |
| Multimap keys side input (`MultimapKeysSideInput`) | ✅ | ❌ | ❌ | ❌ | ✅ |
| Per-key element order (`PerKeyOrdering` tests) | ✅ | ? | ? | ? | ❌ |
| Display data | ✅ | ✅ | 🟡 | ❌ | ✅ |

Notes:
- **State-backed iterables (`BeamIterable`)**: Java (`StateBackedIterable`) and Python (`_StateBackedIterable`) allow multiple passes over a `GroupByKey` iterable. Java `CoGbkResult` reiterates that stream for large keys, while Python `CoGroupByKey` collects each tag into a `list`. Rust `BeamIterable<T>` consumes `self` in `IntoIterator` for one pass, so it yields owned values without hidden re-reads. Call `into_vec()` to iterate more than once. `CoGroupByKey` and the shuffled joins (`InnerJoin`, `LeftJoin`, `RightJoin`, `FullOuterJoin`) reopen state-backed streams internally for large keys.
- **Combine**: Java, Python and Rust also split skewed keys across intermediate shards (`withHotKeyFanout` / `withFanout`, `with_hot_key_fanout` / `with_fanout`).
- **Distinct**: Java and Rust also keep one element per representative value (`Distinct.withRepresentativeValueFn`, `DistinctBy`). Python `Distinct` and Go `filter.Distinct` compare whole elements.
- **Redistribute and WithTimestamps**: Rust has `RedistributeArbitrarily` and `RedistributeByKey`, each with `with_allow_duplicates`. `RedistributeArbitrarily` has no option for the number of key buckets: use `Reshuffle::with_num_buckets`. `RedistributeByKey` shuffles in the global window; Java shuffles in the windows of the input. Rust has `WithTimestamps` with `with_allowed_timestamp_skew`, and also sets event time in a `ParDo` with `ctx.output(v).at(ts).emit()`. TypeScript has `assignTimestamps`.
- **Allowed timestamp skew**: Java and Rust reject an output timestamp or timer hold earlier than the timestamp of the input or timer minus the allowed skew of the function (`getAllowedTimestampSkew`, `allowed_timestamp_skew`). The other SDKs do not check output timestamps.
- **Flatten of an empty list**: the caller names the pipeline: Java `PCollectionList.empty(p)`, Python `pipeline=`, TypeScript `root`, Rust `PCollectionList::empty(pipeline)`. Go fails at construction. Rust expands an empty flatten to an empty `Create`, so the runner gets no Flatten without inputs.
- **Keys / Values / Latest / Reify**: Go has `DropValue` and `DropKey`, but no `Latest` or `Reify`. In Rust, use `map` or `par_do_fn`.
- **Deduplicate**: Java and Python `Deduplicate` drop a repeated element during a processing-time or event-time duration. `Distinct` keeps one element per window.
- **`as_map`**: Java `View.asMap`, Python `AsDict` and Rust `as_map` fail on a duplicate key. Java and Rust fail when a read finds a second value for the key. Rust has no `inMemory` form. For a key coder that is not deterministic, Java compares structural values; Rust looks up keys by their encoding.
- **List side input**: a function gets elements by index. Java `View.asList`, Python `AsList`, Go a `[]T` parameter. Rust `apply("AsList", AsList::new()).as_list()`, as Java `withRandomAccess`: elements keyed by position in a multimap, so a read by index does not load the window. The order of elements across bundles is not defined, as in Java.
- **Singleton default**: an empty singleton side input gives a default value (Java `withDefaultValue`, Python `default_value`, TypeScript `defaultValue`, Rust `with_default`). Go fails when the side input does not have exactly one value.
- **Multimap keys side input**: a function reads only the keys of a multimap side input. The Java and Rust harnesses read them with the `MultimapKeysSideInput` state key (Rust `keys` and `entries` on `SideMap` and `SideDict`).
- **Per-key element order**: Java `PerKeyOrderingTest` checks that a runner keeps the order of the elements of a key between steps. The other SDKs have no such test.
- **Set operations**: Java `Sets` and Rust `Sets` (`union_distinct`, `intersect_all`, `except_distinct`, ...). Rust takes two collections; combine more by chaining.
- **Hierarchical transform names**: the children of a composite get the name of the composite as a prefix (`Outer/Inner/Leaf`). All SDKs name a transform at the call site: Java `apply(name, t)`, Python `"Label" >> t`, Go `Scope`, TypeScript `withName(name, t)` and Rust `apply(name, t)`. Two siblings with the same full name fail `Pipeline::validate`; Java warns by default, Python and TypeScript raise an error.

## Combiners

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| Sum / Min / Max / Mean / Count | ✅ | ✅ | ✅ | ✅ | ✅ |
| Top (largest / smallest / custom order) | ✅ | ✅ | ✅ | ❌ | ✅ |
| Sample (uniform fixed size, any) | ✅ | ✅ | ❌ | ❌ | ✅ |
| Composed combine (several combiners in one pass) | ✅ | ✅ | ❌ | ✅ | ✅ |
| Combine function with side inputs | ✅ | ✅ | ❌ | ❌ | ✅ |
| ApproximateUnique | ✅ | ✅ | ❌ | ❌ | ✅ |
| ApproximateQuantiles | ✅ | ✅ | ✅ | ❌ | ✅ |
| HLL++ sketches (BigQuery `HLL_COUNT` compatible) | ✅ ext | ❌ | ❌ | ❌ | 🔜 |
| Other sketches (t-digest, count-min, HLL+) | ✅ ext | ❌ | ❌ | ❌ | ❌ |

Notes:
- **Java** keeps the sketch combiners in extension modules (`extensions/zetasketch`, `extensions/sketching`), because they depend on sketch libraries. The other combiners are in the core SDK in all SDKs.
- **Composed combine**: Java `CombineFns.compose`, Python `TupleCombineFn`, TypeScript `groupBy(..).combining(..)`. Rust `Compose` takes 2 to 6 parts and nests for more; each part reads its value from the element with `on`.
- **Combine function with side inputs**: Java `CombineFnWithContext`, Python extra arguments to `CombinePerKey` / `CombineGlobally`. Rust `CombineFnWithContext` with `.with_side_inputs(views)`; the runner does not lift this combine. Go rejects side inputs on a combine.
- **Quantiles**: Java, Python and Rust use the deterministic Munro-Paterson algorithm, with the same buffer sizes, so they give the same quantiles. Go uses randomized compactors.
- **ApproximateUnique**: Java, Python and Rust keep the largest distinct hashes. Each SDK uses its own hash function, so their estimates differ.
- **HLL++ in Rust**: the plan is a cross-language wrapper of the Java `HllCount`, or a separate crate that reads and writes ZetaSketch sketches.

## Windowing

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| Fixed / Sliding / Sessions / Global | ✅ | ✅ | ✅ | ✅ | ✅ |
| Custom user-defined `WindowFn` | ✅ | ✅ | ❌ | ✅ | 🟡 |
| Custom window types (window encodings other than global and interval) | ✅ | ✅ | ❌ | ✅ | ❌ |
| Triggers | ✅ | ✅ | ✅ | ❌ | ✅ |
| Change the trigger and keep the windows (`Window.configure`) | ✅ | 🟡 | 🟡 | ❌ | ✅ |
| Accumulation modes | ✅ | ✅ | ✅ | ❌ | ✅ |
| Allowed lateness | ✅ | ✅ | ✅ | ❌ | ✅ |

Notes:
- **Go** has no user-extensible `WindowFn`. `window.Fn` is a closed struct over the four built-in kinds.
- **TypeScript** hardcodes the default trigger, `DISCARDING`, and zero lateness.
- **Finishing triggers**: Java and Rust reject a `GroupByKey` input whose root trigger can finish before the window expires. Python also rejects it, unless `--allow_unsafe_triggers` is set. Java and Rust have no opt-out. Python accepts `AfterAll` and `AfterAny` with subtriggers that never finish. Java and Rust follow the Runner API, where both always finish.
- **Change the trigger**: Java `Window.configure()` and Rust `WindowInto::configure()` change the trigger, lateness or accumulation mode and keep the windows. Python and Go `WindowInto` need a window function and assign windows again.
- **Rust** has a public `WindowFn` trait for any assignment logic, for example fiscal calendars or business shifts. Each window must be an `IntervalWindow` or a `GlobalWindow`, and the function must not merge. Rust does not support other window types, for example 2D spatial windows or windows with custom metadata. There are three causes:
  - `BoundedWindow` is an enum of Global/Interval.
  - The Fn API harness decodes only the standard window coder URNs.
  - Portable runners have no general callback protocol to merge non-standard windows.
- **Rust** `Instant::MIN`, `Instant::MAX` and `Instant::END_OF_GLOBAL_WINDOW` have the values of `BeamConstants` in the Runner API, the same values as the other SDKs.

## State and timers

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| ValueState / BagState | ✅ | ✅ | ✅ | ❌ | ✅ |
| MapState | ✅ | ❌ | ✅ | ❌ | ✅ |
| MultimapState | ✅ | ❌ | ❌ | ❌ | ✅ |
| SetState | ✅ | ✅ | ✅ | ❌ | ✅ |
| Write if absent (`putIfAbsent`, `addIfAbsent`) | ✅ | ❌ | ❌ | ❌ | ✅ |
| CombiningState | ✅ | ✅ | ✅ | ❌ | ✅ |
| OrderedListState | ✅ | ✅ | ✅ | ❌ | ✅ |
| Event-time timers | ✅ | ✅ | ✅ | ❌ | ✅ |
| Processing-time timers | ✅ | ✅ | ✅ | ❌ | ✅ |
| Timer families (dynamic tags) | ✅ | ✅ | ✅ | ❌ | ✅ |
| Timer `align` / `offset` | ✅ | ❌ | ❌ | ❌ | ✅ |
| Timer with no output timestamp (no watermark hold) | ✅ | ❌ | ✅ | ❌ | ✅ |
| OnWindowExpiration | ✅ | ❌ | ❌ | ❌ | ✅ |

Notes:
- **Python** has `BagStateSpec`, `SetStateSpec`, `ReadModifyWriteStateSpec`, `CombiningValueStateSpec` and `OrderedListStateSpec`, but no `MapState`.
- **TypeScript** has no state or timer support.
- **Timer `align` / `offset`**: Java `Timer.align(period).offset(d).setRelative()` and Rust `ctx.timer(t).with_align(period).after(d)` snap the relative target time to a period boundary, clamping event-time targets to window expiration.
- **Write if absent**: Java `MapState.putIfAbsent`, `computeIfAbsent` and `SetState.addIfAbsent` write a value only if the key is absent. On the Fn API, Java and Rust both read first because the State API has no conditional-write RPC. Rust `put_if_absent`, `compute_if_absent` and `insert_if_absent` return the value before the call (`insert_if_absent`: whether it inserted).
- **Timer with no output timestamp**: the timer does not hold the output watermark, and emitting from `on_timer` with the default timestamp fails. Java `withNoOutputTimestamp`, Go `WithNoOutputTimestamp`, Rust `ctx.timer(t).without_hold()`.
- **OnWindowExpiration**: Java and Rust declare an event-time timer family and name it in `ParDoPayload.on_window_expiration_timer_family_spec`. The runner fires it once per key and window. Java marks the method with `@OnWindowExpiration`; Rust sets `const ON_WINDOW_EXPIRATION: bool = true` and implements `on_window_expiration`.
- **MultimapState**: Java and Rust use `MultimapStateSpec` and the multimap state keys of the Fn API. In Rust, `entries` skips keys that have no values. On Dataflow streaming, Streaming Engine returns no values for a key that earlier bundles only appended to, for Java and Rust alike (see [validates-runner.md](validates-runner.md)).
- **`CombiningState`**: every SDK declares a `CombiningStateSpec` with the accumulator coder and the bag protocol, and combines in the SDK harness. Java and Rust keep one accumulator: an add reads it, adds the input and writes it back. Python sometimes appends a one-input accumulator instead and merges on read. Go keeps the accumulator as a value. Rust builds the `CombineFn` with `Default`, because a `#[derive(State)]` cell has no instance; Java, Python and Go take a `CombineFn` instance in the spec.
- **Dynamic `Row` state**: Java needs a `RowCoder` with an explicit schema in the state spec, and fails at construction without it. Rust needs the schema from `StatefulDoFn::state_row_schemas` and fails at `validate` without it. Rust also rejects a write of a `Row` with another schema at run time.
- **Lazy state paging and prefetch**: Java and Rust stream multi-page bag, map, multimap, and set cells page by page (`iter`, `keys_iter`, `get_iter` in Rust) and support background prefetching (`readLater` in Java; `read_later`, `keys_read_later`, `contains_read_later` in Rust).

## Splittable DoFn

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| Splittable DoFn | ✅ | ✅ | ✅ | ❌ | ✅ |
| Watermark estimators | ✅ | ✅ | ✅ | ❌ | ✅ |
| Dynamic splitting / restriction truncation on drain / bundle finalization | ✅ | ✅ | ✅ | ❌ | ✅ |

Notes:
- **Dynamic splitting in Rust** has three forms:
  - channel splits at element boundaries of the data stream
  - self-checkpoints through `ProcessContinuation::resume()`
  - runner-initiated splits of active restrictions. The harness evaluates a `ProcessBundleSplitRequest` against the live `RestrictionTracker`. It returns `primary_roots`, `residual_roots` and channel splits.

  The SDF types are in `beam::transforms::sdf`.
- **Restriction truncation on drain in Rust**: the harness implements `beam:transform:sdf_truncate_sized_restrictions:v1` (`SplittableDoFn::truncate_restriction`), including multi-window split handling and metric attribution to the downstream SDF transform (`sdf_truncate_on_drain` in `ValidatesRunner` on Dataflow streaming).
- **Bundle finalization in Rust**: a `DoFn`, `StatefulDoFn` or `SplittableDoFn` declares it in its output type (`type Out = WithFinalizer<O>`). Only then does it have `ctx.finalizer(..).register()`, so a missing declaration is a compile error. Java and Python check at run time. Each callback has an expiry, 10 minutes by default, as Java's `BundleFinalizer.afterBundleCommit(expiry, ..)`. The harness gives the finalizer to the stages of an expanded splittable ParDo. It sets `requires_finalization` in `ProcessBundleResponse`, runs the callbacks on `FinalizeBundleRequest` and drops expired callbacks.

## Schemas and types

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| Beam Schemas / Row coder | ✅ | ✅ | ✅ | ✅ | ✅ |
| Schema inference from native types | ✅ | ✅ | ✅ | 🟡 | ✅ |
| Logical types | ✅ | ✅ | ✅ | ✅ | ✅ |
| Beam SQL | ✅ native | ✅ xlang | ✅ xlang | ✅ xlang | 🔜 |
| DataFrame / relational API | ✅ xlang | ✅ | ✅ xlang | ❌ | ❌ |
| Tuple coders (3+ values) | ❌ | ✅ | ❌ | ❌ | ✅ |
| Nullable elements across stages (`beam:coder:nullable:v1`) | ✅ | ✅ | ✅ | ✅ | ✅ |
| Schema field access, `Select` and `Convert` in DoFn parameters | ✅ | 🟡 | ❌ | ❌ | 🔜 |

Java DoFns read selected schema fields (`@FieldAccess`) and convert rows to types (`Convert`). Python has the `Select` transform only.

Rust infers schemas through `#[derive(BeamRow)]`, including generic structs whose type parameters satisfy `BeamField` and `DefaultCoder`. `ToRows` and `FromRows` convert between `PCollection<T>` and `PCollection<Row>`, matching fields by Beam name when schemas differ. User state cells (`ValueState<Row>`, `BagState<Row>`, `MapState`, `MultimapState`, `OrderedListState`, `CombiningState`) support dynamic `Row` values without extra state attributes. Beam SQL is native only in Java. All other SDKs use it through cross-language.

Rust encodes `Option<T>` as `beam:coder:nullable:v1`. Inside it, a runner can wrap a component that it does not know (for example a `Row`) in `beam:coder:length_prefix:v1`. The harness removes that length on input and writes it on output.

Tuples:
- **Java, Go and TypeScript** have only `KV`. They use `Row` for records.
- **Python** registers a tuple of 3 or more values as `beam:coder:tuple:v1`. This URN is not a standard coder, so runners and other SDKs see a length-prefixed blob.
- **Rust** registers `(A, B, C)` as `KV<A, KV<B, C>>` (`beam:coder:kv:v1`), for arities 3 to 6. Runners know the coder and add no length prefix. The bytes are the same as the Python tuple bytes, but Python decodes them as `(A, (B, C))`. Across languages, use `Row` for records.

Decimals:
- Beam has no standard decimal coder. **Java** `BigDecimalCoder` and **Python** `DecimalCoder` write a varint scale and then the two's-complement unscaled value, but neither has a portable URN.
- **Rust** registers `Decimal` as `beam:coder:bytes:v1`. The bytes payload is the whole-stream `BigDecimalCoder` encoding, so runners add no length prefix. In rows, all SDKs use the `beam:logical_type:decimal:v1` logical type.

## Portability and deployment

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| Portable Fn API harness | ✅ | ✅ | ✅ | ✅ | ✅ |
| Prism runner | ✅ | ✅ | ✅ | ✅ | ✅ |
| Dataflow runner | ✅ | ✅ | ✅ | ❌ | ✅ |
| Flink / Spark runners | ✅ | ✅ | ✅ | 🟡 | 🟡 untested |
| Live job handle (state, metrics, drain, cancel, wait with timeout) | ✅ | ✅ | 🟡 | 🟡 | ✅ Prism, Dataflow |
| **Consume** cross-language transforms | ✅ | ✅ | ✅ | ✅ | ✅ |
| **Provide** transforms to other SDKs | ✅ | ✅ | ❌ | ❌ | ✅ |
| Automated Java expansion service download | ❌ | ✅ | ✅ | ✅ | ✅ |
| Custom containers | ✅ | ✅ | ✅ | ✅ | ✅ |
| Dataflow Flex Templates | ✅ | ✅ | ? | ❌ | 🟡 experimental |
| Resource hints, per-transform | ✅ | ✅ | ❌ | ❌ | ✅ |
| Resource hints, pipeline-level | ✅ | ✅ | ✅ | ❌ | ✅ |
| Managed I/O | ✅ | ✅ | ❌ | ❌ | ✅ xlang |
| Lineage reporting | ✅ | ✅ | ❌ | ❌ | ✅ |
| Worker runs user code without rebuilding the pipeline | ✅ | ✅ | ✅ | ✅ | 🟡 |

Notes:
- **Flink / Spark runners**: `apache-beam-runner-portable` submits pipelines to a portable JobService endpoint. Live Flink and Spark clusters remain untested.
- **Coder versions**: no Beam SDK implements `beam:coder:windowed_value:v2` or `beam:coder:timer:v2`. The Rust harness decodes `beam:coder:windowed_value:v1` (with `beam:protocol:element_metadata:v1`) and `beam:coder:timer:v1`, and rejects `v2` coders at bundle setup.
- **Worker without rebuilding the pipeline**: Java and Python serialize DoFns into the pipeline proto. Go looks up functions that the user registers by name. Rust uses both paths. A `DoFn`, `StatefulDoFn`, `SplittableDoFn` or `CombineFn` type with `#[derive(Register)]` travels in the pipeline graph as an id and its serialized fields. `Create` carries its elements. The SDK cannot serialize closures and the generic SDK transforms. While a pipeline has any of them, the worker rebuilds it. [static-registration.md](static-registration.md) describes both paths.
- **Providing** transforms means that the SDK ships an expansion service, so other SDKs can call its transforms. Go and TypeScript have only the generated gRPC stubs, not a server implementation. Rust ships `apache-beam-expansion` and the `beam-expansion-service`, `beam-gcp-expansion-service`, `beam-kafka-expansion-service`, and `beam-iceberg-expansion-service` binaries.
- **Consuming** cross-language transforms: the `beam:transforms:xlang:test:*` cases of `ValidateRunnerXlangTest.java` run as Rust pipelines on Prism. They run against the Java test expansion service (`validatesCrossLanguageRunnerJavaServicePrism`). They also run against the Python test expansion service (`validatesCrossLanguageRunnerPythonServicePrism`, which also runs `python_bs4`). See [validates-runner.md](validates-runner.md#cross-language-suites).
- Java does not download its *own* expansion service, because the downloaded service is the Java expansion service.
- For all SDKs, Flex Template support is mostly tooling outside this repository, so the source does not show the Go value. Rust also supports Classic Templates through `--template_location` ([containers.md](containers.md#classic-templates)).
- **Lineage reporting**: `beam::metrics::Lineage` (`Lineage::sources()`, `Lineage::sinks()`) records source and sink identifiers as string-set metrics (`lineage:sources`, `lineage:sinks`). The BigQuery, Bigtable, Kafka and Iceberg connectors report them.
- **Managed I/O** has the same model as Python. `beam::io::managed::{ManagedRead, ManagedWrite}` expand Java's `beam:transform:managed:v1` with the connector config as YAML. The public connectors are Iceberg, Kafka, BigQuery, Postgres, MySQL, SQL Server and Delta Lake. Their constants are in `beam::io::managed`, for example `managed::ICEBERG`. Java also exposes `ICEBERG_CDC`, `DELTA_LAKE_CDC` and `ICEBERG_ADD_FILES`, and Python exposes `ICEBERG_CDC`, `DELTA_CDC` and `ICEBERG_ADD_FILES`. In the other direction, the Rust GCP, Kafka and Iceberg expansion services also serve Managed I/O URNs (`bigquery_storage_read`, `bigquery_write`, `kafka_read`, `kafka_write`, `iceberg_read`, `iceberg_write`) to other SDKs.
- **Resource hints**: Rust supports pipeline-level and per-transform hints (`beam:resources:min_ram_bytes:v1`, `beam:resources:cpu_count:v1`, `beam:resources:accelerator:v1`, `beam:resources:max_active_bundles_per_worker:v1`, and custom hints). Set them on `Pipeline` or with `--resource_hints`, or per transform with `.with_resource_hints(...)` / `Pipeline::enter_resource_hints_scope()`. Dataflow uses them to provision worker pools per stage.

## Testing and observability

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| User metrics (counters, distributions, gauges, string sets, bounded tries, histograms) | ✅ | ✅ | 🟡 | 🟡 | ✅ |
| Post-run metrics query API | ✅ | ✅ | ✅ | ✅ | ✅ |
| Worker status / diagnostics endpoint | ✅ | ✅ | ✅ | ❌ | ✅ |
| Structured worker logging over Fn API | ✅ | ✅ | ✅ | 🟡 | ✅ |
| In-graph assertions | ✅ | ✅ | ✅ | ✅ | ✅ |
| `TestPipeline`-style harness | ✅ | ✅ | ✅ | 🟡 | ✅ |
| `TestStream` | ✅ | ✅ | ✅ | ❌ | ✅ |
| ValidatesRunner suite | ✅ | ✅ | ✅ | 🟡 | ✅ |

Go has counters, distributions and gauges. TypeScript has counters and distributions.

In Rust, the `apache-beam-testing` crate contains the assertions (`beam::testing::passert`), `TestStream`, `TestPipeline` and `assert_deterministic_pipeline`, which checks that two builds of a pipeline give the same graph. The `testing` feature enables this crate. `TestPipeline` reads its options from `BEAM_TEST_PIPELINE_OPTIONS`, which is the equivalent of Java's `beamTestPipelineOptions`. After the run, `TestPipeline` checks that each assertion ran and passed. It panics if you drop it with transforms but without a run (run enforcement, on by default). `TestStream` needs a runner that executes `beam:transform:teststream:v1`, such as Prism. Dataflow does not execute it.

## I/O connectors

| Connector | Java | Python | Go | **Rust** |
|---|:--:|:--:|:--:|:--:|
| TextIO / FileIO | ✅ | ✅ | ✅ | ✅ |
| TextIO / FileIO dynamic destinations | ✅ | ✅ | ❌ | ✅ |
| Local filesystem | ✅ | ✅ | ✅ | ✅ |
| GCS (`gs://`) | ✅ | ✅ | ✅ | ✅ |
| S3 (`s3://`) | ✅ | ✅ | ✅ | 🔜 |
| Azure Blob | ✅ | ✅ | ❌ | ❌ |
| HDFS | ✅ | ✅ | ❌ | ❌ |
| Pub/Sub | ✅ | ✅ | ✅ | ✅ xlang |
| BigQuery | ✅ | ✅ / xlang | ✅ / xlang | ✅ / xlang (Managed) |
| Bigtable | ✅ | ✅ / xlang | ✅ / xlang | ✅ |
| Kafka | ✅ | ✅ xlang | ✅ xlang | ✅ / xlang |
| JDBC (Postgres, MySQL, SQL Server) | ✅ | ✅ xlang | ✅ xlang | ✅ xlang |
| Iceberg | ✅ | ✅ xlang | ❌ | ✅ (batch read, write) / xlang |
| Delta Lake (read) | ✅ | ✅ xlang | ❌ | ✅ xlang |
| Avro | ✅ | ✅ | ✅ | ✅ |
| Parquet | ✅ | ✅ | ✅ | ✅ |
| TFRecord | ✅ | ✅ | ❌ | ✅ |
| Elasticsearch | ✅ | ❌ | ❌ | 🔜 |

Notes:
- **Pub/Sub**: native in Java. Python and Go emit Dataflow runner overrides (`beam:transform:pubsub_read:v1` and `beam:transform:pubsub_write:v1`). Rust uses cross-language SchemaTransforms through an expansion service (`beam:schematransform:org.apache.beam:pubsub_read:v1` / `write:v1`).
- **File compression**: Rust file sources and sinks support Gzip, Zstd, Deflate (zlib) and Snappy (framing format, `.sz`). They detect the codec from the file extension. Rust reads a compressed file whole and does not split it. Rust does not support Bzip2, xz/LZMA, Zip or LZO. Java `SNAPPY` (`.snappy`) uses a different Snappy format, so these files do not interoperate.
- **TFRecord**: Rust `beam::io::tfrecord::tfrecordio` (feature `tfrecord`) reads and writes uncompressed and compressed files. Uncompressed, Gzip and Deflate files are byte compatible with TensorFlow and the Java and Python SDKs. TensorFlow does not read Zstd or Snappy files.
- **BigQuery**: native in Java (`BigQueryIO`). Python has native `ReadFromBigQuery` and `WriteToBigQuery`, plus cross-language `STORAGE_WRITE_API` (`beam:schematransform:org.apache.beam:bigquery_storage_write:v2`) and Managed I/O. Go has native `bigqueryio` plus legacy cross-language `xlang/bigqueryio` (`beam:transform:org.apache.beam:schemaio_bigquery_read:v1` / `write:v1`). Rust has Storage Read and Storage Write connectors in `beam::io::gcp::bigquery` (feature `gcp-bigquery`), with `Read<T>`, `ReadRows`, `Write<T>` and `WriteRows` (static and dynamic destinations), and `beam-gcp-expansion-service` serves them to other SDKs (including `{field}` table templates and `DYNAMIC_DESTINATIONS`). The Storage Write API cannot replace the rows of a table. For `WRITE_TRUNCATE`, load jobs and CDC writes, Rust uses `ManagedWrite` with `managed::BIGQUERY`.
- **Bigtable**: native read and write in Java and Rust. Python and Go have native writes and cross-language reads (`beam:schematransform:org.apache.beam:bigtable_read:v1`). Rust connectors live in `beam::io::gcp::bigtable` (feature `gcp-bigtable`), with `Read<T>`, `ReadRows`, `Write<T>` and `WriteRows` (static and dynamic destinations). They support app profiles, materialized and authorized views, row filters, key ranges, write flow control and failure outputs. `beam-gcp-expansion-service` serves them to other SDKs (`beam:schematransform:org.apache.beam:rust:bigtable_read:v1` / `bigtable_write:v1`).
- **Kafka**: native in Java (`KafkaIO`) and Rust (`beam::io::kafka`, feature `kafka`, on librdkafka). Standalone Python and Go Kafka connectors use legacy external URNs (`beam:transform:org.apache.beam:kafka_read_without_metadata:v1`, `kafka_read_with_metadata:v1`, `kafka_write:v1`). Managed I/O uses SchemaTransform URNs (`beam:schematransform:org.apache.beam:kafka_read:v1` / `kafka_write:v1`). `beam-kafka-expansion-service` serves the Rust connector to other SDKs. The Rust connector supports:
  - consumer and producer properties, and Google Cloud Managed Kafka authentication
  - bounded and unbounded reads, timestamp policies (`CreateTime` with watermark delay, `LogAppendTime`, `ProcessingTime`), dynamic partition discovery, a reshuffle after the read (the `Redistribute` read option), dynamic topic writes, and dead-letter failure outputs
  - codecs in `beam::io::kafka::codec`: `Raw`, `Utf8`, `Json` (`beam::io::json`), `Avro` (`beam::io::avro::datum`, plain or with a Confluent `SchemaRegistry`), `Proto` (`beam::io::proto` on `prost-reflect`, with maps and groups), `BeamRow`, `Payload` (rows of one field), `Typed` (`Typed::new` on any row codec, also a codec of your own) and `WithMetadata` (keys, headers and timestamps)

  For inline `.proto` schema text, Rust uses `ManagedRead` or `ManagedWrite` with `managed::KAFKA`.
- **Iceberg**: Rust `beam::io::iceberg::{Write, WriteRows}` (feature `iceberg`) appends a `#[derive(BeamRow)]` struct or a schema row to static or dynamic tables of a REST catalog. It works in batch and streaming. It writes Parquet data files through the SDK file systems and supports vended credentials and BigLake. It commits one snapshot for each table and triggering period. `beam::io::iceberg::{Read, ReadRows}` read one snapshot of a table in batch, with column selection and a filter. `beam-iceberg-expansion-service` serves the read and the write (including `{field}` table templates) to other SDKs, also under the Managed URNs. Upserts and the streaming read go through Managed I/O.
- **Iceberg, Delta Lake & JDBC**: native in Java. Python and Rust use them through Managed I/O (`beam.managed.Read/Write` in Python, `beam::io::managed::{ManagedRead, ManagedWrite}` in Rust). Managed I/O expands the Java SchemaTransforms cross-language. Iceberg and the JDBC databases support read and write. Delta Lake is read-only. Go has no Managed API.
- **Dynamic destinations**: Java `FileIO.writeDynamic`, Python `WriteToFiles(destination=..)`, and Rust `with_destination`, `with_routed_input`, and `with_destination_template` route each element to a destination that the element selects across file sinks (`WriteFiles`, `textio`, `parquetio`, `avroio`, `tfrecordio`), BigQuery, Bigtable, Kafka, and Iceberg.

## Ecosystem

| Capability | Java | Python | Go | TypeScript | **Rust** |
|---|:--:|:--:|:--:|:--:|:--:|
| `RunInference` / ML | ✅ xlang | ✅ | ✅ xlang | ❌ | ✅ |
| `RunInference` model update from a side input | ❌ | ✅ | ❌ | ❌ | 🔜 |
| Beam YAML | ✅ xlang | ✅ | ❌ | ❌ | 🔜 |
| Interactive / notebooks | ❌ | ✅ | ❌ | ❌ | ❌ |
| Package registry | Maven | PyPI | pkg.go.dev | npm | ❌ none |

Notes:
- **RunInference**: native in Python and Rust. Java and Go use the Python implementation through cross-language. The Java wrapper is `sdks/java/extensions/python/.../RunInference.java`. In Rust, `beam::ml` (`ml` feature) contains:
  - `RunInference` and `RunInferenceWithFailures`
  - the `ModelHandler` trait, `FnModelHandler`, and `KeyedModelHandler`
  - micro-batching (`BatchBounds`) and a per-worker model cache
  - handlers for ONNX Runtime (`OnnxModelHandler`, `ml-onnx*`), Candle (`CandleModelHandler`, `BertEmbeddingModelHandler`, `ml-candle*`) and remote endpoints (`RemoteModelHandler` with a Vertex AI Gemini adapter, `ml-remote`)

  See [accelerated-workloads.md](accelerated-workloads.md).
- **Model update**: Python `RunInference` loads a new model when a side input emits `ModelMetadata`, for example from `WatchFilePattern`. The Java and Go cross-language wrappers take no side input.
