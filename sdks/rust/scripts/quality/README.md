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

# Code-quality tooling for the Rust SDK

Three kinds of measurement:

- **Test quality**: how much each test adds. Use it to find redundant tests to merge or remove, and weak spots where tests run code without checking it. It combines two signals:
  1. **Per-test coverage overlap**: which production lines each test executes.
  2. **Mutation testing**: which tests fail when a tool changes the production code.
- **Size and complexity**: a scorecard that compares the Rust, Go and Python SDKs by code size, cyclomatic complexity and test volume. Feature counts normalize the sizes (see [Complexity scorecard](#complexity-scorecard)).
- **Unused dependencies**: `cargo-shear` (`shear` task) checks workspace `Cargo.toml` manifests for unused and misplaced dependencies.

Use the Gradle tasks in [`RustQualityTasks.groovy`](../../../../buildSrc/src/main/groovy/org/apache/beam/gradle/rust/workspace/RustQualityTasks.groovy). [docs/build.md](../../docs/build.md#code-quality) lists the commands.

## Where things run: collection in container; analysis on host

| Step | Component | Runs |
|---|---|---|
| Per-test coverage collection | `per_test_cov.sh` | **Only** in the `beam_rust_builder` container |
| Mutation runs | `cargo mutants` through `run_mutants.sh` | **Only** in the `beam_rust_builder` container |
| Overlap, kill matrix and candidates | `RustTestQualityReport.groovy` | On the host in Gradle |
| Scorecard | `RustComplexityScorecard.groovy` (`scc`, `lizard` in container) | Collection in `beam_rust_builder`; report on the host in Gradle |
| Unused dependencies | `cargo-shear` (`shear` task) | **Only** in the `beam_rust_builder` container |

Collection needs a pinned toolchain, `llvm-tools`, `cargo-llvm-cov`, `cargo-nextest`, `cargo-mutants`, `cargo-shear`, `mold`, `jq`, `bc`, GNU coreutils and a Linux Prism. The builder image ([`container/Dockerfile.builder`](../../container/Dockerfile.builder)) provides them and sets `BEAM_RUST_BUILDER=1`. `per_test_cov.sh` and `run_mutants.sh` check that marker (`builder_guard.sh`). Set `ALLOW_OUTSIDE_BUILDER=1` on a Linux host with the same tools.

## Files

| File | Purpose |
|---|---|
| `per_test_cov.sh` | Builds instrumented test binaries and runs each test alone (`<binary> --exact <test> --test-threads=1`), writing `tests.tsv` and one lcov file per test for `src/`. |
| `run_mutants.sh` | Checks `BEAM_RUST_BUILDER=1` and runs `cargo mutants` inside the container. |
| `builder_guard.sh` | Container-only guard sourced by `per_test_cov.sh` and `run_mutants.sh`. |

## Method

### Coverage overlap

Each test runs in its own process with its own profile, so a test records only the lines it executes. `RustTestQualityReport.groovy` strips inline `#[cfg(test)]` items and reports:

- **unique lines**: lines that no other test executes.
- **identical groups / strict subsumption**: tests whose line set equals, or is a strict subset of, another test's line set.
- **greedy minimal cover**: a small test set that reaches the same union coverage.

### Mutation testing

`cargo-mutants` makes small changes to production code and runs the test suite against each change. With `--no-fail-fast` and nextest, every test runs against every mutant and logs each failing test. `RustTestQualityReport.groovy` reads `mutants.out/outcomes.json` and the logs to build the **kill matrix**.

### Candidate rule

A test is a **REMOVE/MERGE candidate** only when all three hold:

1. It covers **0 unique** production lines.
2. It is **not the sole killer** of any mutant.
3. Its killed-mutant set equals or is a strict subset of another in-scope test's killed set.

A test that kills **no** mutant is marked **review**, never a candidate.

## Complexity scorecard

`RustComplexityScorecard.groovy` compares the Rust, Go and Python SDKs across five areas (`engine`, `platform`, `io`, `ml`, `testing`). It excludes tests, generated code and local or legacy runners, runs pinned `scc` and `lizard` inside `beam_rust_builder`, divides sizes by feature points from [docs/sdk-parity.md](../../docs/sdk-parity.md) (`✅` = 1, `🟡` = 0.5), and writes `build/reports/quality/scorecard.{md,json}`. Pass `-PwithJavaTs` to add Java and TypeScript to whole-tree test totals.

## Gradle commands

```bash
./gradlew :sdks:rust:coveragePerTest -Ppkg=apache-beam-core -Pfocus=/coders/
./gradlew :sdks:rust:mutants -Ppkg=apache-beam-core -Pfiles='beam/core/src/coders/**'
./gradlew :sdks:rust:testQualityReport -Ppkg=apache-beam-core -PtestFileRegex='^(coder_|pane_info)'
./gradlew :sdks:rust:complexityScorecard
./gradlew :sdks:rust:shear
```
