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

//! The ValidatesRunner suite as data.
//!
//! [`VALIDATES_RUNNER_TESTS`] lists every test once, by suite, and [`RUNNER_SKIPS`] lists
//! the entries that a runner skips in batch or streaming mode. Both test binaries call
//! [`run_validates_runner_suite`](crate::run_validates_runner_suite), and the Dataflow
//! worker looks tests up in [`VALIDATES_RUNNER_TESTS`].
//!
//! A test is a builder that only constructs its pipeline, plus the expected outcome. The
//! pipeline's closures exist only in code, so a Dataflow worker rebuilds the pipeline: the
//! driver passes the test id as the [`ValidatesRunnerOptions::vr_test`] option.

use beam::options::{OptionGroupRegistration, PipelineOptionGroup};
use beam::runners::dataflow::TestDataflowRunner;
use beam::runners::{PipelineResult, PipelineRunner};
use beam::testing::{TestPipeline, TestPipelineError};
use beam_runner_prism::PrismRunner;
use serde::{Deserialize, Serialize};

use crate::pipelines::test_pipeline;

/// Every ValidatesRunner test, in suite order.
pub static VALIDATES_RUNNER_TESTS: &[ValidatesRunnerTest] = &[];

/// Constructs the pipeline of one ValidatesRunner test, without running it.
pub type BuildFn = fn(&TestPipeline);

/// What running a test's pipeline must produce.
#[derive(Clone, Copy, Debug)]
pub enum Expectation {
    /// The job succeeds and every `passert` assertion ran and passed.
    Succeeds,
    /// The job itself fails, with an error whose debug rendering contains every fragment.
    FailsWith(&'static [&'static str]),
    /// The run's outcome on a runner is checked by this function, which panics to fail the
    /// test.
    Custom(fn(RunnerKind, Result<PipelineResult, TestPipelineError>)),
}

/// The runner that runs a test. A [`Expectation::Custom`] check reads it where runners
/// report different results, for example metrics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunnerKind {
    /// The local Prism runner.
    Prism,
    /// Google Cloud Dataflow.
    Dataflow,
}

/// A runner of the ValidatesRunner tests.
pub trait SuiteRunner: PipelineRunner {
    /// The kind of this runner.
    const KIND: RunnerKind;
}

impl SuiteRunner for PrismRunner {
    const KIND: RunnerKind = RunnerKind::Prism;
}

impl SuiteRunner for TestDataflowRunner {
    const KIND: RunnerKind = RunnerKind::Dataflow;
}

impl Expectation {
    /// Checks the outcome of running the test `id` on `runner` and panics if it is not the
    /// expected one.
    pub fn check(
        &self,
        id: &str,
        runner: RunnerKind,
        result: Result<PipelineResult, TestPipelineError>,
    ) {
        match (self, result) {
            (Self::Succeeds, Ok(_)) => {}
            (Self::Succeeds, Err(err)) => panic!("{id}: the pipeline should succeed: {err:?}"),
            (Self::FailsWith(_), Ok(result)) => {
                panic!(
                    "{id}: the pipeline should fail, but ended in {}",
                    result.state
                )
            }
            (Self::FailsWith(fragments), Err(err)) => {
                let message = format!("{err:?}");
                assert!(
                    matches!(err, TestPipelineError::Runner(_)),
                    "{id}: the job should fail, not only the verification of its assertions: \
                     {message}"
                );
                let missing: Vec<&str> = fragments
                    .iter()
                    .copied()
                    .filter(|fragment| !message.contains(fragment))
                    .collect();
                assert!(
                    missing.is_empty(),
                    "{id}: the error should mention {missing:?}: {message}"
                );
            }
            (Self::Custom(check), result) => check(runner, result),
        }
    }
}

/// One entry of the ValidatesRunner suite.
#[derive(Clone, Copy, Debug)]
pub struct ValidatesRunnerTest {
    /// The suite (test module) the test belongs to.
    pub suite: &'static str,
    /// The test's id, unique across suites.
    pub id: &'static str,
    /// Function that builds the pipeline for this test.
    pub build: BuildFn,
    /// Expected outcome of running this test.
    pub expect: Expectation,
}

/// Runs `test` on `runner`: builds its pipeline into a fresh [`test_pipeline`], runs it,
/// and checks the outcome against the test's [`Expectation`].
///
/// [`test_pipeline`]: crate::test_pipeline
pub async fn run_test(test: &ValidatesRunnerTest, runner: &impl SuiteRunner) {
    run_pipeline(test.id, test.build, test.expect, runner).await;
}

/// Runs a pipeline built by `build` on `runner` and checks the outcome against `expect`,
/// as [`run_test`] does for a registered test. `id` names it in failure messages.
pub async fn run_pipeline<R: SuiteRunner>(
    id: &str,
    build: BuildFn,
    expect: Expectation,
    runner: &R,
) {
    let p = test_pipeline();
    build(&p);
    expect.check(id, R::KIND, p.run_with(runner).await);
}

/// Finds a registered ValidatesRunner test by its id.
pub fn find_validates_runner_test(id: &str) -> Option<&'static ValidatesRunnerTest> {
    VALIDATES_RUNNER_TESTS.iter().find(|t| t.id == id)
}

/// Execution mode of a `ValidatesRunner` suite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuiteMode {
    /// Bounded input.
    Batch,
    /// The runner runs the pipeline as a streaming job.
    Streaming,
}

/// A test that `runner` skips in `modes`, and the reason.
#[derive(Clone, Copy, Debug)]
pub struct RunnerSkip {
    /// The id of the skipped test.
    pub id: &'static str,
    /// The runner that skips it.
    pub runner: RunnerKind,
    /// The modes in which the runner skips it.
    pub modes: &'static [SuiteMode],
    /// The runner limit or bug.
    pub reason: &'static str,
}

/// Tests that a runner skips in batch or streaming mode because of a runner limit or bug.
pub const RUNNER_SKIPS: &[RunnerSkip] = &[];

/// Returns the skip reason when `(runner, mode)` skips `id`, or `None` when it runs `id`.
pub fn runner_skip_reason(id: &str, runner: RunnerKind, mode: SuiteMode) -> Option<&'static str> {
    RUNNER_SKIPS
        .iter()
        .find(|skip| skip.id == id && skip.runner == runner && skip.modes.contains(&mode))
        .map(|skip| skip.reason)
}

/// Pipeline options of a ValidatesRunner job. Registered, so the worker sees the driver's
/// value.
#[derive(clap::Args, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidatesRunnerOptions {
    /// Id of the ValidatesRunner test whose pipeline the job runs. Tells the worker
    /// which pipeline to rebuild; see [`find_validates_runner_test`].
    #[arg(long)]
    #[serde(default)]
    pub vr_test: Option<String>,
}

inventory::submit! { OptionGroupRegistration::of::<ValidatesRunnerOptions>() }

impl PipelineOptionGroup for ValidatesRunnerOptions {
    fn group_name() -> &'static str {
        "ValidatesRunnerOptions"
    }
}
