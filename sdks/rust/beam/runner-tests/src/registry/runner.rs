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

//! Runner execution and outcome verification for the ValidatesRunner suite.

use std::future::Future;
use std::time::Duration;

use beam::pipeline::Pipeline;
use beam::runners::dataflow::TestDataflowRunner;
use beam::runners::{PipelineResult, PipelineRunner};
use beam::testing::TestPipelineError;
use beam_runner_prism::PrismRunner;

use super::{BuildFn, ValidatesRunnerTest};
use crate::pipelines::test_pipeline;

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
    /// Submits a streaming job, waits until `ready_counter` reaches 1, drains the job, and
    /// checks the drained [`PipelineResult`].
    Drain {
        ready_counter: (&'static str, &'static str),
        check: fn(&PipelineResult),
    },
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

    /// Submits `pipeline`, waits for `ready_counter` to reach 1, drains the job, and waits for
    /// it to finish.
    fn run_and_drain(
        &self,
        id: &str,
        pipeline: &Pipeline,
        ready_counter: (&'static str, &'static str),
    ) -> impl Future<Output = PipelineResult> + Send;
}

impl SuiteRunner for PrismRunner {
    const KIND: RunnerKind = RunnerKind::Prism;

    async fn run_and_drain(
        &self,
        id: &str,
        _pipeline: &Pipeline,
        _ready_counter: (&'static str, &'static str),
    ) -> PipelineResult {
        panic!("{id}: Prism does not support draining jobs");
    }
}

impl SuiteRunner for TestDataflowRunner {
    const KIND: RunnerKind = RunnerKind::Dataflow;

    async fn run_and_drain(
        &self,
        id: &str,
        pipeline: &Pipeline,
        (ns, name): (&'static str, &'static str),
    ) -> PipelineResult {
        let handle = self
            .runner()
            .submit(pipeline)
            .await
            .unwrap_or_else(|e| panic!("{id}: failed to submit streaming job: {e:?}"));
        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(10 * 60);
        loop {
            let state = handle
                .state()
                .await
                .unwrap_or_else(|e| panic!("{id}: failed to poll job state: {e:?}"));
            assert!(
                !state.is_terminal(),
                "{id}: job {} ended before drain in state {state}",
                handle.job_id()
            );
            let count = handle
                .metrics()
                .await
                .ok()
                .and_then(|m| m.counter(ns, name))
                .unwrap_or(0);
            if count >= 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < ready_deadline,
                "{id}: timed out waiting for {ns}/{name} >= 1 on job {}",
                handle.job_id()
            );
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        handle
            .drain()
            .await
            .unwrap_or_else(|e| panic!("{id}: failed to drain job {}: {e:?}", handle.job_id()));
        handle
            .wait_until_finish(Some(Duration::from_secs(15 * 60)))
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "{id}: failed waiting for drained job {}: {e:?}",
                    handle.job_id()
                )
            })
    }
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
            (Self::Drain { .. }, _) => {
                unreachable!("Expectation::Drain is dispatched by run_pipeline")
            }
        }
    }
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
    match expect {
        Expectation::Drain {
            ready_counter,
            check,
        } => {
            let p = test_pipeline().without_run_enforcement();
            build(&p);
            let result = runner.run_and_drain(id, p.pipeline(), ready_counter).await;
            check(&result);
        }
        other => {
            let p = test_pipeline();
            build(&p);
            other.check(id, R::KIND, p.run_with(runner).await);
        }
    }
}
