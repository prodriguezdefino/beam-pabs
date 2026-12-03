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

//! Per-runner and per-mode skip list for the ValidatesRunner suite.

use super::RunnerKind;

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

const BOTH: &[SuiteMode] = &[SuiteMode::Batch, SuiteMode::Streaming];

/// Tests that a runner skips in batch or streaming mode because of a runner limit or bug.
pub const RUNNER_SKIPS: &[RunnerSkip] = &[
    RunnerSkip {
        id: "requires_time_sorted_input",
        runner: RunnerKind::Dataflow,
        modes: BOTH,
        reason: "Runner V2 rejects beam:requirement:pardo:time_sorted_input:v1",
    },
    RunnerSkip {
        id: "processing_time_timer",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Batch],
        reason: "Runner V2 batch does not fire processing-time timers",
    },
    RunnerSkip {
        id: "processing_time_timer_output_hold",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Batch],
        reason: "Runner V2 batch does not fire processing-time timers",
    },
    RunnerSkip {
        id: "processing_time_timer_family",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Batch],
        reason: "Runner V2 batch does not fire processing-time timers",
    },
    RunnerSkip {
        id: "group_by_key_large_keys_10kb",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Streaming],
        reason: "Dataflow streaming does not support keys of 10 KiB or more",
    },
    RunnerSkip {
        id: "group_by_key_large_keys_100kb",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Streaming],
        reason: "Dataflow streaming does not support keys of 10 KiB or more",
    },
    RunnerSkip {
        id: "group_by_key_large_keys_1mb",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Streaming],
        reason: "Dataflow streaming does not support keys of 10 KiB or more",
    },
    RunnerSkip {
        id: "group_by_key_large_keys_10mb",
        runner: RunnerKind::Dataflow,
        modes: BOTH,
        reason: "Dataflow does not support keys of 10 MiB or more (10 KiB in streaming)",
    },
    RunnerSkip {
        id: "group_by_key_large_keys_100mb",
        runner: RunnerKind::Dataflow,
        modes: BOTH,
        reason: "Dataflow does not support keys of 10 MiB or more (10 KiB in streaming)",
    },
    RunnerSkip {
        id: "multimap_state",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Streaming],
        reason: "Streaming Engine returns no values for a multimap key that only got appends",
    },
    RunnerSkip {
        id: "multimap_state_clear_remove",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Streaming],
        reason: "Streaming Engine returns no values for a multimap key that only got appends",
    },
    RunnerSkip {
        id: "multimap_state_empty_after_remove",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Streaming],
        reason: "Streaming Engine returns no values for a multimap key that only got appends",
    },
    RunnerSkip {
        id: "rewindow_with_output_time",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Batch],
        reason: "Runner V2 batch ignores OutputTime::LatestInPane on GlobalWindows (apache/beam#20931)",
    },
    RunnerSkip {
        id: "bundle_finalization_with_side_input",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Streaming],
        reason: "Streaming Engine sends FinalizeBundle only to stages that read a shuffled value \
                 stream, and this stage reads a GroupByKey",
    },
    RunnerSkip {
        id: "sdf_truncate_on_drain",
        runner: RunnerKind::Prism,
        modes: BOTH,
        reason: "Prism does not support draining jobs",
    },
    RunnerSkip {
        id: "sdf_truncate_on_drain",
        runner: RunnerKind::Dataflow,
        modes: &[SuiteMode::Batch],
        reason: "Dataflow drains only streaming jobs",
    },
];

/// Returns the skip reason when `(runner, mode)` skips `id`, or `None` when it runs `id`.
pub fn runner_skip_reason(id: &str, runner: RunnerKind, mode: SuiteMode) -> Option<&'static str> {
    RUNNER_SKIPS
        .iter()
        .find(|skip| skip.id == id && skip.runner == runner && skip.modes.contains(&mode))
        .map(|skip| skip.reason)
}
