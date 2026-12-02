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

//! The transforms of `WriteFiles` do not depend on the windowing strategy of its input.

use std::collections::BTreeMap;
use std::time::Duration;

use beam::internals::PipelineInternals;
use beam::options::{HarnessOptions, PipelineOptions};
use beam::pipeline::{Pipeline, UNEXPANDED_PLACEHOLDER_ID};
use beam::prelude::*;
use beam::windowing::{FixedWindows, GlobalWindows, Trigger, WindowInto};
use beam_io_file::{default_temp_directory, textio};

/// The windowing of the input to the write.
#[derive(Debug, Clone, Copy)]
enum Input {
    Global,
    GlobalWithTrigger,
    Fixed,
    /// A fixed-windowed input whose strategy the pipeline does not know, as on a worker for
    /// the output of a cross-language transform.
    Unresolved,
}

/// Each transform of the pipeline as `id -> (urn, inputs, outputs, subtransforms)`.
type Shape = BTreeMap<String, (String, Vec<String>, Vec<String>, Vec<String>)>;

/// The transforms of a pipeline that writes an input with the windowing of `input`.
fn write_shape(input: Input) -> Shape {
    let pipeline = Pipeline::new();
    let lines = pipeline.apply("Create", Create::new(vec!["a".to_string()]));
    let windowed = match input {
        Input::Global => lines.apply("Window", WindowInto::new(GlobalWindows)),
        Input::GlobalWithTrigger => lines.apply(
            "Window",
            WindowInto::new(GlobalWindows).with_trigger(Trigger::after_count(1)),
        ),
        Input::Fixed | Input::Unresolved => lines.apply(
            "Window",
            WindowInto::new(FixedWindows::of(Duration::from_secs(60))),
        ),
    };
    if let Input::Unresolved = input {
        pipeline
            .lock()
            .components
            .pcollections
            .get_mut(windowed.id())
            .expect("the window step registers its output")
            .windowing_strategy_id = UNEXPANDED_PLACEHOLDER_ID.to_string();
    }
    let _ = windowed.apply("Write", textio::Write::new("/tmp/beam-graph-shape/out"));

    let lock = pipeline.lock();
    lock.components
        .transforms
        .iter()
        .map(|(id, t)| {
            let sorted = |mut values: Vec<String>| {
                values.sort();
                values
            };
            let urn = t.spec.as_ref().map(|s| s.urn.clone()).unwrap_or_default();
            let inputs = sorted(t.inputs.values().cloned().collect());
            let outputs = sorted(t.outputs.values().cloned().collect());
            let subtransforms = sorted(t.subtransforms.clone());
            (id.clone(), (urn, inputs, outputs, subtransforms))
        })
        .collect()
}

#[test]
fn write_files_builds_the_same_transforms_for_every_input_windowing() {
    let fixed = write_shape(Input::Fixed);
    assert!(
        fixed.keys().any(|id| id.contains("RewindowIntoGlobal")),
        "{:?}",
        fixed.keys()
    );
    [Input::Global, Input::GlobalWithTrigger, Input::Unresolved]
        .into_iter()
        .for_each(|input| assert_eq!(write_shape(input), fixed, "{input:?}"));
}

#[test]
fn launcher_and_worker_snapshot_produce_the_same_temp_directory() {
    let launcher_opts = PipelineOptions::default();
    let launcher = Pipeline::create(&launcher_opts);
    launcher
        .apply("Create", Create::new(vec!["a".to_string()]))
        .apply("WriteA", textio::Write::new("gs://my-bucket/out/part"));
    let temp_a = default_temp_directory(&launcher, "WriteA", "gs://my-bucket/out/part");
    let temp_b = default_temp_directory(&launcher, "WriteB", "gs://my-bucket/out/part");
    assert!(
        temp_a.starts_with("gs://my-bucket/out/.temp-beam-"),
        "{temp_a}"
    );
    assert_ne!(
        temp_a, temp_b,
        "distinct scopes in one job must not collide"
    );

    launcher.record_rebuild_graph(&launcher_opts).unwrap();
    let snapshot = launcher_opts.snapshot().unwrap();
    let worker_opts = PipelineOptions::from_snapshot(snapshot, HarnessOptions::default()).unwrap();
    let worker = Pipeline::create(&worker_opts);
    worker
        .apply("Create", Create::new(vec!["a".to_string()]))
        .apply("WriteA", textio::Write::new("gs://my-bucket/out/part"));
    worker.check_rebuild_graph(&worker_opts).unwrap();

    assert_eq!(
        default_temp_directory(&worker, "WriteA", "gs://my-bucket/out/part"),
        temp_a
    );
    assert_eq!(
        default_temp_directory(&worker, "WriteB", "gs://my-bucket/out/part"),
        temp_b
    );

    let separate = Pipeline::new();
    assert_ne!(
        default_temp_directory(&separate, "WriteA", "gs://my-bucket/out/part"),
        temp_a,
        "two separate pipelines must generate distinct temp directories"
    );
}

#[test]
fn invalid_output_prefixes_fail_pipeline_validation() {
    for bad in [
        "",
        "://missing-scheme",
        "gs://",
        "gs://bucket",
        "s3://bucket",
        "gs:///missing-bucket",
        "file://",
        "file:///",
    ] {
        let p = Pipeline::new();
        p.apply("Create", Create::new(vec!["x".to_string()]))
            .apply("Write", textio::Write::new(bad));
        assert!(
            p.validate().is_err(),
            "expected invalid prefix '{bad}' to fail Pipeline::validate"
        );
    }

    for valid in [
        "counts.txt",
        "sub/counts.txt",
        "/tmp/counts.txt",
        "gs://bucket/counts.txt",
        "gs://bucket/dir/part",
        "file:///tmp/counts.txt",
    ] {
        let p = Pipeline::new();
        p.apply("Create", Create::new(vec!["x".to_string()]))
            .apply("Write", textio::Write::new(valid));
        assert!(
            p.validate().is_ok(),
            "expected valid prefix '{valid}' to pass Pipeline::validate"
        );
    }
}

#[test]
fn two_runs_with_one_job_name_get_different_temp_directories() {
    let temp_dir = || {
        let mut options = PipelineOptions::default();
        options.job_name = Some("nightly job".to_string());
        let pipeline = Pipeline::create(&options);
        default_temp_directory(&pipeline, "Write", "gs://my-bucket/out/part")
    };
    let first = temp_dir();
    let second = temp_dir();
    assert!(
        first.starts_with("gs://my-bucket/out/.temp-beam-nightly_job-"),
        "{first}"
    );
    assert_ne!(
        first, second,
        "the run ID must be part of the temp directory"
    );
}

#[test]
fn a_second_routing_call_fails_pipeline_validation() {
    let p = Pipeline::new();
    p.apply("Create", Create::new(vec!["x".to_string()])).apply(
        "Write",
        textio::Write::new("/tmp/out/part")
            .with_destination(
                |line: &String| line.clone(),
                |key: &String, base: &str| Ok(format!("{base}/{key}")),
            )
            .with_destination(
                |line: &String| line.to_uppercase(),
                |key: &String, base: &str| Ok(format!("{base}/{key}")),
            ),
    );
    let err = p
        .validate()
        .expect_err("two routing calls must fail validation");
    assert!(err.to_string().contains("routing setting"), "{err}");
}
