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

use std::sync::{Arc, Mutex};

use beam::coders::{Coder, Context, IterableCoder, KvCoder, StringUtf8Coder, VarIntCoder};
use beam::internals::{ElementSink, PipelineInternals};
use beam::options::PipelineOptions;
use beam::pipeline::Pipeline;
use beam::runners::{JobState, PipelineRunner, RunnerError, registered_runners, runner_for};
use beam_fluent::prelude::*;
use beam_runner_portable::PortableOptions;
use beam_runner_prism::{PrismRunner, PrismRunnerError};
use beam_testing::{TestPipeline, passert};

#[tokio::test]
async fn test_prism_runner_e2e_execution() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();

    // Pipeline: Impulse -> Map. `TestPipeline` checks that the assertion ran and passed.
    let p = TestPipeline::new();
    let out = p
        .apply("Impulse", Impulse::new())
        .map("SampleTransform", |bytes: Vec<u8>| {
            let mut out = bytes;
            out.extend_from_slice(b"_processed");
            out
        });
    // Impulse emits one empty element, so exactly one "_processed" must come out.
    // Do not also register a raw `register_transform_handler` for "SampleTransform". It
    // overrides the closure, appends to the encoded element, and makes the output decode as
    // empty bytes. A check for the DONE state alone does not detect this.
    passert::that("AssertOut", &out).contains_in_any_order(vec![b"_processed".to_vec()]);

    let mut options = PipelineOptions::with_runner("prism");
    options.job_name = Some("prism_test_job".to_string());
    let runner = PrismRunner::with_options(options);
    // Stands for an expansion client, which stops its service when dropped.
    let client_marker: Arc<dyn std::any::Any + Send + Sync> = Arc::new(());
    p.lock()
        .expansion_clients
        .insert("service".to_string(), Arc::clone(&client_marker));

    let result = p
        .run_with(&runner)
        .await
        .expect("Pipeline execution on Prism must succeed");

    assert_eq!(result.state, JobState::Done);
    assert!(result.job_id.starts_with("job-"), "{}", result.job_id);
    assert_eq!(
        Arc::strong_count(&client_marker),
        1,
        "the runner drops the expansion clients after the translation"
    );
}

#[tokio::test]
async fn test_prism_wordcount_pipeline_e2e() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();

    // WordCount DAG with GroupByKey.
    let p = Pipeline::new();
    let _ = p
        .apply("Impulse", Impulse::new())
        .flat_map("EmitWords", |_: Vec<u8>| {
            vec![
                ("beam".to_string(), 1i64),
                ("rust".to_string(), 1i64),
                ("beam".to_string(), 1i64),
            ]
        })
        .group_by_key("GroupWords")
        .map(
            "FormatCounts",
            |(word, counts): (String, BeamIterable<i64>)| {
                let total = counts
                    .into_iter()
                    .sum::<Result<i64>>()
                    .expect("group values decode");
                format!("{word}: {total}")
            },
        );

    // Register transform handlers for the two stages.
    let kv_coder = KvCoder::new(StringUtf8Coder, VarIntCoder);
    let mut word_beam_1 = Vec::new();
    kv_coder
        .encode(
            &("beam".to_string(), 1i64),
            &mut word_beam_1,
            Context::WholeStream,
        )
        .unwrap();
    let mut word_rust_1 = Vec::new();
    kv_coder
        .encode(
            &("rust".to_string(), 1i64),
            &mut word_rust_1,
            Context::WholeStream,
        )
        .unwrap();
    let mut word_beam_2 = Vec::new();
    kv_coder
        .encode(
            &("beam".to_string(), 1i64),
            &mut word_beam_2,
            Context::WholeStream,
        )
        .unwrap();

    p.register_transform_handler(
        "EmitWords",
        Arc::new(move |_: &[u8], sink: &mut dyn ElementSink| {
            sink.push(word_beam_1.clone())?;
            sink.push(word_rust_1.clone())?;
            sink.push(word_beam_2.clone())
        }),
    );

    let captured_results = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured_results);

    p.register_transform_handler(
        "FormatCounts",
        Arc::new(move |bytes: &[u8], sink: &mut dyn ElementSink| {
            let gbk_coder =
                KvCoder::new(StringUtf8Coder, IterableCoder::<i64, _>::new(VarIntCoder));
            let mut reader = bytes;
            let (key, counts): (String, Vec<i64>) = gbk_coder
                .decode(&mut reader, Context::WholeStream)
                .map_err(|e| format!("Failed to decode GBK output: {e}"))?;
            let total: i64 = counts.into_iter().sum();
            let line = format!("{key}: {total}");

            let mut cap = captured_clone.lock().unwrap();
            cap.push(line.clone());

            let mut out = Vec::new();
            StringUtf8Coder
                .encode(&line, &mut out, Context::WholeStream)
                .map_err(|e| e.to_string())?;
            sink.push(out)
        }),
    );

    let mut options = PipelineOptions::with_runner("prism");
    options.job_name = Some("prism_wordcount_job".to_string());
    let runner = PrismRunner::with_options(options);

    let result = p
        .run_with_runner(&runner)
        .await
        .expect("Multi-stage WordCount execution on Prism must succeed");

    assert_eq!(result.state, JobState::Done);
    assert!(!result.job_id.is_empty());

    let mut final_counts = captured_results.lock().unwrap().clone();
    final_counts.sort();
    assert_eq!(
        final_counts,
        vec!["beam: 2".to_string(), "rust: 1".to_string()]
    );
}

#[test]
fn test_prism_runner_options_from_pipeline_options() {
    let opts = PipelineOptions::parse_from([
        "app",
        "--runner=prism",
        "--endpoint=http://127.0.0.1:8073",
        "--job_name=test-modular-job",
        "--environment_type=DOCKER",
        "--environment_config=apache/beam_rust_sdk:custom_tag",
    ]);

    let runner = PrismRunner::from(&opts);
    assert_eq!(
        runner.options().endpoint.as_deref(),
        Some("http://127.0.0.1:8073")
    );
    assert_eq!(
        runner.options().job_name.as_deref(),
        Some("test-modular-job")
    );
    let portable: PortableOptions = runner.options().view_as().expect("PortableOptions parses");
    assert!(portable.is_docker());
    assert_eq!(
        portable.container_image("fallback:latest"),
        "apache/beam_rust_sdk:custom_tag"
    );
}

#[test]
fn test_prism_runner_inventory_resolution() {
    let runners = registered_runners();
    assert!(
        runners.contains(&"prism"),
        "registered_runners must contain 'prism', found: {runners:?}"
    );
    assert!(
        runners.contains(&"prismrunner"),
        "registered_runners must contain 'prismrunner', found: {runners:?}"
    );

    let opts_prism = PipelineOptions::parse_from(["app", "--runner=prism"]);
    assert!(
        runner_for(&opts_prism).is_ok(),
        "runner_for with 'prism' must resolve successfully"
    );

    let opts_prismrunner = PipelineOptions::parse_from(["app", "--runner=prismrunner"]);
    assert!(
        runner_for(&opts_prismrunner).is_ok(),
        "runner_for with 'prismrunner' must resolve successfully"
    );

    // Names are matched case-insensitively, and an unregistered one is rejected.
    let opts_mixed = PipelineOptions::parse_from(["app", "--runner=PrismRunner"]);
    assert!(runner_for(&opts_mixed).is_ok());
    let opts_unknown = PipelineOptions::parse_from(["app", "--runner=no_such_runner"]);
    match runner_for(&opts_unknown) {
        Err(RunnerError::UnknownRunner { name, available }) => {
            assert_eq!(name, "no_such_runner");
            assert!(available.contains(&"prism"), "{available:?}");
        }
        Err(other) => panic!("expected UnknownRunner, got {other:?}"),
        Ok(_) => panic!("unknown runner name resolved"),
    }
}

#[tokio::test]
async fn test_prism_runner_generate_sequence_splittable_dofn() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();

    let p = TestPipeline::new();
    let doubled = p
        .apply(
            "GenerateSequence",
            GenerateSequence::new(1).with_end(21).with_split_size(5),
        )
        .map("DoubleNumber", |x: i64| x * 2);
    // Every restriction is processed exactly once across splits: no drops, no duplicates.
    passert::that("AssertDoubled", &doubled)
        .contains_in_any_order((1..21).map(|x| x * 2).collect::<Vec<i64>>());

    let mut options = PipelineOptions::with_runner("prism");
    options.job_name = Some("prism_sdf_seq_job".to_string());
    let runner = PrismRunner::with_options(options);

    let result = p
        .run_with(&runner)
        .await
        .expect("GenerateSequence on Prism must succeed");

    assert_eq!(result.state, JobState::Done);
    assert!(!result.job_id.is_empty());
}

#[tokio::test]
async fn test_prism_runner_rejects_invalid_async_and_environment_combinations() {
    let cases = [
        (vec!["app", "--runner=prism", "--async_job"], "LOOPBACK"),
        (
            vec![
                "app",
                "--runner=prism",
                "--async_job",
                "--environment_type=DOCKER",
                "--environment_config=my-image:v1",
            ],
            "--endpoint",
        ),
        (
            vec![
                "app",
                "--runner=prism",
                "--async_job",
                "--environment_type=EXTERNAL",
                "--environment_config=localhost:50000",
            ],
            "--endpoint",
        ),
        (
            vec!["app", "--runner=prism", "--environment_type=PROCESS"],
            "PROCESS",
        ),
        (
            vec!["app", "--runner=prism", "--environment_type=EXTERNAL"],
            "--environment_config",
        ),
        (
            vec![
                "app",
                "--runner=prism",
                "--sdk_worker_parallelism=2",
                "--runner_option=sdkWorkerParallelism=4",
            ],
            "sdk_worker_parallelism",
        ),
        (
            vec!["app", "--runner=prism", "--job_name=   "],
            "--job_name",
        ),
    ];

    for (args, expected) in cases {
        let p = Pipeline::new();
        let _ = p.apply("Seed", Create::new(vec![1i64]));
        let runner = PrismRunner::with_options(PipelineOptions::parse_from(args));
        let err = runner
            .run(&p)
            .await
            .expect_err("invalid PrismRunner options must fail before spawning Prism");
        assert!(
            matches!(&err, RunnerError::Execution(src) if src.downcast_ref::<PrismRunnerError>().is_some()),
            "PrismRunner::run errors must downcast to PrismRunnerError, got: {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(expected),
            "expected error containing '{expected}', got: {msg}"
        );
    }
}
