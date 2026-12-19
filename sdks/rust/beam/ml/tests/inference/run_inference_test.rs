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

//! Integration tests for RunInference, micro-batching, and Dead-Letter Queue routing on Prism runner.

use beam::transforms::VecBatchConverter;
use beam_fluent::prelude::*;
use beam_ml::{
    BatchBounds, FnModelHandler, InferenceArgs, ModelHandler, PredictionResult, RunInference,
};
use beam_testing::{TestPipeline, passert};

#[derive(Clone, Debug)]
struct TestUppercaseModel {
    prefix: String,
}

#[derive(Clone, Debug, Default)]
struct TestUppercaseModelHandler {
    batch_size: usize,
}

impl ModelHandler<String, String> for TestUppercaseModelHandler {
    type Model = TestUppercaseModel;
    type Batch = Vec<String>;
    type Converter = VecBatchConverter<String>;

    fn load_model(&self) -> Result<Self::Model> {
        Ok(TestUppercaseModel {
            prefix: "OUT:".to_string(),
        })
    }

    fn run_inference(
        &self,
        batch: &Self::Batch,
        model: &Self::Model,
        _inference_args: Option<&InferenceArgs>,
    ) -> Result<Vec<String>> {
        let results = batch
            .iter()
            .map(|s| format!("{}{}", model.prefix, s.to_uppercase()))
            .collect();
        Ok(results)
    }

    fn get_batch_converter(&self) -> Self::Converter {
        VecBatchConverter::new()
    }

    fn get_batch_bounds(&self) -> BatchBounds {
        BatchBounds::new(1, self.batch_size)
    }
}

#[tokio::test]
async fn run_inference_executes_batched_predictions() {
    let p = TestPipeline::new();

    let words = p.apply(
        "Inputs",
        Create::new(vec![
            "apple".to_string(),
            "banana".to_string(),
            "cherry".to_string(),
            "date".to_string(),
        ]),
    );

    let predictions = words.apply(
        "Inference",
        RunInference::new(TestUppercaseModelHandler { batch_size: 2 }),
    );

    passert::that("AssertPredictions", &predictions).contains_in_any_order([
        PredictionResult::new("apple".to_string(), "OUT:APPLE".to_string()),
        PredictionResult::new("banana".to_string(), "OUT:BANANA".to_string()),
        PredictionResult::new("cherry".to_string(), "OUT:CHERRY".to_string()),
        PredictionResult::new("date".to_string(), "OUT:DATE".to_string()),
    ]);

    p.run().await.expect("pipeline succeeds");
}

#[derive(Clone, Debug, Default)]
struct FailingModelHandler;

impl ModelHandler<String, String> for FailingModelHandler {
    type Model = ();
    type Batch = Vec<String>;
    type Converter = VecBatchConverter<String>;

    fn load_model(&self) -> Result<Self::Model> {
        Ok(())
    }

    fn run_inference(
        &self,
        batch: &Self::Batch,
        _model: &Self::Model,
        _inference_args: Option<&InferenceArgs>,
    ) -> Result<Vec<String>> {
        for item in batch {
            if item.contains("fail") {
                return Err("Simulated model error for fail item".into());
            }
        }
        Ok(batch.iter().map(|s| s.to_uppercase()).collect())
    }

    fn get_batch_converter(&self) -> Self::Converter {
        VecBatchConverter::new()
    }

    fn get_batch_bounds(&self) -> BatchBounds {
        BatchBounds::new(1, 1)
    }
}

#[tokio::test]
async fn run_inference_dlq_routes_failed_elements() {
    let p = TestPipeline::new();

    let inputs = p.apply(
        "MixedInputs",
        Create::new(vec![
            "good_item".to_string(),
            "fail_item".to_string(),
            "another_good".to_string(),
        ]),
    );

    let outputs = inputs.apply(
        "InferWithDLQ",
        RunInference::new(FailingModelHandler).with_failures(),
    );

    passert::that("PAssert", &outputs.output).contains_in_any_order([
        PredictionResult::new("good_item".to_string(), "GOOD_ITEM".to_string()),
        PredictionResult::new("another_good".to_string(), "ANOTHER_GOOD".to_string()),
    ]);

    let failed_inputs = outputs.failures.map("ExtractFailedInput", |f| f.input);
    passert::that("AssertFailedInputs", &failed_inputs)
        .contains_in_any_order(["fail_item".to_string()]);

    p.run().await.expect("pipeline with DLQ succeeds");
}

#[tokio::test]
async fn run_inference_keyed_model_handler() {
    let p = TestPipeline::new();

    let inputs = p.apply(
        "KeyedInputs",
        Create::new(vec![
            ("key1".to_string(), "apple".to_string()),
            ("key2".to_string(), "banana".to_string()),
        ]),
    );

    let handler = beam_ml::KeyedModelHandler::new(TestUppercaseModelHandler { batch_size: 2 });
    let predictions = inputs.apply("KeyedInference", RunInference::new(handler));

    passert::that("AssertKeyedPredictions", &predictions).contains_in_any_order([
        PredictionResult::new(
            ("key1".to_string(), "apple".to_string()),
            ("key1".to_string(), "OUT:APPLE".to_string()),
        ),
        PredictionResult::new(
            ("key2".to_string(), "banana".to_string()),
            ("key2".to_string(), "OUT:BANANA".to_string()),
        ),
    ]);

    p.run().await.expect("pipeline with keyed handler succeeds");
}

/// Fails each element that contains "fail" on its own, and passes the others.
#[derive(Clone, Debug, Default)]
struct PerElementHandler;

impl ModelHandler<String, String> for PerElementHandler {
    type Model = ();
    type Batch = Vec<String>;
    type Converter = VecBatchConverter<String>;

    fn load_model(&self) -> Result<Self::Model> {
        Ok(())
    }

    fn run_inference(
        &self,
        _batch: &Self::Batch,
        _model: &Self::Model,
        _inference_args: Option<&InferenceArgs>,
    ) -> Result<Vec<String>> {
        Err("RunInference::with_failures calls run_inference_per_element".into())
    }

    fn run_inference_per_element(
        &self,
        batch: &Self::Batch,
        _model: &Self::Model,
        _inference_args: Option<&InferenceArgs>,
    ) -> Result<Vec<Result<String>>> {
        Ok(batch
            .iter()
            .map(|item| {
                if item.contains("fail") {
                    Err(format!("rejected {item}").into())
                } else {
                    Ok(item.to_uppercase())
                }
            })
            .collect())
    }

    fn get_batch_converter(&self) -> Self::Converter {
        VecBatchConverter::new()
    }

    fn get_batch_bounds(&self) -> BatchBounds {
        BatchBounds::new(3, 3)
    }
}

/// A failed element goes to the failures with its own error, and the rest of its batch
/// goes to the output.
#[tokio::test]
async fn run_inference_dlq_routes_each_element_with_its_own_error() {
    let p = TestPipeline::new();
    let inputs = p.apply(
        "Inputs",
        Create::new(vec!["a".to_string(), "fail_b".to_string(), "c".to_string()]),
    );
    let outputs = inputs.apply(
        "Infer",
        RunInference::new(PerElementHandler).with_failures(),
    );

    passert::that("AssertOutputs", &outputs.output).contains_in_any_order([
        PredictionResult::new("a".to_string(), "A".to_string()),
        PredictionResult::new("c".to_string(), "C".to_string()),
    ]);
    let failures = outputs
        .failures
        .map("Describe", |f| format!("{}: {}", f.input, f.error));
    passert::that("AssertFailures", &failures)
        .contains_in_any_order(["fail_b: rejected fail_b".to_string()]);

    p.run().await.expect("pipeline with DLQ succeeds");
}

/// Gives its bounds to `RunInference` as they are.
#[derive(Clone, Debug)]
struct BoundsHandler(BatchBounds);

impl ModelHandler<String, String> for BoundsHandler {
    type Model = ();
    type Batch = Vec<String>;
    type Converter = VecBatchConverter<String>;

    fn load_model(&self) -> Result<Self::Model> {
        Ok(())
    }

    fn run_inference(
        &self,
        batch: &Self::Batch,
        _model: &Self::Model,
        _inference_args: Option<&InferenceArgs>,
    ) -> Result<Vec<String>> {
        Ok(batch.clone())
    }

    fn get_batch_converter(&self) -> Self::Converter {
        VecBatchConverter::new()
    }

    fn get_batch_bounds(&self) -> BatchBounds {
        self.0
    }
}

/// `RunInference` with bounds that skip the checks of `BatchBounds::new`.
fn inference_with(
    min_batch_size: usize,
    max_batch_size: usize,
) -> RunInference<String, String, BoundsHandler> {
    RunInference::new(BoundsHandler(BatchBounds {
        min_batch_size,
        max_batch_size,
        max_batch_duration: None,
    }))
}

/// Bounds that are not valid fail `validate`, and `expand` does not panic.
#[test]
fn run_inference_records_bounds_that_are_not_valid() {
    let p = TestPipeline::new().without_run_enforcement();
    let words = p.apply("Inputs", Create::new(vec!["a".to_string()]));
    words.apply("Inference", inference_with(0, 4));
    let error = p.validate().unwrap_err().to_string();
    assert!(error.contains("min_batch_size must be >= 1"), "{error}");

    let p = TestPipeline::new().without_run_enforcement();
    let words = p.apply("Inputs", Create::new(vec!["a".to_string()]));
    words.apply("Inference", inference_with(5, 4).with_failures());
    let error = p.validate().unwrap_err().to_string();
    assert!(
        error.contains("max_batch_size must be >= min_batch_size"),
        "{error}"
    );
}

#[tokio::test]
async fn run_inference_executes_fn_model_handler() {
    let p = TestPipeline::new();
    let inputs = p.apply(
        "Inputs",
        Create::new(vec!["alpha".to_string(), "beta".to_string()]),
    );
    let handler = FnModelHandler::new(
        || Ok("FN:".to_string()),
        |batch: &[String], prefix: &String, _args| {
            Ok(batch
                .iter()
                .map(|s| format!("{prefix}{}", s.to_uppercase()))
                .collect())
        },
    )
    .with_batch_bounds(BatchBounds::new(1, 2));

    let predictions = inputs.apply("Inference", RunInference::new(handler));
    passert::that("AssertPredictions", &predictions).contains_in_any_order([
        PredictionResult::new("alpha".to_string(), "FN:ALPHA".to_string()),
        PredictionResult::new("beta".to_string(), "FN:BETA".to_string()),
    ]);

    p.run().await.expect("pipeline succeeds");
}
