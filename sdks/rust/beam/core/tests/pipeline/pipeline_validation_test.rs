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

//! Integration tests for Apache Beam pipeline structural and semantic validation.
//!
//! Verifies detection of invalid DAG states, missing coders, windowing strategies,
//! unconnected inputs, missing sources, missing subtransforms, and corrupted combine payloads.

use std::collections::HashMap;

use beam_core::coders::DefaultCoder;
use beam_core::internals::PipelineInternals;
use beam_core::pipeline::{
    Pipeline, PipelineError, UNEXPANDED_PLACEHOLDER_ID, URN_COMBINE_PER_KEY, URN_PAR_DO,
};
use beam_core::transforms::{Create, Map, PTransform, WithFailures};
use beam_core::values::PCollection;
use beam_model::pipeline as proto;
use prost::Message;

#[test]
fn test_validation_fails_on_missing_coder() {
    let p = Pipeline::new();
    p.apply("Impulse", beam_core::transforms::Impulse::new());

    // Tamper with coder_id of pcollection.
    for pcoll in p.lock().components.pcollections.values_mut() {
        pcoll.coder_id = "non_existent_coder".to_string();
    }

    let err = p.validate().unwrap_err();
    match err {
        PipelineError::MissingCoder { .. } => (),
        other => panic!("Expected MissingCoder error, got {other:?}"),
    }
}

#[test]
fn test_validation_fails_on_missing_windowing_strategy() {
    let p = Pipeline::new();
    p.apply("Impulse", beam_core::transforms::Impulse::new());

    for pcoll in p.lock().components.pcollections.values_mut() {
        pcoll.windowing_strategy_id = "non_existent_ws".to_string();
    }

    let err = p.validate().unwrap_err();
    match err {
        PipelineError::MissingWindowingStrategy { .. } => (),
        other => panic!("Expected MissingWindowingStrategy error, got {other:?}"),
    }
}

#[test]
fn test_validation_fails_on_unconnected_input() {
    let p = Pipeline::new();
    p.apply("Impulse", beam_core::transforms::Impulse::new());

    // Add transform referencing non-existent input.
    let mut inputs = HashMap::new();
    inputs.insert("in".to_string(), "bogus_pcoll".to_string());
    p.add_transform(
        &p.unique_transform_name("BadTransform"),
        URN_PAR_DO,
        Vec::new(),
        inputs,
        HashMap::new(),
    );

    let err = p.validate().unwrap_err();
    match err {
        PipelineError::MissingInputPCollection {
            transform_id,
            pcollection_id,
            ..
        } => {
            assert!(transform_id.contains("BadTransform"));
            assert_eq!(pcollection_id, "bogus_pcoll");
        }
        other => panic!("Expected MissingInputPCollection error, got {other:?}"),
    }
}

#[test]
fn test_validation_fails_on_pipeline_without_source() {
    let p = Pipeline::new();

    // The transform has an input, so it is not a source. The referenced PCollection does not
    // exist, because root validation runs first and must reject the pipeline for having no
    // source.
    let mut inputs = HashMap::new();
    inputs.insert("in".to_string(), "pcoll_dummy".to_string());
    p.add_transform(
        &p.unique_transform_name("TransformWithoutSource"),
        URN_PAR_DO,
        Vec::new(),
        inputs,
        HashMap::new(),
    );

    match p.validate().unwrap_err() {
        PipelineError::InvalidRootTransform {
            transform_id,
            reason,
        } => {
            assert_eq!(transform_id, "TransformWithoutSource");
            assert!(
                reason.contains("at least one source transform"),
                "expected the missing-source rule to fire, got reason: {reason}"
            );
        }
        other => panic!("Expected InvalidRootTransform, got {other:?}"),
    }
}

#[test]
fn test_validation_fails_on_missing_subtransform() {
    let p = Pipeline::new();
    let impulse_out = p.apply("Impulse", beam_core::transforms::Impulse::new());

    let inputs = HashMap::from([("in".to_string(), impulse_out.id().to_string())]);
    let outputs = HashMap::from([("out".to_string(), impulse_out.id().to_string())]);
    p.add_composite_transform(
        &p.unique_transform_name("BadComposite"),
        None,
        Vec::new(),
        inputs,
        outputs,
        vec!["non_existent_subtransform".to_string()],
    );

    match p.validate() {
        Err(PipelineError::MissingSubtransform {
            transform_id,
            subtransform_id,
        }) => {
            assert_eq!(transform_id, "BadComposite");
            assert_eq!(subtransform_id, "non_existent_subtransform");
        }
        other => panic!("Expected MissingSubtransform, got {other:?}"),
    }
}

#[test]
fn test_validation_fails_on_invalid_combine_payload() {
    let p = Pipeline::new();
    let impulse_out = p.apply("Impulse", beam_core::transforms::Impulse::new());

    let inputs = HashMap::from([("in".to_string(), impulse_out.id().to_string())]);
    let outputs = HashMap::from([("out".to_string(), impulse_out.id().to_string())]);
    p.add_composite_transform(
        &p.unique_transform_name("CorruptedCombine"),
        Some(URN_COMBINE_PER_KEY),
        vec![0xFF, 0xFF],
        inputs,
        outputs,
        Vec::new(),
    );

    match p.validate() {
        Err(PipelineError::InvalidCombinePayload { transform_id, .. }) => {
            assert_eq!(transform_id, "CorruptedCombine");
        }
        other => panic!("Expected InvalidCombinePayload, got {other:?}"),
    }
}

#[test]
fn test_validation_fails_on_missing_accumulator_coder() {
    let p = Pipeline::new();
    let impulse_out = p.apply("Impulse", beam_core::transforms::Impulse::new());

    let payload = proto::CombinePayload {
        combine_fn: Some(proto::FunctionSpec {
            urn: String::new(),
            payload: Vec::new(),
        }),
        accumulator_coder_id: "non_existent_coder".to_string(),
    };
    let mut payload_bytes = Vec::new();
    payload.encode(&mut payload_bytes).unwrap();

    let inputs = HashMap::from([("in".to_string(), impulse_out.id().to_string())]);
    let outputs = HashMap::from([("out".to_string(), impulse_out.id().to_string())]);
    p.add_composite_transform(
        &p.unique_transform_name("MissingCoderCombine"),
        Some(URN_COMBINE_PER_KEY),
        payload_bytes,
        inputs,
        outputs,
        Vec::new(),
    );

    match p.validate() {
        Err(PipelineError::MissingAccumulatorCoder {
            transform_id,
            coder_id,
        }) => {
            assert_eq!(transform_id, "MissingCoderCombine");
            assert_eq!(coder_id, "non_existent_coder");
        }
        other => panic!("Expected MissingAccumulatorCoder, got {other:?}"),
    }
}

#[test]
fn test_validation_fails_on_invalid_source_transform() {
    let p = Pipeline::new();

    // Register a leaf transform with no inputs and a non-source URN.
    p.add_transform(
        &p.unique_transform_name("InvalidSourceParDo"),
        URN_PAR_DO,
        Vec::new(),
        HashMap::new(),
        HashMap::new(),
    );

    match p.validate() {
        Err(PipelineError::InvalidSourceTransform { transform_id, urn }) => {
            assert_eq!(transform_id, "InvalidSourceParDo");
            assert_eq!(urn, URN_PAR_DO);
        }
        other => panic!("Expected InvalidSourceTransform, got {other:?}"),
    }
}

#[test]
fn test_validation_fails_on_orphan_pcollection() {
    use beam_core::values::IsBounded;

    let p = Pipeline::new();
    p.apply("Impulse", beam_core::transforms::Impulse::new());

    // Register an orphan PCollection that is never produced by any transform.
    let coder_id = p.register_coder(beam_core::coders::URN_BYTES, Vec::new());
    let _orphan_id = p.add_pcollection::<Vec<u8>>("orphan_pcoll", &coder_id, IsBounded::Bounded);

    match p.validate() {
        Err(PipelineError::NoProducerPCollection { pcollection_id }) => {
            assert_eq!(pcollection_id, "orphan_pcoll");
        }
        other => panic!("Expected NoProducerPCollection, got {other:?}"),
    }
}

/// An unexpanded cross-language output is reported as an unexpanded transform.
///
/// Its coder and windowing strategy are placeholders until the expansion service replies.
/// So validation finds two dangling references. A missing-coder error would describe the
/// symptom and hide the cause: nothing expanded the transform.
#[test]
fn test_validation_names_an_unexpanded_cross_language_output() {
    let p = Pipeline::new();
    p.apply("Impulse", beam_core::transforms::Impulse::new());

    for pcoll in p.lock().components.pcollections.values_mut() {
        pcoll.coder_id = UNEXPANDED_PLACEHOLDER_ID.to_string();
        pcoll.windowing_strategy_id = UNEXPANDED_PLACEHOLDER_ID.to_string();
    }

    match p.validate().unwrap_err() {
        PipelineError::UnexpandedCrossLanguageOutput { .. } => (),
        other => panic!("Expected UnexpandedCrossLanguageOutput, got {other:?}"),
    }
}

#[test]
fn test_validation_reports_the_first_construction_error_before_graph_checks() {
    let p = Pipeline::new();
    let _ = p.apply("Impulse", beam_core::transforms::Impulse::new());
    assert_eq!(p.validate(), Ok(()));

    let error = |transform_id: &str| PipelineError::InvalidConstruction {
        transform_id: transform_id.to_string(),
        reason: "bad element".to_string(),
    };
    p.record_construction_error(error("First"));
    p.record_construction_error(error("Second"));
    assert_eq!(p.validate(), Err(error("First")));
}

#[test]
fn the_debug_view_of_the_graph_lists_the_construction_errors() {
    let p = Pipeline::new();
    p.record_construction_error(PipelineError::InvalidConstruction {
        transform_id: "Broken".to_string(),
        reason: "a recorded reason".to_string(),
    });
    let rendered = format!("{:?}", *p.lock());
    assert!(rendered.contains("construction_errors"), "{rendered}");
    assert!(rendered.contains("a recorded reason"), "{rendered}");
}

#[test]
fn test_validation_fails_with_no_root_transforms() {
    let p = Pipeline::new();
    let mut guard = p.lock();
    guard.components.transforms.insert(
        "cycle_t".to_string(),
        beam_model::pipeline::PTransform {
            unique_name: "cycle_t".to_string(),
            subtransforms: vec!["cycle_t".to_string()],
            ..Default::default()
        },
    );
    drop(guard);
    assert_eq!(p.validate(), Err(PipelineError::NoRootTransforms));
}

/// Records a configuration error and returns its input.
struct RecordsError;

impl PTransform<PCollection<i64>> for RecordsError {
    type Output = PCollection<i64>;

    fn expand(self, input: &PCollection<i64>) -> Self::Output {
        input.pipeline().record_invalid_construction("a bad option");
        input.clone()
    }
}

/// Records a configuration error and returns a placeholder output of strings.
struct ReturnsPlaceholder;

impl PTransform<PCollection<i64>> for ReturnsPlaceholder {
    type Output = PCollection<String>;

    fn expand(self, input: &PCollection<i64>) -> Self::Output {
        let pipeline = input.pipeline();
        let coder_id = String::register_coder(pipeline);
        pipeline
            .invalid_construction(format_args!("{} is not a table", "t"))
            .output(&coder_id)
    }
}

/// Applies `ReturnsPlaceholder` as `Broken`, so the error names the nested transform.
struct Outer;

impl PTransform<PCollection<i64>> for Outer {
    type Output = PCollection<String>;

    fn expand(self, input: &PCollection<i64>) -> Self::Output {
        input.apply("Broken", ReturnsPlaceholder)
    }
}

#[test]
fn record_invalid_construction_names_the_expanding_transform() {
    let p = Pipeline::new();
    let _ = p
        .apply("Create", Create::new(vec![1i64]))
        .apply("Configure", RecordsError);
    assert_eq!(
        p.validate(),
        Err(PipelineError::InvalidConstruction {
            transform_id: "Configure".to_string(),
            reason: "a bad option".to_string(),
        })
    );
}

#[test]
fn an_invalid_construction_output_takes_later_transforms() {
    let p = Pipeline::new();
    let placeholder = p
        .apply("Create", Create::new(vec![1i64]))
        .apply("Outer", Outer);
    let lengths = placeholder.apply("Length", Map::new(|s: String| s.len() as i64));

    assert_eq!(
        p.validate(),
        Err(PipelineError::InvalidConstruction {
            transform_id: "Outer/Broken".to_string(),
            reason: "t is not a table".to_string(),
        })
    );
    let components = p.to_proto().components.unwrap_or_default();
    let output = &components.pcollections[placeholder.id()];
    assert_eq!(output.unique_name, "Outer/Broken.out");
    assert_eq!(output.coder_id, placeholder.coder_id());
    let length = components
        .transforms
        .values()
        .find(|t| t.unique_name == "Length")
        .expect("the transform after the placeholder is in the graph");
    assert_eq!(
        length.inputs.values().next(),
        Some(&placeholder.id().to_string())
    );
    assert!(components.pcollections.contains_key(lengths.id()));
}

/// Records one construction error and returns two tagged placeholder outputs.
struct ReturnsTwoPlaceholders;

impl PTransform<PCollection<i64>> for ReturnsTwoPlaceholders {
    type Output = WithFailures<String, i64>;

    fn expand(self, input: &PCollection<i64>) -> Self::Output {
        let pipeline = input.pipeline();
        let str_coder = String::register_coder(pipeline);
        let int_coder = i64::register_coder(pipeline);
        let invalid = pipeline.invalid_construction("bad routing config");
        WithFailures {
            output: invalid.output(&str_coder),
            failures: invalid.output_with_tag("failures", &int_coder),
        }
    }
}

/// Applies `ReturnsTwoPlaceholders` inside a nested scope.
struct OuterMulti;

impl PTransform<PCollection<i64>> for OuterMulti {
    type Output = WithFailures<String, i64>;

    fn expand(self, input: &PCollection<i64>) -> Self::Output {
        input.apply("Multi", ReturnsTwoPlaceholders)
    }
}

#[test]
fn invalid_construction_supports_multiple_tagged_outputs_with_one_error() {
    let p = Pipeline::new();
    let WithFailures {
        output: ok,
        failures,
    } = p
        .apply("Create", Create::new(vec![1i64]))
        .apply("Outer", OuterMulti);
    let _ = ok.apply("OkLen", Map::new(|s: String| s.len() as i64));
    let _ = failures.apply("FailInc", Map::new(|n: i64| n + 1));

    assert_eq!(p.lock().construction_errors.len(), 1);
    assert_eq!(
        p.validate(),
        Err(PipelineError::InvalidConstruction {
            transform_id: "Outer/Multi".to_string(),
            reason: "bad routing config".to_string(),
        })
    );
    let components = p.to_proto().components.unwrap_or_default();
    assert_eq!(
        components.pcollections[ok.id()].unique_name,
        "Outer/Multi.out"
    );
    assert_eq!(
        components.pcollections[failures.id()].unique_name,
        "Outer/Multi.failures"
    );
    assert_eq!(components.pcollections[ok.id()].coder_id, ok.coder_id());
    assert_eq!(
        components.pcollections[failures.id()].coder_id,
        failures.coder_id()
    );
}
