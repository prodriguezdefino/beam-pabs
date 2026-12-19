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

//! The `RunInference` transform for machine learning inference with micro-batching.

use std::marker::PhantomData;
use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::transforms::BatchConverter;
use beam::transforms::ProcessContext;
use beam::transforms::{BatchElements, Failure, Outputs, PTransform, WithFailures};
use beam::transforms::{DoFn, ParDo};
use beam::values::PCollection;

use crate::cache::WorkerModelCache;
use crate::handler::{InferenceArgs, ModelHandler};
use crate::prediction::PredictionResult;

fn load_or_cached_model<In, Out, H>(handler: &H) -> beam::Result<Arc<H::Model>>
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    let load = || {
        handler
            .load_model()
            .map_err(|e| e.context("Failed to load model"))
    };
    match handler.model_id() {
        // Handlers with the same id but other model types do not share an entry.
        Some(id) => WorkerModelCache::global()
            .get_or_load(&format!("{}:{id}", std::any::type_name::<H::Model>()), load),
        None => load().map(Arc::new),
    }
}

/// Transform that runs machine learning inference over a [`PCollection`].
///
/// Batches elements using bounds from [`ModelHandler`], loads the model on worker
/// startup, invokes inference, and emits [`PredictionResult`] values.
pub struct RunInference<In, Out, H> {
    handler: H,
    inference_args: Option<InferenceArgs>,
    _marker: PhantomData<(In, Out)>,
}

impl<In, Out, H> RunInference<In, Out, H>
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    /// Creates a new `RunInference` transform.
    pub fn new(handler: H) -> Self {
        Self {
            handler,
            inference_args: None,
            _marker: PhantomData,
        }
    }

    /// Sets optional inference arguments.
    pub fn with_inference_args(mut self, args: InferenceArgs) -> Self {
        self.inference_args = Some(args);
        self
    }

    /// Routes failed elements to a failure output instead of failing the bundle.
    pub fn with_failures(self) -> RunInferenceWithFailures<In, Out, H> {
        RunInferenceWithFailures {
            handler: self.handler,
            inference_args: self.inference_args,
            _marker: PhantomData,
        }
    }
}

/// Builds the batching step for `handler`.
fn batch_elements_for<In, Out, H>(
    handler: &H,
) -> (BatchElements<In, H::Batch, H::Converter>, H::Converter)
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    let bounds = handler.get_batch_bounds();
    let converter = handler.get_batch_converter();
    let batch_elements = BatchElements::new(bounds.min_batch_size, bounds.max_batch_size)
        .with_converter(converter.clone());
    let batch_elements = bounds
        .max_batch_duration
        .into_iter()
        .fold(batch_elements, BatchElements::with_max_batch_duration);
    (batch_elements, converter)
}

impl<In, Out, H> PTransform<PCollection<In>> for RunInference<In, Out, H>
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    type Output = PCollection<PredictionResult<In, Out>>;

    fn expand(self, input: &PCollection<In>) -> PCollection<PredictionResult<In, Out>> {
        let (batch_elements, converter) = batch_elements_for(&self.handler);
        let batched = input.apply("BatchElements", batch_elements);

        let do_fn = RunInferenceDoFn::<In, Out, H, Strict>::new(
            self.handler,
            converter,
            self.inference_args,
        );

        batched.apply("Predict", ParDo::new(do_fn))
    }
}

/// Multi-output `RunInference` that routes failed elements to a failure output apart from
/// successful predictions.
pub struct RunInferenceWithFailures<In, Out, H> {
    handler: H,
    inference_args: Option<InferenceArgs>,
    _marker: PhantomData<(In, Out)>,
}

impl<In, Out, H> PTransform<PCollection<In>> for RunInferenceWithFailures<In, Out, H>
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    type Output = WithFailures<PredictionResult<In, Out>, Failure<In>>;

    fn expand(self, input: &PCollection<In>) -> Self::Output {
        let (batch_elements, converter) = batch_elements_for(&self.handler);

        let do_fn = RunInferenceDoFn::<In, Out, H, WithFailureOutput>::new(
            self.handler,
            converter,
            self.inference_args,
        );

        input
            .apply("BatchElements", batch_elements)
            .apply("PredictWithDLQ", ParDo::new(do_fn))
    }
}

/// How [`RunInferenceDoFn`] invokes inference and emits outputs or failures.
trait InferenceMode<In, Out, H>: 'static
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    type Out: Outputs;

    fn run_and_emit(
        handler: &H,
        converter: &H::Converter,
        model: &H::Model,
        inference_args: Option<&InferenceArgs>,
        batch: H::Batch,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> beam::Result;
}

fn explode_matching<In, Out, H>(
    converter: &H::Converter,
    batch: H::Batch,
    expected_len: usize,
    label: &str,
) -> beam::Result<Vec<In>>
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    let inputs = converter
        .explode(batch)
        .map_err(|e| e.context("Failed to explode input batch"))?;
    if inputs.len() != expected_len {
        return Err(format!(
            "Model {label} count ({expected_len}) does not match input element count ({})",
            inputs.len()
        )
        .into());
    }
    Ok(inputs)
}

struct Strict;

impl<In, Out, H> InferenceMode<In, Out, H> for Strict
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    type Out = PredictionResult<In, Out>;

    fn run_and_emit(
        handler: &H,
        converter: &H::Converter,
        model: &H::Model,
        inference_args: Option<&InferenceArgs>,
        batch: H::Batch,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> beam::Result {
        let predictions = handler
            .run_inference(&batch, model, inference_args)
            .map_err(|e| e.context("Inference failed"))?;
        let inputs =
            explode_matching::<In, Out, H>(converter, batch, predictions.len(), "prediction")?;
        inputs
            .into_iter()
            .zip(predictions)
            .try_for_each(|(input, output)| ctx.emit(PredictionResult::new(input, output)))
    }
}

struct WithFailureOutput;

impl<In, Out, H> InferenceMode<In, Out, H> for WithFailureOutput
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    type Out = Result<PredictionResult<In, Out>, Failure<In>>;

    fn run_and_emit(
        handler: &H,
        converter: &H::Converter,
        model: &H::Model,
        inference_args: Option<&InferenceArgs>,
        batch: H::Batch,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> beam::Result {
        match handler.run_inference_per_element(&batch, model, inference_args) {
            Ok(results) => {
                let inputs =
                    explode_matching::<In, Out, H>(converter, batch, results.len(), "result")?;
                inputs
                    .into_iter()
                    .zip(results)
                    .try_for_each(|(input, result)| {
                        ctx.emit(match result {
                            Ok(output) => Ok(PredictionResult::new(input, output)),
                            Err(err) => Err(Failure::new(input, err.to_string())),
                        })
                    })
            }
            Err(err) => {
                let err_msg = err.to_string();
                let inputs = converter
                    .explode(batch)
                    .map_err(|e| e.context("Failed to explode batch for DLQ"))?;
                inputs
                    .into_iter()
                    .try_for_each(|input| ctx.emit(Err(Failure::new(input, err_msg.clone()))))
            }
        }
    }
}

struct RunInferenceDoFn<In: DefaultCoder, Out: DefaultCoder, H: ModelHandler<In, Out>, M> {
    handler: H,
    converter: H::Converter,
    inference_args: Option<InferenceArgs>,
    model: Option<Arc<H::Model>>,
    _marker: PhantomData<fn(In, Out) -> M>,
}

impl<In: DefaultCoder, Out: DefaultCoder, H: ModelHandler<In, Out>, M>
    RunInferenceDoFn<In, Out, H, M>
{
    fn new(handler: H, converter: H::Converter, inference_args: Option<InferenceArgs>) -> Self {
        Self {
            handler,
            converter,
            inference_args,
            model: None,
            _marker: PhantomData,
        }
    }
}

impl<In: DefaultCoder, Out: DefaultCoder, H: ModelHandler<In, Out>, M> Clone
    for RunInferenceDoFn<In, Out, H, M>
{
    fn clone(&self) -> Self {
        Self {
            handler: self.handler.clone(),
            converter: self.converter.clone(),
            inference_args: self.inference_args.clone(),
            model: self.model.clone(),
            _marker: PhantomData,
        }
    }
}

impl<In, Out, H, M> DoFn for RunInferenceDoFn<In, Out, H, M>
where
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
    M: InferenceMode<In, Out, H>,
{
    type In = H::Batch;
    type Out = M::Out;

    fn setup(&mut self) -> beam::Result {
        self.model = Some(load_or_cached_model(&self.handler)?);
        Ok(())
    }

    fn process_element(
        &mut self,
        batch: Self::In,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> beam::Result {
        let model = self
            .model
            .as_ref()
            .ok_or_else(|| "Model was not loaded during setup".to_string())?;
        M::run_and_emit(
            &self.handler,
            &self.converter,
            model,
            self.inference_args.as_ref(),
            batch,
            ctx,
        )
    }
}
