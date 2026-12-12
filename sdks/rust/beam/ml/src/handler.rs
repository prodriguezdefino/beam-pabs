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

//! Model handler abstractions for model lifecycle, loading, batching, and inference.

use std::collections::HashMap;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use beam::coders::DefaultCoder;
use beam::transforms::{BatchConverter, VecBatchConverter};

/// Micro-batching bounds for a [`ModelHandler`]: minimum size, maximum size, flush time.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BatchBounds {
    /// Minimum elements required before dispatching a batch.
    pub min_batch_size: usize,
    /// Maximum elements allowed in a single batch.
    pub max_batch_size: usize,
    /// Maximum duration that an element can stay buffered in memory before a flush.
    pub max_batch_duration: Option<Duration>,
}

impl Default for BatchBounds {
    fn default() -> Self {
        Self {
            min_batch_size: 1,
            max_batch_size: 64,
            max_batch_duration: Some(Duration::from_millis(50)),
        }
    }
}

impl BatchBounds {
    /// Creates batch bounds with minimum and maximum batch sizes.
    ///
    /// # Panics
    ///
    /// Panics if `min_batch_size` is 0 or `max_batch_size < min_batch_size`.
    pub fn new(min_batch_size: usize, max_batch_size: usize) -> Self {
        assert!(min_batch_size >= 1, "min_batch_size must be >= 1");
        assert!(
            max_batch_size >= min_batch_size,
            "max_batch_size must be >= min_batch_size"
        );
        Self {
            min_batch_size,
            max_batch_size,
            max_batch_duration: None,
        }
    }

    /// Sets the maximum batch duration.
    pub fn with_duration(mut self, duration: Duration) -> Self {
        self.max_batch_duration = Some(duration);
        self
    }

    /// Sets the maximum batch duration in seconds.
    pub fn with_duration_secs(mut self, secs: f64) -> Self {
        self.max_batch_duration = Some(Duration::from_secs_f64(secs));
        self
    }
}

/// Optional inference parameters, for example generation parameters or thresholds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InferenceArgs {
    parameters: HashMap<String, String>,
}

impl InferenceArgs {
    pub fn new() -> Self {
        Self {
            parameters: HashMap::new(),
        }
    }

    /// Inserts a parameter key-value pair.
    pub fn with(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.parameters.insert(key.into(), value.into());
        self
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.parameters.get(key).map(|s| s.as_str())
    }

    /// Returns all parameters.
    pub fn all(&self) -> &HashMap<String, String> {
        &self.parameters
    }
}

/// Extension point defining how to load models, batch elements, and run inference.
pub trait ModelHandler<In: DefaultCoder, Out: DefaultCoder>: Clone + Send + Sync + 'static {
    /// Loaded model object held in worker memory during bundle processing.
    type Model: Send + Sync + 'static;
    /// Batch representation consumed by inference (`Vec<In>`, Arrow `RecordBatch`, etc.).
    type Batch: DefaultCoder;
    /// Converter mapping individual elements into the batch representation.
    type Converter: BatchConverter<In, Self::Batch>;

    /// Loads the model artifact. Called once per bundle processor, in `setup`.
    fn load_model(&self) -> beam::Result<Self::Model>;

    /// Runs inference on a batch. Must return one output per input, in input order.
    fn run_inference(
        &self,
        batch: &Self::Batch,
        model: &Self::Model,
        inference_args: Option<&InferenceArgs>,
    ) -> beam::Result<Vec<Out>>;

    /// Runs inference on a batch and gives one result for each input, in input order.
    ///
    /// [`RunInference::with_failures`](crate::RunInference::with_failures) calls it, so a failed
    /// element goes to the failure output alone. An `Err` for the batch fails every element. The
    /// default calls [`run_inference`](Self::run_inference). Override it when elements can fail
    /// apart.
    fn run_inference_per_element(
        &self,
        batch: &Self::Batch,
        model: &Self::Model,
        inference_args: Option<&InferenceArgs>,
    ) -> beam::Result<Vec<beam::Result<Out>>> {
        self.run_inference(batch, model, inference_args)
            .map(|outputs| outputs.into_iter().map(Ok).collect())
    }

    /// Returns the batch converter that gathers individual elements into `Self::Batch`.
    fn get_batch_converter(&self) -> Self::Converter;

    /// Returns the sizing and latency boundaries governing micro-batch formation.
    fn get_batch_bounds(&self) -> BatchBounds {
        BatchBounds::default()
    }

    /// Identifies the loaded model in the worker process.
    ///
    /// `RunInference` loads one model for each id and `Model` type, through
    /// [`WorkerModelCache::global`](crate::WorkerModelCache::global), and every `DoFn`
    /// instance shares it. The default `None` loads one model for each `DoFn` instance.
    fn model_id(&self) -> Option<String> {
        None
    }
}

/// Wraps a [`ModelHandler`] to run inference on `(K, In)` pairs and keep `K` with each
/// result.
pub struct KeyedModelHandler<K, In, Out, H> {
    inner: H,
    _marker: PhantomData<(K, In, Out)>,
}

impl<K, In, Out, H: Clone> Clone for KeyedModelHandler<K, In, Out, H> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _marker: PhantomData,
        }
    }
}

impl<K, In, Out, H> KeyedModelHandler<K, In, Out, H>
where
    K: DefaultCoder + Clone,
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    pub fn new(inner: H) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }

    /// Returns the underlying inner model handler.
    pub fn inner(&self) -> &H {
        &self.inner
    }
}

impl<K, In, Out, H> fmt::Debug for KeyedModelHandler<K, In, Out, H>
where
    H: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyedModelHandler")
            .field("inner", &self.inner)
            .finish()
    }
}

/// Batch converter for keyed inputs that batches the keys and delegates batching of values.
pub struct KeyedBatchConverter<K, In, B, C> {
    inner: C,
    _marker: PhantomData<(K, In, B)>,
}

impl<K, In, B, C: Clone> Clone for KeyedBatchConverter<K, In, B, C> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _marker: PhantomData,
        }
    }
}

impl<K, In, B, C> KeyedBatchConverter<K, In, B, C>
where
    K: DefaultCoder + Clone,
    In: DefaultCoder,
    B: DefaultCoder,
    C: BatchConverter<In, B>,
{
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }
}

impl<K, In, B, C> BatchConverter<(K, In), (Vec<K>, B)> for KeyedBatchConverter<K, In, B, C>
where
    K: DefaultCoder + Clone,
    In: DefaultCoder,
    B: DefaultCoder,
    C: BatchConverter<In, B>,
{
    type Buffer = (Vec<K>, C::Buffer);

    fn create_buffer(&self) -> Self::Buffer {
        (Vec::new(), self.inner.create_buffer())
    }

    fn push(&self, buffer: &mut Self::Buffer, element: (K, In)) -> beam::Result {
        buffer.0.push(element.0);
        self.inner.push(&mut buffer.1, element.1)
    }

    fn buffer_len(&self, buffer: &Self::Buffer) -> usize {
        buffer.0.len()
    }

    fn finish_batch(&self, buffer: Self::Buffer) -> beam::Result<(Vec<K>, B)> {
        let batch = self.inner.finish_batch(buffer.1)?;
        Ok((buffer.0, batch))
    }

    fn explode(&self, batch: (Vec<K>, B)) -> beam::Result<Vec<(K, In)>> {
        let values = self.inner.explode(batch.1)?;
        let keys = batch.0;
        if keys.len() != values.len() {
            return Err(format!(
                "Key count ({}) does not match element count ({})",
                keys.len(),
                values.len()
            )
            .into());
        }
        Ok(keys.into_iter().zip(values).collect())
    }
}

impl<K, In, Out, H> ModelHandler<(K, In), (K, Out)> for KeyedModelHandler<K, In, Out, H>
where
    K: DefaultCoder + Clone,
    In: DefaultCoder,
    Out: DefaultCoder,
    H: ModelHandler<In, Out>,
{
    type Model = H::Model;
    type Batch = (Vec<K>, H::Batch);
    type Converter = KeyedBatchConverter<K, In, H::Batch, H::Converter>;

    fn load_model(&self) -> beam::Result<Self::Model> {
        self.inner.load_model()
    }

    fn run_inference(
        &self,
        batch: &Self::Batch,
        model: &Self::Model,
        inference_args: Option<&InferenceArgs>,
    ) -> beam::Result<Vec<(K, Out)>> {
        let predictions = self.inner.run_inference(&batch.1, model, inference_args)?;
        if batch.0.len() != predictions.len() {
            return Err(format!(
                "Key count ({}) does not match prediction count ({})",
                batch.0.len(),
                predictions.len()
            )
            .into());
        }
        Ok(batch.0.clone().into_iter().zip(predictions).collect())
    }

    fn run_inference_per_element(
        &self,
        batch: &Self::Batch,
        model: &Self::Model,
        inference_args: Option<&InferenceArgs>,
    ) -> beam::Result<Vec<beam::Result<(K, Out)>>> {
        let results = self
            .inner
            .run_inference_per_element(&batch.1, model, inference_args)?;
        if batch.0.len() != results.len() {
            return Err(format!(
                "Key count ({}) does not match result count ({})",
                batch.0.len(),
                results.len()
            )
            .into());
        }
        Ok(batch
            .0
            .iter()
            .cloned()
            .zip(results)
            .map(|(key, result)| result.map(|output| (key, output)))
            .collect())
    }

    fn get_batch_converter(&self) -> Self::Converter {
        KeyedBatchConverter::new(self.inner.get_batch_converter())
    }

    fn get_batch_bounds(&self) -> BatchBounds {
        self.inner.get_batch_bounds()
    }

    fn model_id(&self) -> Option<String> {
        self.inner.model_id()
    }
}

/// Builds a [`ModelHandler`] from closures for model loading and batch inference.
pub struct FnModelHandler<In, Out, M, L, F> {
    load: Arc<L>,
    infer: Arc<F>,
    batch_bounds: BatchBounds,
    model_id: Option<String>,
    _marker: PhantomData<fn(In, &M) -> Out>,
}

impl<In, Out, M, L, F> Clone for FnModelHandler<In, Out, M, L, F> {
    fn clone(&self) -> Self {
        Self {
            load: Arc::clone(&self.load),
            infer: Arc::clone(&self.infer),
            batch_bounds: self.batch_bounds,
            model_id: self.model_id.clone(),
            _marker: PhantomData,
        }
    }
}

impl<In, Out, M, L, F> fmt::Debug for FnModelHandler<In, Out, M, L, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FnModelHandler")
            .field("batch_bounds", &self.batch_bounds)
            .field("model_id", &self.model_id)
            .finish_non_exhaustive()
    }
}

impl<In, Out, M, L, F> FnModelHandler<In, Out, M, L, F>
where
    In: DefaultCoder,
    Out: DefaultCoder,
    M: Send + Sync + 'static,
    L: Fn() -> beam::Result<M> + Send + Sync + 'static,
    F: Fn(&[In], &M, Option<&InferenceArgs>) -> beam::Result<Vec<Out>> + Send + Sync + 'static,
{
    /// Creates a handler from a model loader closure and a batch inference closure.
    pub fn new(load: L, infer: F) -> Self {
        Self {
            load: Arc::new(load),
            infer: Arc::new(infer),
            batch_bounds: BatchBounds::default(),
            model_id: None,
            _marker: PhantomData,
        }
    }

    /// Sets the micro-batching bounds.
    pub fn with_batch_bounds(mut self, batch_bounds: BatchBounds) -> Self {
        self.batch_bounds = batch_bounds;
        self
    }

    /// Sets the worker cache identifier so `DoFn` instances share one loaded model.
    pub fn with_model_id(mut self, model_id: impl Into<String>) -> Self {
        self.model_id = Some(model_id.into());
        self
    }
}

impl<In, Out, M, L, F> ModelHandler<In, Out> for FnModelHandler<In, Out, M, L, F>
where
    In: DefaultCoder,
    Out: DefaultCoder,
    M: Send + Sync + 'static,
    L: Fn() -> beam::Result<M> + Send + Sync + 'static,
    F: Fn(&[In], &M, Option<&InferenceArgs>) -> beam::Result<Vec<Out>> + Send + Sync + 'static,
{
    type Model = M;
    type Batch = Vec<In>;
    type Converter = VecBatchConverter<In>;

    fn load_model(&self) -> beam::Result<Self::Model> {
        (self.load)()
    }

    fn run_inference(
        &self,
        batch: &Self::Batch,
        model: &Self::Model,
        inference_args: Option<&InferenceArgs>,
    ) -> beam::Result<Vec<Out>> {
        (self.infer)(batch.as_slice(), model, inference_args)
    }

    fn get_batch_converter(&self) -> Self::Converter {
        VecBatchConverter::new()
    }

    fn get_batch_bounds(&self) -> BatchBounds {
        self.batch_bounds
    }

    fn model_id(&self) -> Option<String> {
        self.model_id.clone()
    }
}
