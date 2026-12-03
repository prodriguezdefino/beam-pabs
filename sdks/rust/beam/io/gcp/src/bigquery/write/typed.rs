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

//! Typed [`Write<T>`] transform for `#[derive(BeamRow)]` values.

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::destinations::{
    DestinationErrors, Direct, DirectRouting, Keyed, RoutingMode, encode_key_fn,
};
use beam::schema::BeamRow;
use beam::transforms::display_data::DisplayDataBuilder;
use beam::transforms::{PTransform, TryPTransform, WriteResult};
use beam::values::PCollection;
use beam::windowing::{GlobalWindows, WindowInto};
use beam_io_arrow::BeamRowCodec;
use google_cloud_bigquery::client::Write as StorageWriteClient;
use google_cloud_bigquery_v2::client::TableService;

use super::options::WriteOptions;
use super::table::TableClientId;
use super::{SpecResolve, WriteConfig, invalid_write, is_routed, routing_error};

/// Writes values of a `#[derive(BeamRow)]` type to one or more BigQuery tables through the
/// Storage Write API, using the schema of `T`.
pub struct Write<T: 'static, M: RoutingMode = Direct> {
    config: WriteConfig,
    routing: M::Routing<T, SpecResolve>,
}

impl<T: 'static, M: RoutingMode> Clone for Write<T, M>
where
    M::Routing<T, SpecResolve>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            routing: self.routing.clone(),
        }
    }
}

impl<T: 'static> Write<T, Direct> {
    /// Writes to the table and settings in `options`.
    pub fn new(options: WriteOptions) -> Self {
        Self {
            config: WriteConfig::new(options),
            routing: Ok(DirectRouting::Static),
        }
    }

    /// Selects a destination key from each element with `route` and resolves the key and base
    /// `table_spec` to a destination table spec with `resolve`.
    pub fn with_destination<K: DefaultCoder>(
        mut self,
        route: impl Fn(&T) -> K + Send + Sync + 'static,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> Self {
        let next = DirectRouting::Route {
            route: encode_key_fn(route),
            resolve: self.config.spec_resolve(resolve),
        };
        self.routing = DirectRouting::replace(self.routing, next);
        self
    }

    /// Accepts a `PCollection<(K, T)>` and resolves each key and base `table_spec` to a
    /// destination table spec with `resolve`.
    pub fn with_routed_input<K: DefaultCoder>(
        self,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> Write<T, Keyed<K>> {
        let resolve = self.config.spec_resolve(resolve);
        Write {
            routing: DirectRouting::into_keyed(self.routing, resolve),
            config: self.config,
        }
    }
}

impl<T: 'static, M: RoutingMode> Write<T, M> {
    /// Writes with `client` instead of a client with Application Default Credentials, as
    /// [`WriteRows::with_client`](super::WriteRows::with_client) does.
    pub fn with_client(mut self, client: StorageWriteClient) -> Self {
        self.config.client = Some(Arc::new(client));
        self
    }

    /// Creates and checks the table with `tables`, as
    /// [`WriteRows::with_table_client`](super::WriteRows::with_table_client) does.
    pub fn with_table_client(mut self, tables: TableService) -> Self {
        self.config.tables = Some((TableClientId::unique(), tables));
        self
    }

    /// Sets what a routed write does when a table fails for good, as
    /// [`WriteRows::with_destination_errors`](super::WriteRows::with_destination_errors) does.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.config.destination_errors = Some(destination_errors);
        self
    }
}

impl<T: BeamRow + DefaultCoder> Write<T, Direct> {
    fn try_expand_ref(&self, input: &PCollection<T>) -> beam::Result<WriteResult> {
        let pipeline = input.pipeline();
        let step = pipeline.scope_name().unwrap_or_default();
        let routing = self
            .routing
            .as_ref()
            .map_err(|e| routing_error(*e, &step))?;
        match routing {
            DirectRouting::Static => self.config.expand_static(
                pipeline,
                input.is_bounded(),
                BeamRowCodec::<T>::new(),
                || input.apply("GlobalWindow", WindowInto::new(GlobalWindows)),
            ),
            DirectRouting::Route { route, resolve } => self.config.expand_routed::<_, _, Direct>(
                BeamRowCodec::<T>::new(),
                Arc::clone(resolve),
                Some(Arc::clone(route)),
                input,
            ),
            // `Write<T>` has no template setter, so only a `WriteRows` gets here.
            DirectRouting::Template(_) => Err(beam::Error::msg(
                "A typed BigQuery write takes no destination template: use WriteRows",
            )
            .context(&step)),
        }
    }
}

impl<T: BeamRow + DefaultCoder, K: DefaultCoder> Write<T, Keyed<K>> {
    fn try_expand_ref(&self, input: &PCollection<(K, T)>) -> beam::Result<WriteResult> {
        let pipeline = input.pipeline();
        let step = pipeline.scope_name().unwrap_or_default();
        let resolve = self
            .routing
            .as_ref()
            .map_err(|e| routing_error(*e, &step))?;
        self.config.expand_routed::<_, _, Keyed<K>>(
            BeamRowCodec::<T>::new(),
            Arc::clone(resolve),
            None,
            input,
        )
    }
}

impl<T: BeamRow + DefaultCoder> TryPTransform<PCollection<T>> for Write<T, Direct> {
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.config.options.populate_display_data(builder);
    }

    /// Fails if the options are invalid, the write has two routing settings, or the options
    /// set a triggering frequency for a bounded input.
    fn try_expand(self, input: &PCollection<T>) -> beam::Result<WriteResult> {
        self.try_expand_ref(input)
    }
}

impl<T: BeamRow + DefaultCoder, K: DefaultCoder> TryPTransform<PCollection<(K, T)>>
    for Write<T, Keyed<K>>
{
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.config.options.populate_display_data(builder);
    }

    /// Fails if the options are invalid, the write has two routing settings, or the options
    /// set a triggering frequency for a bounded input.
    fn try_expand(self, input: &PCollection<(K, T)>) -> beam::Result<WriteResult> {
        self.try_expand_ref(input)
    }
}

/// An expansion error is a construction error: [`Pipeline::validate`] returns it, so the
/// pipeline does not run. Use `try_apply` to get the error as a value.
///
/// [`Pipeline::validate`]: beam::pipeline::Pipeline::validate
impl<T: BeamRow + DefaultCoder> PTransform<PCollection<T>> for Write<T, Direct> {
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<T>) -> WriteResult {
        self.try_expand_ref(input).unwrap_or_else(|e| {
            invalid_write(
                input.pipeline(),
                T::beam_schema(),
                is_routed(&self.routing),
                e,
            )
        })
    }
}

impl<T: BeamRow + DefaultCoder, K: DefaultCoder> PTransform<PCollection<(K, T)>>
    for Write<T, Keyed<K>>
{
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<(K, T)>) -> WriteResult {
        self.try_expand_ref(input)
            .unwrap_or_else(|e| invalid_write(input.pipeline(), T::beam_schema(), true, e))
    }
}
