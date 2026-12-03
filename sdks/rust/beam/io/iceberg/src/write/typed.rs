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

//! Typed [`Write<T>`] transform for `#[derive(BeamRow)]` structs.

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::destinations::{
    DestinationErrors, Direct, DirectRouting, Keyed, RoutingMode, encode_key_fn,
};
use beam::schema::BeamRow;
use beam::transforms::display_data::DisplayDataBuilder;
use beam::transforms::{PTransform, TryPTransform};
use beam::values::PCollection;
use beam_io_arrow::{BeamRowCodec, RowCodec};

use super::encode::TableResolve;
use super::options::WriteOptions;
use super::routed::RoutedWrite;
use super::{WriteResult, build_static, invalid, table_resolve};

/// Appends a `PCollection<T>` of a `#[derive(BeamRow)]` struct to Iceberg tables, or a
/// `PCollection<(K, T)>` after [`with_routed_input`](Write::with_routed_input).
pub struct Write<T: 'static, M: RoutingMode = Direct> {
    options: WriteOptions,
    client: Option<Arc<dyn iceberg::Catalog>>,
    routing: M::Routing<T, TableResolve>,
    destination_errors: DestinationErrors,
}

impl<T: 'static, M: RoutingMode> Clone for Write<T, M>
where
    M::Routing<T, TableResolve>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            options: self.options.clone(),
            client: self.client.clone(),
            routing: self.routing.clone(),
            destination_errors: self.destination_errors,
        }
    }
}

impl<T: 'static> Write<T, Direct> {
    /// Writes to the table of `options`.
    pub fn new(options: WriteOptions) -> Self {
        Self {
            options,
            client: None,
            routing: Ok(DirectRouting::Static),
            destination_errors: DestinationErrors::Fail,
        }
    }

    /// Writes each element to the table that `resolve` gives for the key `route(&element)`
    /// and the table name of the options.
    pub fn with_destination<K: DefaultCoder>(
        mut self,
        route: impl Fn(&T) -> K + Send + Sync + 'static,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> Self {
        let next = DirectRouting::Route {
            route: encode_key_fn(route),
            resolve: table_resolve(&self.options, resolve),
        };
        self.routing = DirectRouting::replace(self.routing, next);
        self
    }

    /// Takes a `PCollection<(K, T)>`, and writes each element to the table that `resolve`
    /// gives for its key and the table name of the options.
    pub fn with_routed_input<K: DefaultCoder>(
        self,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> Write<T, Keyed<K>> {
        let resolve = table_resolve(&self.options, resolve);
        Write {
            options: self.options,
            client: self.client,
            routing: DirectRouting::into_keyed(self.routing, resolve),
            destination_errors: self.destination_errors,
        }
    }
}

impl<T: 'static, M: RoutingMode> Write<T, M> {
    /// Uses `client` for the catalog calls instead of the REST catalog of the options. The
    /// steps hold the client in memory, so use it only with a runner that runs the workers in
    /// this process, for example Prism in loopback mode.
    pub fn with_client(mut self, client: Arc<dyn iceberg::Catalog>) -> Self {
        self.client = Some(client);
        self
    }

    /// Sets what a routed write does with the elements of a table that fails for good, such
    /// as a table that it cannot load or create. Default: [`DestinationErrors::Fail`]. A
    /// static write has no effect from it.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.destination_errors = destination_errors;
        self
    }
}

impl<T: BeamRow + DefaultCoder + Send + Sync + 'static> TryPTransform<PCollection<T>>
    for Write<T, Direct>
{
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.options.populate_display_data(builder);
    }

    fn try_expand(self, input: &PCollection<T>) -> beam::Result<WriteResult> {
        let Self {
            options,
            client,
            routing,
            destination_errors,
        } = self;
        let codec: Arc<dyn RowCodec<T>> = Arc::new(BeamRowCodec::<T>::new());
        match routing? {
            DirectRouting::Static => build_static(input, codec, &options, client.as_ref()),
            DirectRouting::Route { route, resolve } => RoutedWrite::<T, Direct>::new(
                codec,
                &options,
                client.as_ref(),
                resolve,
                destination_errors,
            )?
            .with_route(route)
            .apply(input, &options),
            DirectRouting::Template(_) => Err(beam::Error::msg(
                "A write of typed elements takes no destination template",
            )),
        }
    }
}

impl<T: BeamRow + DefaultCoder + Send + Sync + 'static> PTransform<PCollection<T>>
    for Write<T, Direct>
{
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<T>) -> WriteResult {
        let routed = !matches!(self.routing, Ok(DirectRouting::Static));
        self.try_expand(input)
            .unwrap_or_else(|error| invalid(input.pipeline(), &T::beam_schema(), routed, error))
    }
}

impl<K: DefaultCoder, T: BeamRow + DefaultCoder + Send + Sync + 'static>
    TryPTransform<PCollection<(K, T)>> for Write<T, Keyed<K>>
{
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.options.populate_display_data(builder);
    }

    fn try_expand(self, input: &PCollection<(K, T)>) -> beam::Result<WriteResult> {
        let Self {
            options,
            client,
            routing,
            destination_errors,
        } = self;
        let codec: Arc<dyn RowCodec<T>> = Arc::new(BeamRowCodec::<T>::new());
        RoutedWrite::<T, Keyed<K>>::new(
            codec,
            &options,
            client.as_ref(),
            routing?,
            destination_errors,
        )?
        .apply(input, &options)
    }
}

impl<K: DefaultCoder, T: BeamRow + DefaultCoder + Send + Sync + 'static>
    PTransform<PCollection<(K, T)>> for Write<T, Keyed<K>>
{
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<(K, T)>) -> WriteResult {
        self.try_expand(input)
            .unwrap_or_else(|error| invalid(input.pipeline(), &T::beam_schema(), true, error))
    }
}
