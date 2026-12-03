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

//! Cloud Bigtable write connector (`MutateRows` batching, partial-failure retries, and
//! rejected-row failure output): [`Write`] for `#[derive(BeamRow)]` mutations and
//! [`WriteRows`] for [`Row`]s.

#[doc(hidden)]
pub mod batch;
#[doc(hidden)]
pub mod decode;
mod options;
mod routed;
#[doc(hidden)]
pub mod writer;

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::destinations::{
    DestinationErrors, Direct, DirectRouting, Keyed, ResolveBytesFn, RouteKeyFn, RoutingMode,
    RowTemplate, encode_key_fn, failed_row_schema, kv_value_row_schema, resolve_decoded,
    routed_failure_schema, template_key_fn, template_name,
};
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, FieldType, Row, RowElement, Schema};
use beam::transforms::display_data::DisplayDataBuilder;
use beam::transforms::{PTransform, ParDo, ToRows, TryPTransform, WriteResult};
use beam::values::PCollection;
use beam::windowing::{GlobalWindows, WindowInto};

pub use self::batch::{
    DEFAULT_MAX_BYTES_PER_BATCH, DEFAULT_MAX_ELEMENTS_PER_BATCH, DEFAULT_MAX_IN_FLIGHT_BYTES,
    DEFAULT_MAX_IN_FLIGHT_REQUESTS,
};
pub use self::options::{DEFAULT_WRITE_ATTEMPT_TIMEOUT, WriteOptions};

use self::decode::MutationInputKind;
use self::routed::{RoutedWrite, ToElementFn, WriteRoutedMutationsFn};
use self::writer::WriteMutationsFn;

use crate::bigtable::client::BigtableClient;
use crate::bigtable::target::WriteTarget;

/// Returns the failure output [`Schema`] for rejected mutation rows of `input_schema`:
/// `(failed_row: ROW<input_schema>, error_message: STRING)`.
pub fn write_failure_schema(input_schema: &Schema) -> Schema {
    failed_row_schema(input_schema)
}

/// The settings of a write that do not depend on its input type.
#[derive(Clone)]
struct WriteSettings {
    options: WriteOptions,
    client: Option<Arc<BigtableClient>>,
    destination_errors: DestinationErrors,
}

impl WriteSettings {
    fn new(options: WriteOptions) -> Self {
        Self {
            options,
            client: None,
            destination_errors: DestinationErrors::Fail,
        }
    }

    /// The settings of a routed write of records `R`.
    fn routed<R>(
        &self,
        kind: MutationInputKind,
        input_schema: Arc<Schema>,
        resolve: ResolveBytesFn<WriteTarget>,
        route: Option<RouteKeyFn<R>>,
        to_element: ToElementFn<R>,
    ) -> RoutedWrite<R> {
        RoutedWrite {
            options: Arc::new(self.options.clone()),
            kind,
            routed_errors: Arc::new(routed_failure_schema(FieldType::row(Arc::clone(
                &input_schema,
            )))),
            input_schema,
            destination_errors: self.destination_errors,
            client: self.client.clone(),
            resolve,
            route,
            to_element,
        }
    }
}

/// Resolves a key with `resolve` over `base`, and checks the target one time for each key.
fn target_resolver<K: DefaultCoder>(
    base: WriteTarget,
    resolve: impl Fn(&K, &WriteTarget) -> beam::Result<WriteTarget> + Send + Sync + 'static,
) -> ResolveBytesFn<WriteTarget> {
    resolve_decoded(base, move |key: &K, base: &WriteTarget| {
        let target = resolve(key, base)?;
        target.validate()?;
        Ok(target)
    })
}

/// Resolves the name that a destination template gives, over `base`.
fn template_resolver(base: WriteTarget) -> ResolveBytesFn<WriteTarget> {
    Arc::new(move |key: &[u8]| base.resolve_template(template_name(key)?))
}

/// Converts a typed mutation into the mutation row that the decoders read.
fn typed_element<T: BeamRow>() -> ToElementFn<T> {
    |element| Ok(RowElement::Row(element.to_row()?))
}

fn failure_schema_for(input_schema: &Arc<Schema>, routed: bool) -> Schema {
    if routed {
        routed_failure_schema(FieldType::row(Arc::clone(input_schema)))
    } else {
        write_failure_schema(input_schema)
    }
}

fn invalid_write_result(pipeline: &Pipeline, err: beam::Error, err_schema: &Schema) -> WriteResult {
    let coder_id = pipeline.register_row_coder(err_schema);
    WriteResult {
        failures: pipeline.invalid_construction(err).output(&coder_id),
    }
}

fn expand_mutations(
    elements: &PCollection<RowElement>,
    settings: &WriteSettings,
    kind: MutationInputKind,
    input_schema: Arc<Schema>,
) -> WriteResult {
    let err_schema = Arc::new(write_failure_schema(&input_schema));
    let failures = elements
        .apply(
            "WriteMutations",
            ParDo::new(WriteMutationsFn::new(
                Arc::new(settings.options.clone()),
                kind,
                input_schema,
                Arc::clone(&err_schema),
                settings.client.clone(),
            )),
        )
        .with_row_schema(&err_schema);
    WriteResult { failures }
}

/// Rewindows `input` into the global window and writes each record to its target.
fn expand_routed<R: DefaultCoder, M: RoutingMode>(
    input: &PCollection<M::Input<R>>,
    write: RoutedWrite<R>,
) -> WriteResult {
    let routed_errors = Arc::clone(&write.routed_errors);
    let failures = input
        .apply("GlobalWindow", WindowInto::new(GlobalWindows))
        .apply(
            "WriteMutations",
            ParDo::new(WriteRoutedMutationsFn::<R, M>::new(Arc::new(write))),
        )
        .with_row_schema(&routed_errors);
    WriteResult { failures }
}

/// Writes `#[derive(BeamRow)]` mutations (`mutation_schema` or `batched_mutation_schema`) to
/// Cloud Bigtable with `Bigtable.MutateRows` and returns [`WriteResult`]. Its failures are
/// rows of [`write_failure_schema`], and a routed write adds `destination`.
///
/// A `SetCell` with a server-assigned timestamp (`timestamp_micros` unset or `-1`) is not
/// idempotent: a retry after an ambiguous failure can write a second cell version.
///
/// ```no_run
/// # use std::collections::HashMap;
/// # use beam::prelude::*;
/// # use beam::schema::BeamRow;
/// # use bytes::Bytes;
/// use beam_io_gcp::bigtable::{Write, WriteOptions};
///
/// #[derive(BeamRow, Clone, Debug)]
/// struct RowMutations {
///     key: Bytes,
///     mutations: Vec<HashMap<String, Bytes>>,
/// }
///
/// # fn f(mutations: PCollection<RowMutations>) {
/// let options = WriteOptions::from_table("my-project", "my-instance", "my-table");
/// let written = mutations.apply("WriteBigtable", Write::new(options));
/// // `written.failures` holds rejected mutation rows.
/// # }
/// ```
pub struct Write<T: 'static, M: RoutingMode = Direct> {
    settings: WriteSettings,
    routing: M::Routing<T, ResolveBytesFn<WriteTarget>>,
}

impl<T: 'static> Write<T, Direct> {
    /// Creates a [`Write`] transform with `options`.
    pub fn new(options: WriteOptions) -> Self {
        Self {
            settings: WriteSettings::new(options),
            routing: Ok(DirectRouting::Static),
        }
    }

    /// Writes each element to the target that `resolve` gives for the key `route(element)`.
    /// `resolve` also gets the target of the options, and runs one time for each key.
    pub fn with_destination<K: DefaultCoder>(
        mut self,
        route: impl Fn(&T) -> K + Send + Sync + 'static,
        resolve: impl Fn(&K, &WriteTarget) -> beam::Result<WriteTarget> + Send + Sync + 'static,
    ) -> Self {
        let resolve = target_resolver(self.settings.options.target.clone(), resolve);
        let route = encode_key_fn(route);
        self.routing =
            DirectRouting::replace(self.routing, DirectRouting::Route { route, resolve });
        self
    }

    /// Takes `(K, T)` pairs and writes each element to the target that `resolve` gives for
    /// its key.
    pub fn with_routed_input<K: DefaultCoder>(
        self,
        resolve: impl Fn(&K, &WriteTarget) -> beam::Result<WriteTarget> + Send + Sync + 'static,
    ) -> Write<T, Keyed<K>> {
        let resolve = target_resolver(self.settings.options.target.clone(), resolve);
        Write {
            settings: self.settings,
            routing: DirectRouting::into_keyed(self.routing, resolve),
        }
    }
}

impl<T: 'static, M: RoutingMode> Write<T, M> {
    /// Uses `client` instead of opening a new connection on the worker.
    pub fn with_client(mut self, client: Arc<BigtableClient>) -> Self {
        self.settings.client = Some(client);
        self
    }

    /// Sets what a routed write does when a target fails for good: a missing table, a denied
    /// permission or a request that is not valid. A static write ignores it.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.settings.destination_errors = destination_errors;
        self
    }
}

impl<T: 'static, M: RoutingMode> Clone for Write<T, M>
where
    M::Routing<T, ResolveBytesFn<WriteTarget>>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            settings: self.settings.clone(),
            routing: self.routing.clone(),
        }
    }
}

impl<T: BeamRow + DefaultCoder> Write<T, Direct> {
    fn try_expand_ref(&self, input: &PCollection<T>) -> beam::Result<WriteResult> {
        self.settings.options.validate()?;
        let input_schema = T::beam_schema();
        let kind = MutationInputKind::from_schema(&input_schema).map_err(beam::Error::msg)?;
        match &self.routing {
            Ok(DirectRouting::Static) => {
                let windowed = input.apply("GlobalWindow", WindowInto::new(GlobalWindows));
                let elements = windowed
                    .as_row_elements()
                    .unwrap_or_else(|| windowed.apply("ToRows", ToRows::new()).as_row_elements());
                Ok(expand_mutations(
                    &elements,
                    &self.settings,
                    kind,
                    input_schema,
                ))
            }
            Ok(DirectRouting::Route { route, resolve }) => {
                let write = self.settings.routed(
                    kind,
                    input_schema,
                    Arc::clone(resolve),
                    Some(Arc::clone(route)),
                    typed_element::<T>(),
                );
                Ok(expand_routed::<T, Direct>(input, write))
            }
            // Only `WriteRows` has `with_destination_template`.
            Ok(DirectRouting::Template(_)) => Err(beam::Error::msg(
                "a Bigtable destination template needs WriteRows",
            )),
            Err(err) => Err(beam::Error::from(*err)),
        }
    }
}

impl<T: BeamRow + DefaultCoder> TryPTransform<PCollection<T>> for Write<T, Direct> {
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.settings.options.populate_display_data(builder);
    }

    fn try_expand(self, input: &PCollection<T>) -> beam::Result<WriteResult> {
        self.try_expand_ref(input)
    }
}

/// An invalid [`WriteOptions`], input type `T` or routing is a construction error:
/// [`Pipeline::validate`] returns it, so the pipeline does not run.
///
/// [`Pipeline::validate`]: beam::pipeline::Pipeline::validate
impl<T: BeamRow + DefaultCoder> PTransform<PCollection<T>> for Write<T, Direct> {
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<T>) -> WriteResult {
        let routed = !matches!(self.routing, Ok(DirectRouting::Static));
        self.try_expand_ref(input).unwrap_or_else(|e| {
            let err_schema = failure_schema_for(&T::beam_schema(), routed);
            invalid_write_result(input.pipeline(), e, &err_schema)
        })
    }
}

impl<T: BeamRow + DefaultCoder, K: DefaultCoder> Write<T, Keyed<K>> {
    fn try_expand_ref(&self, input: &PCollection<(K, T)>) -> beam::Result<WriteResult> {
        self.settings.options.validate()?;
        let input_schema = T::beam_schema();
        let kind = MutationInputKind::from_schema(&input_schema).map_err(beam::Error::msg)?;
        let resolve = self
            .routing
            .as_ref()
            .map_err(|err| beam::Error::from(*err))?;
        let write = self.settings.routed(
            kind,
            input_schema,
            Arc::clone(resolve),
            None,
            typed_element::<T>(),
        );
        Ok(expand_routed::<T, Keyed<K>>(input, write))
    }
}

impl<T: BeamRow + DefaultCoder, K: DefaultCoder> TryPTransform<PCollection<(K, T)>>
    for Write<T, Keyed<K>>
{
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.settings.options.populate_display_data(builder);
    }

    fn try_expand(self, input: &PCollection<(K, T)>) -> beam::Result<WriteResult> {
        self.try_expand_ref(input)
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
        self.try_expand_ref(input).unwrap_or_else(|e| {
            let err_schema = failure_schema_for(&T::beam_schema(), true);
            invalid_write_result(input.pipeline(), e, &err_schema)
        })
    }
}

/// Writes mutation [`Row`]s (`mutation_schema` or `batched_mutation_schema`) to Cloud
/// Bigtable with `Bigtable.MutateRows` and returns [`WriteResult`]. Its failures are rows of
/// [`write_failure_schema`], and a routed write adds `destination`.
///
/// A `SetCell` with a server-assigned timestamp (`timestamp_micros` unset or `-1`) is not
/// idempotent: a retry after an ambiguous failure can write a second cell version.
pub struct WriteRows<M: RoutingMode = Direct> {
    settings: WriteSettings,
    routing: M::Routing<Row, ResolveBytesFn<WriteTarget>>,
}

impl WriteRows<Direct> {
    /// Creates a [`WriteRows`] transform with `options`.
    pub fn new(options: WriteOptions) -> Self {
        Self {
            settings: WriteSettings::new(options),
            routing: Ok(DirectRouting::Static),
        }
    }

    /// Writes each row to the target that `resolve` gives for the key `route(row)`.
    /// `resolve` also gets the target of the options, and runs one time for each key.
    pub fn with_destination<K: DefaultCoder>(
        mut self,
        route: impl Fn(&Row) -> K + Send + Sync + 'static,
        resolve: impl Fn(&K, &WriteTarget) -> beam::Result<WriteTarget> + Send + Sync + 'static,
    ) -> Self {
        let resolve = target_resolver(self.settings.options.target.clone(), resolve);
        let route = encode_key_fn(route);
        self.routing =
            DirectRouting::replace(self.routing, DirectRouting::Route { route, resolve });
        self
    }

    /// Writes each row to the target that `template` gives from the fields of the row.
    ///
    /// A name that starts with `projects/` is a full resource name. Another name replaces the
    /// table ID of the options target and keeps its authorized view. The rows are in the global
    /// window, so `{$WINDOW}` gives `GlobalWindow`.
    pub fn with_destination_template(mut self, template: impl Into<String>) -> Self {
        let template = DirectRouting::Template(template.into());
        self.routing = DirectRouting::replace(self.routing, template);
        self
    }

    /// Takes `(K, Row)` pairs and writes each row to the target that `resolve` gives for its
    /// key.
    pub fn with_routed_input<K: DefaultCoder>(
        self,
        resolve: impl Fn(&K, &WriteTarget) -> beam::Result<WriteTarget> + Send + Sync + 'static,
    ) -> WriteRows<Keyed<K>> {
        let resolve = target_resolver(self.settings.options.target.clone(), resolve);
        WriteRows {
            settings: self.settings,
            routing: DirectRouting::into_keyed(self.routing, resolve),
        }
    }
}

impl<M: RoutingMode> WriteRows<M> {
    /// Uses `client` instead of opening a new connection on the worker.
    pub fn with_client(mut self, client: Arc<BigtableClient>) -> Self {
        self.settings.client = Some(client);
        self
    }

    /// Sets what a routed write does when a target fails for good: a missing table, a denied
    /// permission or a request that is not valid. A static write ignores it.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.settings.destination_errors = destination_errors;
        self
    }
}

impl<M: RoutingMode> Clone for WriteRows<M>
where
    M::Routing<Row, ResolveBytesFn<WriteTarget>>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            settings: self.settings.clone(),
            routing: self.routing.clone(),
        }
    }
}

impl WriteRows<Direct> {
    fn try_expand_ref(&self, input: &PCollection<Row>) -> beam::Result<WriteResult> {
        self.settings.options.validate()?;
        let step = input.pipeline().scope_name().unwrap_or_default();
        let input_schema = input
            .row_schema()
            .ok_or_else(|| beam::Error::msg(format!("{step}: the input has no row schema")))?;
        let kind = MutationInputKind::from_schema(&input_schema).map_err(beam::Error::msg)?;
        match &self.routing {
            Ok(DirectRouting::Static) => {
                let elements = input
                    .apply("GlobalWindow", WindowInto::new(GlobalWindows))
                    .as_row_elements();
                Ok(expand_mutations(
                    &elements,
                    &self.settings,
                    kind,
                    input_schema,
                ))
            }
            Ok(DirectRouting::Route { route, resolve }) => {
                let write = self.settings.routed(
                    kind,
                    input_schema,
                    Arc::clone(resolve),
                    Some(Arc::clone(route)),
                    |row: Row| Ok(RowElement::Row(row)),
                );
                Ok(expand_routed::<Row, Direct>(input, write))
            }
            Ok(DirectRouting::Template(text)) => {
                let template = RowTemplate::new(text, &input_schema)?;
                let resolve = template_resolver(self.settings.options.target.clone());
                let route = template_key_fn::<RowElement>(template);
                let write = self
                    .settings
                    .routed(kind, input_schema, resolve, Some(route), Ok);
                Ok(expand_routed::<RowElement, Direct>(
                    &input.as_row_elements(),
                    write,
                ))
            }
            Err(err) => Err(beam::Error::from(*err)),
        }
    }
}

impl TryPTransform<PCollection<Row>> for WriteRows<Direct> {
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.settings.options.populate_display_data(builder);
        if let Ok(DirectRouting::Template(template)) = &self.routing {
            builder.add_text("destination_template", template);
        }
    }

    fn try_expand(self, input: &PCollection<Row>) -> beam::Result<WriteResult> {
        self.try_expand_ref(input)
    }
}

/// An invalid [`WriteOptions`], routing, destination template, or input schema is a
/// construction error: [`Pipeline::validate`] returns it, so the pipeline does not run.
///
/// [`Pipeline::validate`]: beam::pipeline::Pipeline::validate
impl PTransform<PCollection<Row>> for WriteRows<Direct> {
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<Row>) -> WriteResult {
        let routed = !matches!(self.routing, Ok(DirectRouting::Static));
        self.try_expand_ref(input).unwrap_or_else(|e| {
            // Without an input schema, the failure output carries an empty failed row schema.
            let input_schema = input
                .row_schema()
                .unwrap_or_else(|| Arc::new(Schema::new(Vec::new())));
            let err_schema = failure_schema_for(&input_schema, routed);
            invalid_write_result(input.pipeline(), e, &err_schema)
        })
    }
}

impl<K: DefaultCoder> WriteRows<Keyed<K>> {
    fn try_expand_ref(&self, input: &PCollection<(K, Row)>) -> beam::Result<WriteResult> {
        self.settings.options.validate()?;
        let step = input.pipeline().scope_name().unwrap_or_default();
        let input_schema = kv_value_row_schema(input)
            .ok_or_else(|| beam::Error::msg(format!("{step}: the input has no row schema")))?;
        let kind = MutationInputKind::from_schema(&input_schema).map_err(beam::Error::msg)?;
        let resolve = self
            .routing
            .as_ref()
            .map_err(|err| beam::Error::from(*err))?;
        let write =
            self.settings
                .routed(kind, input_schema, Arc::clone(resolve), None, |row: Row| {
                    Ok(RowElement::Row(row))
                });
        Ok(expand_routed::<Row, Keyed<K>>(input, write))
    }
}

impl<K: DefaultCoder> TryPTransform<PCollection<(K, Row)>> for WriteRows<Keyed<K>> {
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.settings.options.populate_display_data(builder);
    }

    fn try_expand(self, input: &PCollection<(K, Row)>) -> beam::Result<WriteResult> {
        self.try_expand_ref(input)
    }
}

impl<K: DefaultCoder> PTransform<PCollection<(K, Row)>> for WriteRows<Keyed<K>> {
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<(K, Row)>) -> WriteResult {
        self.try_expand_ref(input).unwrap_or_else(|e| {
            let input_schema =
                kv_value_row_schema(input).unwrap_or_else(|| Arc::new(Schema::new(Vec::new())));
            let err_schema = failure_schema_for(&input_schema, true);
            invalid_write_result(input.pipeline(), e, &err_schema)
        })
    }
}
