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

//! Writes the elements of a PCollection to one or more Kafka topics, at least once.
//!
//! [`Write`] sends each element as one record of its [`Encoder`]: by default a `Vec<u8>` as
//! the record value ([`Raw`]), or a codec of [`codec`](super::codec), or an encoder of its
//! own. Dynamic destinations route elements with [`Write::with_destination`],
//! [`Write::with_routed_input`] or [`Write::with_destination_template`]. The elements need no
//! shuffle: each bundle sends its records on a shared producer and waits until Kafka confirms
//! them. A failed bundle is retried, so a record can be written more than once.
//!
//! Elements that do not convert, elements whose topic resolution fails, and elements of records
//! that Kafka rejects go to the failure output with the reason. A topic that Kafka rejects for
//! good fails the bundle, or sends its records to the failure output with
//! [`Write::with_destination_errors`].
//!
//! ```no_run
//! use beam::prelude::*;
//! use beam::schema::Row;
//! use beam_io_kafka::codec::Json;
//! use beam_io_kafka::{Write, WriteOptions};
//!
//! # fn values() -> PCollection<Vec<u8>> { unimplemented!() }
//! # fn rows() -> PCollection<Row> { unimplemented!() }
//! let options = WriteOptions::new("broker-1:9092", "events");
//! let failed_values = values().apply("WriteValues", Write::new(options.clone())).failures;
//! let failed_rows = rows()
//!     .apply("WriteRows", Write::new(options).with_encoder(Json::new()))
//!     .failures;
//! ```

#[doc(hidden)]
pub mod delivery;
mod pending;
#[doc(hidden)]
pub mod produce;
mod routed;
#[doc(hidden)]
pub mod writer;

use std::fmt;
use std::sync::Arc;

use beam::Instant;
use beam::coders::{DefaultCoder, extract_row_schema};
use beam::destinations::{
    DestinationErrors, Direct, DirectRouting, Keyed, ResolveBytesFn, RouteKeyFn, RoutingError,
    RoutingMode, RowTemplate, encode_key_fn, kv_value_row_schema, resolve_decoded,
    routed_failure_schema, template_key_fn, template_name,
};
use beam::internals::PipelineInternals;
use beam::pipeline::Pipeline;
use beam::schema::{RowElement, Schema};
use beam::transforms::display_data::{DisplayDataBuilder, HasDisplayData};
use beam::transforms::{
    BundleWindows, FinishBundleContext, Outputs, PTransform, ParDo, TryPTransform, WriteResult,
};
use beam::values::PCollection;
use beam::windowing::{BoundedWindow, GlobalWindow, GlobalWindows, WindowInto};

use super::client::{Auth, Connection};
use super::codec::{Encoder, Raw, RowEncoder};
use super::write_failure_schema;
use routed::RoutedWriteFn;
use writer::{Target, WriteFn, WriteMode};

/// The compression codec of the record batches of the producer (`compression.type`).
///
/// Kafka consumers read every codec from the header of the record batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Compression {
    /// Record batches with no compression (`"none"`).
    #[default]
    None,
    /// Gzip compression (`"gzip"`).
    Gzip,
    /// Snappy compression (`"snappy"`).
    Snappy,
    /// LZ4 frame compression (`"lz4"`).
    Lz4,
    /// Zstandard compression (`"zstd"`).
    Zstd,
}

impl Compression {
    /// The value of the Kafka property `compression.type`.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }
}

/// The cluster and the topic of a write.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteOptions {
    pub(crate) connection: Connection,
    pub(crate) topic: String,
}

impl WriteOptions {
    pub fn new(bootstrap_servers: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            connection: Connection::new(bootstrap_servers),
            topic: topic.into(),
        }
    }

    /// Returns the cluster connection.
    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    /// Returns the topic name.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Sets the librdkafka producer properties. They replace the producer defaults
    /// `enable.idempotence=true` and `acks=all` when they set the same names.
    pub fn with_producer_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.connection.properties.extend(properties);
        self
    }

    /// Sets the producer record batch compression codec (`compression.type`).
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.connection.properties.insert(
            "compression.type".to_string(),
            compression.as_str().to_string(),
        );
        self
    }

    /// Authenticates with Google Application Default Credentials, for Google Cloud Managed
    /// Service for Apache Kafka. See [`Auth::GoogleAdc`].
    pub fn with_google_auth(mut self) -> Self {
        self.connection.auth = Auth::GoogleAdc;
        self
    }

    /// Fails if the connection is not valid or the topic is empty.
    pub fn validate(&self) -> beam::Result {
        self.connection.validate()?;
        if self.topic.trim().is_empty() {
            Err(beam::Error::msg("Set the topic"))
        } else {
            Ok(())
        }
    }
}

/// Writes the elements of a PCollection to Kafka topics as the records of an [`Encoder`] (by
/// default [`Raw`]). [`WriteResult::failures`] holds the rejected elements as rows of
/// [`write_failure_schema`], or of [`routed_failure_schema`] with the topic on a routed write.
///
/// `M` is the input mode: [`Direct`] for plain elements, or [`Keyed`] for the pairs of
/// [`Write::with_routed_input`].
pub struct Write<E: Encoder = Raw, M: RoutingMode = Direct> {
    options: WriteOptions,
    encoder: E,
    routing: M::Routing<E::Input, ResolveBytesFn<String>>,
    /// Builds the route of a destination template from the input schema. Only a row encoder
    /// sets it, in `with_destination_template`.
    template_route: Option<TemplateRouteFn<E::Element>>,
    destination_errors: DestinationErrors,
    mode: WriteMode,
}

/// Builds the route of a destination template for the row schema of the input.
type TemplateRouteFn<T> = fn(&str, &Schema) -> beam::Result<RouteKeyFn<T>>;

/// The route of a destination template over encoded rows.
fn row_template_route(template: &str, schema: &Schema) -> beam::Result<RouteKeyFn<RowElement>> {
    Ok(template_key_fn(RowTemplate::new(template, schema)?))
}

/// The expansion error of a routing setting that the write cannot take. Only `with_encoder`
/// changes the element type of a Kafka write.
fn routing_error(error: RoutingError) -> beam::Error {
    match error {
        RoutingError::AlreadySet => beam::Error::from(error),
        RoutingError::InputChanged => beam::Error::msg(
            "call with_encoder before with_destination or with_destination_template",
        ),
    }
}

impl<E, M> Clone for Write<E, M>
where
    E: Encoder,
    M: RoutingMode,
    M::Routing<E::Input, ResolveBytesFn<String>>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            options: self.options.clone(),
            encoder: self.encoder.clone(),
            routing: self.routing.clone(),
            template_route: self.template_route,
            destination_errors: self.destination_errors,
            mode: self.mode,
        }
    }
}

impl<E: Encoder + fmt::Debug, M: RoutingMode> fmt::Debug for Write<E, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Write")
            .field("options", &self.options)
            .field("encoder", &self.encoder)
            .field("destination_errors", &self.destination_errors)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl Write<Raw, Direct> {
    /// The write of `Vec<u8>` elements as record values to the topic of `options`.
    pub fn new(options: WriteOptions) -> Self {
        Self {
            options,
            encoder: Raw,
            routing: Ok(DirectRouting::Static),
            template_route: None,
            destination_errors: DestinationErrors::default(),
            mode: WriteMode::Failures,
        }
    }
}

impl<E: Encoder, M: RoutingMode> Write<E, M> {
    /// Sets what a routed write does when Kafka rejects a topic for good: a name that is not
    /// valid, an unknown topic or a denied topic. A static write always fails the bundle.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.destination_errors = destination_errors;
        self
    }

    /// Fails the bundle on the first element that does not convert or that Kafka rejects,
    /// instead of sending it to [`WriteResult::failures`]. Drops each element right after
    /// librdkafka copies its bytes and avoids per-record delivery slots.
    pub fn without_failures(mut self) -> Self {
        self.mode = WriteMode::Strict;
        self
    }

    fn add_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text(
            "bootstrap_servers",
            &self.options.connection.bootstrap_servers,
        );
        if !self.options.topic.is_empty() {
            builder.add_text("topic", &self.options.topic);
        }
    }

    /// Fails if the connection is not valid or the encoder cannot write to routed topics.
    fn check_routed(&self) -> beam::Result {
        self.options.connection.validate()?;
        self.encoder.check_routed_write()
    }

    fn target(&self, errors: &Arc<Schema>) -> Arc<Target> {
        Arc::new(Target {
            connection: self.options.connection.clone(),
            topic: self.options.topic.clone(),
            errors: Arc::clone(errors),
            destination_errors: self.destination_errors,
            mode: self.mode,
        })
    }
}

impl<E: Encoder> HasDisplayData for Write<E, Direct> {
    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.add_display_data(builder);
        if let Ok(DirectRouting::Template(template)) = &self.routing {
            builder.add_text("destination_template", template);
        }
    }
}

impl<E: Encoder, K: DefaultCoder> HasDisplayData for Write<E, Keyed<K>> {
    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.add_display_data(builder);
    }
}

impl<E: Encoder> Write<E, Direct> {
    /// The same write, with the records of `encoder`.
    ///
    /// Call it before `with_destination` and `with_destination_template`: a write that has
    /// a route or a template already fails the expansion.
    pub fn with_encoder<E2: Encoder>(self, encoder: E2) -> Write<E2, Direct> {
        Write {
            options: self.options,
            encoder,
            routing: DirectRouting::retype(self.routing),
            template_route: None,
            destination_errors: self.destination_errors,
            mode: self.mode,
        }
    }

    /// Routes each element with `route`, and gives the topic of each distinct key with
    /// `resolve(&key, base_topic)`.
    pub fn with_destination<K: DefaultCoder>(
        mut self,
        route: impl Fn(&E::Input) -> K + Send + Sync + 'static,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> Self {
        let base = self.options.topic.clone();
        let next = DirectRouting::Route {
            route: encode_key_fn(route),
            resolve: resolve_decoded(base, move |key: &K, base: &String| {
                resolve(key, base.as_str())
            }),
        };
        self.routing = DirectRouting::replace(self.routing, next);
        self
    }

    /// Writes `(K, Input)` pairs, and gives the topic of each distinct `K` with
    /// `resolve(&key, base_topic)`.
    pub fn with_routed_input<K: DefaultCoder>(
        self,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> Write<E, Keyed<K>> {
        let base = self.options.topic.clone();
        let resolve = resolve_decoded(base, move |key: &K, base: &String| {
            resolve(key, base.as_str())
        });
        Write {
            options: self.options,
            encoder: self.encoder,
            routing: DirectRouting::into_keyed(self.routing, resolve),
            template_route: None,
            destination_errors: self.destination_errors,
            mode: self.mode,
        }
    }
}

impl<E: RowEncoder> Write<E, Direct> {
    /// Routes each row to the topic that `template` gives from its fields, for example
    /// `"events.{region}.{$YYYY}"`. The template reads encoded rows with no decode. The rows
    /// are in the global window, so `{$WINDOW}` gives `GlobalWindow`.
    pub fn with_destination_template(mut self, template: impl Into<String>) -> Self {
        let next = DirectRouting::Template(template.into());
        self.routing = DirectRouting::replace(self.routing, next);
        self.template_route = Some(row_template_route);
        self
    }
}

impl<E: Encoder> Write<E, Direct>
where
    E::Input: DefaultCoder,
{
    fn try_expand_direct(&self, input: &PCollection<E::Input>) -> beam::Result<WriteResult> {
        input.pipeline().record_display_data(self);
        let step = input.pipeline().scope_name().unwrap_or_default();
        let context = |e: beam::Error| e.context(&step);
        let routing = self
            .routing
            .as_ref()
            .map_err(|e| context(routing_error(*e)))?;
        match routing {
            DirectRouting::Static => {
                self.options.validate().map_err(&context)?;
                // `finish_bundle` emits the rejected elements in the global window.
                let windowed = input.apply("GlobalWindow", WindowInto::new(GlobalWindows));
                let mut encoder = self.encoder.clone();
                let elements = encoder.elements(&windowed).map_err(&context)?;
                let errors = Arc::new(write_failure_schema(encoder.failed_type()));
                let dofn = WriteFn::new(self.target(&errors), Arc::new(encoder));
                let failures = elements
                    .apply("Write", ParDo::new(dofn))
                    .with_row_schema(&errors);
                Ok(WriteResult { failures })
            }
            DirectRouting::Route { route, resolve } => {
                self.check_routed().map_err(&context)?;
                // The write sends each element one time, not one time for each of its windows.
                let windowed = input.apply("GlobalWindow", WindowInto::new(GlobalWindows));
                let mut encoder = self.encoder.clone();
                encoder
                    .prepare_input(pcollection_row_schema(input))
                    .map_err(&context)?;
                let errors = Arc::new(routed_failure_schema(encoder.failed_type()));
                let dofn = RoutedWriteFn::<E, Direct, E::Input>::new(
                    self.target(&errors),
                    Arc::new(encoder),
                    Some(Arc::clone(route)),
                    Arc::clone(resolve),
                );
                let failures = windowed
                    .apply("Write", ParDo::new(dofn))
                    .with_row_schema(&errors);
                Ok(WriteResult { failures })
            }
            DirectRouting::Template(template) => {
                self.check_routed().map_err(&context)?;
                let schema = pcollection_row_schema(input)
                    .ok_or_else(|| beam::Error::msg("The input has no row schema"))
                    .map_err(&context)?;
                // `with_destination_template` sets the factory, and `with_encoder` after it
                // is an error, so the factory is always the one of `E`.
                let template_route = self
                    .template_route
                    .ok_or_else(|| beam::Error::msg("A destination template needs a Row encoder"))
                    .map_err(&context)?;
                let route = template_route(template, &schema).map_err(&context)?;
                let resolve: ResolveBytesFn<String> =
                    Arc::new(|key: &[u8]| Ok(template_name(key)?.to_string()));
                // `finish_bundle` emits the rejected elements in the global window, so the
                // template reads the global window too: `{$WINDOW}` gives `GlobalWindow`.
                let windowed = input.apply("GlobalWindow", WindowInto::new(GlobalWindows));
                let mut encoder = self.encoder.clone();
                let elements = encoder.elements(&windowed).map_err(&context)?;
                let errors = Arc::new(routed_failure_schema(encoder.failed_type()));
                let dofn = RoutedWriteFn::<E, Direct, E::Element>::new(
                    self.target(&errors),
                    Arc::new(encoder),
                    Some(route),
                    resolve,
                );
                let failures = elements
                    .apply("Write", ParDo::new(dofn))
                    .with_row_schema(&errors);
                Ok(WriteResult { failures })
            }
        }
    }
}

impl<E: Encoder> TryPTransform<PCollection<E::Input>> for Write<E, Direct>
where
    E::Input: DefaultCoder,
{
    type Output = WriteResult;
    type Error = beam::Error;

    /// Fails if the options, the routing or the encoder are not valid for `input`.
    fn try_expand(self, input: &PCollection<E::Input>) -> beam::Result<WriteResult> {
        self.try_expand_direct(input)
    }
}

/// An expansion error is a construction error: [`Pipeline::validate`] returns it, so the
/// pipeline does not run. Use `try_apply` to get the error as a value.
impl<E: Encoder> PTransform<PCollection<E::Input>> for Write<E, Direct>
where
    E::Input: DefaultCoder,
{
    type Output = WriteResult;

    fn expand(self, input: &PCollection<E::Input>) -> WriteResult {
        self.try_expand_direct(input).unwrap_or_else(|e| {
            let failed = self.encoder.failed_type();
            let routed = !matches!(self.routing, Ok(DirectRouting::Static));
            let errors = if routed {
                routed_failure_schema(failed)
            } else {
                write_failure_schema(failed)
            };
            invalid_output(input.pipeline(), &errors, e)
        })
    }
}

impl<E: Encoder, K: DefaultCoder> Write<E, Keyed<K>> {
    /// The same write, with the records of `encoder`. The write keeps its `resolve` function.
    pub fn with_encoder<E2: Encoder>(self, encoder: E2) -> Write<E2, Keyed<K>> {
        Write {
            options: self.options,
            encoder,
            routing: self.routing,
            template_route: None,
            destination_errors: self.destination_errors,
            mode: self.mode,
        }
    }
}

impl<E: Encoder, K: DefaultCoder> Write<E, Keyed<K>>
where
    E::Input: DefaultCoder,
{
    fn try_expand_keyed(&self, input: &PCollection<(K, E::Input)>) -> beam::Result<WriteResult> {
        input.pipeline().record_display_data(self);
        let step = input.pipeline().scope_name().unwrap_or_default();
        let context = |e: beam::Error| e.context(&step);
        let resolve = self
            .routing
            .as_ref()
            .map_err(|e| context(routing_error(*e)))?;
        self.check_routed().map_err(&context)?;
        // The write sends each pair one time, not one time for each of its windows.
        let windowed = input.apply("GlobalWindow", WindowInto::new(GlobalWindows));
        let mut encoder = self.encoder.clone();
        encoder
            .prepare_input(kv_value_row_schema(input))
            .map_err(&context)?;
        let errors = Arc::new(routed_failure_schema(encoder.failed_type()));
        let dofn = RoutedWriteFn::<E, Keyed<K>, E::Input>::new(
            self.target(&errors),
            Arc::new(encoder),
            None,
            Arc::clone(resolve),
        );
        let failures = windowed
            .apply("Write", ParDo::new(dofn))
            .with_row_schema(&errors);
        Ok(WriteResult { failures })
    }
}

impl<E: Encoder, K: DefaultCoder> TryPTransform<PCollection<(K, E::Input)>> for Write<E, Keyed<K>>
where
    E::Input: DefaultCoder,
{
    type Output = WriteResult;
    type Error = beam::Error;

    /// Fails if the routing, the connection or the encoder are not valid for `input`.
    fn try_expand(self, input: &PCollection<(K, E::Input)>) -> beam::Result<WriteResult> {
        self.try_expand_keyed(input)
    }
}

impl<E: Encoder, K: DefaultCoder> PTransform<PCollection<(K, E::Input)>> for Write<E, Keyed<K>>
where
    E::Input: DefaultCoder,
{
    type Output = WriteResult;

    fn expand(self, input: &PCollection<(K, E::Input)>) -> WriteResult {
        self.try_expand_keyed(input).unwrap_or_else(|e| {
            let errors = routed_failure_schema(self.encoder.failed_type());
            invalid_output(input.pipeline(), &errors, e)
        })
    }
}

/// The output of a write whose expansion failed with `error`: a failures output of `errors`.
fn invalid_output(pipeline: &Pipeline, errors: &Schema, error: beam::Error) -> WriteResult {
    let failures =
        pipeline.invalid_construction_output(error, &pipeline.register_row_coder(errors));
    WriteResult { failures }
}

fn pcollection_row_schema<T: 'static>(input: &PCollection<T>) -> Option<Arc<Schema>> {
    let coder_id = input.coder_id();
    let lock = input.pipeline().lock();
    extract_row_schema(&coder_id, &lock.components.coders)
}

/// The window of every element of the write: it moves its input into the global window.
const GLOBAL: BoundedWindow = BoundedWindow::Global(GlobalWindow);

/// Emits `outputs` from `finish_bundle` in the global window, at the earliest timestamp of the
/// bundle in `windows`.
fn emit_global<T: Outputs>(
    ctx: &mut FinishBundleContext<'_, T>,
    windows: &mut BundleWindows,
    outputs: impl IntoIterator<Item = T>,
) -> beam::Result {
    let timestamp = windows
        .take(&GLOBAL)
        .unwrap_or(Instant::END_OF_GLOBAL_WINDOW);
    outputs
        .into_iter()
        .try_for_each(|output| ctx.emit(output, GLOBAL, timestamp))
}
