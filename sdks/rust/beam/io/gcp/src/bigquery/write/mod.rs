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

//! BigQuery writes through the Storage Write API.
//!
//! [`Write<T>`] writes values of a `#[derive(BeamRow)]` type, and [`WriteRows`] writes [`Row`]s,
//! to one table or dynamic tables in Arrow format. On a static write, one step prepares the table
//! before the first row and sends its schema as a side input. On a routed write, each worker
//! caches destination table metadata. The semantics and the boundedness of the input select one of
//! three shapes:
//!
//! | Guarantee | Input | Shape |
//! |---|---|---|
//! | At least once | any | Each bundle converts its rows and appends them to the default stream of the table, with no shuffle. |
//! | Exactly once | bounded | Each bundle converts its rows, appends them to its own pending stream, and finalizes it. A last step groups the streams by table and commits them. A commit of up to 10,000 streams is atomic; a commit above 10,000 streams runs in chunks and is not atomic. |
//! | Exactly once | unbounded | Rows become Arrow batches with a shard key, then a shuffle. A stateful step keeps a buffered stream and its next offset for each shard, and appends at that offset. A timer flushes the rows after the bundle commits. |
//!
//! A retried bundle does not write its rows twice:
//!
//! - In a bounded write, the stream of a failed bundle is never committed, so BigQuery drops
//!   its rows. The retry converts the rows again and writes them to a new stream.
//! - In an unbounded write, the shuffle before the stateful step is a checkpoint: a retried
//!   bundle reads the same batches. It finds its offset written, flushes the rows of the
//!   bundles that committed, then writes to a new stream. The rows of the failed attempt are
//!   never flushed.
//!
//! Rows that do not convert to the column types, or that BigQuery rejects, go to
//! [`WriteResult::failures`] with the reason (and `destination` on a routed write). The other
//! rows of the same request are appended again.
//!
//! A routed write fails the bundle when a table fails for good, for example a missing table
//! with [`CreateDisposition::CreateNever`] or a denied permission. Call
//! `with_destination_errors(DestinationErrors::ToFailures)` to send the rows of that table to
//! [`WriteResult::failures`] instead.
//!
//! ```no_run
//! use beam::prelude::*;
//! use beam::schema::Row;
//! use beam_io_gcp::bigquery::{WriteOptions, WriteRows};
//!
//! # fn rows() -> PCollection<Row> { unimplemented!() }
//! let rows: PCollection<Row> = rows();
//! let written = rows.apply(
//!     "WriteRows",
//!     WriteRows::new(WriteOptions::new("my-project.my_dataset.my_table")),
//! );
//! let _failures = written.failures;
//! ```

#[doc(hidden)]
pub mod append;
#[doc(hidden)]
pub mod buffer;
#[doc(hidden)]
pub mod buffered;
#[doc(hidden)]
pub mod client;
#[doc(hidden)]
pub mod commit;
mod default_stream;
mod disposition;
#[doc(hidden)]
pub mod encode;
mod encoded_batch;
mod options;
mod pending;
#[doc(hidden)]
pub mod projection;
mod routed;
#[doc(hidden)]
pub mod table;

use std::sync::Arc;
use std::time::Duration;

use beam::Instant;
use beam::coders::{DefaultCoder, RowCoder, WindowedHeader};
use beam::destinations::{
    DestinationErrors, Direct, DirectRouting, Keyed, ResolveBytesFn, RouteKeyFn, RoutingError,
    RoutingMode, RowTemplate, encode_key_fn, failed_row_schema, kv_value_row_schema,
    resolve_decoded, routed_failure_schema, template_key_fn,
};
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, FieldType, Row, RowElement, Schema};
use beam::transforms::display_data::DisplayDataBuilder;
use beam::transforms::{
    BundleWindows, FinishBundleContext, Flatten, GroupByKey, Impulse, Outputs, PTransform, ParDo,
    TryPTransform, WithFailures, WriteResult,
};
use beam::values::{IsBounded, PCollection, PCollectionList, SingletonView};
use beam::windowing::{BoundedWindow, GlobalWindow, GlobalWindows, WindowInto};
use beam_io_arrow::{BeamRowCodec, EncodedBatch, SchemaRowCodec};
use google_cloud_bigquery::client::Write as StorageWriteClient;
use google_cloud_bigquery_v2::client::TableService;

use crate::bigquery::table::TableRef;
use crate::options::GcpOptions;
use buffered::WriteBufferedFn;
use default_stream::WriteDefaultFn;
use encode::{EncodeFn, Sharding, WriteCodec};
use pending::{CommitFn, WritePendingFn};
use projection::Selection;
use routed::template_resolve;
use table::{Destination, PrepareTableFn, TableClientId};

pub use disposition::{CreateDisposition, WriteDisposition};
pub use options::{Semantics, WriteOptions};

/// The flush interval of an unbounded exactly-once write when the options set none.
const DEFAULT_TRIGGERING_FREQUENCY: Duration = Duration::from_secs(5);

/// The resolve function of a routed write: from the encoded key to a table spec.
type SpecResolve = ResolveBytesFn<String>;

/// Schema of the failure output for input rows of `schema`: the rejected row and the reason.
pub fn write_failure_schema(schema: &Schema) -> Schema {
    failed_row_schema(schema)
}

#[derive(Clone)]
struct WriteConfig {
    options: WriteOptions,
    client: Option<Arc<StorageWriteClient>>,
    tables: Option<(TableClientId, TableService)>,
    destination_errors: Option<DestinationErrors>,
}

impl WriteConfig {
    fn new(options: WriteOptions) -> Self {
        Self {
            options,
            client: None,
            tables: None,
            destination_errors: None,
        }
    }

    /// Wraps `resolve`, which takes the key and the table spec of the options, into the
    /// resolve function of the encoded key.
    fn spec_resolve<K: DefaultCoder>(
        &self,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> SpecResolve {
        let base = self.options.table_spec.clone();
        resolve_decoded(base, move |key: &K, base: &String| resolve(key, base))
    }

    fn encode<C: WriteCodec<T>, T: DefaultCoder>(
        elements: &PCollection<T>,
        codec: C,
        destination: &SingletonView<Destination>,
        (selection, errors): (&Arc<Selection>, &Arc<Schema>),
        sharding: Sharding,
    ) -> WithFailures<(i64, EncodedBatch), Row> {
        let encoder = EncodeFn::new(
            destination.clone(),
            codec,
            Arc::clone(selection),
            Arc::clone(errors),
            sharding,
        );
        elements.apply("Encode", ParDo::new(encoder))
    }

    fn expand_static<C: WriteCodec<T>, T: DefaultCoder>(
        &self,
        pipeline: &Pipeline,
        bounded: IsBounded,
        codec: C,
        windowed_elements: impl FnOnce() -> PCollection<T>,
    ) -> beam::Result<WriteResult> {
        let step = pipeline.scope_name().unwrap_or_default();
        let options = &self.options;
        if self.destination_errors.is_some() {
            return Err(beam::Error::msg(
                "with_destination_errors applies only to a routed BigQuery write",
            )
            .context(&step));
        }
        TableRef::parse(&options.table_spec).map_err(|e| beam::Error::from(e).context(&step))?;
        options.validate_common().map_err(|e| e.context(&step))?;
        let unbounded = match (bounded, options.triggering_frequency) {
            (IsBounded::Unbounded, _) => true,
            (IsBounded::Bounded, None) => false,
            (IsBounded::Bounded, Some(_)) => {
                return Err(beam::Error::msg(
                    "A triggering frequency applies only to an unbounded input",
                )
                .context(&step));
            }
        };
        let project = pipeline
            .options()
            .view_as::<GcpOptions>()
            .ok()
            .and_then(|gcp| gcp.project);
        let (reference, resource) = TableRef::parse(&options.table_spec)
            .and_then(|table| {
                Ok((
                    table.table_reference(project.as_deref())?,
                    table.resource_name(project.as_deref())?,
                ))
            })
            .map_err(|e| beam::Error::from(e).context(&step))?;
        let schema = Arc::clone(codec.schema());
        let selection = Arc::new(
            Selection::new(
                schema,
                &options.field_selection()?,
                options.ignore_unknown_values,
            )
            .map_err(|e| e.context(&step))?,
        );
        let errors = Arc::new(write_failure_schema(selection.error_input()));

        let impulse = pipeline.apply("Impulse", Impulse::new());
        let destination = impulse
            .apply(
                "PrepareTable",
                ParDo::new(PrepareTableFn {
                    reference,
                    table: resource,
                    schema: Arc::clone(selection.written()),
                    options: options.clone(),
                    tables: self.tables.as_ref().map(|(_, t)| t.clone()),
                }),
            )
            .as_singleton();
        let elements = windowed_elements();
        let failures = match (options.semantics, unbounded) {
            (Semantics::AtLeastOnce, _) => elements.apply(
                "WriteDefaultStream",
                ParDo::new(WriteDefaultFn::new(
                    destination,
                    codec,
                    Arc::clone(&selection),
                    Arc::clone(&errors),
                    self.client.clone(),
                    options.append_timeout,
                )),
            ),
            (Semantics::ExactlyOnce, false) => {
                let WithFailures {
                    output: streams,
                    failures,
                } = elements.apply(
                    "WritePendingStreams",
                    ParDo::new(WritePendingFn::new(
                        destination,
                        codec,
                        Arc::clone(&selection),
                        Arc::clone(&errors),
                        self.client.clone(),
                        options.append_timeout,
                    )),
                );
                streams
                    .apply("GroupStreams", GroupByKey::new())
                    .apply("CommitStreams", ParDo::new(CommitFn));
                failures
            }
            (Semantics::ExactlyOnce, true) => {
                let sharding = match options.num_streams {
                    0 => Sharding::Auto,
                    count => Sharding::Fixed(count),
                };
                let WithFailures {
                    output: batches,
                    failures: encode_errors,
                } = Self::encode(
                    &elements,
                    codec,
                    &destination,
                    (&selection, &errors),
                    sharding,
                );
                let writer = WriteBufferedFn::new(
                    destination,
                    Arc::clone(&selection),
                    Arc::clone(&errors),
                    self.client.clone(),
                    options
                        .triggering_frequency
                        .unwrap_or(DEFAULT_TRIGGERING_FREQUENCY),
                    options.append_timeout,
                );
                let write_errors = batches.apply("WriteBufferedStreams", ParDo::new(writer));
                PCollectionList::from_vec(pipeline.clone(), vec![encode_errors, write_errors])
                    .apply("Errors", Flatten::new())
            }
        }
        .with_row_schema(&errors);
        Ok(WriteResult { failures })
    }
}

/// Writes Beam rows to one or more BigQuery tables through the Storage Write API, and returns a
/// [`WriteResult`] with the rejected rows.
pub struct WriteRows<M: RoutingMode = Direct> {
    config: WriteConfig,
    routing: M::Routing<Row, SpecResolve>,
}

impl<M: RoutingMode> Clone for WriteRows<M>
where
    M::Routing<Row, SpecResolve>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            routing: self.routing.clone(),
        }
    }
}

impl WriteRows<Direct> {
    /// Writes to the table and settings in `options`.
    pub fn new(options: WriteOptions) -> Self {
        Self {
            config: WriteConfig::new(options),
            routing: Ok(DirectRouting::Static),
        }
    }

    /// Selects a destination key from each [`Row`] with `route` and resolves the key and base
    /// `table_spec` to a destination table spec with `resolve`.
    pub fn with_destination<K: DefaultCoder>(
        mut self,
        route: impl Fn(&Row) -> K + Send + Sync + 'static,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> Self {
        let next = DirectRouting::Route {
            route: encode_key_fn(route),
            resolve: self.config.spec_resolve(resolve),
        };
        self.routing = DirectRouting::replace(self.routing, next);
        self
    }

    /// Evaluates `template` (`{field}`, `{nested.field}`, `{$WINDOW}`, `{$PANE_INDEX}`,
    /// `{$YYYY}`, `{$MM}`, `{$DD}`) on encoded rows to select each destination table.
    pub fn with_destination_template(mut self, template: impl Into<String>) -> Self {
        self.routing =
            DirectRouting::replace(self.routing, DirectRouting::Template(template.into()));
        self
    }

    /// Accepts a `PCollection<(K, Row)>` and resolves each key and base `table_spec` to a
    /// destination table spec with `resolve`.
    pub fn with_routed_input<K: DefaultCoder>(
        self,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> WriteRows<Keyed<K>> {
        let resolve = self.config.spec_resolve(resolve);
        WriteRows {
            routing: DirectRouting::into_keyed(self.routing, resolve),
            config: self.config,
        }
    }
}

impl<M: RoutingMode> WriteRows<M> {
    /// Writes with `client` instead of a client with Application Default Credentials. A
    /// worker gets the client when it builds the pipeline again, so build it the same way on
    /// every machine. The commit of a bounded exactly-once write always uses Application
    /// Default Credentials.
    pub fn with_client(mut self, client: StorageWriteClient) -> Self {
        self.config.client = Some(Arc::new(client));
        self
    }

    /// Creates and checks the table with `tables`, as for [`with_client`](Self::with_client).
    pub fn with_table_client(mut self, tables: TableService) -> Self {
        self.config.tables = Some((TableClientId::unique(), tables));
        self
    }

    /// Sets what a routed write does when a table fails for good: a missing table with
    /// [`CreateDisposition::CreateNever`], a denied permission or a table spec that is not
    /// valid. The default, [`DestinationErrors::Fail`], fails the bundle.
    /// [`DestinationErrors::ToFailures`] sends the rows of that table to the failures, with
    /// `destination` set. The expansion of a static write fails with this setting.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.config.destination_errors = Some(destination_errors);
        self
    }
}

/// The expansion error of `step` for a routing setting that the write cannot take.
fn routing_error(error: RoutingError, step: &str) -> beam::Error {
    beam::Error::from(error).context(step)
}

impl WriteRows<Direct> {
    fn try_expand_ref(&self, input: &PCollection<Row>) -> beam::Result<WriteResult> {
        let pipeline = input.pipeline();
        let step = pipeline.scope_name().unwrap_or_default();
        let schema = input
            .row_schema()
            .ok_or_else(|| beam::Error::msg(format!("{step}: the input has no row schema")))?;
        let routing = self
            .routing
            .as_ref()
            .map_err(|e| routing_error(*e, &step))?;
        let codec = SchemaRowCodec::new(Arc::clone(&schema));
        match routing {
            DirectRouting::Static => {
                self.config
                    .expand_static(pipeline, input.is_bounded(), codec, || {
                        input
                            .apply("GlobalWindow", WindowInto::new(GlobalWindows))
                            .as_row_elements()
                    })
            }
            DirectRouting::Route { route, resolve } => {
                let route = Arc::clone(route);
                // The route function reads a `Row`, so an encoded row decodes once for it.
                let route: RouteKeyFn<RowElement> = Arc::new(
                    move |element: &RowElement, header: &WindowedHeader, key: &mut Vec<u8>| {
                        match element {
                            RowElement::Row(row) => route(row, header, key),
                            RowElement::Encoded(bytes) => {
                                let row = RowCoder::decode_row(&schema, &mut bytes.as_slice())?;
                                route(&row, header, key)
                            }
                        }
                    },
                );
                self.config.expand_routed::<_, _, Direct>(
                    codec,
                    Arc::clone(resolve),
                    Some(route),
                    &input.as_row_elements(),
                )
            }
            DirectRouting::Template(template) => {
                let template =
                    RowTemplate::new(template.as_str(), &schema).map_err(|e| e.context(&step))?;
                self.config.expand_routed::<_, _, Direct>(
                    codec,
                    template_resolve(),
                    Some(template_key_fn(template)),
                    &input.as_row_elements(),
                )
            }
        }
    }
}

impl<K: DefaultCoder> WriteRows<Keyed<K>> {
    fn try_expand_ref(&self, input: &PCollection<(K, Row)>) -> beam::Result<WriteResult> {
        let pipeline = input.pipeline();
        let step = pipeline.scope_name().unwrap_or_default();
        let schema = kv_value_row_schema(input)
            .ok_or_else(|| beam::Error::msg(format!("{step}: the input has no row schema")))?;
        let resolve = self
            .routing
            .as_ref()
            .map_err(|e| routing_error(*e, &step))?;
        // The row of a key-value pair decodes as a `Row`, so the pairs pass as row elements.
        let elements = PCollection::<(K, RowElement)>::new(
            input.id().to_string(),
            input.coder_id(),
            pipeline.clone(),
        );
        self.config.expand_routed::<_, _, Keyed<K>>(
            SchemaRowCodec::new(schema),
            Arc::clone(resolve),
            None,
            &elements,
        )
    }
}

impl TryPTransform<PCollection<Row>> for WriteRows<Direct> {
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.config.options.populate_display_data(builder);
        if let Ok(DirectRouting::Template(template)) = &self.routing {
            builder.add_text("destination_template", template);
        }
    }

    /// Fails if the options are invalid, the input has no row schema, the write has two
    /// routing settings, or the options set a triggering frequency for a bounded input.
    fn try_expand(self, input: &PCollection<Row>) -> beam::Result<WriteResult> {
        self.try_expand_ref(input)
    }
}

impl<K: DefaultCoder> TryPTransform<PCollection<(K, Row)>> for WriteRows<Keyed<K>> {
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.config.options.populate_display_data(builder);
    }

    /// Fails if the options are invalid, the input has no row schema, the write has two
    /// routing settings, or the options set a triggering frequency for a bounded input.
    fn try_expand(self, input: &PCollection<(K, Row)>) -> beam::Result<WriteResult> {
        self.try_expand_ref(input)
    }
}

/// The window of every element of the write: it rewindows its input into the global window.
const GLOBAL: BoundedWindow = BoundedWindow::Global(GlobalWindow);

/// The timestamp of the outputs of `finish_bundle`: the earliest timestamp of the bundle.
fn finish_timestamp(windows: &mut BundleWindows) -> Instant {
    windows
        .take(&GLOBAL)
        .unwrap_or(Instant::END_OF_GLOBAL_WINDOW)
}

/// Emits `output` from `finish_bundle` in the global window at `timestamp`.
fn emit_global<T: Outputs>(
    ctx: &mut FinishBundleContext<'_, T>,
    output: T,
    timestamp: Instant,
) -> beam::Result {
    ctx.emit(output, GLOBAL, timestamp)
}

/// Records `error` as a construction error and returns a [`WriteResult`] with no producer.
fn invalid_write(
    pipeline: &Pipeline,
    schema: Arc<Schema>,
    routed: bool,
    error: beam::Error,
) -> WriteResult {
    let err_schema = if routed {
        routed_failure_schema(FieldType::row(schema))
    } else {
        write_failure_schema(&schema)
    };
    let coder_id = pipeline.register_row_coder(&err_schema);
    WriteResult {
        failures: pipeline.invalid_construction(error).output(&coder_id),
    }
}

/// Whether a [`Direct`] write has a routing setting.
fn is_routed<T, R>(routing: &Result<DirectRouting<T, R>, RoutingError>) -> bool {
    match routing {
        Ok(DirectRouting::Static) => false,
        Ok(DirectRouting::Route { .. } | DirectRouting::Template(_))
        | Err(RoutingError::AlreadySet | RoutingError::InputChanged) => true,
    }
}

/// An expansion error is a construction error: [`Pipeline::validate`] returns it, so the
/// pipeline does not run. Use `try_apply` to get the error as a value.
///
/// [`Pipeline::validate`]: beam::pipeline::Pipeline::validate
impl PTransform<PCollection<Row>> for WriteRows<Direct> {
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<Row>) -> WriteResult {
        self.try_expand_ref(input).unwrap_or_else(|e| {
            let schema = input
                .row_schema()
                .unwrap_or_else(|| Arc::new(Schema::new(Vec::new())));
            invalid_write(input.pipeline(), schema, is_routed(&self.routing), e)
        })
    }
}

impl<K: DefaultCoder> PTransform<PCollection<(K, Row)>> for WriteRows<Keyed<K>> {
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<(K, Row)>) -> WriteResult {
        self.try_expand_ref(input).unwrap_or_else(|e| {
            let schema =
                kv_value_row_schema(input).unwrap_or_else(|| Arc::new(Schema::new(Vec::new())));
            invalid_write(input.pipeline(), schema, true, e)
        })
    }
}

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
    /// [`WriteRows::with_client`] does.
    pub fn with_client(mut self, client: StorageWriteClient) -> Self {
        self.config.client = Some(Arc::new(client));
        self
    }

    /// Creates and checks the table with `tables`, as [`WriteRows::with_table_client`] does.
    pub fn with_table_client(mut self, tables: TableService) -> Self {
        self.config.tables = Some((TableClientId::unique(), tables));
        self
    }

    /// Sets what a routed write does when a table fails for good, as
    /// [`WriteRows::with_destination_errors`] does.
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
