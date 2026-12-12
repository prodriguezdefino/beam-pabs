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

//! The public transforms of the write: [`Write`] for a `#[derive(BeamRow)]` struct and
//! [`WriteRows`] for rows with a row schema.
//!
//! A static write prepares its table one time before it encodes. A routed write loads the
//! metadata of each table on each worker through a cache, and commits one snapshot for each
//! table.

#[doc(hidden)]
pub mod commit;
#[doc(hidden)]
pub mod encode;
#[doc(hidden)]
pub mod files;
#[doc(hidden)]
pub mod location;
pub(crate) mod options;
#[doc(hidden)]
pub mod parquet;
#[doc(hidden)]
pub mod schema;
#[doc(hidden)]
pub mod table;

use std::collections::HashMap;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use beam::coders::{DefaultCoder, RowCoder, ShardedKey, WindowedHeader};
use beam::destinations::{
    DestinationErrors, Direct, DirectRouting, Failures, Keyed, RouteKeyFn, RoutingMode,
    RowTemplate, Sharding, WriteRouted, encode_key_fn, kv_value_row_schema, resolve_decoded,
    routed_failure_schema, template_key_fn,
};
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, FieldType, Row, RowElement, Schema};
use beam::transforms::display_data::DisplayDataBuilder;
use beam::transforms::{
    DoFn, GroupIntoBatches, Impulse, PTransform, ParDo, ProcessContext, TryPTransform, WithFailures,
};
use beam::values::{IsBounded, PCollection, POutput};
use beam::windowing::{GlobalWindows, WindowInto};
use beam_io_arrow::{BeamRowCodec, RowCodec, SchemaRowCodec};
use bytes::Bytes;

use self::commit::{CommitFn, CommitTrigger, SnapshotInfo};
use self::encode::{
    DEFAULT_ENCODE_BATCH_BYTES, EncodeFn, IcebergBatch, IcebergEncodeSink, ResolvedTable,
    TableResolve, routed_encode, template_resolve, write_failure_schema,
};
use self::files::WriteDataFilesFn;
use self::options::WriteOptions;
use self::parquet::DEFAULT_TARGET_FILE_BYTES;
use self::table::{PrepareTableFn, TableResolver};
use crate::catalog::CatalogClient;

/// How often an unbounded write commits when the options set no triggering frequency.
pub const DEFAULT_TRIGGERING_FREQUENCY: Duration = Duration::from_secs(60);

/// The number of shards of each table when the options set none.
///
/// A shard is one key of the shuffle before the data file writers. 32 keys keep the writer
/// threads of a few workers busy and keep the file count of each commit small.
pub const DEFAULT_NUM_SHARDS: usize = 32;

/// The most Arrow IPC bytes in one group of a shard. The write step holds a full group in
/// memory, so this limits its peak memory. A file holds at most one group, so files are at
/// most this size before compression, also with a larger target file size.
const MAX_GROUP_BYTES: usize = 128 * 1024 * 1024;

/// The outputs of a write.
pub struct WriteResult {
    /// Rejected elements as `{failed_row, error_message}`, plus `destination` on routed writes.
    pub failures: PCollection<Row>,
    /// One element for each snapshot that the write commits.
    pub snapshots: PCollection<SnapshotInfo>,
}

impl POutput for WriteResult {
    fn pipeline(&self) -> &Pipeline {
        self.failures.pipeline()
    }

    fn pcollection_ids(&self) -> HashMap<String, String> {
        HashMap::from([
            ("failures".to_string(), self.failures.id().to_string()),
            ("snapshots".to_string(), self.snapshots.id().to_string()),
        ])
    }
}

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

/// Appends a `PCollection<Row>` with a row schema to Iceberg tables, or a
/// `PCollection<(K, Row)>` after [`with_routed_input`](WriteRows::with_routed_input).
pub struct WriteRows<M: RoutingMode = Direct> {
    options: WriteOptions,
    client: Option<Arc<dyn iceberg::Catalog>>,
    routing: M::Routing<Row, TableResolve>,
    destination_errors: DestinationErrors,
}

impl<M: RoutingMode> Clone for WriteRows<M>
where
    M::Routing<Row, TableResolve>: Clone,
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

impl WriteRows<Direct> {
    /// Writes to the table of `options`.
    pub fn new(options: WriteOptions) -> Self {
        Self {
            options,
            client: None,
            routing: Ok(DirectRouting::Static),
            destination_errors: DestinationErrors::Fail,
        }
    }

    /// Writes each row to the table that `resolve` gives for the key `route(&row)` and the
    /// table name of the options. A row that arrives as bytes decodes for `route`.
    pub fn with_destination<K: DefaultCoder>(
        mut self,
        route: impl Fn(&Row) -> K + Send + Sync + 'static,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> Self {
        let next = DirectRouting::Route {
            route: encode_key_fn(route),
            resolve: table_resolve(&self.options, resolve),
        };
        self.routing = DirectRouting::replace(self.routing, next);
        self
    }

    /// Writes each row to the table that `template` gives from the fields of the row and its
    /// window. The template reads the encoded row and builds no `Row`.
    pub fn with_destination_template(mut self, template: impl Into<String>) -> Self {
        let next = DirectRouting::Template(template.into());
        self.routing = DirectRouting::replace(self.routing, next);
        self
    }

    /// Takes a `PCollection<(K, Row)>`, and writes each row to the table that `resolve` gives
    /// for its key and the table name of the options.
    pub fn with_routed_input<K: DefaultCoder>(
        self,
        resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    ) -> WriteRows<Keyed<K>> {
        let resolve = table_resolve(&self.options, resolve);
        WriteRows {
            options: self.options,
            client: self.client,
            routing: DirectRouting::into_keyed(self.routing, resolve),
            destination_errors: self.destination_errors,
        }
    }
}

impl<M: RoutingMode> WriteRows<M> {
    /// Uses `client` for the catalog calls, as [`Write::with_client`] does.
    pub fn with_client(mut self, client: Arc<dyn iceberg::Catalog>) -> Self {
        self.client = Some(client);
        self
    }

    /// Sets what a routed write does with the rows of a table that fails for good, as
    /// [`Write::with_destination_errors`] does.
    pub fn with_destination_errors(mut self, destination_errors: DestinationErrors) -> Self {
        self.destination_errors = destination_errors;
        self
    }
}

impl TryPTransform<PCollection<Row>> for WriteRows<Direct> {
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.options.populate_display_data(builder);
        if let Ok(DirectRouting::Template(template)) = &self.routing {
            builder.add_text("destination_template", template);
        }
    }

    fn try_expand(self, input: &PCollection<Row>) -> beam::Result<WriteResult> {
        let Self {
            options,
            client,
            routing,
            destination_errors,
        } = self;
        let schema = input
            .row_schema()
            .ok_or_else(|| beam::Error::msg("The input of the write has no row schema"))?;
        let codec: Arc<dyn RowCodec<RowElement>> =
            Arc::new(SchemaRowCodec::new(Arc::clone(&schema)));
        let rows = input.as_row_elements();
        let (route, resolve) = match routing? {
            DirectRouting::Static => {
                return build_static(&rows, codec, &options, client.as_ref());
            }
            DirectRouting::Route { route, resolve } => (row_route(route, schema), resolve),
            DirectRouting::Template(template) => (
                template_key_fn::<RowElement>(RowTemplate::new(template, &schema)?),
                template_resolve(),
            ),
        };
        RoutedWrite::<RowElement, Direct>::new(
            codec,
            &options,
            client.as_ref(),
            resolve,
            destination_errors,
        )?
        .with_route(route)
        .apply(&rows, &options)
    }
}

impl PTransform<PCollection<Row>> for WriteRows<Direct> {
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<Row>) -> WriteResult {
        let routed = !matches!(self.routing, Ok(DirectRouting::Static));
        self.try_expand(input).unwrap_or_else(|error| {
            let schema = input
                .row_schema()
                .unwrap_or_else(|| Arc::new(Schema::new(Vec::new())));
            invalid(input.pipeline(), &schema, routed, error)
        })
    }
}

impl<K: DefaultCoder> TryPTransform<PCollection<(K, Row)>> for WriteRows<Keyed<K>> {
    type Output = WriteResult;
    type Error = beam::Error;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.options.populate_display_data(builder);
    }

    fn try_expand(self, input: &PCollection<(K, Row)>) -> beam::Result<WriteResult> {
        let Self {
            options,
            client,
            routing,
            destination_errors,
        } = self;
        let schema = kv_value_row_schema(input)
            .ok_or_else(|| beam::Error::msg("The input of the write has no row schema"))?;
        let codec: Arc<dyn RowCodec<RowElement>> = Arc::new(SchemaRowCodec::new(schema));
        // `RowElement` reads the row coder bytes of `Row`, so the pairs keep their coder.
        let pairs = PCollection::<(K, RowElement)>::new(
            input.id().to_string(),
            input.coder_id(),
            input.pipeline().clone(),
        );
        RoutedWrite::<RowElement, Keyed<K>>::new(
            codec,
            &options,
            client.as_ref(),
            routing?,
            destination_errors,
        )?
        .apply(&pairs, &options)
    }
}

impl<K: DefaultCoder> PTransform<PCollection<(K, Row)>> for WriteRows<Keyed<K>> {
    type Output = WriteResult;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        TryPTransform::populate_display_data(self, builder);
    }

    fn expand(self, input: &PCollection<(K, Row)>) -> WriteResult {
        self.try_expand(input).unwrap_or_else(|error| {
            let schema =
                kv_value_row_schema(input).unwrap_or_else(|| Arc::new(Schema::new(Vec::new())));
            invalid(input.pipeline(), &schema, true, error)
        })
    }
}

/// Composes `resolve` with the parse of the table name, so each key resolves one time into a
/// table.
fn table_resolve<K: DefaultCoder>(
    options: &WriteOptions,
    resolve: impl Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
) -> TableResolve {
    resolve_decoded(options.table.clone(), move |key: &K, base: &String| {
        ResolvedTable::try_from(resolve(key, base)?)
    })
}

/// Runs a route on `&Row` for a row element. A row that arrives as bytes decodes first.
fn row_route(route: RouteKeyFn<Row>, schema: Arc<Schema>) -> RouteKeyFn<RowElement> {
    Arc::new(
        move |element: &RowElement, header: &WindowedHeader, key: &mut Vec<u8>| match element {
            RowElement::Row(row) => route(row, header, key),
            RowElement::Encoded(bytes) => {
                let row = RowCoder::decode_row(&schema, &mut bytes.as_slice())?;
                route(&row, header, key)
            }
        },
    )
}

fn catalog_client(
    options: &WriteOptions,
    client: Option<&Arc<dyn iceberg::Catalog>>,
) -> CatalogClient {
    match client {
        Some(client) => CatalogClient::Given(Arc::clone(client)),
        None => CatalogClient::Rest(options.catalog.clone()),
    }
}

fn check_boundedness(bounded: IsBounded, options: &WriteOptions) -> beam::Result<(bool, Duration)> {
    let unbounded = match bounded {
        IsBounded::Unbounded => true,
        IsBounded::Bounded if options.triggering_frequency.is_some() => {
            return Err(beam::Error::msg(
                "A triggering frequency applies only to an unbounded input",
            ));
        }
        IsBounded::Bounded => false,
    };
    let frequency = options
        .triggering_frequency
        .unwrap_or(DEFAULT_TRIGGERING_FREQUENCY);
    Ok((unbounded, frequency))
}

/// Groups the batches of each table and shard. The shard of each batch comes from a round
/// robin, so the batches of a table spread evenly over its shards.
fn group_batches(
    batches: &PCollection<(String, IcebergBatch)>,
    options: &WriteOptions,
    unbounded: bool,
    frequency: Duration,
) -> PCollection<(ShardedKey<String>, Vec<IcebergBatch>)> {
    let group_bytes = options
        .target_file_bytes
        .unwrap_or(DEFAULT_TARGET_FILE_BYTES)
        .min(MAX_GROUP_BYTES);
    let grouping = GroupIntoBatches::new(usize::MAX)
        .with_byte_size_fn(group_bytes, |(_, _, batch): &IcebergBatch| {
            batch.bytes.len()
        });
    let grouping = if unbounded {
        grouping.with_max_buffering_duration(frequency)
    } else {
        grouping
    };
    let shards = options.num_shards.unwrap_or(DEFAULT_NUM_SHARDS);
    let sharding = Sharding::new(u32::try_from(shards).unwrap_or(u32::MAX));
    batches
        .apply("AssignShard", ParDo::new(AssignShardFn::new(sharding)))
        .apply("GroupIntoBatches", grouping)
}

fn build_static<T: DefaultCoder + Send + Sync + 'static>(
    input: &PCollection<T>,
    codec: Arc<dyn RowCodec<T>>,
    options: &WriteOptions,
    client: Option<&Arc<dyn iceberg::Catalog>>,
) -> beam::Result<WriteResult> {
    let client = catalog_client(options, client);
    let schema = Arc::clone(codec.schema());
    options.validate(&schema)?;
    let written = Arc::new(options.written_schema(&schema)?);
    let (unbounded, frequency) = check_boundedness(input.is_bounded(), options)?;
    let pipeline = input.pipeline();

    let table = pipeline
        .apply("Impulse", Impulse::new())
        .apply(
            "PrepareTable",
            ParDo::new(PrepareTableFn::new(
                client.clone(),
                options.clone(),
                written,
            )),
        )
        .as_singleton();
    let WithFailures {
        output: batches,
        failures,
    } = input
        .apply("GlobalWindow", WindowInto::new(GlobalWindows))
        .apply(
            "Encode",
            ParDo::new(EncodeFn::new(
                table.clone(),
                codec,
                options.fields.clone(),
                DEFAULT_ENCODE_BATCH_BYTES,
            )),
        );
    let snapshots = group_batches(&batches, options, unbounded, frequency)
        .apply(
            "WriteDataFiles",
            ParDo::new(WriteDataFilesFn::new(table.clone(), options)?),
        )
        .apply("CommitTrigger", CommitTrigger::new(frequency))
        .apply("Commit", ParDo::new(CommitFn::new(table, client, options)?));
    Ok(WriteResult {
        failures: failures.with_row_schema(&write_failure_schema(&schema)),
        snapshots,
    })
}

/// A routed write before it is applied: its encode step and the clients of its later steps.
struct RoutedWrite<T: DefaultCoder + Send + Sync + 'static, M> {
    encode: WriteRouted<IcebergEncodeSink<T>, M, Failures>,
    tables: TableResolver,
    client: CatalogClient,
    failures: Arc<Schema>,
}

impl<T: DefaultCoder + Send + Sync + 'static, M: RoutingMode> RoutedWrite<T, M> {
    fn new(
        codec: Arc<dyn RowCodec<T>>,
        options: &WriteOptions,
        client: Option<&Arc<dyn iceberg::Catalog>>,
        resolve: TableResolve,
        destination_errors: DestinationErrors,
    ) -> beam::Result<Self> {
        let client = catalog_client(options, client);
        let schema = Arc::clone(codec.schema());
        options.validate_routed(&schema)?;
        let written = Arc::new(options.written_schema(&schema)?);
        let tables = TableResolver::new(client.clone(), options.clone(), written);
        let failures = Arc::new(routed_failure_schema(FieldType::row(schema)));
        let encode = routed_encode(
            tables.clone(),
            options.catalog.clone(),
            codec,
            options.fields.clone(),
            resolve,
            Arc::clone(&failures),
            destination_errors,
        );
        Ok(Self {
            encode,
            tables,
            client,
            failures,
        })
    }

    fn apply(
        self,
        input: &PCollection<M::Input<T>>,
        options: &WriteOptions,
    ) -> beam::Result<WriteResult> {
        let (unbounded, frequency) = check_boundedness(input.is_bounded(), options)?;
        let Self {
            encode,
            tables,
            client,
            failures: failure_schema,
        } = self;
        // A template reads the window of each element, so the encode step runs before the
        // batches move to the global window.
        let WithFailures {
            output: batches,
            failures,
        } = input.apply("Encode", ParDo::new(encode));
        let batches = batches.apply("GlobalWindow", WindowInto::new(GlobalWindows));
        let snapshots = group_batches(&batches, options, unbounded, frequency)
            .apply(
                "WriteDataFiles",
                ParDo::new(WriteDataFilesFn::new_routed(tables.clone(), options)),
            )
            .apply("CommitTrigger", CommitTrigger::new(frequency))
            .apply("Commit", ParDo::new(CommitFn::new_routed(tables, client)));
        Ok(WriteResult {
            failures: failures.with_row_schema(&failure_schema),
            snapshots,
        })
    }
}

impl<T: DefaultCoder + Send + Sync + 'static> RoutedWrite<T, Direct> {
    fn with_route(self, route: RouteKeyFn<T>) -> Self {
        Self {
            encode: self.encode.with_route(route),
            ..self
        }
    }
}

/// Records `error` as a construction error, and returns outputs with no producer, so that
/// the steps after the write still build. `Pipeline::validate` and `run` then fail.
fn invalid(pipeline: &Pipeline, schema: &Schema, routed: bool, error: impl Display) -> WriteResult {
    let invalid = pipeline.invalid_construction(error);
    let snapshots = invalid.output(&SnapshotInfo::register_coder(pipeline));
    let failure_schema = if routed {
        routed_failure_schema(FieldType::row(schema.clone()))
    } else {
        write_failure_schema(schema)
    };
    let failures_coder_id = pipeline.register_row_coder(&failure_schema);
    let failures = invalid.output_with_tag("failures", &failures_coder_id);
    WriteResult {
        failures,
        snapshots,
    }
}

/// Puts each batch of a table on one shard key of `sharding`, round robin from a random start
/// for each copy, so each key of a table gets an equal share of its batches.
#[derive(Clone)]
struct AssignShardFn {
    sharding: Sharding,
    next: u32,
}

impl AssignShardFn {
    fn new(sharding: Sharding) -> Self {
        Self { sharding, next: 0 }
    }
}

impl DoFn for AssignShardFn {
    type In = (String, IcebergBatch);
    type Out = (ShardedKey<String>, IcebergBatch);

    fn setup(&mut self) -> beam::Result {
        let [a, b, c, d, ..] = uuid::Uuid::new_v4().into_bytes();
        self.next = u32::from_le_bytes([a, b, c, d]);
        Ok(())
    }

    fn process_element(
        &mut self,
        (table, batch): Self::In,
        ctx: &mut ProcessContext<'_, Self::Out>,
    ) -> beam::Result {
        let shard_id = self.sharding.shard_id(&mut self.next);
        let key = ShardedKey::new(table, Bytes::copy_from_slice(&shard_id));
        ctx.emit((key, batch))
    }
}
