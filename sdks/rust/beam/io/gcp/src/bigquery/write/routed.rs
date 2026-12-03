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

//! The graph of a routed BigQuery write.

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::destinations::{
    DestinationSink, DestinationWriter, FailedValueFn, Failures, ResolveBytesFn, RouteKeyFn,
    RoutingMode, Sharding, WriteRouted, routed_failure_schema, template_name,
};
use beam::internals::PipelineInternals;
use beam::schema::{FieldType, FieldValue, Row, Schema};
use beam::transforms::{Flatten, GroupByKey, ParDo, WithFailures, WriteResult};
use beam::values::{IsBounded, PCollection, PCollectionList};
use beam::windowing::{GlobalWindows, WindowInto};

use super::buffered::WriteBufferedRoutedFn;
use super::default_stream::DefaultStreamSink;
use super::disposition::WriteDisposition;
use super::encode::{EncodeBatchSink, SplitBatchesFn, WriteCodec};
use super::options::Semantics;
use super::pending::{CommitFn, PendingStreamSink};
use super::projection::Selection;
use super::table::{ResolvedTable, TableLoader};
use super::{DEFAULT_TRIGGERING_FREQUENCY, WriteConfig, write_failure_schema};
use crate::options::GcpOptions;

/// The buffered streams of each table when the options set no stream count. Each stream
/// counts against the `CreateWriteStream` quota, so a table gets a few streams, not one
/// for each `DoFn` copy.
const ROUTED_AUTO_STREAMS: u32 = 4;

/// The resolve function of a template write: the key is the UTF-8 table spec.
pub(super) fn template_resolve() -> ResolveBytesFn<String> {
    Arc::new(|key| Ok(template_name(key)?.to_string()))
}

/// Parses the table spec that `resolve` gives, with `default_project` for a spec without one.
fn table_resolve(
    resolve: ResolveBytesFn<String>,
    default_project: Option<String>,
) -> ResolveBytesFn<ResolvedTable> {
    Arc::new(move |key| ResolvedTable::parse(resolve(key)?, default_project.as_deref()))
}

fn failed_value_fn<C: WriteCodec<T>, T: 'static>(
    codec: C,
    error_input: Arc<Schema>,
) -> FailedValueFn<T> {
    Arc::new(move |record: T| {
        let row = codec.error_input_row(&record)?;
        let row = if Arc::ptr_eq(row.schema(), &error_input) {
            row
        } else {
            Row::new(Arc::clone(&error_input), row.into_values())?
        };
        Ok(FieldValue::Row(row))
    })
}

impl WriteConfig {
    /// Expands a routed write of `elements`. `route` is the route function of a [`Direct`]
    /// write, and `resolve` turns each key into a table spec.
    ///
    /// The write step keeps the windows of its input, so a template can read the window. The
    /// streams, batches and failures go to the global window after it.
    pub(super) fn expand_routed<C, E, M>(
        &self,
        codec: C,
        resolve: ResolveBytesFn<String>,
        route: Option<RouteKeyFn<E>>,
        elements: &PCollection<M::Input<E>>,
    ) -> beam::Result<WriteResult>
    where
        C: WriteCodec<E>,
        E: DefaultCoder,
        M: RoutingMode,
    {
        let pipeline = elements.pipeline();
        let step = pipeline.scope_name().unwrap_or_default();
        let options = &self.options;
        options.validate_common().map_err(|e| e.context(&step))?;
        if options.write_disposition == WriteDisposition::WriteEmpty {
            return Err(beam::Error::msg(
                "WriteDisposition::WriteEmpty is not supported on a routed BigQuery write",
            )
            .context(&step));
        }
        let unbounded = match (elements.is_bounded(), options.triggering_frequency) {
            (IsBounded::Unbounded, _) => true,
            (IsBounded::Bounded, None) => false,
            (IsBounded::Bounded, Some(_)) => {
                return Err(beam::Error::msg(
                    "A triggering frequency applies only to an unbounded input",
                )
                .context(&step));
            }
        };
        let default_project = pipeline
            .options()
            .view_as::<GcpOptions>()
            .ok()
            .and_then(|gcp| gcp.project);
        let selection = Arc::new(
            Selection::new(
                Arc::clone(codec.schema()),
                &options.field_selection()?,
                options.ignore_unknown_values,
            )
            .map_err(|e| e.context(&step))?,
        );
        let error_input = Arc::clone(selection.error_input());
        let static_errors = Arc::new(write_failure_schema(&error_input));
        let routed_errors = Arc::new(routed_failure_schema(FieldType::row(Arc::clone(
            &error_input,
        ))));
        let tables = TableLoader::new(
            options,
            self.tables.clone(),
            default_project.clone(),
            selection,
            static_errors,
        );
        let resolve = table_resolve(resolve, default_project);
        let failed_value = failed_value_fn(codec.clone(), error_input);
        let to_global = |failures: PCollection<Row>, name: &str| {
            failures.apply(name, WindowInto::new(GlobalWindows))
        };

        let failures = match (options.semantics, unbounded) {
            (Semantics::AtLeastOnce, _) => {
                let sink = Arc::new(DefaultStreamSink::new(
                    tables,
                    codec,
                    self.client.clone(),
                    options.append_timeout,
                ));
                let write = self.write_step::<_, E, M>(sink, resolve, &routed_errors, failed_value);
                let WithFailures { failures, .. } = elements.apply(
                    "WriteDefaultStreams",
                    ParDo::new(write.with_optional_route(route)),
                );
                to_global(failures, "GlobalWindowFailures")
            }
            (Semantics::ExactlyOnce, false) => {
                let sink = Arc::new(PendingStreamSink::new(
                    tables,
                    codec,
                    self.client.clone(),
                    options.append_timeout,
                ));
                let write = self.write_step::<_, E, M>(sink, resolve, &routed_errors, failed_value);
                let WithFailures {
                    output: streams,
                    failures,
                } = elements.apply(
                    "WritePendingStreams",
                    ParDo::new(write.with_optional_route(route)),
                );
                streams
                    .apply("GlobalWindowStreams", WindowInto::new(GlobalWindows))
                    .apply("GroupStreams", GroupByKey::new())
                    .apply("CommitStreams", ParDo::new(CommitFn));
                to_global(failures, "GlobalWindowFailures")
            }
            (Semantics::ExactlyOnce, true) => {
                let streams = match options.num_streams {
                    0 => ROUTED_AUTO_STREAMS,
                    count => count,
                };
                let sink = Arc::new(EncodeBatchSink::new(
                    tables.clone(),
                    codec,
                    Sharding::new(streams),
                ));
                let table = Arc::clone(&resolve);
                // The key bytes go with the batches to the stateful step, which keys on them.
                let keyed: ResolveBytesFn<(Vec<u8>, ResolvedTable)> =
                    Arc::new(move |key| Ok((key.to_vec(), table(key)?)));
                let encode = self.write_step::<_, E, M>(sink, keyed, &routed_errors, failed_value);
                let WithFailures {
                    output: batches,
                    failures: encode_errors,
                } = elements.apply("Encode", ParDo::new(encode.with_optional_route(route)));
                let writer = WriteBufferedRoutedFn::new(
                    tables,
                    resolve,
                    Arc::clone(&routed_errors),
                    self.client.clone(),
                    options
                        .triggering_frequency
                        .unwrap_or(DEFAULT_TRIGGERING_FREQUENCY),
                    options.append_timeout,
                );
                let write_errors = batches
                    .apply("GlobalWindowBatches", WindowInto::new(GlobalWindows))
                    .apply("SplitBatches", ParDo::new(SplitBatchesFn))
                    .apply("WriteBufferedStreams", ParDo::new(writer));
                let encode_errors = to_global(encode_errors, "GlobalWindowFailures");
                PCollectionList::from_vec(pipeline.clone(), vec![encode_errors, write_errors])
                    .apply("Errors", Flatten::new())
            }
        }
        .with_row_schema(&routed_errors);
        Ok(WriteResult { failures })
    }

    /// The write step of `sink`, with the failure rows of `routed_errors`.
    fn write_step<S, E, M>(
        &self,
        sink: Arc<S>,
        resolve: ResolveBytesFn<S::Name>,
        routed_errors: &Arc<Schema>,
        failed_value: FailedValueFn<E>,
    ) -> WriteRouted<S, M, Failures>
    where
        S: DestinationSink,
        S::Writer: DestinationWriter<Record = E>,
        E: 'static,
    {
        WriteRouted::with_failures(sink, resolve, Arc::clone(routed_errors), failed_value)
            .with_destination_errors(self.destination_errors.unwrap_or_default())
    }
}
