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

//! The graph of a static (single-table) BigQuery write.

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::pipeline::Pipeline;
use beam::schema::{Row, Schema};
use beam::transforms::{Flatten, GroupByKey, Impulse, ParDo, WithFailures, WriteResult};
use beam::values::{IsBounded, PCollection, PCollectionList, SingletonView};
use beam_io_arrow::EncodedBatch;

use super::buffered::WriteBufferedFn;
use super::commit::CommitFn;
use super::default_stream::WriteDefaultFn;
use super::encode::{EncodeFn, Sharding, WriteCodec};
use super::options::Semantics;
use super::pending::WritePendingFn;
use super::projection::Selection;
use super::table::{Destination, PrepareTableFn};
use super::{DEFAULT_TRIGGERING_FREQUENCY, PreparedWrite, WriteConfig, write_failure_schema};
use crate::bigquery::table::TableRef;

impl WriteConfig {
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

    pub(super) fn expand_static<C: WriteCodec<T>, T: DefaultCoder>(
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
        let table = TableRef::parse(&options.table_spec)
            .map_err(|e| beam::Error::from(e).context(&step))?;
        let PreparedWrite {
            step,
            unbounded,
            project,
            selection,
        } = self.prepare(pipeline, bounded, Arc::clone(codec.schema()))?;
        let (reference, resource) = (|| {
            Ok::<_, beam::Error>((
                table.table_reference(project.as_deref())?,
                table.resource_name(project.as_deref())?,
            ))
        })()
        .map_err(|e| e.context(&step))?;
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
