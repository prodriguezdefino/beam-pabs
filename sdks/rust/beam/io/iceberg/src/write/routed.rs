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

//! The graph of a routed Iceberg write.

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::destinations::{
    DestinationErrors, Direct, Failures, RouteKeyFn, RoutingMode, WriteRouted,
    routed_failure_schema,
};
use beam::schema::{FieldType, Schema};
use beam::transforms::{ParDo, WithFailures};
use beam::values::PCollection;
use beam::windowing::{GlobalWindows, WindowInto};
use beam_io_arrow::RowCodec;

use super::commit::{CommitFn, CommitTrigger};
use super::encode::{IcebergEncodeSink, TableResolve, routed_encode};
use super::files::WriteDataFilesFn;
use super::options::WriteOptions;
use super::table::TableResolver;
use super::{WriteResult, catalog_client, check_boundedness, group_batches};
use crate::catalog::CatalogClient;

/// A routed write before it is applied: its encode step and the clients of its later steps.
pub(super) struct RoutedWrite<T: DefaultCoder + Send + Sync + 'static, M> {
    encode: WriteRouted<IcebergEncodeSink<T>, M, Failures>,
    tables: TableResolver,
    client: CatalogClient,
    failures: Arc<Schema>,
}

impl<T: DefaultCoder + Send + Sync + 'static, M: RoutingMode> RoutedWrite<T, M> {
    pub(super) fn new(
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

    pub(super) fn apply(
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
    pub(super) fn with_route(self, route: RouteKeyFn<T>) -> Self {
        Self {
            encode: self.encode.with_route(route),
            ..self
        }
    }
}
