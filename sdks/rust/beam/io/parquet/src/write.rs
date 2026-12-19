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

//! Parquet write transforms: a [`ParquetSink`] driven by [`WriteFiles`](beam_io_file::WriteFiles).
//!
//! [`Write<T>`] writes `#[derive(BeamRow)]` values with the schema of `T`. [`WriteRows`]
//! writes [`Row`](beam::schema::Row)s with the schema of the input PCollection.

use beam::coders::DefaultCoder;
use beam::destinations::RoutingMode;

use crate::sink::{ParquetOptions, ParquetSink, forward_parquet_options};

beam_io_file::define_row_file_writes! {
    arrow = beam_io_arrow,
    sink = ParquetSink,
    options = ParquetOptions,
    default_suffix = ".parquet",
    write_docs = [
        /// Writes a `PCollection<T>` of `#[derive(BeamRow)]` values as Parquet files and outputs
        /// the final file names.
        ///
        /// [`WriteFiles`](beam_io_file::WriteFiles) with a [`ParquetSink`]; file names default to
        /// `prefix-SSSSS-of-NNNNN.parquet`.
        ///
        /// ```no_run
        /// # use beam::values::PCollection;
        /// # use beam::schema::BeamRow;
        /// # fn f<T: BeamRow + beam::coders::DefaultCoder>(events: PCollection<T>) {
        /// use beam_io_parquet::parquetio::{self, Compression, ZstdLevel};
        ///
        /// let files = events.apply(
        ///     "WriteEvents",
        ///     parquetio::Write::<T>::new("/tmp/out/events")
        ///         .with_num_shards(4)
        ///         .with_compression(Compression::ZSTD(ZstdLevel::default())),
        /// );
        /// # }
        /// ```
    ],
    write_rows_docs = [
        /// Writes a `PCollection<Row>` as Parquet files, with the row schema of the input,
        /// and outputs the final file names.
        ///
        /// The writer reads the row coder bytes of an element from another worker or SDK, with no
        /// [`Row`](beam::schema::Row) between. Set the schema of the input with `with_row_schema`
        /// if its producer does not set it.
        ///
        /// ```no_run
        /// # use beam::values::PCollection;
        /// # use beam::schema::Row;
        /// # fn f(rows: PCollection<Row>) {
        /// use beam_io_parquet::parquetio;
        ///
        /// let files = rows.apply("WriteRows", parquetio::WriteRows::new("/tmp/out/rows"));
        /// # }
        /// ```
    ],
}

impl<T: DefaultCoder, M: RoutingMode> Write<T, M> {
    forward_parquet_options!();
}

impl<M: RoutingMode> WriteRows<M> {
    forward_parquet_options!();
}
