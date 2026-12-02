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

//! Parquet write transforms: a [`ParquetSink`] driven by [`WriteFiles`].
//!
//! [`Write<T>`] writes `#[derive(BeamRow)]` values with the schema of `T`. [`WriteRows`]
//! writes [`Row`]s with the schema of the input PCollection.

use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::destinations::{Direct, Keyed, RoutingMode};
use beam::schema::{BeamRow, Row};
use beam::transforms::display_data::DisplayDataBuilder;
use beam::transforms::{PTransform, expand_as};
use beam::values::PCollection;
use beam_io_arrow::{BeamRowCodec, RowCodec, SchemaRowCodec};
use beam_io_file::{FileRouting, WriteFiles, WriteFilesOptions};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use crate::sink::{ParquetOptions, ParquetSink};

/// Writes a `PCollection<T>` of `#[derive(BeamRow)]` values as Parquet files and outputs
/// the final file names.
///
/// [`WriteFiles`] with a [`ParquetSink`]; file names default to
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
pub struct Write<T: 'static, M: RoutingMode = Direct> {
    prefix: String,
    options: ParquetOptions,
    file_options: WriteFilesOptions,
    routing: FileRouting<T, M>,
}

impl<T: 'static, M: RoutingMode> Clone for Write<T, M>
where
    FileRouting<T, M>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            prefix: self.prefix.clone(),
            options: self.options.clone(),
            file_options: self.file_options.clone(),
            routing: self.routing.clone(),
        }
    }
}

impl<T: 'static, M: RoutingMode> std::fmt::Debug for Write<T, M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Write")
            .field("prefix", &self.prefix)
            .field("options", &self.options)
            .field("file_options", &self.file_options)
            .finish()
    }
}

impl<T: BeamRow + DefaultCoder> Write<T, Direct> {
    /// Writes files that start with `prefix`.
    pub fn new(prefix: impl Into<String>) -> Self {
        Self::create(prefix.into())
    }
}

impl<T: BeamRow + DefaultCoder, M: RoutingMode> Write<T, M> {
    /// The sink every file is written with.
    #[doc(hidden)]
    pub fn sink(&self) -> ParquetSink<T> {
        self.sink_with(Arc::new(BeamRowCodec::<T>::new()))
    }

    /// The [`WriteFiles`] transform this expands to.
    #[doc(hidden)]
    pub fn write_files(&self) -> WriteFiles<T, M>
    where
        FileRouting<T, M>: Clone,
    {
        self.write_files_with(Arc::new(BeamRowCodec::<T>::new()))
    }
}

impl<T: DefaultCoder> Write<T, Direct> {
    fn create(prefix: String) -> Self {
        Self {
            prefix,
            options: ParquetOptions::default(),
            file_options: WriteFilesOptions::with_default_suffix(".parquet"),
            routing: FileRouting::default(),
        }
    }

    /// Takes a key from each element with `route`. `resolve` gives the output prefix for a
    /// key and the prefix of the write.
    pub fn with_destination<K, F, R>(mut self, route: F, resolve: R) -> Self
    where
        K: DefaultCoder,
        F: Fn(&T) -> K + Send + Sync + 'static,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        self.routing = self.routing.with_destination(&self.prefix, route, resolve);
        self
    }

    /// Writes `(K, T)` pairs. `resolve` gives the output prefix for a key and the prefix of
    /// the write.
    pub fn with_routed_input<K, R>(self, resolve: R) -> Write<T, Keyed<K>>
    where
        K: DefaultCoder,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        let routing = self.routing.with_routed_input(&self.prefix, resolve);
        Write {
            prefix: self.prefix,
            options: self.options,
            file_options: self.file_options,
            routing,
        }
    }
}

impl<T: DefaultCoder, M: RoutingMode> Write<T, M> {
    beam_io_file::forward_write_files_options!(file_options);

    /// Sets the column compression codec (default Snappy).
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.options.compression = compression;
        self
    }

    /// Caps the number of rows per row group.
    ///
    /// Clamps values less than 1 to 1.
    pub fn with_row_group_size(mut self, rows: usize) -> Self {
        self.options.max_row_group_rows = Some(rows.max(1));
        self
    }

    /// Caps the encoded size of a row group.
    ///
    /// Clamps values less than 1 to 1.
    pub fn with_row_group_bytes(mut self, bytes: usize) -> Self {
        self.options.max_row_group_bytes = Some(bytes.max(1));
        self
    }

    /// Uses fully custom Parquet writer properties.
    pub fn with_writer_properties(mut self, properties: WriterProperties) -> Self {
        self.options.properties = Some(properties);
        self
    }

    /// Sets how many elements are buffered before encode (default 1024).
    ///
    /// Clamps values less than 1 to 1.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.options.batch_size = batch_size.max(1);
        self
    }

    fn sink_with(&self, codec: Arc<dyn RowCodec<T>>) -> ParquetSink<T> {
        ParquetSink::with_options(codec, self.options.clone())
    }

    fn write_files_with(&self, codec: Arc<dyn RowCodec<T>>) -> WriteFiles<T, M>
    where
        FileRouting<T, M>: Clone,
    {
        WriteFiles::routed(
            self.prefix.clone(),
            self.sink_with(codec),
            self.routing.clone(),
        )
        .with_options(self.file_options.clone())
    }
}

impl<T: BeamRow + DefaultCoder> PTransform<PCollection<T>> for Write<T, Direct> {
    type Output = PCollection<String>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.file_options
            .populate_display_data(&self.prefix, builder);
    }

    fn expand(self, input: &PCollection<T>) -> PCollection<String> {
        expand_as(input, self.write_files())
    }
}

impl<T: BeamRow + DefaultCoder, K: DefaultCoder> PTransform<PCollection<(K, T)>>
    for Write<T, Keyed<K>>
{
    type Output = PCollection<String>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.file_options
            .populate_display_data(&self.prefix, builder);
    }

    fn expand(self, input: &PCollection<(K, T)>) -> PCollection<String> {
        expand_as(input, self.write_files())
    }
}

/// Writes a `PCollection<Row>` as Parquet files, with the row schema of the input,
/// and outputs the final file names.
///
/// The writer reads the row coder bytes of an element from another worker or SDK, with no
/// [`Row`] between. Set the schema of the input with `with_row_schema` if its producer does
/// not set it.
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
pub struct WriteRows<M: RoutingMode = Direct> {
    prefix: String,
    options: ParquetOptions,
    file_options: WriteFilesOptions,
    routing: FileRouting<Row, M>,
}

impl<M: RoutingMode> Clone for WriteRows<M>
where
    FileRouting<Row, M>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            prefix: self.prefix.clone(),
            options: self.options.clone(),
            file_options: self.file_options.clone(),
            routing: self.routing.clone(),
        }
    }
}

impl<M: RoutingMode> std::fmt::Debug for WriteRows<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteRows")
            .field("prefix", &self.prefix)
            .field("options", &self.options)
            .field("file_options", &self.file_options)
            .finish()
    }
}

impl WriteRows<Direct> {
    /// Writes files that start with `prefix`.
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            options: ParquetOptions::default(),
            file_options: WriteFilesOptions::with_default_suffix(".parquet"),
            routing: FileRouting::default(),
        }
    }

    /// Takes a key from each row with `route`. `resolve` gives the output prefix for a key
    /// and the prefix of the write.
    pub fn with_destination<K, F, R>(mut self, route: F, resolve: R) -> Self
    where
        K: DefaultCoder,
        F: Fn(&Row) -> K + Send + Sync + 'static,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        self.routing = self.routing.with_destination(&self.prefix, route, resolve);
        self
    }

    /// Writes `(K, Row)` pairs. `resolve` gives the output prefix for a key and the prefix
    /// of the write.
    pub fn with_routed_input<K, R>(self, resolve: R) -> WriteRows<Keyed<K>>
    where
        K: DefaultCoder,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        let routing = self.routing.with_routed_input(&self.prefix, resolve);
        WriteRows {
            prefix: self.prefix,
            options: self.options,
            file_options: self.file_options,
            routing,
        }
    }

    /// Takes the output prefix of each row from `template`, with no [`Row`] decode. A field
    /// value that is not a valid part of a path fails the bundle.
    pub fn with_destination_template(mut self, template: impl Into<String>) -> Self {
        self.routing = self.routing.with_destination_template(template);
        self
    }
}

impl<M: RoutingMode> WriteRows<M> {
    beam_io_file::forward_write_files_options!(file_options);

    /// Sets the column compression codec (default Snappy).
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.options.compression = compression;
        self
    }

    /// Caps the number of rows per row group.
    pub fn with_row_group_size(mut self, rows: usize) -> Self {
        self.options.max_row_group_rows = Some(rows.max(1));
        self
    }

    /// Caps the encoded size of a row group.
    pub fn with_row_group_bytes(mut self, bytes: usize) -> Self {
        self.options.max_row_group_bytes = Some(bytes.max(1));
        self
    }

    /// Uses fully custom Parquet writer properties.
    pub fn with_writer_properties(mut self, properties: WriterProperties) -> Self {
        self.options.properties = Some(properties);
        self
    }

    /// Sets how many rows are buffered before being encoded (default 1024).
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.options.batch_size = batch_size.max(1);
        self
    }
}

/// An input without a row schema is a construction error: [`Pipeline::validate`] returns it,
/// so the pipeline is not run.
///
/// [`Pipeline::validate`]: beam::pipeline::Pipeline::validate
impl PTransform<PCollection<Row>> for WriteRows<Direct> {
    type Output = PCollection<String>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.file_options
            .populate_display_data(&self.prefix, builder);
        if let Some(template) = self.routing.destination_template() {
            builder.add_text("destination_template", template);
        }
    }

    fn expand(self, input: &PCollection<Row>) -> PCollection<String> {
        let Self {
            prefix,
            options,
            file_options,
            routing,
        } = self;
        routing.expand(prefix, file_options, input, |schema| {
            ParquetSink::with_options(Arc::new(SchemaRowCodec::new(schema)), options)
        })
    }
}

impl<K: DefaultCoder> PTransform<PCollection<(K, Row)>> for WriteRows<Keyed<K>> {
    type Output = PCollection<String>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.file_options
            .populate_display_data(&self.prefix, builder);
    }

    fn expand(self, input: &PCollection<(K, Row)>) -> PCollection<String> {
        let Self {
            prefix,
            options,
            file_options,
            routing,
        } = self;
        routing.expand(prefix, file_options, input, |schema| {
            ParquetSink::with_options(Arc::new(SchemaRowCodec::new(schema)), options)
        })
    }
}
