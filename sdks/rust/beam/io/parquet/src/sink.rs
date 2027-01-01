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

//! [`FileSink`] writing Parquet files with arrow-rs's [`ArrowWriter`].

use std::sync::Arc;

use beam_io_arrow::arrow_array::RecordBatch;
use beam_io_arrow::{RowBatcher, RowCodec};
use beam_io_file::{FileOutput, FileSink, FileSinkWriter, StreamCompression};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

/// Default number of elements buffered before they are encoded as one Arrow batch.
const DEFAULT_WRITE_BATCH_SIZE: usize = 1024;

/// The settings of a [`ParquetSink`] that do not depend on the element type.
#[derive(Clone, Debug)]
pub(crate) struct ParquetOptions {
    pub(crate) compression: Compression,
    pub(crate) max_row_group_rows: Option<usize>,
    pub(crate) max_row_group_bytes: Option<usize>,
    pub(crate) properties: Option<WriterProperties>,
    pub(crate) batch_size: usize,
}

impl Default for ParquetOptions {
    fn default() -> Self {
        Self {
            compression: Compression::SNAPPY,
            max_row_group_rows: None,
            max_row_group_bytes: None,
            properties: None,
            batch_size: DEFAULT_WRITE_BATCH_SIZE,
        }
    }
}

impl ParquetOptions {
    fn writer_properties(&self) -> WriterProperties {
        self.properties.clone().unwrap_or_else(|| {
            let mut builder = WriterProperties::builder().set_compression(self.compression);
            if let Some(rows) = self.max_row_group_rows {
                builder = builder.set_max_row_group_row_count(Some(rows));
            }
            if let Some(bytes) = self.max_row_group_bytes {
                builder = builder.set_max_row_group_bytes(Some(bytes));
            }
            builder.build()
        })
    }
}

/// Generates the Parquet option builder setters forwarding to `self.options`.
macro_rules! forward_parquet_options {
    () => {
        /// Sets the column codec (default [`Compression::SNAPPY`]). The crate enables Snappy,
        /// Gzip, LZ4 and Zstd; others fail when the file is opened unless enabled downstream.
        ///
        /// [`Compression::SNAPPY`]: parquet::basic::Compression::SNAPPY
        pub fn with_compression(mut self, compression: parquet::basic::Compression) -> Self {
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

        /// Caps the encoded size of a row group to bound writer memory use.
        ///
        /// Clamps values less than 1 to 1.
        pub fn with_row_group_bytes(mut self, bytes: usize) -> Self {
            self.options.max_row_group_bytes = Some(bytes.max(1));
            self
        }

        /// Uses custom writer properties, overriding compression and row group limits.
        pub fn with_writer_properties(
            mut self,
            properties: parquet::file::properties::WriterProperties,
        ) -> Self {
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
    };
}

pub(crate) use forward_parquet_options;

/// Writes elements of type `T` as Parquet files. Every [`batch size`](Self::with_batch_size)
/// elements (default 1024) go to an [`ArrowWriter`], which flushes a row group at the
/// [row group limits](Self::with_row_group_size) and writes the footer on finish.
/// Snappy-compressed by default. An empty file is still a valid Parquet file.
pub struct ParquetSink<T> {
    codec: Arc<dyn RowCodec<T>>,
    options: ParquetOptions,
}

beam_io_arrow::impl_row_codec_sink!(ParquetSink, ParquetOptions);

impl<T: 'static> ParquetSink<T> {
    forward_parquet_options!();
}

impl<T: 'static> FileSink<T> for ParquetSink<T> {
    fn open(&self, out: FileOutput) -> beam::Result<Box<dyn FileSinkWriter<T>>> {
        let (batcher, arrow_schema) =
            RowBatcher::new(Arc::clone(&self.codec), self.options.batch_size)?;
        let writer = ArrowWriter::try_new(
            out,
            Arc::new(arrow_schema),
            Some(self.options.writer_properties()),
        )
        .map_err(|e| beam::Error::from(e).context("Failed to start Parquet file"))?;
        Ok(Box::new(ParquetSinkWriter {
            writer,
            batcher,
            in_progress: 0,
        }))
    }

    fn stream_compression(&self) -> StreamCompression {
        StreamCompression::Unsupported(
            "Parquet compresses inside the file; set the codec with ParquetSink::with_compression",
        )
    }
}

struct ParquetSinkWriter<T> {
    writer: ArrowWriter<FileOutput>,
    batcher: RowBatcher<T>,
    /// The size of the in-progress row group at the last batch. It changes only when a
    /// batch goes to the writer, and the writer computes it for each column.
    in_progress: u64,
}

fn write_parquet_batch(
    writer: &mut ArrowWriter<FileOutput>,
    in_progress: &mut u64,
    batch: &RecordBatch,
) -> beam::Result {
    writer
        .write(batch)
        .map_err(|e| beam::Error::from(e).context("Failed to write Parquet batch"))?;
    *in_progress = writer.in_progress_size() as u64;
    Ok(())
}

impl<T: 'static> FileSinkWriter<T> for ParquetSinkWriter<T> {
    fn write(&mut self, element: &T) -> beam::Result {
        let (writer, in_progress) = (&mut self.writer, &mut self.in_progress);
        self.batcher.push(element, |batch| {
            write_parquet_batch(writer, in_progress, batch)
        })
    }

    /// Encoded size of the in-progress row group, without rows not yet batched.
    fn buffered_bytes(&self) -> u64 {
        self.in_progress
    }

    fn finish(mut self: Box<Self>) -> beam::Result<FileOutput> {
        let (writer, in_progress) = (&mut self.writer, &mut self.in_progress);
        self.batcher
            .flush(|batch| write_parquet_batch(writer, in_progress, batch))?;
        // `into_inner` flushes the last row group and writes the footer.
        self.writer
            .into_inner()
            .map_err(|e| beam::Error::from(e).context("Failed to finish Parquet file"))
    }
}
