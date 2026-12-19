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

//! [`FileSink`] writing Avro object container files with arrow-avro.

use std::sync::Arc;

use arrow_avro::compression::CompressionCodec;
use arrow_avro::writer::format::AvroOcfFormat;
use arrow_avro::writer::{Writer, WriterBuilder};
use beam_io_arrow::arrow_array::RecordBatch;
use beam_io_arrow::{RowBatcher, RowCodec};
use beam_io_file::{FileOutput, FileSink, FileSinkWriter, StreamCompression};

/// Default number of elements per Avro data block.
const DEFAULT_BLOCK_SIZE: usize = 4096;

/// The settings of an [`AvroSink`] that do not depend on the element type.
#[derive(Clone, Debug)]
pub(crate) struct AvroOptions {
    pub(crate) compression: Option<CompressionCodec>,
    pub(crate) block_size: usize,
}

impl Default for AvroOptions {
    fn default() -> Self {
        Self {
            compression: Some(CompressionCodec::Snappy),
            block_size: DEFAULT_BLOCK_SIZE,
        }
    }
}

/// Generates the Avro option builder setters forwarding to `self.options`.
macro_rules! forward_avro_options {
    () => {
        /// Sets the block codec: Deflate, Snappy or ZStandard; `None` writes uncompressed blocks.
        ///
        /// `arrow_avro::compression::CompressionCodec` represents uncompressed blocks as `None`,
        /// unlike Parquet which defines `Compression::UNCOMPRESSED`.
        pub fn with_compression(
            mut self,
            compression: Option<arrow_avro::compression::CompressionCodec>,
        ) -> Self {
            self.options.compression = compression;
            self
        }

        /// Sets how many elements are written per Avro data block (default 4096).
        pub fn with_block_size(mut self, block_size: usize) -> Self {
            self.options.block_size = block_size.max(1);
            self
        }
    };
}

pub(crate) use forward_avro_options;

/// Writes elements of type `T` as Avro object container files.
///
/// Every [`block size`](Self::with_block_size) elements (default 4096) become one data
/// block, Snappy-compressed by default. The header, with the Avro schema derived from the
/// Beam schema, is written on open, so a file with no elements is still valid.
pub struct AvroSink<T> {
    codec: Arc<dyn RowCodec<T>>,
    options: AvroOptions,
}

beam_io_arrow::impl_row_codec_sink!(AvroSink, AvroOptions);

impl<T: 'static> AvroSink<T> {
    forward_avro_options!();
}

impl<T: 'static> FileSink<T> for AvroSink<T> {
    fn open(&self, out: FileOutput) -> beam::Result<Box<dyn FileSinkWriter<T>>> {
        let (batcher, arrow_schema) =
            RowBatcher::new(Arc::clone(&self.codec), self.options.block_size)?;
        let writer = WriterBuilder::new(arrow_schema)
            .with_compression(self.options.compression)
            .build::<_, AvroOcfFormat>(out)
            .map_err(|e| beam::Error::from(e).context("Failed to start Avro file"))?;
        Ok(Box::new(AvroSinkWriter { writer, batcher }))
    }

    fn stream_compression(&self) -> StreamCompression {
        StreamCompression::Unsupported(
            "Avro compresses inside the file; set the codec with AvroSink::with_compression",
        )
    }
}

struct AvroSinkWriter<T> {
    writer: Writer<FileOutput, AvroOcfFormat>,
    batcher: RowBatcher<T>,
}

fn write_avro_batch(
    writer: &mut Writer<FileOutput, AvroOcfFormat>,
    batch: &RecordBatch,
) -> beam::Result {
    writer
        .write(batch)
        .map_err(|e| beam::Error::from(e).context("Failed to write Avro block"))
}

impl<T: 'static> FileSinkWriter<T> for AvroSinkWriter<T> {
    fn write(&mut self, element: &T) -> beam::Result {
        let writer = &mut self.writer;
        self.batcher
            .push(element, |batch| write_avro_batch(writer, batch))
    }

    fn finish(mut self: Box<Self>) -> beam::Result<FileOutput> {
        let writer = &mut self.writer;
        self.batcher
            .flush(|batch| write_avro_batch(writer, batch))?;
        self.writer
            .finish()
            .map_err(|e| beam::Error::from(e).context("Failed to finish Avro file"))?;
        Ok(self.writer.into_inner())
    }
}
