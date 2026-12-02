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

//! Splittable Parquet reads.
//!
//! A file's restriction is its byte range `[0, size)`, split like any [`FileBasedSource`].
//! A **row group belongs to the split that contains its first byte** (the start of its
//! first column chunk). The split claims that offset and reads that row group. No row
//! group is read twice or skipped. Dynamic splits happen between row groups.
//!
//! Each worker keeps the footers of the files that it read last, keyed by path and size. So
//! the splits of one file read the footer once, and a split with no row group start reads no
//! bytes of the file.

use std::ops::ControlFlow;
use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::schema::Schema;
use beam::transforms::ProcessContext;
use beam::transforms::sdf::{OffsetRangeTracker, RestrictionTracker};
use beam_io_arrow::RowCodec;
use beam_io_arrow::arrow_array::RecordBatch;
use beam_io_file::{FileRecordReader, FileSystem, get_filesystem};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::file::metadata::RowGroupMetaData;

use crate::chunk::FileSystemChunkReader;
use crate::error::ParquetIoError;
use crate::footer_cache;

/// Default number of rows decoded per Arrow batch while reading.
const DEFAULT_READ_BATCH_SIZE: usize = 1024;

/// The file offset at which a row group starts: its first column chunk.
fn row_group_start(row_group: &RowGroupMetaData) -> i64 {
    row_group
        .columns()
        .iter()
        .map(|column| i64::try_from(column.byte_range().0).unwrap_or(i64::MAX))
        .min()
        .or_else(|| row_group.file_offset())
        .unwrap_or(0)
}

/// The `(start, index)` of each row group that holds rows, sorted by start offset.
///
/// A row group with no rows can start at the same offset as the next row group. The tracker
/// accepts each offset once, so the reader skips such groups and claims only groups with rows.
#[doc(hidden)]
pub fn row_group_starts(row_groups: &[RowGroupMetaData]) -> Vec<(i64, usize)> {
    let mut groups: Vec<(i64, usize)> = row_groups
        .iter()
        .enumerate()
        .filter(|(_, row_group)| row_group.num_rows() > 0)
        .map(|(i, row_group)| (row_group_start(row_group), i))
        .collect();
    groups.sort_unstable();
    groups
}

/// Reads the Beam schema of a Parquet file from its footer, for example to build a
/// [`ReadRows`] at pipeline construction.
pub fn schema_of(path: &str) -> Result<Schema, ParquetIoError> {
    let chunk = FileSystemChunkReader::open(path)?;
    let metadata = ArrowReaderMetadata::load(&chunk, ArrowReaderOptions::new())?;
    Ok(beam_io_arrow::arrow_to_beam_schema(metadata.schema())?)
}

/// [`FileRecordReader`] decoding Parquet row groups into elements of type `T`.
pub struct ParquetRecordReader<T> {
    codec: Arc<dyn RowCodec<T>>,
    batch_size: usize,
}

impl<T> Clone for ParquetRecordReader<T> {
    fn clone(&self) -> Self {
        Self {
            codec: Arc::clone(&self.codec),
            batch_size: self.batch_size,
        }
    }
}

impl<T: 'static> ParquetRecordReader<T> {
    /// Creates a new record reader with `codec` and record `batch_size`.
    ///
    /// Clamps batch sizes less than 1 to 1.
    pub fn new(codec: Arc<dyn RowCodec<T>>, batch_size: usize) -> Self {
        Self {
            codec,
            batch_size: batch_size.max(1),
        }
    }

    /// Decodes the row groups of `file` whose start offsets `tracker` accepts.
    #[doc(hidden)]
    pub fn read_with_tracker(
        &self,
        file: &str,
        tracker: &OffsetRangeTracker,
        mut emit: impl FnMut(T) -> beam::Result,
    ) -> beam::Result {
        self.read_batches_with_tracker(file, tracker, |batch| {
            self.codec.for_each_row(batch, &mut emit).map_err(|e| {
                beam::Error::from(e).context(format!("Failed to convert rows of '{file}'"))
            })?
        })
    }

    fn read_batches_with_tracker(
        &self,
        file: &str,
        tracker: &OffsetRangeTracker,
        mut on_batch: impl FnMut(&RecordBatch) -> beam::Result,
    ) -> beam::Result {
        let restriction = tracker.current_restriction();
        if restriction.is_empty() {
            return Ok(());
        }
        let fs = get_filesystem(file).map_err(|e| {
            beam::Error::from(e).context(format!("Failed to open Parquet file '{file}'"))
        })?;
        let size = fs.size(file).map_err(|e| {
            beam::Error::from(e).context(format!("Failed to open Parquet file '{file}'"))
        })?;
        let chunk = FileSystemChunkReader::new(fs, file, size);
        let metadata = match footer_cache::get(file, size) {
            Some(metadata) => metadata,
            None => {
                let metadata = Arc::new(
                    ArrowReaderMetadata::load(&chunk, ArrowReaderOptions::new()).map_err(|e| {
                        beam::Error::from(e)
                            .context(format!("Failed to read Parquet footer of '{file}'"))
                    })?,
                );
                footer_cache::insert(file, size, &metadata);
                metadata
            }
        };

        // Read only the top-level columns the element schema asks for.
        let wanted = self.codec.schema();
        let descriptor = metadata.metadata().file_metadata().schema_descr();
        let roots: Vec<usize> = descriptor
            .root_schema()
            .get_fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| wanted.field(field.name()).is_some())
            .map(|(i, _)| i)
            .collect();
        let projection = ProjectionMask::roots(descriptor, roots);

        let groups = row_group_starts(metadata.metadata().row_groups());

        let flow = groups
            .into_iter()
            .filter(|(s, _)| *s >= restriction.start)
            .try_for_each(|(start, index)| {
                if !tracker.try_claim(&start) {
                    return ControlFlow::Break(Ok(()));
                }
                if let Err(e) =
                    self.read_row_group(&chunk, &metadata, &projection, index, file, &mut on_batch)
                {
                    return ControlFlow::Break(Err(e));
                }
                ControlFlow::Continue(())
            });

        match flow {
            ControlFlow::Continue(()) => {
                // Mark the remainder of the range, which holds no row group start, done.
                tracker.try_claim(&tracker.current_restriction().end);
                Ok(())
            }
            ControlFlow::Break(result) => result,
        }
    }

    /// Reads and forwards all Arrow batches from one row group.
    fn read_row_group(
        &self,
        chunk: &FileSystemChunkReader,
        metadata: &ArrowReaderMetadata,
        projection: &ProjectionMask,
        index: usize,
        file: &str,
        on_batch: &mut impl FnMut(&RecordBatch) -> beam::Result,
    ) -> beam::Result {
        let reader =
            ParquetRecordBatchReaderBuilder::new_with_metadata(chunk.clone(), metadata.clone())
                .with_row_groups(vec![index])
                .with_projection(projection.clone())
                .with_batch_size(self.batch_size)
                .build()
                .map_err(|e| {
                    beam::Error::from(e)
                        .context(format!("Failed to read row group {index} of '{file}'"))
                })?;
        for batch in reader {
            let batch = batch.map_err(|e| {
                beam::Error::from(e)
                    .context(format!("Failed to decode row group {index} of '{file}'"))
            })?;
            on_batch(&batch)?;
        }
        Ok(())
    }
}

impl<T: DefaultCoder> FileRecordReader<T> for ParquetRecordReader<T> {
    fn read_records(
        &self,
        _fs: &dyn FileSystem,
        file: &str,
        tracker: &OffsetRangeTracker,
        ctx: &mut ProcessContext<'_, T>,
    ) -> beam::Result {
        // The FileRecordReader trait passes a borrowed FileSystem, but parquet
        // ChunkReader requires an owned static reader.
        self.read_batches_with_tracker(file, tracker, |batch| {
            self.codec.emit_batch(batch, ctx).map_err(|e| {
                beam::Error::from(e).context(format!("Failed to convert rows of '{file}'"))
            })?
        })
    }

    fn needs_byte_ranges(&self) -> bool {
        true
    }
}

beam_io_file::define_row_file_reads! {
    arrow = beam_io_arrow,
    reader = ParquetRecordReader,
    default_batch_size = DEFAULT_READ_BATCH_SIZE,
    split_size_doc = "Sets the byte size of initial splits (default 8 MiB). Splits smaller than a row group can be empty.",
    batch_size_doc = "Sets how many rows are decoded per Arrow batch (default 1024).\n\nClamps values less than 1 to 1.",
    rows_batch_size_doc = "Sets how many rows are decoded per Arrow batch (default 1024).",
    read_docs = [
        /// Reads Parquet files that match a pattern into `#[derive(BeamRow)]` values. Columns match
        /// by name; extra columns are not read, and nullable fields can be missing.
    ],
    read_files_docs = [
        /// Reads each Parquet file named in a `PCollection<String>` into `#[derive(BeamRow)]`
        /// values.
    ],
    read_files_new_doc = "Creates a transform that reads Parquet files from input file paths into `T` records.",
    read_rows_docs = [
        /// Reads Parquet files that match a pattern into [`Row`](beam::schema::Row)s of `schema`,
        /// which can cross into other SDKs. [`schema_of`] reads the schema of an existing file.
    ],
    read_rows_new_doc = "Creates a transform that reads Parquet files matching `pattern` into [`Row`](beam::schema::Row)s of `schema`.",
    read_row_files_docs = [
        /// Reads each Parquet file named in a `PCollection<String>` into schema-aware
        /// [`Row`](beam::schema::Row)s.
    ],
    read_row_files_new_doc = "Creates a transform that reads Parquet files from input paths into [`Row`](beam::schema::Row)s of `schema`.",
}
