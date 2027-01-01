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

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use beam::coders::DefaultCoder;
use beam::schema::BeamRow;
use sync_wrapper::SyncWrapper;

use crate::compression::Compression;
use crate::filesystem::get_filesystem;
use crate::sink::{FileOutput, FileSink, FileSinkWriter};

/// A written temporary file.
///
/// `shard` is the fixed shard, or `None` under runner-chosen sharding; `sequence` orders the
/// rolled files of one writer. Both only make the finalization order deterministic.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, BeamRow)]
pub struct FileResult {
    pub temp_path: String,
    pub shard: Option<u32>,
    pub sequence: u32,
}

/// Configuration of the steps that write temporary files. Public only for tests.
#[doc(hidden)]
pub struct WriterConfig<T> {
    pub sink: Arc<dyn FileSink<T>>,
    pub temp_dir: String,
    pub compression: Compression,
    pub max_records: Option<u64>,
    pub max_bytes: Option<u64>,
}

impl<T: 'static> WriterConfig<T> {
    /// Opens a new, uniquely named temporary file in `self.temp_dir`.
    pub(super) fn open(&self, shard: Option<u32>, sequence: u32) -> beam::Result<OpenFile<T>> {
        self.open_in(&self.temp_dir, shard, sequence)
    }

    /// Opens a new, uniquely named temporary file in `temp_dir`.
    pub(super) fn open_in(
        &self,
        temp_dir: &str,
        shard: Option<u32>,
        sequence: u32,
    ) -> beam::Result<OpenFile<T>> {
        let temp_path = format!("{temp_dir}/{}", unique_id());
        let fs = get_filesystem(&temp_path).map_err(|e| {
            beam::Error::from(e).context(format!("Failed to get filesystem for '{temp_path}'"))
        })?;
        let raw = fs.open_write(&temp_path).map_err(|e| {
            beam::Error::from(e).context(format!("Failed to create temporary file '{temp_path}'"))
        })?;
        let (writer, bytes) = self
            .open_sink(raw, &temp_path)
            .inspect_err(|_| remove_temp(&temp_path))?;
        Ok(OpenFile {
            writer: SyncWrapper::new(writer),
            temp_path,
            bytes,
            records: 0,
            shard,
            sequence,
        })
    }

    /// Copies the configuration with `temp_dir` as its temporary directory.
    pub(super) fn with_temp_dir(&self, temp_dir: String) -> Self {
        Self {
            sink: Arc::clone(&self.sink),
            temp_dir,
            compression: self.compression,
            max_records: self.max_records,
            max_bytes: self.max_bytes,
        }
    }

    fn open_sink(
        &self,
        raw: Box<dyn Write + Send>,
        temp_path: &str,
    ) -> beam::Result<(Box<dyn FileSinkWriter<T>>, Arc<AtomicU64>)> {
        let (out, bytes) = FileOutput::counted(raw, self.compression).map_err(|e| {
            beam::Error::from(e).context(format!(
                "Failed to initialize compression for '{temp_path}'"
            ))
        })?;
        let writer = self
            .sink
            .open(out)
            .map_err(|e| e.context(format!("Failed to open sink on '{temp_path}'")))?;
        Ok((writer, bytes))
    }

    /// Whether `file` has reached a rolling limit.
    pub(super) fn is_full(&self, file: &mut OpenFile<T>) -> bool {
        self.max_records.is_some_and(|max| file.records >= max)
            || self
                .max_bytes
                .is_some_and(|max| file.size_estimate() >= max)
    }
}

/// A temporary file being written. DoFn state must be `Sync`, but sink writers are only
/// `Send`; [`SyncWrapper`] allows access only through `&mut`, so no lock is needed.
pub(super) struct OpenFile<T> {
    writer: SyncWrapper<Box<dyn FileSinkWriter<T>>>,
    temp_path: String,
    bytes: Arc<AtomicU64>,
    records: u64,
    shard: Option<u32>,
    sequence: u32,
}

impl<T> OpenFile<T> {
    pub(super) fn write(&mut self, element: &T) -> beam::Result {
        self.writer
            .get_mut()
            .write(element)
            .map_err(|e| format!("Failed to write to '{}': {e}", self.temp_path))?;
        self.records += 1;
        Ok(())
    }

    /// The bytes that the sink holds. Read it only when a limit needs it: the sink can take
    /// time to compute it.
    pub(super) fn buffered_bytes(&mut self) -> u64 {
        self.writer.get_mut().buffered_bytes()
    }

    fn size_estimate(&mut self) -> u64 {
        self.bytes.load(Ordering::Relaxed) + self.buffered_bytes()
    }

    /// Closes the file and returns its metadata for finalization.
    pub(super) fn close(self) -> beam::Result<FileResult> {
        let Self {
            writer,
            temp_path,
            shard,
            sequence,
            ..
        } = self;
        writer
            .into_inner()
            .finish()
            .and_then(|out| Ok(out.close()?))
            .map_err(|e| e.context(format!("Failed to close '{temp_path}'")))
            .inspect_err(|_| remove_temp(&temp_path))?;
        Ok(FileResult {
            temp_path,
            shard,
            sequence,
        })
    }

    /// Closes the file and encodes its metadata for finalization.
    pub(super) fn finish(self) -> beam::Result<Vec<u8>> {
        encode_result(&self.close()?)
    }
}

/// Removes a failed temporary file when possible.
pub(super) fn remove_temp(path: &str) {
    if let Ok(fs) = get_filesystem(path) {
        let _ = fs.remove(path);
    }
}

fn encode_result(result: &FileResult) -> beam::Result<Vec<u8>> {
    result
        .encode()
        .map_err(|e| beam::Error::from(e).context("Failed to encode file result"))
}

pub(super) fn decode_result(bytes: &[u8]) -> beam::Result<FileResult> {
    FileResult::decode(bytes)
        .map_err(|e| beam::Error::from(e).context("Failed to decode file result"))
}

/// Checks that `prefix` is non-empty and, when it has a URI scheme, includes a bucket and
/// path separator so sibling temporary directories stay inside the bucket.
pub(crate) fn validate_prefix(prefix: &str) -> beam::Result {
    if prefix.is_empty() {
        return Err(beam::Error::msg("WriteFiles prefix must not be empty"));
    }
    if let Some((scheme, rest)) = prefix.split_once("://") {
        if scheme.is_empty() {
            return Err(beam::Error::msg(format!(
                "WriteFiles prefix '{prefix}' has an empty URI scheme"
            )));
        }
        if scheme == "file" {
            if !rest.starts_with('/') || rest.len() <= 1 {
                return Err(beam::Error::msg(format!(
                    "WriteFiles file URI prefix '{prefix}' must include a path after 'file://'"
                )));
            }
            return Ok(());
        }
        let Some((bucket, _)) = rest.split_once('/') else {
            return Err(beam::Error::msg(format!(
                "WriteFiles prefix '{prefix}' must include a bucket and '/' path after '{scheme}://'"
            )));
        };
        if bucket.is_empty() {
            return Err(beam::Error::msg(format!(
                "WriteFiles prefix '{prefix}' has an empty bucket after '{scheme}://'"
            )));
        }
    }
    Ok(())
}

/// A 128-bit random hex id from `RandomState`, the clock, a counter and the process id.
/// Enough for temporary file names without a `rand` dependency.
pub(super) fn unique_id() -> String {
    static NEXT_ID: AtomicU64 = AtomicU64::new(0);
    let seq = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let mut halves = [0u64; 2];
    for (salt, half) in (0u8..).zip(halves.iter_mut()) {
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_u128(nanos);
        hasher.write_u64(seq);
        hasher.write_u32(std::process::id());
        hasher.write_u8(salt);
        *half = hasher.finish();
    }
    format!("{:016x}{:016x}", halves[0], halves[1])
}
