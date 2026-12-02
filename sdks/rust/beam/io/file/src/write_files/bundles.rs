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

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use beam::destinations::{DestinationSink, DestinationWriter, WriterLimits};
use beam::schema::Row;

use super::writer::{OpenFile, WriterConfig};

/// The cap on the buffered bytes of the open files of one routed bundle.
const DEFAULT_MAX_BUFFERED_BYTES: usize = 64 * 1024 * 1024;

/// The output prefix of a destination and the directory of its temporary files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ResolvedDestination {
    pub(super) prefix: String,
    pub(super) temp_dir: String,
}

/// Opens the temporary files of a bundle, one for each destination and window.
pub(super) struct FileBundleSink<T> {
    writer: Arc<WriterConfig<T>>,
    limits: WriterLimits,
    next_seq: Arc<AtomicU32>,
}

impl<T> FileBundleSink<T> {
    /// A sink for a static write. The open files have no byte limit, so a file closes only
    /// at a rolling limit or at bundle end.
    pub(super) fn new(writer: Arc<WriterConfig<T>>) -> Self {
        Self::with_limits(writer, WriterLimits::new())
    }

    /// A sink for a routed write. The open files of all destinations share a byte limit.
    pub(super) fn routed(writer: Arc<WriterConfig<T>>) -> Self {
        let max_bytes = writer
            .max_bytes
            .and_then(|max| usize::try_from(max).ok())
            .map_or(DEFAULT_MAX_BUFFERED_BYTES, |max| {
                max.max(DEFAULT_MAX_BUFFERED_BYTES)
            });
        Self::with_limits(writer, WriterLimits::new().with_max_bytes(max_bytes))
    }

    fn with_limits(writer: Arc<WriterConfig<T>>, limits: WriterLimits) -> Self {
        Self {
            writer,
            limits,
            next_seq: Arc::new(AtomicU32::new(0)),
        }
    }
}

/// The temporary files of one destination and one window in a bundle.
pub(super) struct FileBundleWriter<T> {
    writer: Arc<WriterConfig<T>>,
    next_seq: Arc<AtomicU32>,
    prefix: String,
    temp_dir: String,
    track_buffered: bool,
    buffered: usize,
    current: Option<OpenFile<T>>,
    rolled: Vec<Vec<u8>>,
}

impl<T: 'static> DestinationSink for FileBundleSink<T> {
    type Name = ResolvedDestination;
    type Writer = FileBundleWriter<T>;

    fn open(&self, name: &Self::Name, _window: &[u8]) -> beam::Result<Self::Writer> {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let file = self.writer.open_in(&name.temp_dir, None, seq)?;
        Ok(FileBundleWriter {
            writer: Arc::clone(&self.writer),
            next_seq: Arc::clone(&self.next_seq),
            prefix: name.prefix.clone(),
            temp_dir: name.temp_dir.clone(),
            track_buffered: self.limits.max_bytes().is_some(),
            buffered: 0,
            current: Some(file),
            rolled: Vec::new(),
        })
    }

    fn limits(&self) -> WriterLimits {
        self.limits
    }
}

impl<T: 'static> DestinationWriter for FileBundleWriter<T> {
    type Record = T;
    type Output = (String, Vec<Vec<u8>>);

    fn write(&mut self, record: T, _failures: &mut Vec<Row>) -> beam::Result {
        let file = match &mut self.current {
            Some(file) => file,
            None => {
                let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
                self.current
                    .insert(self.writer.open_in(&self.temp_dir, None, seq)?)
            }
        };
        file.write(&record)?;
        if self.track_buffered {
            self.buffered = usize::try_from(file.buffered_bytes()).unwrap_or(usize::MAX);
        }
        if self.writer.is_full(file)
            && let Some(full) = self.current.take()
        {
            self.buffered = 0;
            self.rolled.push(full.finish()?);
        }
        Ok(())
    }

    /// The bytes at the last write. A static write does not read them and gives 0.
    fn buffered_bytes(&self) -> usize {
        self.buffered
    }

    fn close(mut self, _failures: &mut Vec<Row>) -> beam::Result<Option<Self::Output>> {
        if let Some(open) = self.current.take() {
            self.rolled.push(open.finish()?);
        }
        if self.rolled.is_empty() {
            Ok(None)
        } else {
            Ok(Some((self.prefix, self.rolled)))
        }
    }
}
