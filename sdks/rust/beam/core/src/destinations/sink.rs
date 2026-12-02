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

//! The traits that a sink implements, and the writer limits of one bundle.

use std::borrow::Cow;

use crate::coders::DefaultCoder;
use crate::schema::Row;

/// The default largest number of open writers in one bundle.
pub const DEFAULT_MAX_OPEN_WRITERS: usize = 20;

/// Limits on the open writers and the buffered bytes of one bundle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriterLimits {
    max_writers: Option<usize>,
    max_bytes: Option<usize>,
    min_close_bytes: usize,
}

impl Default for WriterLimits {
    fn default() -> Self {
        Self::new()
    }
}

impl WriterLimits {
    /// [`DEFAULT_MAX_OPEN_WRITERS`] writers and no byte limit.
    pub const fn new() -> Self {
        Self {
            max_writers: Some(DEFAULT_MAX_OPEN_WRITERS),
            max_bytes: None,
            min_close_bytes: 0,
        }
    }

    /// Sets the largest number of open writers. A value of `0` keeps one writer open.
    pub const fn with_max_writers(mut self, max_writers: usize) -> Self {
        self.max_writers = Some(if max_writers == 0 { 1 } else { max_writers });
        self
    }

    /// Removes the limit on the number of open writers.
    pub const fn without_max_writers(mut self) -> Self {
        self.max_writers = None;
        self
    }

    /// Sets the largest sum of [`DestinationWriter::buffered_bytes`] over the open writers.
    pub const fn with_max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = Some(max_bytes);
        self
    }

    /// Above the byte limit, closes the least recently used writer that holds at least
    /// `min_close_bytes`, or the largest writer when none does. This keeps a writer from
    /// closing with only a few records when many destinations share the limit.
    pub const fn with_min_close_bytes(mut self, min_close_bytes: usize) -> Self {
        self.min_close_bytes = min_close_bytes;
        self
    }

    /// The largest number of open writers, if there is a limit.
    pub const fn max_writers(self) -> Option<usize> {
        self.max_writers
    }

    /// The largest sum of buffered bytes, if there is a limit.
    pub const fn max_bytes(self) -> Option<usize> {
        self.max_bytes
    }

    /// The smallest buffer that the byte limit closes before it closes the largest writer.
    pub const fn min_close_bytes(self) -> usize {
        self.min_close_bytes
    }
}

/// Opens the writers of a sink. It holds the configuration and the clients.
pub trait DestinationSink: Send + Sync + 'static {
    /// The name of a destination: a table, a topic or a file prefix.
    type Name: Send + Sync + 'static;
    /// The writer of one destination and one window.
    type Writer: DestinationWriter;

    /// Opens the writer of `name` for the encoded `window` of the current element. Return a
    /// [`DestinationError`](super::DestinationError) for an error that a retry does not fix.
    fn open(&self, name: &Self::Name, window: &[u8]) -> crate::Result<Self::Writer>;

    /// The text of the `destination` field of a failure row.
    fn label(_name: &Self::Name) -> Cow<'_, str> {
        Cow::Borrowed("")
    }

    /// The limits on the open writers and the buffered bytes of one bundle.
    fn limits(&self) -> WriterLimits {
        WriterLimits::new()
    }

    /// Reports `name` as a sink for lineage, one time for each name and bundle.
    fn lineage(&self, _name: &Self::Name) {}
}

/// Writes the records of one destination and one window.
pub trait DestinationWriter: Send + 'static {
    /// The record that [`write`](Self::write) takes.
    type Record;
    /// What a close emits, such as a file result or a stream name.
    type Output: DefaultCoder;

    /// Writes `record`, or adds a failure row for it to `failures`.
    fn write(&mut self, record: Self::Record, failures: &mut Vec<Row>) -> crate::Result;

    /// The bytes that the writer holds and has not sent.
    fn buffered_bytes(&self) -> usize {
        0
    }

    /// Sends the buffered records, ends the writer and gives its output, if it has one.
    fn close(self, failures: &mut Vec<Row>) -> crate::Result<Option<Self::Output>>;
}
