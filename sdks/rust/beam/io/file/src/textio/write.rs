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

//! Sink transform for writing text files.

use beam::coders::DefaultCoder;
use beam::destinations::{Direct, Keyed, RoutingMode};
use beam::transforms::display_data::DisplayDataBuilder;
use beam::transforms::{PTransform, expand_as};
use beam::values::PCollection;

use crate::compression::Compression;
use crate::sink::{FormatSink, TextFormat};
use crate::write_files::WriteFiles;

/// Writes each element of a `PCollection<String>` as one line of text.
///
/// Built on [`WriteFiles`]; outputs the written file paths. By default the runner chooses
/// the shard count, and the shard goes before the extension: `"/out/words.txt"` produces
/// `/out/words-00000-of-00003.txt`.
#[derive(Debug)]
pub struct Write<M: RoutingMode = Direct> {
    inner: WriteFiles<String, M>,
}

impl<M: RoutingMode> Clone for Write<M>
where
    WriteFiles<String, M>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl Write<Direct> {
    /// Writes files named after `prefix`, e.g. `/out/words.txt` or `gs://b/out/part`.
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            inner: WriteFiles::new(prefix, FormatSink::new(TextFormat)),
        }
    }

    /// Takes a key from each line with `route`. `resolve` gives the output prefix for a
    /// key and the prefix of the write.
    pub fn with_destination<K, F, R>(mut self, route: F, resolve: R) -> Self
    where
        K: DefaultCoder,
        F: Fn(&String) -> K + Send + Sync + 'static,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        self.inner = self.inner.with_destination(route, resolve);
        self
    }

    /// Writes `(K, String)` pairs. `resolve` gives the output prefix for a key and the
    /// prefix of the write.
    pub fn with_routed_input<K, R>(self, resolve: R) -> Write<Keyed<K>>
    where
        K: DefaultCoder,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        Write {
            inner: self.inner.with_routed_input(resolve),
        }
    }
}

impl<M: RoutingMode> Write<M> {
    crate::forward_write_files_options!(inner);

    /// Compresses each output file with `compression` and appends its extension.
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.inner = self.inner.with_compression(compression);
        self
    }
}

impl PTransform<PCollection<String>> for Write<Direct> {
    type Output = PCollection<String>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.inner.populate_display_data(builder);
    }

    fn expand(self, input: &PCollection<String>) -> PCollection<String> {
        expand_as(input, self.inner)
    }
}

impl<K: DefaultCoder> PTransform<PCollection<(K, String)>> for Write<Keyed<K>> {
    type Output = PCollection<String>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        self.inner.populate_display_data(builder);
    }

    fn expand(self, input: &PCollection<(K, String)>) -> PCollection<String> {
        expand_as(input, self.inner)
    }
}
