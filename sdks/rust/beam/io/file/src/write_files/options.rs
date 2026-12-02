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

//! The options of a file write and the macro that forwards their setters.

use std::sync::Arc;

use beam::transforms::display_data::DisplayDataBuilder;

use super::DEFAULT_SHARD_TEMPLATE;
use crate::compression::Compression;
use crate::filename_policy::{DefaultFilenamePolicy, FilenamePolicy};

/// Options for the inner [`WriteFiles`](super::WriteFiles) transform.
#[doc(hidden)]
#[derive(Clone)]
pub struct WriteFilesOptions {
    pub suffix: String,
    pub compression: Compression,
    pub num_shards: u32,
    pub shard_template: String,
    pub max_records_per_file: Option<u64>,
    pub max_bytes_per_file: Option<u64>,
    pub windowed_writes: bool,
    pub policy: Arc<dyn FilenamePolicy>,
    pub temp_directory: Option<String>,
}

impl WriteFilesOptions {
    /// Builds options with `suffix` as the default file extension.
    pub fn with_default_suffix(suffix: &str) -> Self {
        Self {
            suffix: suffix.to_string(),
            compression: Compression::Uncompressed,
            num_shards: 0,
            shard_template: DEFAULT_SHARD_TEMPLATE.to_string(),
            max_records_per_file: None,
            max_bytes_per_file: None,
            windowed_writes: false,
            policy: Arc::new(DefaultFilenamePolicy),
            temp_directory: None,
        }
    }

    pub fn with_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.suffix = suffix.into();
        self
    }

    pub fn with_num_shards(mut self, num_shards: u32) -> Self {
        self.num_shards = num_shards;
        self
    }

    pub fn with_shard_template(mut self, template: impl Into<String>) -> Self {
        self.shard_template = template.into();
        self
    }

    pub fn without_sharding(mut self) -> Self {
        self.num_shards = 1;
        self.shard_template = String::new();
        self
    }

    pub fn with_max_records_per_file(mut self, max: u64) -> Self {
        self.max_records_per_file = Some(max);
        self
    }

    pub fn with_max_bytes_per_file(mut self, max: u64) -> Self {
        self.max_bytes_per_file = Some(max);
        self
    }

    pub fn with_windowed_writes(mut self) -> Self {
        self.windowed_writes = true;
        self
    }

    pub fn with_filename_policy<P: FilenamePolicy>(mut self, policy: P) -> Self {
        self.policy = Arc::new(policy);
        self
    }

    pub fn with_temp_directory(mut self, dir: impl Into<String>) -> Self {
        self.temp_directory = Some(dir.into());
        self
    }

    /// Adds standard file-write display data items for `prefix` to `builder`.
    pub fn populate_display_data(&self, prefix: &str, builder: &mut DisplayDataBuilder) {
        builder.add_text("filenamePrefix", prefix);
        if !self.suffix.is_empty() {
            builder.add_text("fileSuffix", &self.suffix);
        }
        builder.add_text("stream_compression", self.compression.to_string());
        builder.add_integer("numShards", i64::from(self.num_shards));
        if !self.shard_template.is_empty() {
            builder.add_text("shardNameTemplate", &self.shard_template);
        }
        if let Some(max) = self.max_records_per_file {
            builder.add_integer("maxRecordsPerFile", saturating_i64(max));
        }
        if let Some(max) = self.max_bytes_per_file {
            builder.add_integer("maxBytesPerFile", saturating_i64(max));
        }
        if self.windowed_writes {
            builder.add_text("windowedWrites", "true");
        }
    }
}

fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// Generates the nine [`WriteFilesOptions`] builder setters forwarding to `self.$field`.
#[doc(hidden)]
#[macro_export]
macro_rules! forward_write_files_options {
    ($field:ident) => {
        /// Sets the file name suffix appended after the shard template.
        pub fn with_suffix(mut self, suffix: impl Into<String>) -> Self {
            self.$field = self.$field.with_suffix(suffix);
            self
        }

        /// Writes `num_shards` files per window and pane (`0` lets the runner choose).
        pub fn with_num_shards(mut self, num_shards: u32) -> Self {
            self.$field = self.$field.with_num_shards(num_shards);
            self
        }

        /// Overrides the shard template (default `-SSSSS-of-NNNNN`).
        pub fn with_shard_template(mut self, template: impl Into<String>) -> Self {
            self.$field = self.$field.with_shard_template(template);
            self
        }

        /// Writes one unsharded file named `prefix` + suffix.
        pub fn without_sharding(mut self) -> Self {
            self.$field = self.$field.without_sharding();
            self
        }

        /// Starts a new file once the current file holds `max` records.
        pub fn with_max_records_per_file(mut self, max: u64) -> Self {
            self.$field = self.$field.with_max_records_per_file(max);
            self
        }

        /// Starts a new file once the current file reaches about `max` bytes.
        pub fn with_max_bytes_per_file(mut self, max: u64) -> Self {
            self.$field = self.$field.with_max_bytes_per_file(max);
            self
        }

        /// Writes separate files per window and pane. Required for unbounded input.
        pub fn with_windowed_writes(mut self) -> Self {
            self.$field = self.$field.with_windowed_writes();
            self
        }

        /// Names output files with `policy` instead of the shard template.
        pub fn with_filename_policy<P: $crate::FilenamePolicy>(mut self, policy: P) -> Self {
            self.$field = self.$field.with_filename_policy(policy);
            self
        }

        /// Places temporary files under `dir` on the output filesystem.
        pub fn with_temp_directory(mut self, dir: impl Into<String>) -> Self {
            self.$field = self.$field.with_temp_directory(dir);
            self
        }
    };
}

/// Defines a format-specific `Write<M>` transform wrapping [`WriteFiles`](crate::WriteFiles)
/// with a [`FormatSink`](crate::FormatSink).
#[doc(hidden)]
#[macro_export]
macro_rules! define_format_write {
    (
        elem = $elem:ty,
        format = $format:expr,
        write_docs = [$(#[$write_doc:meta])*],
        new_doc = $new_doc:literal,
        dest_doc = $dest_doc:literal,
        routed_doc = $routed_doc:literal,
        compression_doc = $compression_doc:literal,
    ) => {
        $(#[$write_doc])*
        #[derive(Debug)]
        pub struct Write<
            M: $crate::__beam::destinations::RoutingMode = $crate::__beam::destinations::Direct,
        > {
            inner: $crate::WriteFiles<$elem, M>,
        }

        impl<M: $crate::__beam::destinations::RoutingMode> Clone for Write<M>
        where
            $crate::WriteFiles<$elem, M>: Clone,
        {
            fn clone(&self) -> Self {
                Self {
                    inner: self.inner.clone(),
                }
            }
        }

        impl Write<$crate::__beam::destinations::Direct> {
            #[doc = $new_doc]
            pub fn new(prefix: impl Into<String>) -> Self {
                Self {
                    inner: $crate::WriteFiles::new(prefix, $crate::FormatSink::new($format)),
                }
            }

            #[doc = $dest_doc]
            pub fn with_destination<K, F, R>(mut self, route: F, resolve: R) -> Self
            where
                K: $crate::__beam::coders::DefaultCoder,
                F: Fn(&$elem) -> K + Send + Sync + 'static,
                R: Fn(&K, &str) -> $crate::__beam::Result<String> + Send + Sync + 'static,
            {
                self.inner = self.inner.with_destination(route, resolve);
                self
            }

            #[doc = $routed_doc]
            pub fn with_routed_input<K, R>(
                self,
                resolve: R,
            ) -> Write<$crate::__beam::destinations::Keyed<K>>
            where
                K: $crate::__beam::coders::DefaultCoder,
                R: Fn(&K, &str) -> $crate::__beam::Result<String> + Send + Sync + 'static,
            {
                Write {
                    inner: self.inner.with_routed_input(resolve),
                }
            }
        }

        impl<M: $crate::__beam::destinations::RoutingMode> Write<M> {
            $crate::forward_write_files_options!(inner);

            #[doc = $compression_doc]
            pub fn with_compression(mut self, compression: $crate::Compression) -> Self {
                self.inner = self.inner.with_compression(compression);
                self
            }
        }

        impl $crate::__beam::transforms::PTransform<$crate::__beam::values::PCollection<$elem>>
            for Write<$crate::__beam::destinations::Direct>
        {
            type Output = $crate::__beam::values::PCollection<String>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                self.inner.populate_display_data(builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PCollection<$elem>,
            ) -> $crate::__beam::values::PCollection<String> {
                $crate::__beam::transforms::expand_as(input, self.inner)
            }
        }

        impl<K: $crate::__beam::coders::DefaultCoder>
            $crate::__beam::transforms::PTransform<$crate::__beam::values::PCollection<(K, $elem)>>
            for Write<$crate::__beam::destinations::Keyed<K>>
        {
            type Output = $crate::__beam::values::PCollection<String>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                self.inner.populate_display_data(builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PCollection<(K, $elem)>,
            ) -> $crate::__beam::values::PCollection<String> {
                $crate::__beam::transforms::expand_as(input, self.inner)
            }
        }
    };
}

impl Default for WriteFilesOptions {
    fn default() -> Self {
        Self::with_default_suffix("")
    }
}

impl std::fmt::Debug for WriteFilesOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteFilesOptions")
            .field("suffix", &self.suffix)
            .field("compression", &self.compression)
            .field("num_shards", &self.num_shards)
            .field("shard_template", &self.shard_template)
            .field("max_records_per_file", &self.max_records_per_file)
            .field("max_bytes_per_file", &self.max_bytes_per_file)
            .field("windowed_writes", &self.windowed_writes)
            .field("policy", &"<FilenamePolicy>")
            .field("temp_directory", &self.temp_directory)
            .finish()
    }
}
