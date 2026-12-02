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

//! Shared `#[doc(hidden)]` macro defining row-based file read transforms (`Read`, `ReadFiles`,
//! `ReadRows`, `ReadRowFiles`) for columnar connectors such as Avro and Parquet.

/// Defines `Read<T>`, `ReadFiles<T>`, `ReadRows`, and `ReadRowFiles` backed by an Arrow
/// `RowCodec` record reader (`AvroRecordReader`, `ParquetRecordReader`).
#[doc(hidden)]
#[macro_export]
macro_rules! define_row_file_reads {
    (
        arrow = $arrow:ident,
        reader = $Reader:ident,
        default_batch_size = $default_batch_size:expr,
        split_size_doc = $split_size_doc:literal,
        batch_size_doc = $batch_size_doc:literal,
        rows_batch_size_doc = $rows_batch_size_doc:literal,
        read_docs = [$(#[$read_doc:meta])*],
        read_files_docs = [$(#[$read_files_doc:meta])*],
        read_files_new_doc = $read_files_new_doc:literal,
        read_rows_docs = [$(#[$read_rows_doc:meta])*],
        read_rows_new_doc = $read_rows_new_doc:literal,
        read_row_files_docs = [$(#[$read_row_files_doc:meta])*],
        read_row_files_new_doc = $read_row_files_new_doc:literal,
    ) => {
        /// Settings shared by every read transform.
        struct ReadConfig<T> {
            split_size: u64,
            batch_size: usize,
            codec: ::std::sync::Arc<dyn $arrow::RowCodec<T>>,
        }

        impl<T> Clone for ReadConfig<T> {
            fn clone(&self) -> Self {
                Self {
                    split_size: self.split_size,
                    batch_size: self.batch_size,
                    codec: ::std::sync::Arc::clone(&self.codec),
                }
            }
        }

        impl<T: 'static> ReadConfig<T> {
            fn new(codec: ::std::sync::Arc<dyn $arrow::RowCodec<T>>) -> Self {
                Self {
                    split_size: $crate::DEFAULT_SPLIT_SIZE,
                    batch_size: $default_batch_size,
                    codec,
                }
            }

            fn reader(&self) -> $Reader<T> {
                $Reader::new(::std::sync::Arc::clone(&self.codec), self.batch_size)
            }
        }

        $(#[$read_doc])*
        pub struct Read<T> {
            pattern: String,
            config: ReadConfig<T>,
        }

        impl<T> Clone for Read<T> {
            fn clone(&self) -> Self {
                Self {
                    pattern: self.pattern.clone(),
                    config: self.config.clone(),
                }
            }
        }

        impl<T: $crate::__beam::schema::BeamRow + $crate::__beam::coders::DefaultCoder> Read<T> {
            /// Reads every file that matches `pattern`, a path or glob on any registered
            /// filesystem.
            pub fn new(pattern: impl Into<String>) -> Self {
                Self::with_row_codec(
                    pattern,
                    ::std::sync::Arc::new($arrow::BeamRowCodec::<T>::new()),
                )
            }
        }

        impl<T: $crate::__beam::coders::DefaultCoder> Read<T> {
            /// Reads with a custom element codec.
            fn with_row_codec(
                pattern: impl Into<String>,
                codec: ::std::sync::Arc<dyn $arrow::RowCodec<T>>,
            ) -> Self {
                Self {
                    pattern: pattern.into(),
                    config: ReadConfig::new(codec),
                }
            }

            #[doc = $split_size_doc]
            pub fn with_split_size(mut self, split_size: u64) -> Self {
                self.config.split_size = split_size;
                self
            }

            #[doc = $batch_size_doc]
            pub fn with_batch_size(mut self, batch_size: usize) -> Self {
                self.config.batch_size = batch_size.max(1);
                self
            }
        }

        impl<T: $crate::__beam::coders::DefaultCoder>
            $crate::__beam::transforms::PTransform<$crate::__beam::values::PBegin> for Read<T>
        {
            type Output = $crate::__beam::values::PCollection<T>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                $crate::FileBasedSource::new(self.pattern.clone(), self.config.reader())
                    .with_split_size(self.config.split_size)
                    .populate_display_data(builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PBegin,
            ) -> $crate::__beam::values::PCollection<T> {
                let reader = self.config.reader();
                $crate::__beam::transforms::expand_as(
                    input,
                    $crate::FileBasedSource::new(self.pattern, reader)
                        .with_split_size(self.config.split_size),
                )
            }
        }

        $(#[$read_files_doc])*
        pub struct ReadFiles<T> {
            config: ReadConfig<T>,
        }

        impl<T> Clone for ReadFiles<T> {
            fn clone(&self) -> Self {
                Self {
                    config: self.config.clone(),
                }
            }
        }

        impl<T: $crate::__beam::schema::BeamRow + $crate::__beam::coders::DefaultCoder> Default
            for ReadFiles<T>
        {
            fn default() -> Self {
                Self::new()
            }
        }

        impl<T: $crate::__beam::schema::BeamRow + $crate::__beam::coders::DefaultCoder>
            ReadFiles<T>
        {
            #[doc = $read_files_new_doc]
            pub fn new() -> Self {
                Self::with_row_codec(::std::sync::Arc::new($arrow::BeamRowCodec::<T>::new()))
            }
        }

        impl<T: $crate::__beam::coders::DefaultCoder> ReadFiles<T> {
            /// Reads with a custom element codec.
            fn with_row_codec(codec: ::std::sync::Arc<dyn $arrow::RowCodec<T>>) -> Self {
                Self {
                    config: ReadConfig::new(codec),
                }
            }

            #[doc = $split_size_doc]
            pub fn with_split_size(mut self, split_size: u64) -> Self {
                self.config.split_size = split_size;
                self
            }

            #[doc = $batch_size_doc]
            pub fn with_batch_size(mut self, batch_size: usize) -> Self {
                self.config.batch_size = batch_size.max(1);
                self
            }
        }

        impl<T: $crate::__beam::coders::DefaultCoder>
            $crate::__beam::transforms::PTransform<$crate::__beam::values::PCollection<String>>
            for ReadFiles<T>
        {
            type Output = $crate::__beam::values::PCollection<T>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                $crate::ReadAllViaFileBasedSource::new(self.config.reader())
                    .with_split_size(self.config.split_size)
                    .populate_display_data(builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PCollection<String>,
            ) -> $crate::__beam::values::PCollection<T> {
                $crate::__beam::transforms::expand_as(
                    input,
                    $crate::ReadAllViaFileBasedSource::new(self.config.reader())
                        .with_split_size(self.config.split_size),
                )
            }
        }

        $(#[$read_rows_doc])*
        #[derive(Clone)]
        pub struct ReadRows {
            schema: ::std::sync::Arc<$crate::__beam::schema::Schema>,
            inner: Read<$crate::__beam::schema::RowElement>,
        }

        impl ReadRows {
            #[doc = $read_rows_new_doc]
            pub fn new(
                pattern: impl Into<String>,
                schema: impl Into<::std::sync::Arc<$crate::__beam::schema::Schema>>,
            ) -> Self {
                let schema = schema.into();
                let codec = ::std::sync::Arc::new($arrow::SchemaRowCodec::new(
                    ::std::sync::Arc::clone(&schema),
                ));
                Self {
                    schema,
                    inner: Read::with_row_codec(pattern, codec),
                }
            }

            /// Gives each row as its row coder bytes, with no [`Row`](beam::schema::Row) between.
            /// Use it when the rows go to another SDK or cross a fusion break. A fused Rust step
            /// decodes each row again.
            pub fn with_encoded_rows(mut self) -> Self {
                self.inner.config.codec = ::std::sync::Arc::new(
                    $arrow::SchemaRowCodec::new(::std::sync::Arc::clone(&self.schema))
                        .with_output($arrow::RowOutput::Encoded),
                );
                self
            }

            #[doc = $split_size_doc]
            pub fn with_split_size(mut self, split_size: u64) -> Self {
                self.inner = self.inner.with_split_size(split_size);
                self
            }

            #[doc = $rows_batch_size_doc]
            pub fn with_batch_size(mut self, batch_size: usize) -> Self {
                self.inner = self.inner.with_batch_size(batch_size);
                self
            }
        }

        impl $crate::__beam::transforms::PTransform<$crate::__beam::values::PBegin> for ReadRows {
            type Output = $crate::__beam::values::PCollection<$crate::__beam::schema::Row>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                self.inner.populate_display_data(builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PBegin,
            ) -> $crate::__beam::values::PCollection<$crate::__beam::schema::Row> {
                $crate::__beam::transforms::expand_as(input, self.inner)
                    .as_rows()
                    .with_row_schema(&self.schema)
            }
        }

        $(#[$read_row_files_doc])*
        #[derive(Clone)]
        pub struct ReadRowFiles {
            schema: ::std::sync::Arc<$crate::__beam::schema::Schema>,
            inner: ReadFiles<$crate::__beam::schema::RowElement>,
        }

        impl ReadRowFiles {
            #[doc = $read_row_files_new_doc]
            pub fn new(
                schema: impl Into<::std::sync::Arc<$crate::__beam::schema::Schema>>,
            ) -> Self {
                let schema = schema.into();
                let codec = ::std::sync::Arc::new($arrow::SchemaRowCodec::new(
                    ::std::sync::Arc::clone(&schema),
                ));
                Self {
                    schema,
                    inner: ReadFiles::with_row_codec(codec),
                }
            }

            /// Gives each row as its row coder bytes, with no [`Row`](beam::schema::Row) between.
            /// Use it when the rows go to another SDK or cross a fusion break. A fused Rust step
            /// decodes each row again.
            pub fn with_encoded_rows(mut self) -> Self {
                self.inner.config.codec = ::std::sync::Arc::new(
                    $arrow::SchemaRowCodec::new(::std::sync::Arc::clone(&self.schema))
                        .with_output($arrow::RowOutput::Encoded),
                );
                self
            }

            #[doc = $split_size_doc]
            pub fn with_split_size(mut self, split_size: u64) -> Self {
                self.inner = self.inner.with_split_size(split_size);
                self
            }

            #[doc = $rows_batch_size_doc]
            pub fn with_batch_size(mut self, batch_size: usize) -> Self {
                self.inner = self.inner.with_batch_size(batch_size);
                self
            }
        }

        impl $crate::__beam::transforms::PTransform<$crate::__beam::values::PCollection<String>>
            for ReadRowFiles
        {
            type Output = $crate::__beam::values::PCollection<$crate::__beam::schema::Row>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                self.inner.populate_display_data(builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PCollection<String>,
            ) -> $crate::__beam::values::PCollection<$crate::__beam::schema::Row> {
                $crate::__beam::transforms::expand_as(input, self.inner)
                    .as_rows()
                    .with_row_schema(&self.schema)
            }
        }
    };
}
