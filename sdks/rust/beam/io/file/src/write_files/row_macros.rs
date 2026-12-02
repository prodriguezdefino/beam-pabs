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

//! Shared `#[doc(hidden)]` macro defining row-based file write transforms (`Write`, `WriteRows`)
//! for columnar connectors such as Avro and Parquet.

/// Defines `Write<T, M>` and `WriteRows<M>` backed by a row-codec [`FileSink`](crate::FileSink)
/// (`AvroSink`, `ParquetSink`) and [`WriteFiles`](crate::WriteFiles).
#[doc(hidden)]
#[macro_export]
macro_rules! define_row_file_writes {
    (
        arrow = $arrow:ident,
        sink = $Sink:ident,
        options = $Options:ty,
        default_suffix = $default_suffix:literal,
        write_docs = [$(#[$write_doc:meta])*],
        write_rows_docs = [$(#[$write_rows_doc:meta])*],
    ) => {
        $(#[$write_doc])*
        pub struct Write<
            T: 'static,
            M: $crate::__beam::destinations::RoutingMode = $crate::__beam::destinations::Direct,
        > {
            prefix: String,
            options: $Options,
            file_options: $crate::WriteFilesOptions,
            routing: $crate::FileRouting<T, M>,
        }

        impl<T: 'static, M: $crate::__beam::destinations::RoutingMode> Clone for Write<T, M>
        where
            $crate::FileRouting<T, M>: Clone,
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

        impl<T: 'static, M: $crate::__beam::destinations::RoutingMode> ::std::fmt::Debug
            for Write<T, M>
        {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                f.debug_struct("Write")
                    .field("prefix", &self.prefix)
                    .field("options", &self.options)
                    .field("file_options", &self.file_options)
                    .finish()
            }
        }

        impl<T: $crate::__beam::schema::BeamRow + $crate::__beam::coders::DefaultCoder>
            Write<T, $crate::__beam::destinations::Direct>
        {
            /// Writes files that start with `prefix`.
            pub fn new(prefix: impl Into<String>) -> Self {
                Self::create(prefix.into())
            }
        }

        impl<
            T: $crate::__beam::schema::BeamRow + $crate::__beam::coders::DefaultCoder,
            M: $crate::__beam::destinations::RoutingMode,
        > Write<T, M>
        {
            /// The sink every file is written with.
            #[doc(hidden)]
            pub fn sink(&self) -> $Sink<T> {
                self.sink_with(::std::sync::Arc::new($arrow::BeamRowCodec::<T>::new()))
            }

            /// The [`WriteFiles`](beam_io_file::WriteFiles) transform this expands to.
            #[doc(hidden)]
            pub fn write_files(&self) -> $crate::WriteFiles<T, M>
            where
                $crate::FileRouting<T, M>: Clone,
            {
                self.write_files_with(::std::sync::Arc::new($arrow::BeamRowCodec::<T>::new()))
            }
        }

        impl<T: $crate::__beam::coders::DefaultCoder>
            Write<T, $crate::__beam::destinations::Direct>
        {
            fn create(prefix: String) -> Self {
                Self {
                    prefix,
                    options: <$Options>::default(),
                    file_options: $crate::WriteFilesOptions::with_default_suffix($default_suffix),
                    routing: $crate::FileRouting::default(),
                }
            }

            /// Takes a key from each element with `route`. `resolve` gives the output prefix for
            /// a key and the prefix of the write.
            pub fn with_destination<K, F, R>(mut self, route: F, resolve: R) -> Self
            where
                K: $crate::__beam::coders::DefaultCoder,
                F: Fn(&T) -> K + Send + Sync + 'static,
                R: Fn(&K, &str) -> $crate::__beam::Result<String> + Send + Sync + 'static,
            {
                self.routing = self.routing.with_destination(&self.prefix, route, resolve);
                self
            }

            /// Writes `(K, T)` pairs. `resolve` gives the output prefix for a key and the prefix
            /// of the write.
            pub fn with_routed_input<K, R>(
                self,
                resolve: R,
            ) -> Write<T, $crate::__beam::destinations::Keyed<K>>
            where
                K: $crate::__beam::coders::DefaultCoder,
                R: Fn(&K, &str) -> $crate::__beam::Result<String> + Send + Sync + 'static,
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

        impl<
            T: $crate::__beam::coders::DefaultCoder,
            M: $crate::__beam::destinations::RoutingMode,
        > Write<T, M>
        {
            $crate::forward_write_files_options!(file_options);

            fn sink_with(&self, codec: ::std::sync::Arc<dyn $arrow::RowCodec<T>>) -> $Sink<T> {
                $Sink::with_options(codec, self.options.clone())
            }

            fn write_files_with(
                &self,
                codec: ::std::sync::Arc<dyn $arrow::RowCodec<T>>,
            ) -> $crate::WriteFiles<T, M>
            where
                $crate::FileRouting<T, M>: Clone,
            {
                $crate::WriteFiles::routed(
                    self.prefix.clone(),
                    self.sink_with(codec),
                    self.routing.clone(),
                )
                .with_options(self.file_options.clone())
            }
        }

        impl<T: $crate::__beam::schema::BeamRow + $crate::__beam::coders::DefaultCoder>
            $crate::__beam::transforms::PTransform<$crate::__beam::values::PCollection<T>>
            for Write<T, $crate::__beam::destinations::Direct>
        {
            type Output = $crate::__beam::values::PCollection<String>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                self.file_options
                    .populate_display_data(&self.prefix, builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PCollection<T>,
            ) -> $crate::__beam::values::PCollection<String> {
                $crate::__beam::transforms::expand_as(input, self.write_files())
            }
        }

        impl<
            T: $crate::__beam::schema::BeamRow + $crate::__beam::coders::DefaultCoder,
            K: $crate::__beam::coders::DefaultCoder,
        >
            $crate::__beam::transforms::PTransform<$crate::__beam::values::PCollection<(K, T)>>
            for Write<T, $crate::__beam::destinations::Keyed<K>>
        {
            type Output = $crate::__beam::values::PCollection<String>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                self.file_options
                    .populate_display_data(&self.prefix, builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PCollection<(K, T)>,
            ) -> $crate::__beam::values::PCollection<String> {
                $crate::__beam::transforms::expand_as(input, self.write_files())
            }
        }

        $(#[$write_rows_doc])*
        pub struct WriteRows<
            M: $crate::__beam::destinations::RoutingMode = $crate::__beam::destinations::Direct,
        > {
            prefix: String,
            options: $Options,
            file_options: $crate::WriteFilesOptions,
            routing: $crate::FileRouting<$crate::__beam::schema::Row, M>,
        }

        impl<M: $crate::__beam::destinations::RoutingMode> Clone for WriteRows<M>
        where
            $crate::FileRouting<$crate::__beam::schema::Row, M>: Clone,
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

        impl<M: $crate::__beam::destinations::RoutingMode> ::std::fmt::Debug for WriteRows<M> {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                f.debug_struct("WriteRows")
                    .field("prefix", &self.prefix)
                    .field("options", &self.options)
                    .field("file_options", &self.file_options)
                    .finish()
            }
        }

        impl WriteRows<$crate::__beam::destinations::Direct> {
            /// Writes files that start with `prefix`.
            pub fn new(prefix: impl Into<String>) -> Self {
                Self {
                    prefix: prefix.into(),
                    options: <$Options>::default(),
                    file_options: $crate::WriteFilesOptions::with_default_suffix($default_suffix),
                    routing: $crate::FileRouting::default(),
                }
            }

            /// Takes a key from each row with `route`. `resolve` gives the output prefix for a
            /// key and the prefix of the write.
            pub fn with_destination<K, F, R>(mut self, route: F, resolve: R) -> Self
            where
                K: $crate::__beam::coders::DefaultCoder,
                F: Fn(&$crate::__beam::schema::Row) -> K + Send + Sync + 'static,
                R: Fn(&K, &str) -> $crate::__beam::Result<String> + Send + Sync + 'static,
            {
                self.routing = self.routing.with_destination(&self.prefix, route, resolve);
                self
            }

            /// Writes `(K, Row)` pairs. `resolve` gives the output prefix for a key and the
            /// prefix of the write.
            pub fn with_routed_input<K, R>(
                self,
                resolve: R,
            ) -> WriteRows<$crate::__beam::destinations::Keyed<K>>
            where
                K: $crate::__beam::coders::DefaultCoder,
                R: Fn(&K, &str) -> $crate::__beam::Result<String> + Send + Sync + 'static,
            {
                let routing = self.routing.with_routed_input(&self.prefix, resolve);
                WriteRows {
                    prefix: self.prefix,
                    options: self.options,
                    file_options: self.file_options,
                    routing,
                }
            }

            /// Takes the output prefix of each row from `template`, with no
            /// [`Row`](beam::schema::Row) decode. A field value that is not a valid part of a path
            /// fails the bundle.
            pub fn with_destination_template(mut self, template: impl Into<String>) -> Self {
                self.routing = self.routing.with_destination_template(template);
                self
            }
        }

        impl<M: $crate::__beam::destinations::RoutingMode> WriteRows<M> {
            $crate::forward_write_files_options!(file_options);
        }

        /// An input without a row schema is a construction error: [`Pipeline::validate`] returns
        /// it, so the pipeline is not run.
        ///
        /// [`Pipeline::validate`]: beam::pipeline::Pipeline::validate
        impl $crate::__beam::transforms::PTransform<
            $crate::__beam::values::PCollection<$crate::__beam::schema::Row>,
        > for WriteRows<$crate::__beam::destinations::Direct>
        {
            type Output = $crate::__beam::values::PCollection<String>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                self.file_options
                    .populate_display_data(&self.prefix, builder);
                if let Some(template) = self.routing.destination_template() {
                    builder.add_text("destination_template", template);
                }
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PCollection<$crate::__beam::schema::Row>,
            ) -> $crate::__beam::values::PCollection<String> {
                let Self {
                    prefix,
                    options,
                    file_options,
                    routing,
                } = self;
                routing.expand(prefix, file_options, input, |schema| {
                    $Sink::with_options(
                        ::std::sync::Arc::new($arrow::SchemaRowCodec::new(schema)),
                        options,
                    )
                })
            }
        }

        impl<K: $crate::__beam::coders::DefaultCoder>
            $crate::__beam::transforms::PTransform<
                $crate::__beam::values::PCollection<(K, $crate::__beam::schema::Row)>,
            > for WriteRows<$crate::__beam::destinations::Keyed<K>>
        {
            type Output = $crate::__beam::values::PCollection<String>;

            fn populate_display_data(
                &self,
                builder: &mut $crate::__beam::transforms::display_data::DisplayDataBuilder,
            ) {
                self.file_options
                    .populate_display_data(&self.prefix, builder);
            }

            fn expand(
                self,
                input: &$crate::__beam::values::PCollection<(K, $crate::__beam::schema::Row)>,
            ) -> $crate::__beam::values::PCollection<String> {
                let Self {
                    prefix,
                    options,
                    file_options,
                    routing,
                } = self;
                routing.expand(prefix, file_options, input, |schema| {
                    $Sink::with_options(
                        ::std::sync::Arc::new($arrow::SchemaRowCodec::new(schema)),
                        options,
                    )
                })
            }
        }
    };
}
