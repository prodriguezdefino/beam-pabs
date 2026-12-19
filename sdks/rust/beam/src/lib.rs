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

//! Apache Beam Rust SDK
//!
//! A native Rust SDK for writing portable [Apache Beam](https://beam.apache.org/) pipelines.
//!
//! # Getting Started
//!
//! One dependency is enough. The library name is `beam`, so you do not need to rename it.
//! Select the runner and connectors as features, and enable `mimalloc` in pipeline binaries:
//!
//! ```toml
//! [dependencies]
//! apache-beam = { version = "0.1", features = ["prism", "mimalloc"] }
//! ```
//!
//! Writing a pipeline using `beam::prelude::*`:
//!
//! ```rust
//! use beam::prelude::*;
//!
//! let p = Pipeline::new();
//!
//! p.apply("TextIO.Read", textio::Read::new("input.txt"))
//!     .flat_map("ExtractWords", |line: String| {
//!         line.split_whitespace().map(String::from).collect::<Vec<_>>()
//!     })
//!     .count_per_element("CountWords")
//!     .map("FormatCounts", |(word, count)| format!("{word}: {count}"))
//!     .apply("TextIO.Write", textio::Write::new("counts.txt"));
//! ```
//!
//! # Link-time registration
//!
//! Filesystems (`gs://`) and runners register through [`inventory`], which sees only
//! the crates that the linker keeps. Rust drops an rlib that nothing refers to, so this
//! crate holds a `use ... as _` for each optional dependency. Then you do not have to
//! name `beam-io-gcp` or `beam-harness` only to keep them linked.
//!
//! [`inventory`]: https://docs.rs/inventory

pub use beam_core::*;
pub use beam_model as model;

#[cfg(feature = "fluent")]
pub use beam_fluent as fluent;

#[cfg(feature = "external")]
pub use beam_external as external;

/// Logging setup for pipeline binaries.
#[cfg(feature = "harness")]
pub mod logging {
    pub use beam_harness::logging::init_logging;
}

#[cfg(feature = "expansion")]
pub use beam_expansion as expansion;

#[cfg(feature = "testing")]
pub use beam_testing as testing;

#[cfg(feature = "ml")]
pub use beam_ml as ml;

pub mod io {
    #[cfg(feature = "io-file")]
    pub use beam_io_file as file;

    /// Beam schema and `Row` bridge to Apache Arrow.
    #[cfg(feature = "arrow")]
    pub use beam_io_arrow as arrow;
    #[cfg(any(
        feature = "gcp-gcs",
        feature = "gcp-bigquery",
        feature = "gcp-bigtable",
        feature = "gcp-pubsub"
    ))]
    pub use beam_io_gcp as gcp;
    /// The native Iceberg read and write: `beam::io::iceberg::{Read, ReadRows, Write, WriteRows}`.
    #[cfg(feature = "iceberg")]
    pub use beam_io_iceberg as iceberg;
    /// Managed I/O: `beam::io::managed::ManagedRead::new(managed::ICEBERG)`.
    #[cfg(feature = "managed")]
    pub use beam_io_managed as managed;

    /// Avro I/O. The transforms are in `beam::io::avro::avroio`.
    #[cfg(feature = "avro")]
    pub use beam_io_avro as avro;
    /// Parquet I/O. The transforms are in `beam::io::parquet::parquetio`.
    #[cfg(feature = "parquet")]
    pub use beam_io_parquet as parquet;

    /// Beam schema and `Row` bridge to JSON: `beam::io::json::JsonReader` and `write_json`.
    #[cfg(feature = "json")]
    pub use beam_io_json as json;
    /// Kafka I/O: `beam::io::kafka`.
    #[cfg(feature = "kafka")]
    pub use beam_io_kafka as kafka;
    /// Beam schema and `Row` bridge to Protocol Buffers: `beam::io::proto::ProtoSchema`.
    #[cfg(feature = "proto")]
    pub use beam_io_proto as proto;
    /// TFRecord I/O. The transforms are in `beam::io::tfrecord::tfrecordio`.
    #[cfg(feature = "tfrecord")]
    pub use beam_io_tfrecord as tfrecord;
}

pub mod runners {
    pub use beam_core::runners::*;

    #[cfg(feature = "dataflow")]
    pub use beam_runner_dataflow as dataflow;

    #[cfg(feature = "portable")]
    pub use beam_runner_portable as portable;

    #[cfg(feature = "prism")]
    pub use beam_runner_prism as prism;
}

/// Process-wide `mimalloc` allocator for binaries that enable the `mimalloc` feature.
///
/// This feature is opt-in. Enable `mimalloc` in pipeline binaries for multi-threaded
/// allocation throughput. Leave it off in libraries so downstream binaries can choose
/// their own global allocator.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Force-links optional dependencies so their [`inventory`] registrations stay.
///
/// Downstream crates often import only `beam::prelude::*` and omit direct references
/// to `beam::io::*`. This module forces the linker to retain the registration symbols
/// from enabled feature crates.
mod link {
    #[cfg(feature = "io-file")]
    pub(crate) use beam_io_file as _;

    #[cfg(any(
        feature = "gcp-gcs",
        feature = "gcp-bigquery",
        feature = "gcp-bigtable",
        feature = "gcp-pubsub"
    ))]
    pub(crate) use beam_io_gcp as _;

    #[cfg(feature = "harness")]
    pub(crate) use beam_harness as _;

    #[cfg(feature = "dataflow")]
    pub(crate) use beam_runner_dataflow as _;

    #[cfg(feature = "portable")]
    pub(crate) use beam_runner_portable as _;

    #[cfg(feature = "prism")]
    pub(crate) use beam_runner_prism as _;

    #[cfg(feature = "expansion")]
    pub(crate) use beam_expansion as _;
    #[cfg(feature = "ml")]
    pub(crate) use beam_ml as _;
}

/// All that an ordinary pipeline needs, in both styles.
///
/// Holds the core prelude (`apply` style: `pcoll.apply(.., Map::new())`), the fluent
/// extension traits (method style: `pcoll.map(..)`), [`textio`](beam_io_file::textio),
/// [`run`](beam_core::runners::run) and [`submit`](beam_core::runners::submit).
pub mod prelude {
    pub use beam_core::prelude::*;

    #[cfg(feature = "fluent")]
    pub use beam_fluent::prelude::*;

    #[cfg(feature = "io-file")]
    pub use beam_io_file::textio;

    pub use beam_core::runners::{run, submit};
}
