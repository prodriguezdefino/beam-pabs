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

//! Managed I/O for the Apache Beam Rust SDK.
//!
//! Managed transforms are connectors that the runner can manage, for example upgrade on
//! Dataflow without pipeline changes. [`ManagedRead`] and [`ManagedWrite`] expand the
//! `beam:transform:managed:v1` SchemaTransform, which looks up the connector by identifier
//! and parses the configuration against its schema. Connectors and configuration keys are
//! listed on the [Managed I/O page](https://beam.apache.org/documentation/io/managed-io/).
//!
//! # Reading
//! ```no_run
//! use std::collections::BTreeMap;
//!
//! use beam::prelude::*;
//! use beam_io_managed::{self as managed, ManagedRead};
//!
//! # fn run() -> Result<(), beam_external::ExpansionError> {
//! let p = Pipeline::new();
//! let rows: PCollection<Row> = p.try_apply(
//!     "Managed Read(ICEBERG)",
//!     ManagedRead::new(managed::ICEBERG)
//!         .with_config_entry("table", "db.events")
//!         .with_config_entry("catalog_name", "local")
//!         .with_config_entry(
//!             "catalog_properties",
//!             BTreeMap::from([("type", "hadoop"), ("warehouse", "file:///tmp/warehouse")]),
//!         ),
//! )?;
//! # Ok(()) }
//! ```
//!
//! # Writing
//! Configuration can be any [`serde::Serialize`] value that serializes to a map, a raw
//! YAML string, or the location of a YAML file:
//! ```no_run
//! use beam::prelude::*;
//! use beam_io_managed::{self as managed, ManagedWrite};
//!
//! #[derive(serde::Serialize)]
//! struct BigQueryConfig {
//!     table: String,
//! }
//!
//! # fn run(rows: PCollection<Row>) -> Result<(), beam_external::ExpansionError> {
//! rows.try_apply("Managed Write(BIGQUERY)", ManagedWrite::new(managed::BIGQUERY).with_config(BigQueryConfig {
//!     table: "my-project.dataset.table".into(),
//! }))?;
//! # rows.try_apply("Managed Write(KAFKA)", ManagedWrite::new(managed::KAFKA).with_config_url("gs://bucket/kafka.yaml"))?;
//! # Ok(()) }
//! ```
//!
//! Inputs and outputs are `PCollection<Row>` with a schema.
//!
//! # Extra outputs and error handling
//! An Iceberg write also emits the [`SNAPSHOTS`] it committed, and connectors that accept
//! `error_handling` emit failed records. `with_all_outputs` returns all outputs as
//! [`beam::external::ExternalOutputs`](ExternalOutputs):
//! ```no_run
//! use beam::prelude::*;
//! use beam_io_managed::{self as managed, ManagedRead, ManagedWrite};
//!
//! # fn run(p: &Pipeline, rows: PCollection<Row>) -> Result<(), beam_external::ExpansionError> {
//! let written = rows.try_apply(
//!     "Managed Write(ICEBERG)",
//!     ManagedWrite::new(managed::ICEBERG)
//!         .with_config_entry("table", "db.events")
//!         .with_all_outputs(),
//! )?;
//! let snapshots = written.try_get(managed::SNAPSHOTS)?;
//!
//! let read = p.try_apply(
//!     "Managed Read(KAFKA)",
//!     ManagedRead::new(managed::KAFKA)
//!         .with_config_entry("topic", "events")
//!         .with_error_handling("errors")
//!         .with_all_outputs(),
//! )?;
//! let (records, errors) = (read.try_get(managed::OUTPUT)?, read.try_get("errors")?);
//! # Ok(()) }
//! ```
//! Output tags are declared up front (see [`known_outputs`]). Expansion fails if the
//! expansion service does not produce a declared tag.
//!
//! # Configuration encoding
//! Structured configuration is serialized as JSON, which the Managed YAML loader reads
//! unchanged. Every string is quoted, so YAML 1.1 coercions cannot turn `off`, `yes` or
//! `0123` into booleans or numbers.

#[cfg(doc)]
use beam_external::ExternalOutputs;

mod config;
mod finite;
mod transforms;
pub mod urns;

pub use config::{
    default_expansion_service, known_outputs, managed_config_schema, read_urn, row_to_config,
    write_urn,
};
pub use transforms::{ManagedRead, ManagedReadOutputs, ManagedWrite, ManagedWriteOutputs};

/// Identifier of `ManagedSchemaTransformProvider`.
pub const URN_MANAGED: &str = "beam:transform:managed:v1";

/// Apache Iceberg (read and write).
pub const ICEBERG: &str = "iceberg";
/// Apache Iceberg change data capture (read only). Hidden until integration tests vet it.
#[doc(hidden)]
pub const ICEBERG_CDC: &str = "iceberg_cdc";
/// Apache Kafka (read and write).
pub const KAFKA: &str = "kafka";
/// Google BigQuery (Storage Read API for reads; `bigquery_write` for writes).
pub const BIGQUERY: &str = "bigquery";
/// PostgreSQL over JDBC (read and write).
pub const POSTGRES: &str = "postgres";
/// MySQL over JDBC (read and write).
pub const MYSQL: &str = "mysql";
/// Microsoft SQL Server over JDBC (read and write).
pub const SQL_SERVER: &str = "sqlserver";
/// Delta Lake (read only).
pub const DELTA: &str = "delta";

/// The Java I/O expansion service: Iceberg, Kafka and Delta Lake.
pub const IO_EXPANSION_SERVICE: &str =
    "autojava::sdks:java:io:expansion-service:runExpansionService";

/// The Java GCP I/O expansion service: BigQuery and the JDBC databases.
pub const GCP_EXPANSION_SERVICE: &str =
    "autojava::sdks:java:io:google-cloud-platform:expansion-service:runExpansionService";

/// Main output of every Managed read.
pub const OUTPUT: &str = "output";
/// Committed snapshots of an Iceberg write, one row per commit: `table` plus Iceberg's
/// snapshot fields (`snapshot_id`, `operation`, `summary`, `timestamp_millis`, ...).
pub const SNAPSHOTS: &str = "snapshots";

/// Configuration key `error_handling: {output: <tag>}`. Set it with `with_error_handling`.
pub(crate) const ERROR_HANDLING: &str = "error_handling";
