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

//! The Managed read and write transforms and their builder methods.

use beam::prelude::*;
use beam::values::PBegin;
use beam_external::{ExpansionError, ExternalOutputs, ExternalSink, ExternalSource};
use serde::Serialize;
use serde_json::{Map, Value};

use crate::config::{ManagedSpec, READ_TRANSFORMS, WRITE_TRANSFORMS, resolve_spec};
#[cfg(doc)]
use crate::{
    BIGQUERY, DELTA, ICEBERG, KAFKA, MYSQL, OUTPUT, POSTGRES, SNAPSHOTS, SQL_SERVER,
    default_expansion_service, known_outputs, urns,
};

// Builder methods shared by read and write.
macro_rules! managed_builder_methods {
    () => {
        /// Merges `config`, which must serialize to a map (a `#[derive(Serialize)]` struct,
        /// `BTreeMap` or JSON object). Keys are the connector's names in the Managed I/O docs.
        pub fn with_config(mut self, config: impl Serialize) -> Self {
            self.spec.merge_config(config);
            self
        }

        /// Sets one configuration key.
        pub fn with_config_entry(mut self, key: impl Into<String>, value: impl Serialize) -> Self {
            self.spec.set_entry(key.into(), value);
            self
        }

        /// Merges the non-null fields of a SchemaTransform configuration [`Row`].
        pub fn with_config_row(mut self, row: &Row) -> Self {
            self.spec.merge_row(row);
            self
        }

        /// Uses a raw YAML configuration string instead of structured entries.
        pub fn with_yaml_config(mut self, yaml: impl Into<String>) -> Self {
            self.spec.set_yaml_config(yaml.into());
            self
        }

        /// Reads the configuration from a YAML file at `url`.
        pub fn with_config_url(mut self, url: impl Into<String>) -> Self {
            self.spec.config_url = Some(url.into());
            self
        }

        /// Overrides the default expansion service, [`default_expansion_service`].
        pub fn with_expansion_service(mut self, endpoint: impl Into<String>) -> Self {
            self.spec.expansion_service = Some(endpoint.into());
            self
        }

        /// Routes records the connector fails to process to an extra output `output`
        /// instead of failing the bundle, by setting `error_handling: {output: <output>}`.
        /// With [`Self::with_config_url`], declares the error output tag configured in that
        /// YAML file without adding a conflicting inline config. Read the rows (typically
        /// `error_message` plus `failed_row`) through `with_all_outputs`.
        /// Only connectors that accept `error_handling` support this: Kafka, BigQuery writes
        /// and Iceberg writes. For BigQuery it also selects the Storage Write API.
        pub fn with_error_handling(mut self, output: impl Into<String>) -> Self {
            self.spec.set_error_handling(output.into());
            self
        }

        /// The error output tag configured in structured config, YAML config, or with
        /// [`Self::with_error_handling`], if any.
        pub fn error_output(&self) -> Option<&str> {
            self.spec.error_output()
        }

        /// Output tags besides the main output: [`known_outputs`] plus the error output.
        pub fn declared_outputs(&self) -> Vec<String> {
            self.spec.output_tags()
        }

        /// Underlying SchemaTransform URN, or `None` if the connector name was invalid.
        pub fn transform_identifier(&self) -> Option<&str> {
            self.spec.transform_identifier.as_deref()
        }

        /// Structured configuration entries set so far.
        pub fn config(&self) -> &Map<String, Value> {
            &self.spec.config
        }

        /// Returns the resolved expansion service endpoint string.
        pub fn expansion_service(&self) -> Result<&str, ExpansionError> {
            self.spec.expansion_service()
        }

        /// Constructs the `beam:transform:managed:v1` configuration [`Row`]:
        /// `config` (JSON/YAML), `config_url` and `transform_identifier`.
        pub fn build_config_row(&self) -> Result<Row, ExpansionError> {
            self.spec.build_config_row()
        }
    };
}

/// A Managed read, producing a `PCollection<Row>`.
#[derive(Clone, Debug)]
pub struct ManagedRead {
    spec: ManagedSpec,
}

impl ManagedRead {
    /// Creates a Managed read from `source`: [`ICEBERG`], [`KAFKA`], [`BIGQUERY`],
    /// [`POSTGRES`], [`MYSQL`], [`SQL_SERVER`] or [`DELTA`] (case-insensitive), or any
    /// SchemaTransform URN. Runners manage only the URNs in [`urns`], and only those have a
    /// default expansion service. An unknown name fails at build or expansion.
    pub fn new(source: &str) -> Self {
        Self {
            spec: resolve_spec(source, READ_TRANSFORMS, "source"),
        }
    }

    managed_builder_methods!();

    /// Builds the underlying [`ExternalSource`].
    pub fn build(&self) -> Result<ExternalSource, ExpansionError> {
        Ok(ExternalSource::new(self.spec.build_transform()?).with_output_tag("output"))
    }

    /// This read as a transform that returns every output, keyed by tag: [`OUTPUT`] plus
    /// the tag set by [`with_error_handling`](Self::with_error_handling).
    pub fn with_all_outputs(self) -> ManagedReadOutputs {
        ManagedReadOutputs(self)
    }
}

/// A [`ManagedRead`] that returns every output. Created by [`ManagedRead::with_all_outputs`].
#[derive(Clone, Debug)]
pub struct ManagedReadOutputs(ManagedRead);

impl TryPTransform<PBegin> for ManagedReadOutputs {
    type Output = ExternalOutputs;
    type Error = ExpansionError;

    fn try_expand(self, input: &PBegin) -> Result<ExternalOutputs, ExpansionError> {
        self.0.build()?.with_all_outputs().try_expand(input)
    }
}

impl TryPTransform<PBegin> for ManagedRead {
    type Output = PCollection<Row>;
    type Error = ExpansionError;

    fn try_expand(self, input: &PBegin) -> Result<PCollection<Row>, ExpansionError> {
        self.build()?.try_expand(input)
    }
}

/// A Managed write, consuming a `PCollection<Row>`.
#[derive(Clone, Debug)]
pub struct ManagedWrite {
    spec: ManagedSpec,
}

impl ManagedWrite {
    /// Creates a Managed write to `sink`: [`ICEBERG`], [`KAFKA`], [`BIGQUERY`],
    /// [`POSTGRES`], [`MYSQL`] or [`SQL_SERVER`] (case-insensitive), or any SchemaTransform
    /// URN. Runners manage only the URNs in [`urns`], and only those have a default
    /// expansion service. An unknown name fails at build or expansion.
    pub fn new(sink: &str) -> Self {
        Self {
            spec: resolve_spec(sink, WRITE_TRANSFORMS, "sink"),
        }
    }

    managed_builder_methods!();

    /// Builds the underlying [`ExternalSink`].
    pub fn build(&self) -> Result<ExternalSink, ExpansionError> {
        Ok(ExternalSink::new(self.spec.build_transform()?).with_input_tag("input"))
    }

    /// This write as a transform that returns its outputs instead of [`PDone`], such as
    /// [`SNAPSHOTS`] or the [`with_error_handling`](Self::with_error_handling) tag.
    pub fn with_all_outputs(self) -> ManagedWriteOutputs {
        ManagedWriteOutputs(self)
    }
}

/// A [`ManagedWrite`] that returns every output. Created by [`ManagedWrite::with_all_outputs`].
#[derive(Clone, Debug)]
pub struct ManagedWriteOutputs(ManagedWrite);

impl TryPTransform<PCollection<Row>> for ManagedWriteOutputs {
    type Output = ExternalOutputs;
    type Error = ExpansionError;

    fn try_expand(self, input: &PCollection<Row>) -> Result<ExternalOutputs, ExpansionError> {
        self.0.build()?.with_all_outputs().try_expand(input)
    }
}

impl TryPTransform<PCollection<Row>> for ManagedWrite {
    type Output = PDone;
    type Error = ExpansionError;

    fn try_expand(self, input: &PCollection<Row>) -> Result<PDone, ExpansionError> {
        self.build()?.try_expand(input)
    }
}
