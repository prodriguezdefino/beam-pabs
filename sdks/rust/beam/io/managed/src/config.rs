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

//! Connector lookup and the configuration row of a Managed transform.

use std::sync::{Arc, LazyLock};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use beam::prelude::*;
use beam::schema::{Field, FieldType, FieldValue};
use beam_external::{ExpansionError, ExternalTransform};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{
    BIGQUERY, DELTA, ERROR_HANDLING, GCP_EXPANSION_SERVICE, ICEBERG, ICEBERG_CDC,
    IO_EXPANSION_SERVICE, KAFKA, MYSQL, POSTGRES, SNAPSHOTS, SQL_SERVER, URN_MANAGED, finite, urns,
};
#[cfg(doc)]
use crate::{ManagedRead, ManagedWrite, OUTPUT};

pub(super) const READ_TRANSFORMS: &[(&str, &str)] = &[
    (ICEBERG, urns::ICEBERG_READ),
    (ICEBERG_CDC, urns::ICEBERG_CDC_READ),
    (KAFKA, urns::KAFKA_READ),
    (BIGQUERY, urns::BIGQUERY_READ),
    (POSTGRES, urns::POSTGRES_READ),
    (MYSQL, urns::MYSQL_READ),
    (SQL_SERVER, urns::SQL_SERVER_READ),
    (DELTA, urns::DELTA_LAKE_READ),
];

pub(super) const WRITE_TRANSFORMS: &[(&str, &str)] = &[
    (ICEBERG, urns::ICEBERG_WRITE),
    (KAFKA, urns::KAFKA_WRITE),
    (BIGQUERY, urns::BIGQUERY_WRITE),
    (POSTGRES, urns::POSTGRES_WRITE),
    (MYSQL, urns::MYSQL_WRITE),
    (SQL_SERVER, urns::SQL_SERVER_WRITE),
];

fn lookup(table: &[(&str, &'static str)], name: &str) -> Option<&'static str> {
    table
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, urn)| *urn)
}

fn public_names(table: &[(&str, &str)]) -> Vec<&'static str> {
    // `ICEBERG_CDC` is hidden, so it is not in this list.
    [ICEBERG, KAFKA, BIGQUERY, POSTGRES, MYSQL, SQL_SERVER, DELTA]
        .into_iter()
        .filter(|n| table.iter().any(|(t, _)| t == n))
        .collect()
}

/// URN of the managed read for `source` (case-insensitive), e.g. [`ICEBERG`].
pub fn read_urn(source: &str) -> Option<&'static str> {
    lookup(READ_TRANSFORMS, source)
}

/// URN of the managed write for `sink` (case-insensitive), e.g. [`BIGQUERY`].
pub fn write_urn(sink: &str) -> Option<&'static str> {
    lookup(WRITE_TRANSFORMS, sink)
}

/// Returns the expansion service that bundles the transform `urn`.
pub fn default_expansion_service(urn: &str) -> Option<&'static str> {
    use urns::*;
    match urn {
        ICEBERG_READ | ICEBERG_WRITE | ICEBERG_CDC_READ | KAFKA_READ | KAFKA_WRITE
        | DELTA_LAKE_READ => Some(IO_EXPANSION_SERVICE),
        BIGQUERY_READ | BIGQUERY_WRITE | POSTGRES_READ | POSTGRES_WRITE | MYSQL_READ
        | MYSQL_WRITE | SQL_SERVER_READ | SQL_SERVER_WRITE => Some(GCP_EXPANSION_SERVICE),
        _ => None,
    }
}

/// Output tags the transform `urn` always produces besides [`OUTPUT`], declared up front
/// so a worker can rebuild the pipeline without an expansion service. Config-dependent
/// outputs are not listed: `with_error_handling` declares the error output, and BigQuery's
/// `post_write` exists only when the Storage Write API is selected.
pub fn known_outputs(urn: &str) -> &'static [&'static str] {
    match urn {
        urns::ICEBERG_WRITE => &[SNAPSHOTS],
        _ => &[],
    }
}

/// Looks up a connector name in `table`. A value that contains `:` is used as a URN.
pub(super) fn resolve_spec(
    connector: &str,
    table: &[(&str, &'static str)],
    kind: &str,
) -> ManagedSpec {
    if connector.contains(':') {
        return ManagedSpec::new(connector);
    }
    match lookup(table, connector) {
        Some(urn) => ManagedSpec::new(urn),
        None => ManagedSpec::invalid(format!(
            "An unsupported {kind} was specified: '{connector}'. Please specify one of the \
                 following {kind}s: {:?}",
            public_names(table)
        )),
    }
}

#[derive(Deserialize)]
struct YamlErrorConfig {
    error_handling: Option<YamlErrorHandling>,
}

#[derive(Deserialize)]
struct YamlErrorHandling {
    output: Option<String>,
}

/// Extracts `error_handling.output` from a raw YAML config string, if present.
fn parse_yaml_error_output(yaml: &str) -> Option<String> {
    if yaml.trim().is_empty() {
        return None;
    }
    serde_saphyr::from_str::<Option<YamlErrorConfig>>(yaml)
        .ok()
        .flatten()
        .and_then(|cfg| cfg.error_handling)
        .and_then(|eh| eh.output)
        .filter(|output| !output.is_empty())
}

/// State shared by [`ManagedRead`] and [`ManagedWrite`].
#[derive(Clone, Debug)]
pub(super) struct ManagedSpec {
    /// Underlying SchemaTransform URN; `None` if construction failed.
    pub(super) transform_identifier: Option<String>,
    pub(super) config: Map<String, Value>,
    yaml_config: Option<String>,
    yaml_error_output: Option<String>,
    pub(super) config_url: Option<String>,
    declared_error_output: Option<String>,
    pub(super) expansion_service: Option<String>,
    /// First error recorded by a builder method, reported on build.
    error: Option<String>,
}

impl ManagedSpec {
    fn new(urn: &str) -> Self {
        Self {
            transform_identifier: Some(urn.to_string()),
            config: Map::new(),
            yaml_config: None,
            yaml_error_output: None,
            config_url: None,
            declared_error_output: None,
            expansion_service: None,
            error: None,
        }
    }

    fn invalid(error: String) -> Self {
        Self {
            transform_identifier: None,
            config: Map::new(),
            yaml_config: None,
            yaml_error_output: None,
            config_url: None,
            declared_error_output: None,
            expansion_service: None,
            error: Some(error),
        }
    }

    fn fail(&mut self, error: String) {
        self.error.get_or_insert(error);
    }

    pub(super) fn merge_config(&mut self, config: impl Serialize) {
        // serde_json writes NaN and infinity as null, so check the floats first.
        let value = finite::check_finite(&config)
            .map_err(|e| e.to_string())
            .and_then(|()| serde_json::to_value(config).map_err(|e| e.to_string()));
        match value {
            Ok(Value::Object(map)) => {
                if map.contains_key(ERROR_HANDLING) {
                    self.declared_error_output = None;
                }
                self.config.extend(map);
            }
            Ok(Value::Null) => {}
            Ok(other) => self.fail(format!(
                "Managed configuration must serialize to a map, got: {other}"
            )),
            Err(e) => self.fail(format!(
                "Managed configuration could not be serialized: {e}"
            )),
        }
    }

    pub(super) fn set_entry(&mut self, key: String, value: impl Serialize) {
        let value = finite::check_finite(&value)
            .map_err(|e| e.to_string())
            .and_then(|()| serde_json::to_value(value).map_err(|e| e.to_string()));
        match value {
            Ok(v) => {
                if key == ERROR_HANDLING {
                    self.declared_error_output = None;
                }
                self.config.insert(key, v);
            }
            Err(e) => self.fail(format!("Managed configuration key '{key}': {e}")),
        }
    }

    pub(super) fn merge_row(&mut self, row: &Row) {
        match row_to_config(row) {
            Ok(map) => {
                if map.contains_key(ERROR_HANDLING) {
                    self.declared_error_output = None;
                }
                self.config.extend(map);
            }
            Err(e) => self.fail(e),
        }
    }

    pub(super) fn set_yaml_config(&mut self, yaml: String) {
        self.yaml_error_output = parse_yaml_error_output(&yaml);
        self.yaml_config = Some(yaml);
    }

    pub(super) fn set_error_handling(&mut self, output: String) {
        self.declared_error_output = Some(output);
    }

    fn transform_identifier(&self) -> Result<&str, ExpansionError> {
        if let Some(e) = &self.error {
            return Err(invalid(e.clone()));
        }
        self.transform_identifier
            .as_deref()
            .ok_or_else(|| invalid("Managed transform has no identifier"))
    }

    pub(super) fn expansion_service(&self) -> Result<&str, ExpansionError> {
        let urn = self.transform_identifier()?;
        match &self.expansion_service {
            Some(endpoint) => Ok(endpoint),
            None => default_expansion_service(urn).ok_or_else(|| {
                invalid(format!(
                    "No expansion service was specified and could not find a default \
                     expansion service for '{urn}'"
                ))
            }),
        }
    }

    /// The config string sent to the expansion service, or `None` if only a URL is used.
    fn config_string(&self) -> Result<Option<String>, ExpansionError> {
        let structured = !self.config.is_empty();
        match (&self.yaml_config, &self.config_url, structured) {
            (Some(_), _, true) => Err(invalid(
                "Managed transform takes either a YAML config string or structured config \
                 entries, not both",
            )),
            (Some(_), Some(_), _) | (None, Some(_), true) => Err(invalid(
                "Please specify a config or a config URL, but not both",
            )),
            (Some(yaml), None, false) => {
                if self.declared_error_output.is_some()
                    && self.declared_error_output != self.yaml_error_output
                {
                    return Err(invalid(
                        "Managed transform takes either a YAML config string or structured config \
                         entries, not both",
                    ));
                }
                Ok(Some(yaml.clone()))
            }
            (None, Some(_), false) => Ok(None),
            // An empty mapping is still a config: the provider rejects neither-config-nor-URL,
            // and some transforms have no required fields.
            (None, None, _) => match &self.declared_error_output {
                Some(output) => {
                    let mut config = self.config.clone();
                    config.insert(
                        ERROR_HANDLING.to_string(),
                        serde_json::json!({ "output": output }),
                    );
                    serde_json::to_string(&config)
                        .map(Some)
                        .map_err(|e| ExpansionError::Encoding(format!("Managed config: {e}")))
                }
                None => serde_json::to_string(&self.config)
                    .map(Some)
                    .map_err(|e| ExpansionError::Encoding(format!("Managed config: {e}"))),
            },
        }
    }

    pub(super) fn build_config_row(&self) -> Result<Row, ExpansionError> {
        let identifier = self.transform_identifier()?;
        let config = self.config_string()?;
        Row::builder(managed_config_schema())
            .with_named("config", config.as_deref())
            .with_named("config_url", self.config_url.as_deref())
            .with_named("transform_identifier", Some(identifier))
            .build()
            .map_err(|e| ExpansionError::Encoding(format!("Failed to build Managed config: {e}")))
    }

    pub(super) fn error_output(&self) -> Option<&str> {
        self.declared_error_output
            .as_deref()
            .or_else(|| self.config.get(ERROR_HANDLING)?.get("output")?.as_str())
            .or(self.yaml_error_output.as_deref())
    }

    /// Known outputs plus the error output. Derived from the config, so an `error_handling`
    /// set through `with_config` is declared too, and submitter and worker agree on tags.
    pub(super) fn output_tags(&self) -> Vec<String> {
        self.transform_identifier
            .as_deref()
            .map(known_outputs)
            .unwrap_or_default()
            .iter()
            .copied()
            .chain(self.error_output())
            .map(str::to_string)
            .collect()
    }

    pub(super) fn build_transform(&self) -> Result<ExternalTransform, ExpansionError> {
        let config_row = self.build_config_row()?;
        ExternalTransform::schema_transform(URN_MANAGED, self.expansion_service()?, &config_row)
            .map(|t| t.with_output_tags(self.output_tags()))
    }
}

static MANAGED_CONFIG_SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::nullable("config", FieldType::string()),
        Field::nullable("config_url", FieldType::string()),
        Field::new("transform_identifier", FieldType::string()),
    ]))
});

/// Schema of `ManagedSchemaTransformProvider.ManagedConfig` (sorted, snake_case).
pub fn managed_config_schema() -> Arc<Schema> {
    Arc::clone(&MANAGED_CONFIG_SCHEMA)
}

fn invalid(msg: impl Into<String>) -> ExpansionError {
    ExpansionError::InvalidResponse(msg.into())
}

/// Converts a SchemaTransform configuration [`Row`] to a Managed config mapping, so a typed
/// connector can expand through Managed. Null fields are omitted so the provider applies defaults.
pub fn row_to_config(row: &Row) -> Result<Map<String, Value>, String> {
    row.schema()
        .fields
        .iter()
        .zip(row.values())
        .filter_map(|(field, value)| value.as_ref().map(|v| (field, v)))
        .map(|(field, value)| {
            field_value_to_json(value)
                .map(|v| (field.name.clone(), v))
                .map_err(|e| format!("config field '{}': {e}", field.name))
        })
        .collect()
}

fn field_value_to_json(value: &FieldValue) -> Result<Value, String> {
    Ok(match value {
        FieldValue::Byte(v) => Value::from(*v),
        FieldValue::Int16(v) => Value::from(*v),
        FieldValue::Int32(v) => Value::from(*v),
        FieldValue::Int64(v) => Value::from(*v),
        FieldValue::Float(v) => finite_number(f64::from(*v))?,
        FieldValue::Double(v) => finite_number(*v)?,
        FieldValue::String(v) => Value::from(v.as_str()),
        FieldValue::Boolean(v) => Value::from(*v),
        // The Managed YAML loader decodes BYTES fields from base64.
        FieldValue::Bytes(v) => Value::from(BASE64.encode(v)),
        FieldValue::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| match item {
                    Some(v) => field_value_to_json(v),
                    None => Err("null array elements are not supported".to_string()),
                })
                .collect::<Result<_, _>>()?,
        ),
        FieldValue::Map(entries) => Value::Object(
            entries
                .iter()
                .map(|(k, v)| {
                    let FieldValue::String(key) = k else {
                        return Err(format!("map keys must be strings, got {k}"));
                    };
                    let value = match v {
                        Some(v) => field_value_to_json(v)?,
                        None => Value::Null,
                    };
                    Ok((key.clone(), value))
                })
                .collect::<Result<_, _>>()?,
        ),
        FieldValue::Row(nested) => Value::Object(row_to_config(nested)?),
    })
}

/// A JSON number for `value`. JSON has no NaN or infinity, so these are an error.
fn finite_number(value: f64) -> Result<Value, String> {
    serde_json::Number::from_f64(value)
        .map(Value::Number)
        .ok_or_else(|| format!("{value} has no JSON form"))
}
