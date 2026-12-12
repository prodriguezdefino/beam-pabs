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

//! Compares the Java Managed BigQuery config schemas against the Rust GCP providers.
//!
//! Run with `./gradlew :sdks:rust:managedSchemaParityTest`.

use std::path::Path;

use beam::io::managed::{GCP_EXPANSION_SERVICE, urns};
use beam_expansion::SchemaTransformProvider;
use beam_external::ExpansionClient;
use beam_io_gcp_expansion::{BigQueryStorageReadProvider, BigQueryStorageWriteProvider};
use beam_test_utils::managed_schema::{ProviderParity, SchemaAllowlist, check_managed_providers};

fn entry<'a>(
    urn: &'a str,
    provider: &dyn SchemaTransformProvider,
    allowlist: SchemaAllowlist<'a>,
) -> ProviderParity<'a> {
    ProviderParity {
        urn,
        identifier: provider.identifier(),
        managed_identifiers: provider.managed_identifiers(),
        managed_key_aliases: provider.managed_key_aliases(),
        config_schema: provider.config_schema(),
        allowlist,
    }
}

#[tokio::test]
#[ignore = "requires Java and the Java expansion service JARs"]
async fn managed_bigquery_config_schemas_match_java() {
    let mut client = ExpansionClient::connect(GCP_EXPANSION_SERVICE)
        .await
        .expect("start Java GCP expansion service");
    let discovered = client
        .discover_schema_transforms()
        .await
        .expect("discover Java GCP schema transforms")
        .schema_transform_configs;

    let checks = [
        entry(
            urns::BIGQUERY_READ,
            &BigQueryStorageReadProvider,
            SchemaAllowlist {
                // Extra optional Storage Read API and query options of the Rust provider.
                rust_only: &[
                    "billing_project",
                    "compression",
                    "error_handling",
                    "flatten_results",
                    "max_stream_count",
                    "preferred_min_stream_count",
                    "query_location",
                    "query_priority",
                    "sample_percentage",
                    "snapshot_time",
                    "temp_dataset",
                    "use_legacy_sql",
                ],
                ..SchemaAllowlist::default()
            },
        ),
        entry(
            urns::BIGQUERY_WRITE,
            &BigQueryStorageWriteProvider,
            SchemaAllowlist {
                // CDC and BigLake table creation are not implemented in the Rust writer.
                java_only: &["big_lake_configuration", "primary_key", "use_cdc_writes"],
                // Extra optional field projection setting of the Rust writer.
                rust_only: &["ignore_unknown_values"],
                ..SchemaAllowlist::default()
            },
        ),
    ];

    check_managed_providers(
        Path::new(env!("CARGO_MANIFEST_DIR")),
        GCP_EXPANSION_SERVICE,
        &discovered,
        &checks,
    )
    .unwrap_or_else(|err| panic!("\n{err}"));
}
