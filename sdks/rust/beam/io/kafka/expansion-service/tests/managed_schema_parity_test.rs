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

//! Compares the Java Managed Kafka config schemas against the Rust Kafka providers.
//!
//! Run with `./gradlew :sdks:rust:managedSchemaParityTest`.

use std::path::Path;

use beam::io::managed::{IO_EXPANSION_SERVICE, urns};
use beam_expansion::SchemaTransformProvider;
use beam_external::ExpansionClient;
use beam_io_kafka_expansion::{KafkaReadProvider, KafkaWriteProvider};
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
async fn managed_kafka_config_schemas_match_java() {
    let mut client = ExpansionClient::connect(IO_EXPANSION_SERVICE)
        .await
        .expect("start Java IO expansion service");
    let discovered = client
        .discover_schema_transforms()
        .await
        .expect("discover Java IO schema transforms")
        .schema_transform_configs;

    let checks = [
        entry(
            urns::KAFKA_READ,
            &KafkaReadProvider,
            SchemaAllowlist {
                // Static partition count override is not implemented; Rust discovers partitions.
                java_only: &["num_partitions"],
                // Extra optional consumer tuning and bounded reshuffle options of the Rust reader.
                rust_only: &[
                    "commit_expiry_seconds",
                    "consumer_pool_size",
                    "max_idle_per_call_ms",
                    "max_read_time_per_call_seconds",
                    "reshuffle_partitions",
                ],
                ..SchemaAllowlist::default()
            },
        ),
        entry(
            urns::KAFKA_WRITE,
            &KafkaWriteProvider,
            SchemaAllowlist::default(),
        ),
    ];

    check_managed_providers(
        Path::new(env!("CARGO_MANIFEST_DIR")),
        IO_EXPANSION_SERVICE,
        &discovered,
        &checks,
    )
    .unwrap_or_else(|err| panic!("\n{err}"));
}
