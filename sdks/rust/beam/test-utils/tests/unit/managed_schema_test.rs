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

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use beam::schema::{FieldType, Schema};
use beam_model::expansion::SchemaTransformConfig;
use beam_model::pipeline as proto;
use beam_test_utils::managed_schema::{
    ProviderParity, SchemaAllowlist, check_managed_aliases, check_managed_providers,
    compare_managed_schema, find_repo_root, load_java_managed_aliases,
};

fn base_schema() -> Schema {
    let errors = Schema::builder()
        .field("output", FieldType::string())
        .build()
        .expect("errors schema");
    Schema::builder()
        .field("table", FieldType::string())
        .nullable_field("count", FieldType::int32())
        .nullable_field("tags", FieldType::array(FieldType::string()))
        .nullable_field(
            "props",
            FieldType::map(FieldType::string(), FieldType::string()),
        )
        .nullable_field("error_handling", FieldType::row(errors))
        .build()
        .expect("base schema")
}

#[test]
fn matching_schemas_pass_regardless_of_field_order() {
    let java = base_schema();
    let errors = Schema::builder()
        .field("output", FieldType::string())
        .build()
        .expect("errors schema");
    let rust = Schema::builder()
        .nullable_field("error_handling", FieldType::row(errors))
        .nullable_field(
            "props",
            FieldType::map(FieldType::string(), FieldType::string()),
        )
        .nullable_field("tags", FieldType::array(FieldType::string()))
        .nullable_field("count", FieldType::int32())
        .field("table", FieldType::string())
        .build()
        .expect("rust schema");
    compare_managed_schema("urn:test", &java, &rust, &SchemaAllowlist::default()).unwrap();
}

#[test]
fn reports_unlisted_missing_extra_type_and_nullability_differences() {
    let java = Schema::builder()
        .field("table", FieldType::string())
        .nullable_field("java_field", FieldType::boolean())
        .nullable_field("limit", FieldType::int32())
        .field("required_in_java", FieldType::string())
        .build()
        .expect("java schema");
    let rust = Schema::builder()
        .field("table", FieldType::string())
        .nullable_field("limit", FieldType::int64())
        .nullable_field("required_in_java", FieldType::string())
        .nullable_field("rust_opt", FieldType::string())
        .field("rust_req", FieldType::string())
        .build()
        .expect("rust schema");

    let err = compare_managed_schema("urn:test", &java, &rust, &SchemaAllowlist::default())
        .expect_err("differences must fail");
    assert!(err.contains("missing in Rust: 'java_field'"), "{err}");
    assert!(
        err.contains("type mismatch for 'limit': java=INT32, rust=INT64"),
        "{err}"
    );
    assert!(
        err.contains("nullability mismatch for 'required_in_java': java=false, rust=true"),
        "{err}"
    );
    assert!(err.contains("extra in Rust: 'rust_opt'"), "{err}");
    assert!(
        err.contains("Rust-only field 'rust_req' (STRING) must be nullable"),
        "{err}"
    );
}

#[test]
fn allowlist_accepts_expected_differences_and_rejects_stale_entries() {
    let java = Schema::builder()
        .field("table", FieldType::string())
        .nullable_field("java_only", FieldType::string())
        .nullable_field("limit", FieldType::int32())
        .field("mode", FieldType::string())
        .build()
        .expect("java schema");
    let rust = Schema::builder()
        .field("table", FieldType::string())
        .nullable_field("limit", FieldType::int64())
        .nullable_field("mode", FieldType::string())
        .nullable_field("rust_only", FieldType::boolean())
        .build()
        .expect("rust schema");

    let exact = SchemaAllowlist {
        java_only: &["java_only"],
        rust_only: &["rust_only"],
        type_differences: &[("limit", "INT32", "INT64")],
        nullability_differences: &[("mode", false, true)],
    };
    compare_managed_schema("urn:test", &java, &rust, &exact).unwrap();

    let stale = SchemaAllowlist {
        java_only: &["java_only", "gone_java"],
        rust_only: &["rust_only", "gone_rust"],
        type_differences: &[("limit", "INT32", "INT64"), ("table", "INT32", "INT64")],
        nullability_differences: &[("mode", false, true), ("table", true, false)],
    };
    let err = compare_managed_schema("urn:test", &java, &rust, &stale)
        .expect_err("stale allowlist entries must fail");
    assert!(
        err.contains("stale java_only allowlist entry: 'gone_java'"),
        "{err}"
    );
    assert!(
        err.contains("stale rust_only allowlist entry: 'gone_rust'"),
        "{err}"
    );
    assert!(
        err.contains("stale type_differences allowlist entry: ('table', 'INT32', 'INT64')"),
        "{err}"
    );
    assert!(
        err.contains("stale nullability_differences allowlist entry: ('table', true, false)"),
        "{err}"
    );
}

#[test]
fn loads_java_managed_aliases_and_checks_matches() {
    let root = find_repo_root(Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();
    let aliases = load_java_managed_aliases(&root).unwrap();
    let bq_read = "beam:schematransform:org.apache.beam:bigquery_storage_read:v1";
    check_managed_aliases(
        bq_read,
        &aliases,
        &[("table", "table_spec"), ("fields", "selected_fields")],
    )
    .unwrap();
    check_managed_aliases(
        "beam:schematransform:org.apache.beam:kafka_read:v1",
        &aliases,
        &[],
    )
    .unwrap();

    let err = check_managed_aliases(bq_read, &aliases, &[("table", "table_spec")])
        .expect_err("missing alias must fail");
    assert!(err.contains("fields"), "{err}");

    let empty = BTreeMap::new();
    let err =
        check_managed_aliases("urn:x", &empty, &[("a", "b")]).expect_err("extra alias must fail");
    assert!(err.contains("urn:x"), "{err}");
}

#[test]
fn check_managed_providers_verifies_identifiers_aliases_and_schemas() {
    let urn = "beam:schematransform:org.apache.beam:kafka_write:v1";
    let schema = Schema::builder()
        .field("topic", FieldType::string())
        .build()
        .expect("test schema");
    let mut discovered = HashMap::new();
    discovered.insert(
        urn.to_string(),
        SchemaTransformConfig {
            config_schema: Some(proto::Schema::from(&schema)),
            ..Default::default()
        },
    );
    let ok = [ProviderParity {
        urn,
        identifier: "urn:rust:kafka_write",
        managed_identifiers: &[urn],
        managed_key_aliases: &[],
        config_schema: schema,
        allowlist: SchemaAllowlist::default(),
    }];
    check_managed_providers(
        Path::new(env!("CARGO_MANIFEST_DIR")),
        "mock-service",
        &discovered,
        &ok,
    )
    .unwrap();

    let bad = [ProviderParity {
        urn,
        identifier: "urn:rust:kafka_write",
        managed_identifiers: &[],
        managed_key_aliases: &[("extra", "topic")],
        config_schema: Schema::default(),
        allowlist: SchemaAllowlist::default(),
    }];
    let err = check_managed_providers(
        Path::new(env!("CARGO_MANIFEST_DIR")),
        "mock-service",
        &discovered,
        &bad,
    )
    .expect_err("mismatched provider must fail");
    assert!(err.contains("managed_identifiers"), "{err}");
    assert!(err.contains("aliases mismatch"), "{err}");
    assert!(err.contains("missing in Rust: 'topic'"), "{err}");
}
