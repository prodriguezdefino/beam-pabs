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

//! Compares a Java Managed I/O config schema and its aliases against a Rust provider.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use beam::schema::{Field, FieldType, Schema, TypeInfo};
use beam_model::expansion::SchemaTransformConfig;

use crate::xlang::{format_field_type, format_type_info};

/// Relative path of the Java Managed key alias map from the Beam repository root.
const JAVA_ALIASES_REL_PATH: &str = "sdks/java/managed/src/main/resources/config_aliases.yaml";

/// Accepted differences between a Java Managed config schema and its Rust provider schema.
#[derive(Clone, Debug, Default)]
pub struct SchemaAllowlist<'a> {
    /// Fields present in Java that the Rust provider does not accept.
    pub java_only: &'a [&'a str],
    /// Optional fields present only in the Rust provider.
    pub rust_only: &'a [&'a str],
    /// Accepted structural type differences: `(field_name, java_type, rust_type)`.
    pub type_differences: &'a [(&'a str, &'a str, &'a str)],
    /// Accepted nullability differences: `(field_name, java_nullable, rust_nullable)`.
    pub nullability_differences: &'a [(&'a str, bool, bool)],
}

/// Formats `field_type` as a deterministic structural description independent of field order,
/// IDs and descriptions.
pub fn describe_field_type(field_type: &FieldType) -> String {
    format_field_type(field_type, true)
}

/// Formats `type_info` without top-level nullability.
pub fn describe_type_info(type_info: &TypeInfo) -> String {
    format_type_info(type_info, true)
}

/// One Rust Managed provider and the allowlist of accepted differences against Java.
#[derive(Clone, Debug)]
pub struct ProviderParity<'a> {
    /// Java Managed URN to compare against.
    pub urn: &'a str,
    /// Native provider URN, used in error messages.
    pub identifier: &'a str,
    /// Managed URNs advertised by the Rust provider.
    pub managed_identifiers: &'a [&'a str],
    /// Key aliases advertised by the Rust provider.
    pub managed_key_aliases: &'a [(&'a str, &'a str)],
    /// Config schema of the Rust provider.
    pub config_schema: Schema,
    /// Accepted schema differences against Java.
    pub allowlist: SchemaAllowlist<'a>,
}

/// Checks each entry in `checks` against Java Managed aliases and `discovered` Java schemas.
pub fn check_managed_providers(
    manifest_dir: &Path,
    service_name: &str,
    discovered: &HashMap<String, SchemaTransformConfig>,
    checks: &[ProviderParity<'_>],
) -> Result<(), String> {
    let repo_root = find_repo_root(manifest_dir)?;
    let aliases = load_java_managed_aliases(&repo_root)?;
    let mut errors = Vec::new();
    for check in checks {
        if !check.managed_identifiers.contains(&check.urn) {
            errors.push(format!(
                "{} does not list {} in managed_identifiers",
                check.identifier, check.urn
            ));
        }
        if let Err(err) = check_managed_aliases(check.urn, &aliases, check.managed_key_aliases) {
            errors.push(err);
        }
        let Some(java_cfg) = discovered.get(check.urn) else {
            errors.push(format!("{} not advertised by {service_name}", check.urn));
            continue;
        };
        let Some(java_proto) = java_cfg.config_schema.clone() else {
            errors.push(format!("{} has no Java config schema", check.urn));
            continue;
        };
        match Schema::try_from(java_proto) {
            Ok(java_schema) => {
                if let Err(err) = compare_managed_schema(
                    check.urn,
                    &java_schema,
                    &check.config_schema,
                    &check.allowlist,
                ) {
                    errors.push(err);
                }
            }
            Err(err) => errors.push(format!("decode Java schema for {}: {err}", check.urn)),
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("\n\n"))
    }
}

/// Compares `java` and `rust` config schemas for `urn`, checking every difference against
/// `allowlist` and rejecting stale allowlist entries and non-nullable Rust-only fields.
pub fn compare_managed_schema(
    urn: &str,
    java: &Schema,
    rust: &Schema,
    allowlist: &SchemaAllowlist<'_>,
) -> Result<(), String> {
    let java_fields: BTreeMap<&str, &Field> = java
        .fields
        .iter()
        .map(|field| (field.name.as_str(), field))
        .collect();
    let rust_fields: BTreeMap<&str, &Field> = rust
        .fields
        .iter()
        .map(|field| (field.name.as_str(), field))
        .collect();

    let allowed_java_only: BTreeSet<&str> = allowlist.java_only.iter().copied().collect();
    let allowed_rust_only: BTreeSet<&str> = allowlist.rust_only.iter().copied().collect();
    let allowed_types: BTreeMap<&str, (&str, &str)> = allowlist
        .type_differences
        .iter()
        .map(|&(name, j, r)| (name, (j, r)))
        .collect();
    let allowed_nullability: BTreeMap<&str, (bool, bool)> = allowlist
        .nullability_differences
        .iter()
        .map(|&(name, j, r)| (name, (j, r)))
        .collect();

    let mut used_java_only = BTreeSet::new();
    let mut used_rust_only = BTreeSet::new();
    let mut used_types = BTreeSet::new();
    let mut used_nullability = BTreeSet::new();
    let mut problems = Vec::new();

    for (&name, java_field) in &java_fields {
        let Some(rust_field) = rust_fields.get(name) else {
            if allowed_java_only.contains(name) {
                used_java_only.insert(name);
            } else {
                problems.push(format!(
                    "missing in Rust: '{name}' (java={})",
                    describe_field_type(&java_field.field_type)
                ));
            }
            continue;
        };

        let java_type = describe_type_info(&java_field.field_type.type_info);
        let rust_type = describe_type_info(&rust_field.field_type.type_info);
        if java_type != rust_type {
            if allowed_types.get(name) == Some(&(java_type.as_str(), rust_type.as_str())) {
                used_types.insert(name);
            } else {
                problems.push(format!(
                    "type mismatch for '{name}': java={java_type}, rust={rust_type}"
                ));
            }
        }

        let java_null = java_field.field_type.nullable;
        let rust_null = rust_field.field_type.nullable;
        if java_null != rust_null {
            if allowed_nullability.get(name) == Some(&(java_null, rust_null)) {
                used_nullability.insert(name);
            } else {
                problems.push(format!(
                    "nullability mismatch for '{name}': java={java_null}, rust={rust_null}"
                ));
            }
        }
    }

    for (&name, rust_field) in &rust_fields {
        if java_fields.contains_key(name) {
            continue;
        }
        if !rust_field.field_type.nullable {
            problems.push(format!(
                "Rust-only field '{name}' ({}) must be nullable",
                describe_field_type(&rust_field.field_type)
            ));
        }
        if allowed_rust_only.contains(name) {
            used_rust_only.insert(name);
        } else {
            problems.push(format!(
                "extra in Rust: '{name}' (rust={})",
                describe_field_type(&rust_field.field_type)
            ));
        }
    }

    for &name in allowlist.java_only {
        if !used_java_only.contains(name) {
            problems.push(format!("stale java_only allowlist entry: '{name}'"));
        }
    }
    for &name in allowlist.rust_only {
        if !used_rust_only.contains(name) {
            problems.push(format!("stale rust_only allowlist entry: '{name}'"));
        }
    }
    for &(name, java_type, rust_type) in allowlist.type_differences {
        if !used_types.contains(name) {
            problems.push(format!(
                "stale type_differences allowlist entry: ('{name}', '{java_type}', '{rust_type}')"
            ));
        }
    }
    for &(name, java_null, rust_null) in allowlist.nullability_differences {
        if !used_nullability.contains(name) {
            problems.push(format!(
                "stale nullability_differences allowlist entry: ('{name}', {java_null}, {rust_null})"
            ));
        }
    }

    if problems.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Managed config schema drift for '{urn}':\n  - {}",
            problems.join("\n  - ")
        ))
    }
}

/// Finds the Beam repository root by walking ancestors of `start` until the Java Managed
/// alias file exists.
pub fn find_repo_root(start: &Path) -> Result<PathBuf, String> {
    start
        .ancestors()
        .find(|dir| dir.join(JAVA_ALIASES_REL_PATH).is_file())
        .map(Path::to_path_buf)
        .ok_or_else(|| {
            format!(
                "cannot find {JAVA_ALIASES_REL_PATH} in any ancestor of {}",
                start.display()
            )
        })
}

/// Loads `sdks/java/managed/src/main/resources/config_aliases.yaml` from `repo_root`.
pub fn load_java_managed_aliases(
    repo_root: &Path,
) -> Result<BTreeMap<String, BTreeMap<String, String>>, String> {
    let path = repo_root.join(JAVA_ALIASES_REL_PATH);
    let text =
        std::fs::read_to_string(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
    serde_saphyr::from_str::<BTreeMap<String, BTreeMap<String, String>>>(&text)
        .map_err(|err| format!("parse {}: {err}", path.display()))
}

/// Checks that `rust_aliases` match the Java Managed aliases of `urn`.
pub fn check_managed_aliases(
    urn: &str,
    java_aliases: &BTreeMap<String, BTreeMap<String, String>>,
    rust_aliases: &[(&str, &str)],
) -> Result<(), String> {
    let expected: BTreeMap<String, String> = java_aliases.get(urn).cloned().unwrap_or_default();
    let actual: BTreeMap<String, String> = rust_aliases
        .iter()
        .map(|&(from, to)| (from.to_string(), to.to_string()))
        .collect();
    if actual == expected {
        Ok(())
    } else {
        Err(format!(
            "Managed key aliases mismatch for '{urn}': java={expected:?}, rust={actual:?}"
        ))
    }
}
