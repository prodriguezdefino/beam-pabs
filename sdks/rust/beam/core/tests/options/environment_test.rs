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

//! Tests for worker container image resolution across runners.

use beam_core::pipeline::{
    DockerEnvironment, PREBAKED_WORKER_BINARY_PATH, default_sdk_container_image,
};

fn docker(image: &str, worker_binary: Option<&str>) -> DockerEnvironment {
    DockerEnvironment {
        image: image.to_string(),
        worker_binary: worker_binary.map(str::to_string),
    }
}

#[test]
fn resolve_stages_the_binary_in_the_given_image() {
    assert_eq!(
        DockerEnvironment::resolve(Some("registry/rust:1"), Some("/out/wordcount")),
        Ok(docker("registry/rust:1", Some("/out/wordcount")))
    );
}

#[test]
fn resolve_stages_the_binary_in_the_default_image_when_none_is_given() {
    assert_eq!(
        DockerEnvironment::resolve(None, Some("/out/wordcount")),
        Ok(docker(
            &default_sdk_container_image(),
            Some("/out/wordcount")
        ))
    );
}

#[test]
fn resolve_treats_an_image_without_a_binary_as_prebaked() {
    assert_eq!(
        DockerEnvironment::resolve(Some("registry/wordcount:1"), None),
        Ok(docker("registry/wordcount:1", None))
    );
}

#[test]
fn resolve_skips_staging_when_binary_matches_prebaked_path_in_custom_image() {
    assert_eq!(
        DockerEnvironment::resolve(
            Some("registry/wordcount:1"),
            Some(PREBAKED_WORKER_BINARY_PATH)
        ),
        Ok(docker("registry/wordcount:1", None))
    );
}

#[test]
fn resolve_stages_binary_when_matching_prebaked_path_in_default_image() {
    assert_eq!(
        DockerEnvironment::resolve(
            Some(&default_sdk_container_image()),
            Some(PREBAKED_WORKER_BINARY_PATH)
        ),
        Ok(docker(
            &default_sdk_container_image(),
            Some(PREBAKED_WORKER_BINARY_PATH)
        ))
    );
}

#[test]
fn resolve_fails_with_both_remedies_when_there_is_nothing_to_run() {
    let message = DockerEnvironment::resolve(None, None)
        .unwrap_err()
        .to_string();
    for remedy in [
        "--worker_binary",
        "--sdk_container_image",
        PREBAKED_WORKER_BINARY_PATH,
    ] {
        assert!(message.contains(remedy), "missing '{remedy}': {message}");
    }
}

#[test]
fn resolve_treats_empty_and_blank_values_as_unset() {
    assert!(DockerEnvironment::resolve(Some(""), Some("")).is_err());
    assert!(DockerEnvironment::resolve(Some("   "), Some("   ")).is_err());
    assert_eq!(
        DockerEnvironment::resolve(Some("   "), Some(" /out/wordcount ")),
        Ok(docker(
            &default_sdk_container_image(),
            Some("/out/wordcount")
        ))
    );
}
