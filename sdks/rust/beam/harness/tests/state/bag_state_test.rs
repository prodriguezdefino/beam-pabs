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

//! Integration tests for bag, value, and spec registration in `BundleUserState`.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use prost::Message;

use beam::internals::StateBag;
use beam::pipeline::URN_PAR_DO;
use beam_harness::state::StateClients;
use beam_harness::user_state::UserStateSpecs;
use beam_model::fn_execution::ProcessBundleDescriptor;
use beam_model::pipeline::{self as proto, ApiServiceDescriptor, FunctionSpec};
use beam_test_utils::with_timeout;

use crate::common;
use crate::state_mock::{Call, FullKey, StrictStateServer};

pub(crate) fn create_stateful_descriptor(endpoint: &str) -> ProcessBundleDescriptor {
    let mut descriptor = ProcessBundleDescriptor {
        id: "desc_stateful".to_string(),
        state_api_service_descriptor: Some(ApiServiceDescriptor {
            url: endpoint.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };

    let bag_spec = proto::StateSpec {
        protocol: Some(FunctionSpec {
            urn: "beam:user_state:bag:v1".to_string(),
            payload: Vec::new(),
        }),
        spec: Some(proto::state_spec::Spec::BagSpec(proto::BagStateSpec {
            element_coder_id: "varint_coder".to_string(),
        })),
    };

    let pardo_payload = proto::ParDoPayload {
        state_specs: HashMap::from([("state_accum".to_string(), bag_spec)]),
        ..Default::default()
    };

    descriptor.transforms.insert(
        "t_stateful".to_string(),
        proto::PTransform {
            unique_name: "t_stateful".to_string(),
            spec: Some(FunctionSpec {
                urn: URN_PAR_DO.to_string(),
                payload: pardo_payload.encode_to_vec(),
            }),
            ..Default::default()
        },
    );

    descriptor.coders.insert(
        "varint_coder".to_string(),
        proto::Coder {
            spec: Some(FunctionSpec {
                urn: "beam:coder:varint:v1".to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: Vec::new(),
        },
    );

    descriptor
}

#[test]
fn test_bundle_user_state_deferred_commit_lifecycle() {
    with_timeout(
        "test_bundle_user_state_deferred_commit_lifecycle",
        bundle_user_state_deferred_commit_lifecycle,
    );
}

fn bundle_user_state_deferred_commit_lifecycle() {
    let server = StrictStateServer::start();
    let backend = &server.backend;

    let descriptor = create_stateful_descriptor(server.endpoint());
    let channel = StateClients::new("worker_1".to_string())
        .channel("inst_1", &descriptor)
        .unwrap();
    let bundle_state = common::bundle_user_state(&descriptor, channel, None);
    let reader = bundle_state.scoped("t_stateful");

    let key_a = b"key_a".to_vec();
    let window = Vec::new();
    // The full key the harness must use: transform, state id, window and user key.
    let cell = FullKey::bag("t_stateful", "state_accum", &window, &key_a);

    // The first read fetches the cell from the runner. The mock server returns no items.
    let initial_items = reader.get_state("state_accum", &window, &key_a).unwrap();
    assert!(initial_items.is_empty());

    // A second read in the same bundle uses the in-memory cache and sends no GET.
    let cached_items = reader.get_state("state_accum", &window, &key_a).unwrap();
    assert!(cached_items.is_empty());
    assert_eq!(
        backend.take_calls(),
        [Call::get(cell.clone())],
        "exactly one GET, for the full state key"
    );

    // Appends stay in memory and send no request. varint(10) = [0x0A], varint(20) = [0x14].
    reader
        .append_state("state_accum", &window, &key_a, vec![0x0A])
        .unwrap();
    reader
        .append_state("state_accum", &window, &key_a, vec![0x14])
        .unwrap();
    assert_eq!(
        backend.calls(),
        [],
        "No network RPCs should occur during in-bundle appends"
    );

    // An in-bundle read returns the local appends.
    let read_back = reader.get_state("state_accum", &window, &key_a).unwrap();
    assert_eq!(read_back, vec![vec![0x0Au8], vec![0x14]]);

    // The commit at the end of the bundle sends all buffered appends in one request.
    bundle_state.commit().unwrap();
    assert_eq!(
        backend.take_calls(),
        [Call::append(cell.clone(), &[0x0A, 0x14])]
    );
    assert_eq!(backend.stored(&cell), Some(vec![0x0A, 0x14]));

    // A new bundle reads the committed items from the runner.
    let channel_2 = StateClients::new("worker_1".to_string())
        .channel("inst_2", &descriptor)
        .unwrap();
    let bundle_state_2 = common::bundle_user_state(&descriptor, channel_2, None);
    let reader_2 = bundle_state_2.scoped("t_stateful");

    let bundle2_items = reader_2.get_state("state_accum", &window, &key_a).unwrap();
    assert_eq!(bundle2_items, vec![vec![0x0Au8], vec![0x14]]);

    // A clear makes the cell read as empty before the commit.
    reader_2
        .clear_state("state_accum", &window, &key_a)
        .unwrap();
    assert!(
        reader_2
            .get_state("state_accum", &window, &key_a)
            .unwrap()
            .is_empty()
    );

    bundle_state_2.commit().unwrap();
    assert_eq!(
        backend.take_calls(),
        [Call::get(cell.clone()), Call::clear(cell.clone())],
        "a cleared cell with no appends commits as one CLEAR"
    );
    assert_eq!(backend.stored(&cell), None);

    // After the committed clear, a new bundle reads the cell as empty.
    let channel_3 = StateClients::new("worker_1".to_string())
        .channel("inst_3", &descriptor)
        .unwrap();
    let bundle_state_3 = common::bundle_user_state(&descriptor, channel_3, None);
    let reader_3 = bundle_state_3.scoped("t_stateful");

    let bundle3_items = reader_3.get_state("state_accum", &window, &key_a).unwrap();
    assert!(
        bundle3_items.is_empty(),
        "Expected empty state after CLEAR was committed"
    );
}

#[test]
fn user_state_needs_an_endpoint_and_state_specs() {
    with_timeout("user_state_needs_an_endpoint_and_state_specs", || {
        let server = StrictStateServer::start();
        let cell = FullKey::bag("t_stateful", "state_accum", b"w", b"k");
        server.backend.preload(cell.clone(), &[0x0A]);

        let descriptor = create_stateful_descriptor(server.endpoint());
        let channel = StateClients::new("worker_1".to_string())
            .channel("inst_desc", &descriptor)
            .expect("an endpoint gives a state channel");
        let state = common::bundle_user_state(&descriptor, channel, None);
        assert_eq!(
            state
                .scoped("t_stateful")
                .get_state("state_accum", b"w", b"k")
                .unwrap(),
            [[0x0Au8]]
        );
        assert_eq!(server.backend.calls(), [Call::get(cell)]);

        let mut no_endpoint = create_stateful_descriptor(server.endpoint());
        no_endpoint.state_api_service_descriptor = None;
        assert!(
            StateClients::new("worker_1".to_string())
                .channel("inst_none", &no_endpoint)
                .is_none()
        );
        let mut no_specs = create_stateful_descriptor(server.endpoint());
        no_specs.transforms.clear();
        let coders = Arc::new(no_specs.coders.clone());
        assert!(UserStateSpecs::from_descriptor(&no_specs, &coders).is_none());
    });
}

/// One transform declaring a varint state of every spec kind.
pub(crate) fn every_kind_descriptor(endpoint: &str) -> ProcessBundleDescriptor {
    let spec = |spec| proto::StateSpec {
        protocol: None,
        spec: Some(spec),
    };
    let varint = || "varint_coder".to_string();
    let specs = HashMap::from([
        (
            "bag".to_string(),
            spec(proto::state_spec::Spec::BagSpec(proto::BagStateSpec {
                element_coder_id: varint(),
            })),
        ),
        (
            "rmw".to_string(),
            spec(proto::state_spec::Spec::ReadModifyWriteSpec(
                proto::ReadModifyWriteStateSpec { coder_id: varint() },
            )),
        ),
        (
            "map".to_string(),
            spec(proto::state_spec::Spec::MapSpec(proto::MapStateSpec {
                key_coder_id: varint(),
                value_coder_id: varint(),
            })),
        ),
        (
            "set".to_string(),
            spec(proto::state_spec::Spec::SetSpec(proto::SetStateSpec {
                element_coder_id: varint(),
            })),
        ),
        (
            "multimap".to_string(),
            spec(proto::state_spec::Spec::MultimapSpec(
                proto::MultimapStateSpec {
                    key_coder_id: varint(),
                    value_coder_id: varint(),
                },
            )),
        ),
    ]);
    let mut descriptor = create_stateful_descriptor(endpoint);
    descriptor.transforms.insert(
        "t_kinds".to_string(),
        proto::PTransform {
            spec: Some(FunctionSpec {
                urn: URN_PAR_DO.to_string(),
                payload: proto::ParDoPayload {
                    state_specs: specs,
                    ..Default::default()
                }
                .encode_to_vec(),
            }),
            ..Default::default()
        },
    );
    descriptor
}

#[test]
fn every_state_spec_kind_is_registered() {
    with_timeout("every_state_spec_kind_is_registered", || {
        let server = StrictStateServer::start();
        let descriptor = every_kind_descriptor(server.endpoint());
        let channel = StateClients::new("worker_1".to_string())
            .channel("inst_kinds", &descriptor)
            .unwrap();
        let state = common::bundle_user_state(&descriptor, channel, None);
        let reader = state.scoped("t_kinds");

        for state_id in ["bag", "rmw"] {
            server
                .backend
                .preload(FullKey::bag("t_kinds", state_id, b"w", b"k"), &[5]);
            assert_eq!(
                reader.get_state(state_id, b"w", b"k"),
                Ok(StateBag::from(vec![vec![5]])),
                "{state_id}"
            );
        }
        for (state_id, value) in [
            ("map", &[7u8][..]),
            ("set", &[0u8][..]),
            ("multimap", &[7u8][..]),
        ] {
            server.backend.preload(
                FullKey::multimap("t_kinds", state_id, b"w", b"k", &[1]),
                value,
            );
            assert_eq!(
                reader.get_map_keys(state_id, b"w", b"k"),
                Ok(vec![vec![1]]),
                "{state_id}"
            );
            assert_eq!(
                reader.get_map_state(state_id, b"w", b"k", &[1]),
                Ok(vec![value.to_vec()]),
                "{state_id}"
            );
        }
    });
}

#[test]
fn set_state_and_get_first_state_operate_in_one_step() {
    with_timeout("set_state_and_get_first_state_operate_in_one_step", || {
        let server = StrictStateServer::start();
        let descriptor = create_stateful_descriptor(server.endpoint());
        let cell_a = FullKey::bag("t_stateful", "state_accum", b"w", b"a");
        let cell_b = FullKey::bag("t_stateful", "state_accum", b"w", b"b");
        server.backend.preload(cell_b.clone(), &[0x0A, 0x14]);

        let channel = StateClients::new("worker_1".to_string())
            .channel("inst_val_1", &descriptor)
            .unwrap();
        let state = common::bundle_user_state(&descriptor, channel, None);
        let reader = state.scoped("t_stateful");

        // `set_state` replaces without fetching and serves `get_first_state` directly.
        reader
            .set_state("state_accum", b"w", b"a", vec![0x01])
            .unwrap();
        assert_eq!(
            reader.get_first_state("state_accum", b"w", b"a"),
            Ok(Some(Bytes::from_static(&[0x01])))
        );
        reader
            .set_state("state_accum", b"w", b"a", vec![0x02])
            .unwrap();
        assert_eq!(
            reader.get_first_state("state_accum", b"w", b"a"),
            Ok(Some(Bytes::from_static(&[0x02])))
        );
        assert_eq!(
            server.backend.take_calls(),
            [],
            "no runner GET on set_state"
        );

        // `get_first_state` on an unread cell fetches once and populates the bag cell.
        assert_eq!(
            reader.get_first_state("state_accum", b"w", b"b"),
            Ok(Some(Bytes::from_static(&[0x0A])))
        );
        assert_eq!(
            reader.get_state("state_accum", b"w", b"b").unwrap(),
            [[0x0Au8], [0x14]]
        );
        assert_eq!(
            reader.get_first_state("state_accum", b"w", b"empty"),
            Ok(None)
        );
        assert_eq!(
            server.backend.take_calls(),
            [
                Call::get(cell_b),
                Call::get(FullKey::bag("t_stateful", "state_accum", b"w", b"empty")),
            ]
        );

        state.commit().unwrap();
        assert_eq!(
            server.backend.take_calls(),
            [
                Call::clear(cell_a.clone()),
                Call::append(cell_a.clone(), &[0x02])
            ]
        );
        assert_eq!(server.backend.stored(&cell_a), Some(vec![0x02]));
    });
}
