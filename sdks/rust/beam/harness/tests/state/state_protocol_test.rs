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

//! User state protocol tests against a strict runner mock: full state keys, multi-page
//! reads through continuation tokens, runner errors and ordered lists.

use std::collections::HashMap;

use beam::coders::StateStreamReader;
use beam::internals::UserStateError;
use beam_harness::state::StateClients;
use beam_harness::user_state::BundleUserState;
use beam_model::fn_execution::{ProcessBundleDescriptor, StateKey, state_key};
use beam_model::pipeline::{self as proto, ApiServiceDescriptor, FunctionSpec};
use beam_test_utils::with_timeout;

use crate::common;
use crate::protocol_specs::{coder, pardo};
use crate::state_mock::{Call, FullKey, Op, StrictStateServer};

fn bag_spec() -> proto::StateSpec {
    proto::StateSpec {
        protocol: Some(FunctionSpec {
            urn: "beam:user_state:bag:v1".to_string(),
            payload: Vec::new(),
        }),
        spec: Some(proto::state_spec::Spec::BagSpec(proto::BagStateSpec {
            element_coder_id: "varint_coder".to_string(),
        })),
    }
}

fn ordered_list_spec() -> proto::StateSpec {
    proto::StateSpec {
        protocol: Some(FunctionSpec {
            urn: "beam:user_state:ordered_list:v1".to_string(),
            payload: Vec::new(),
        }),
        spec: Some(proto::state_spec::Spec::OrderedListSpec(
            proto::OrderedListStateSpec {
                element_coder_id: "varint_coder".to_string(),
            },
        )),
    }
}

/// Two stateful transforms: `t_a` with bags `state_accum` and `state_other`, and `t_b`
/// with its own `state_accum`, so every component of the key can be told apart.
fn stateful_descriptor(endpoint: &str) -> ProcessBundleDescriptor {
    let transform = |state_ids: &[&str]| proto::PTransform {
        spec: pardo(&proto::ParDoPayload {
            state_specs: state_ids
                .iter()
                .map(|id| (id.to_string(), bag_spec()))
                .collect(),
            ..Default::default()
        }),
        ..Default::default()
    };
    ProcessBundleDescriptor {
        id: "desc_state_protocol".to_string(),
        state_api_service_descriptor: Some(ApiServiceDescriptor {
            url: endpoint.to_string(),
            ..Default::default()
        }),
        transforms: HashMap::from([
            (
                "t_a".to_string(),
                transform(&["state_accum", "state_other"]),
            ),
            ("t_b".to_string(), transform(&["state_accum"])),
        ]),
        coders: HashMap::from([(
            "varint_coder".to_string(),
            coder("beam:coder:varint:v1", &[]),
        )]),
        ..Default::default()
    }
}

fn user_state(server: &StrictStateServer, instruction: &str) -> BundleUserState {
    let descriptor = stateful_descriptor(server.endpoint());
    let channel = StateClients::new("worker".to_string())
        .channel(instruction, &descriptor)
        .unwrap();
    common::bundle_user_state(&descriptor, channel, None)
}

fn ordered_list_descriptor(endpoint: &str) -> ProcessBundleDescriptor {
    let transform = |state_ids: &[&str]| proto::PTransform {
        spec: pardo(&proto::ParDoPayload {
            state_specs: state_ids
                .iter()
                .map(|id| (id.to_string(), ordered_list_spec()))
                .collect(),
            ..Default::default()
        }),
        ..Default::default()
    };
    ProcessBundleDescriptor {
        id: "desc_ordered_list_state_protocol".to_string(),
        state_api_service_descriptor: Some(ApiServiceDescriptor {
            url: endpoint.to_string(),
            ..Default::default()
        }),
        transforms: HashMap::from([("t_ordered".to_string(), transform(&["events"]))]),
        coders: HashMap::from([(
            "varint_coder".to_string(),
            coder("beam:coder:varint:v1", &[]),
        )]),
        ..Default::default()
    }
}

fn ordered_user_state(server: &StrictStateServer, instruction: &str) -> BundleUserState {
    let descriptor = ordered_list_descriptor(server.endpoint());
    let channel = StateClients::new("worker".to_string())
        .channel(instruction, &descriptor)
        .unwrap();
    common::bundle_user_state(&descriptor, channel, None)
}

fn bag_proto(transform_id: &str, state_id: &str, window: &[u8], key: &[u8]) -> StateKey {
    StateKey {
        r#type: Some(state_key::Type::BagUserState(state_key::BagUserState {
            transform_id: transform_id.to_string(),
            user_state_id: state_id.to_string(),
            window: window.to_vec(),
            key: key.to_vec(),
        })),
    }
}

#[test]
fn a_multi_page_bag_read_follows_continuation_tokens() {
    with_timeout("a_multi_page_bag_read_follows_continuation_tokens", || {
        let server = StrictStateServer::start();
        let cell = FullKey::bag("t_a", "state_accum", b"w", b"k");
        server.backend.preload(cell.clone(), &[1, 2, 3, 4, 5]);
        server.backend.set_page_size(2);

        let state = user_state(&server, "inst_pages");
        let items = state
            .scoped("t_a")
            .get_state("state_accum", b"w", b"k")
            .unwrap();

        assert_eq!(items, [[1u8], [2], [3], [4], [5]]);
        assert_eq!(
            server.backend.calls(),
            [
                Call::get_page(cell.clone(), b""),
                Call::get_page(cell.clone(), b"2"),
                Call::get_page(cell, b"4"),
            ]
        );
    });
}

#[test]
fn state_keys_keep_transform_state_id_window_and_key_apart() {
    with_timeout(
        "state_keys_keep_transform_state_id_window_and_key_apart",
        || {
            let server = StrictStateServer::start();
            let cells = [
                (("t_a", "state_accum", b"w1", b"k1"), 1),
                (("t_a", "state_other", b"w1", b"k1"), 2),
                (("t_a", "state_accum", b"w2", b"k1"), 3),
                (("t_b", "state_accum", b"w1", b"k1"), 4),
                (("t_a", "state_accum", b"w1", b"k2"), 5),
            ];
            for ((t, s, w, k), value) in cells {
                server.backend.preload(FullKey::bag(t, s, w, k), &[value]);
            }

            let state = user_state(&server, "inst_isolation");
            for ((t, s, w, k), value) in cells {
                assert_eq!(
                    state.scoped(t).get_state(s, w, k).unwrap(),
                    [[value]],
                    "{t}/{s}/{w:?}/{k:?}"
                );
            }

            // A write reaches exactly its own cell.
            state
                .scoped("t_b")
                .append_state("state_accum", b"w1", b"k1", vec![9])
                .unwrap();
            server.backend.take_calls();
            state.commit().unwrap();
            let written = FullKey::bag("t_b", "state_accum", b"w1", b"k1");
            assert_eq!(
                server.backend.calls(),
                [Call::append(written.clone(), &[9])]
            );
            assert_eq!(server.backend.stored(&written), Some(vec![4, 9]));
            assert_eq!(
                server
                    .backend
                    .stored(&FullKey::bag("t_a", "state_accum", b"w1", b"k1")),
                Some(vec![1])
            );
        },
    );
}

#[test]
fn a_runner_error_on_get_fails_the_whole_read_and_the_stream_recovers() {
    with_timeout("a_runner_error_on_get_fails_the_whole_read", || {
        let server = StrictStateServer::start();
        let cell = FullKey::bag("t_a", "state_accum", b"", b"k");
        server.backend.preload(cell.clone(), &[7]);
        server.backend.fail_next(Op::Get, None, "boom");

        let state = user_state(&server, "inst_err");
        let reader = state.scoped("t_a");
        assert_eq!(
            reader.get_state("state_accum", b"", b"k").unwrap_err(),
            UserStateError::Runner("Runner state error: boom".to_string())
        );
        // The failed read cached nothing, so the next read asks again and succeeds.
        assert_eq!(reader.get_state("state_accum", b"", b"k").unwrap(), [[7u8]]);
        assert_eq!(
            server.backend.calls(),
            [Call::get(cell.clone()), Call::get(cell)]
        );

        let server = StrictStateServer::start();
        let cell = FullKey::bag("t_a", "state_accum", b"", b"k");
        server.backend.preload(cell.clone(), &[1, 2, 3]);
        server.backend.set_page_size(1);
        server.backend.fail_next(Op::Get, Some(b"1"), "page gone");

        let state = user_state(&server, "inst_page_err");
        assert_eq!(
            state
                .scoped("t_a")
                .get_state("state_accum", b"", b"k")
                .unwrap_err(),
            UserStateError::Runner("Runner state error: page gone".to_string()),
            "a partial read must not be returned as the full value"
        );
        assert_eq!(
            server.backend.calls(),
            [
                Call::get_page(cell.clone(), b""),
                Call::get_page(cell, b"1")
            ]
        );
    });
}

#[test]
fn a_runner_error_on_append_fails_the_commit() {
    with_timeout("a_runner_error_on_append_fails_the_commit", || {
        let server = StrictStateServer::start();
        server.backend.fail_next(Op::Append, None, "quota exceeded");

        let state = user_state(&server, "inst_append_err");
        state
            .scoped("t_a")
            .append_state("state_accum", b"", b"k", vec![1])
            .unwrap();
        assert_eq!(
            state.commit().unwrap_err(),
            "Runner state error: quota exceeded"
        );
        assert_eq!(
            server
                .backend
                .stored(&FullKey::bag("t_a", "state_accum", b"", b"k")),
            None
        );
    });
}

#[test]
fn stream_pages_yields_each_page_in_order() {
    with_timeout("stream_pages_yields_each_page_in_order", || {
        let server = StrictStateServer::start();
        let cell = FullKey::bag("t_a", "state_accum", b"", b"k");
        server.backend.preload(cell.clone(), &[1, 2, 3, 4, 5]);
        server.backend.set_page_size(2);
        let channel = StateClients::new(String::new()).channel_to("inst_stream", server.endpoint());

        let mut pages = channel
            .stream_pages(bag_proto("t_a", "state_accum", b"", b"k"))
            .unwrap();
        assert_eq!(pages.next().unwrap().unwrap(), vec![1, 2]);
        assert_eq!(pages.next().unwrap().unwrap(), vec![3, 4]);
        assert_eq!(pages.next().unwrap().unwrap(), vec![5]);
        assert!(pages.next().is_none());
        assert!(pages.next().is_none());
        assert_eq!(
            server.backend.calls(),
            [
                Call::get_page(cell.clone(), b""),
                Call::get_page(cell.clone(), b"2"),
                Call::get_page(cell, b"4"),
            ]
        );
    });
}

#[test]
fn stream_pages_ends_after_a_runner_error() {
    with_timeout("stream_pages_ends_after_a_runner_error", || {
        let server = StrictStateServer::start();
        server.backend.preload(
            FullKey::Runner {
                key: b"tok".to_vec(),
            },
            &[1, 2, 3],
        );
        server.backend.set_page_size(2);
        server.backend.fail_next(Op::Get, Some(b"2"), "expired");
        let channel =
            StateClients::new(String::new()).channel_to("inst_stream_err", server.endpoint());

        // Runner-issued continuation tokens are read back under a `Runner` key.
        let pages: Vec<_> = channel
            .stream_runner_pages(b"tok")
            .unwrap()
            .map(|r| r.map_err(|e| e.to_string()))
            .collect();
        assert_eq!(
            pages,
            [
                Ok(vec![1, 2]),
                Err("Runner state error: expired".to_string())
            ]
        );
    });
}

#[test]
fn ordered_list_state_add_and_read_sorted() {
    with_timeout("ordered_list_state_add_and_read_sorted", || {
        let server = StrictStateServer::start();
        let state = ordered_user_state(&server, "inst_ordered_1");
        let reader = state.scoped("t_ordered");

        reader
            .append_ordered_list_state("events", b"w", b"k", 30, vec![3])
            .unwrap();
        reader
            .append_ordered_list_state("events", b"w", b"k", 10, vec![1])
            .unwrap();
        reader
            .append_ordered_list_state("events", b"w", b"k", 20, vec![2])
            .unwrap();

        // In-memory read sees local writes sorted by timestamp
        let entries = reader
            .get_ordered_list_state("events", b"w", b"k", i64::MIN, i64::MAX)
            .unwrap();
        assert_eq!(entries, vec![(10, vec![1]), (20, vec![2]), (30, vec![3])]);

        // Commit persists to server
        state.commit().unwrap();

        // A second bundle reads persisted entries from runner
        let state2 = ordered_user_state(&server, "inst_ordered_2");
        let reader2 = state2.scoped("t_ordered");
        let persisted_entries = reader2
            .get_ordered_list_state("events", b"w", b"k", i64::MIN, i64::MAX)
            .unwrap();
        assert_eq!(
            persisted_entries,
            vec![(10, vec![1]), (20, vec![2]), (30, vec![3])]
        );
    });
}

#[test]
fn ordered_list_state_read_range_and_clear_range() {
    with_timeout("ordered_list_state_read_range_and_clear_range", || {
        let server = StrictStateServer::start();
        let state = ordered_user_state(&server, "inst_ordered_range_1");
        let reader = state.scoped("t_ordered");

        reader
            .append_ordered_list_state("events", b"w", b"k", 10, vec![10])
            .unwrap();
        reader
            .append_ordered_list_state("events", b"w", b"k", 20, vec![20])
            .unwrap();
        reader
            .append_ordered_list_state("events", b"w", b"k", 30, vec![30])
            .unwrap();
        state.commit().unwrap();

        // New bundle reads range
        let state2 = ordered_user_state(&server, "inst_ordered_range_2");
        let reader2 = state2.scoped("t_ordered");

        let range_items = reader2
            .get_ordered_list_state("events", b"w", b"k", 15, 30)
            .unwrap();
        assert_eq!(range_items, vec![(20, vec![20])]);

        // Clear range [15, 25)
        reader2
            .clear_ordered_list_range("events", b"w", b"k", 15, 25)
            .unwrap();
        let after_clear_range = reader2
            .get_ordered_list_state("events", b"w", b"k", i64::MIN, i64::MAX)
            .unwrap();
        assert_eq!(after_clear_range, vec![(10, vec![10]), (30, vec![30])]);

        state2.commit().unwrap();

        // Verify persisted state after commit
        let state3 = ordered_user_state(&server, "inst_ordered_range_3");
        let reader3 = state3.scoped("t_ordered");
        let persisted_after_clear = reader3
            .get_ordered_list_state("events", b"w", b"k", i64::MIN, i64::MAX)
            .unwrap();
        assert_eq!(persisted_after_clear, vec![(10, vec![10]), (30, vec![30])]);
    });
}

/// A read of an empty or reversed range gives no entries and sends no request.
#[test]
fn ordered_list_state_read_of_an_empty_or_reversed_range_is_empty() {
    with_timeout(
        "ordered_list_state_read_of_an_empty_or_reversed_range_is_empty",
        || {
            let server = StrictStateServer::start();
            let state = ordered_user_state(&server, "inst_ordered_reversed");
            let reader = state.scoped("t_ordered");
            reader
                .append_ordered_list_state("events", b"w", b"k", 10, vec![10])
                .unwrap();
            reader
                .append_ordered_list_state("events", b"w", b"k", 20, vec![20])
                .unwrap();

            for (from, to) in [(20, 10), (10, 10)] {
                assert_eq!(
                    reader.get_ordered_list_state("events", b"w", b"k", from, to),
                    Ok(Vec::new()),
                    "range [{from}, {to})"
                );
            }
            assert_eq!(server.backend.take_calls(), []);
        },
    );
}
