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

//! Lazy paging, `read_later` prefetching, and partial-cache mutation safety for user state.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use beam::coders::{DefaultCoder, VarIntCoder};
use beam::pipeline::URN_PAR_DO;
use beam::transforms::{BagState, MapState, MultimapState, SetState, ValueState};
use beam_harness::state::{StateCache, StateClients, default_state_cache_bytes};
use beam_harness::user_state::{BundleUserState, UserStateCache};
use beam_model::fn_execution::ProcessBundleDescriptor;
use beam_model::pipeline::{self as proto, ApiServiceDescriptor, FunctionSpec};
use beam_test_utils::with_timeout;
use bytes::Bytes;
use prost::Message;

use crate::common::{self, WAIT};
use crate::state_mock::{FullKey, Op, StrictStateServer};

fn coder(urn: &str) -> proto::Coder {
    proto::Coder {
        spec: Some(FunctionSpec {
            urn: urn.to_string(),
            payload: Vec::new(),
        }),
        component_coder_ids: Vec::new(),
    }
}

fn state_spec(spec: proto::state_spec::Spec) -> proto::StateSpec {
    proto::StateSpec {
        protocol: None,
        spec: Some(spec),
    }
}

/// Transform `t` with a string bag, a varint bag, a string-to-string map, and a
/// string-to-varint multimap.
fn descriptor(endpoint: &str) -> ProcessBundleDescriptor {
    let payload = proto::ParDoPayload {
        state_specs: HashMap::from([
            (
                "str_bag".to_string(),
                state_spec(proto::state_spec::Spec::BagSpec(proto::BagStateSpec {
                    element_coder_id: "str".to_string(),
                })),
            ),
            (
                "num_bag".to_string(),
                state_spec(proto::state_spec::Spec::BagSpec(proto::BagStateSpec {
                    element_coder_id: "varint".to_string(),
                })),
            ),
            (
                "map".to_string(),
                state_spec(proto::state_spec::Spec::MapSpec(proto::MapStateSpec {
                    key_coder_id: "str".to_string(),
                    value_coder_id: "str".to_string(),
                })),
            ),
            (
                "multimap".to_string(),
                state_spec(proto::state_spec::Spec::MultimapSpec(
                    proto::MultimapStateSpec {
                        key_coder_id: "str".to_string(),
                        value_coder_id: "varint".to_string(),
                    },
                )),
            ),
        ]),
        ..Default::default()
    };
    ProcessBundleDescriptor {
        id: "desc_paging".to_string(),
        state_api_service_descriptor: Some(ApiServiceDescriptor {
            url: endpoint.to_string(),
            ..Default::default()
        }),
        transforms: HashMap::from([(
            "t".to_string(),
            proto::PTransform {
                spec: Some(FunctionSpec {
                    urn: URN_PAR_DO.to_string(),
                    payload: payload.encode_to_vec(),
                }),
                ..Default::default()
            },
        )]),
        coders: HashMap::from([
            ("varint".to_string(), coder("beam:coder:varint:v1")),
            ("str".to_string(), coder("beam:coder:string_utf8:v1")),
        ]),
        ..Default::default()
    }
}

fn bundle(
    server: &StrictStateServer,
    instruction: &str,
    cache: &Arc<StateCache>,
    token: Option<&'static [u8]>,
) -> BundleUserState {
    let descriptor = descriptor(server.endpoint());
    let channel = StateClients::new("worker".to_string())
        .channel(instruction, &descriptor)
        .unwrap();
    let cache = token.map(|token| UserStateCache {
        cache: Arc::clone(cache),
        token: Bytes::from_static(token),
    });
    common::bundle_user_state(&descriptor, channel, cache)
}

fn framed_str(s: &str) -> Vec<u8> {
    let mut out = Vec::new();
    VarIntCoder::encode_varint_to_vec(s.len() as i64, &mut out);
    out.extend_from_slice(s.as_bytes());
    out
}

fn encode_i64s(values: &[i64]) -> Vec<u8> {
    let mut out = Vec::new();
    for value in values {
        out.extend_from_slice(&DefaultCoder::encode(value).unwrap());
    }
    out
}

fn eventually(mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + WAIT;
    while !done() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    true
}

fn get_count(server: &StrictStateServer) -> usize {
    server
        .backend
        .calls()
        .into_iter()
        .filter(|c| c.op == Op::Get)
        .count()
}

#[test]
fn bag_iter_streams_pages_lazily_and_handles_cross_page_elements() {
    with_timeout(
        "bag_iter_streams_pages_lazily_and_handles_cross_page_elements",
        || {
            let server = StrictStateServer::start();
            let cell = FullKey::bag("t", "str_bag", b"w", b"k");
            let items = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];
            let raw: Vec<u8> = items.iter().flat_map(|s| framed_str(s)).collect();
            server.backend.preload(cell, &raw);
            // 3-byte pages split every string across multiple pages.
            server.backend.set_page_size(3);

            let cache = Arc::new(StateCache::default());
            let b1 = bundle(&server, "inst_lazy_1", &cache, Some(b"tok"));
            let mut bag = BagState::<String>::new(
                b1.scoped("t"),
                "str_bag",
                b"w".as_slice(),
                b"k".as_slice(),
            );

            // Reading just the first element stops early instead of fetching all ~15 pages.
            let first = bag.iter().unwrap().next().unwrap().unwrap();
            assert_eq!(first, "alpha");
            let calls_after_first = get_count(&server);
            assert!(
                calls_after_first <= 4,
                "early drop should stop fetching pages; saw {calls_after_first} GETs"
            );

            // Full scan returns every persisted element followed by bundle appends.
            bag.append(&"golf".to_string()).unwrap();
            let all: Vec<String> = bag.iter().unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(
                all,
                vec![
                    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf"
                ]
            );

            // Second read in the same bundle hits bundle memory with zero extra GETs.
            let calls_before_second = get_count(&server);
            let again = bag.read().unwrap();
            assert_eq!(again, all);
            assert_eq!(get_count(&server), calls_before_second);

            // After commit, a second bundle with the same token hits StateCache.
            b1.commit().unwrap();
            let calls_before_b2 = get_count(&server);
            let b2 = bundle(&server, "inst_lazy_2", &cache, Some(b"tok"));
            let bag2 = BagState::<String>::new(
                b2.scoped("t"),
                "str_bag",
                b"w".as_slice(),
                b"k".as_slice(),
            );
            let from_cache: Vec<String> = bag2.iter().unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(from_cache, all);
            assert_eq!(get_count(&server), calls_before_b2);
        },
    );
}

#[test]
fn partial_bag_read_then_append_does_not_corrupt_state_cache() {
    with_timeout(
        "partial_bag_read_then_append_does_not_corrupt_state_cache",
        || {
            let server = StrictStateServer::start();
            let cell = FullKey::bag("t", "num_bag", b"w", b"k");
            server
                .backend
                .preload(cell, &encode_i64s(&[1, 2, 3, 4, 5, 6, 7, 8]));
            server.backend.set_page_size(2);

            let cache = Arc::new(StateCache::default());
            let b1 = bundle(&server, "inst_partial_1", &cache, Some(b"tok"));
            let mut bag1 =
                BagState::<i64>::new(b1.scoped("t"), "num_bag", b"w".as_slice(), b"k".as_slice());

            // Read only one element from page 1, drop the iterator, then append and commit.
            let first = bag1.iter().unwrap().next().unwrap().unwrap();
            assert_eq!(first, 1);
            bag1.append(&9).unwrap();
            b1.commit().unwrap();

            // Next bundle with the same token must see all 9 values, not a truncated prefix.
            let b2 = bundle(&server, "inst_partial_2", &cache, Some(b"tok"));
            let bag2 =
                BagState::<i64>::new(b2.scoped("t"), "num_bag", b"w".as_slice(), b"k".as_slice());
            let all = bag2.read().unwrap();
            assert_eq!(all, vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);
        },
    );
}

#[test]
fn bag_larger_than_cache_streams_without_retaining_in_cache() {
    with_timeout(
        "bag_larger_than_cache_streams_without_retaining_in_cache",
        || {
            let server = StrictStateServer::start();
            let cell = FullKey::bag("t", "str_bag", b"w", b"k");
            let items: Vec<String> = (0..10).map(|i| format!("payload-{i:04}")).collect();
            let raw: Vec<u8> = items.iter().flat_map(|s| framed_str(s)).collect();
            server.backend.preload(cell, &raw);
            server.backend.set_page_size(16);

            // Cache holds at most 32 bytes, smaller than the ~130-byte bag.
            let cache = Arc::new(StateCache::new(32));
            let b1 = bundle(&server, "inst_big_1", &cache, Some(b"tok"));
            let bag1 = BagState::<String>::new(
                b1.scoped("t"),
                "str_bag",
                b"w".as_slice(),
                b"k".as_slice(),
            );

            let streamed: Vec<String> = bag1.iter().unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(streamed, items);
            b1.commit().unwrap();
            assert_eq!(cache.stats().entries, 0);
        },
    );
}

#[test]
fn value_read_stops_after_first_page_on_multipage_cell() {
    with_timeout(
        "value_read_stops_after_first_page_on_multipage_cell",
        || {
            let server = StrictStateServer::start();
            let cell = FullKey::bag("t", "num_bag", b"w", b"k");
            server
                .backend
                .preload(cell, &encode_i64s(&[42, 2, 3, 4, 5, 6, 7, 8]));
            server.backend.set_page_size(2);

            let cache = Arc::new(StateCache::default());
            let b = bundle(&server, "inst_val", &cache, Some(b"tok"));
            let bag =
                BagState::<i64>::new(b.scoped("t"), "num_bag", b"w".as_slice(), b"k".as_slice());
            let val = ValueState::new(bag);

            assert_eq!(val.read().unwrap(), Some(42));
            assert_eq!(
                get_count(&server),
                1,
                "ValueState::read should fetch only page 1"
            );
        },
    );
}

#[test]
fn read_later_sends_gets_before_read_and_avoids_duplicate_fetches() {
    with_timeout(
        "read_later_sends_gets_before_read_and_avoids_duplicate_fetches",
        || {
            let server = StrictStateServer::start();
            server.backend.preload(
                FullKey::bag("t", "num_bag", b"w", b"k1"),
                &encode_i64s(&[10, 20]),
            );
            server.backend.preload(
                FullKey::bag("t", "num_bag", b"w", b"k2"),
                &encode_i64s(&[30]),
            );
            server.backend.preload(
                FullKey::multimap("t", "map", b"w", b"mk", &framed_str("a")),
                &framed_str("v_a"),
            );
            server.backend.preload(
                FullKey::multimap("t", "map", b"w", b"mk", &framed_str("b")),
                &framed_str("v_b"),
            );

            let cache = Arc::new(StateCache::default());
            let b = bundle(&server, "inst_prefetch", &cache, None);
            let bag1 =
                BagState::<i64>::new(b.scoped("t"), "num_bag", b"w".as_slice(), b"k1".as_slice());
            let mut val2 = ValueState::new(BagState::<i64>::new(
                b.scoped("t"),
                "num_bag",
                b"w".as_slice(),
                b"k2".as_slice(),
            ));
            let map = MapState::<String, String>::new(
                b.scoped("t"),
                "map",
                b"w".as_slice(),
                b"mk".as_slice(),
            );

            bag1.read_later().unwrap();
            // Duplicate read_later is a no-op.
            bag1.read_later().unwrap();
            val2.read_later().unwrap();
            map.read_later(&"a".to_string()).unwrap();
            map.keys_read_later().unwrap();

            assert!(
                eventually(|| get_count(&server) == 4),
                "all 4 prefetched GETs should reach the runner before read(); saw {}",
                get_count(&server)
            );

            // Clearing val2 drops its prefetched reply cleanly.
            val2.clear().unwrap();
            assert_eq!(val2.read().unwrap(), None);

            // Consuming the prefetched replies issues zero duplicate GETs.
            assert_eq!(bag1.read().unwrap(), vec![10, 20]);
            assert_eq!(map.get(&"a".to_string()).unwrap(), Some("v_a".to_string()));
            let keys: BTreeSet<String> = map.keys().unwrap().into_iter().collect();
            assert_eq!(keys, BTreeSet::from(["a".to_string(), "b".to_string()]));
            assert_eq!(get_count(&server), 4);
        },
    );
}

#[test]
fn map_and_multimap_lazy_iterators_and_partial_read_mutations_stay_safe() {
    with_timeout(
        "map_and_multimap_lazy_iterators_and_partial_read_mutations_stay_safe",
        || {
            let server = StrictStateServer::start();
            for (k, v) in [("k1", "v1"), ("k2", "v2"), ("k3", "v3"), ("k4", "v4")] {
                server.backend.preload(
                    FullKey::multimap("t", "map", b"w", b"u", &framed_str(k)),
                    &framed_str(v),
                );
            }
            server.backend.preload(
                FullKey::multimap("t", "multimap", b"w", b"u", &framed_str("m")),
                &encode_i64s(&[1, 2, 3, 4, 5, 6]),
            );
            server.backend.set_page_size(2);

            let cache = Arc::new(StateCache::default());
            let b1 = bundle(&server, "inst_map_1", &cache, Some(b"tok"));
            let mut map1 = MapState::<String, String>::new(
                b1.scoped("t"),
                "map",
                b"w".as_slice(),
                b"u".as_slice(),
            );
            let mut mm1 = MultimapState::<String, i64>::new(
                b1.scoped("t"),
                "multimap",
                b"w".as_slice(),
                b"u".as_slice(),
            );

            // Partial key read + remove + insert in bundle 1 must not corrupt cached keys.
            let first_key = map1.keys_iter().unwrap().next().unwrap().unwrap();
            assert!(!first_key.is_empty());
            map1.remove(&"k2".to_string()).unwrap();
            map1.put(&"k5".to_string(), &"v5".to_string()).unwrap();

            // Partial multimap value read + append must not corrupt cached entry.
            let first_val = mm1
                .get_iter(&"m".to_string())
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            assert_eq!(first_val, 1);
            assert!(mm1.contains_key(&"m".to_string()).unwrap());
            mm1.put(&"m".to_string(), &7).unwrap();
            b1.commit().unwrap();

            // Next bundle with the same cache token sees exact full keys, entries, and values.
            let b2 = bundle(&server, "inst_map_2", &cache, Some(b"tok"));
            let map2 = MapState::<String, String>::new(
                b2.scoped("t"),
                "map",
                b"w".as_slice(),
                b"u".as_slice(),
            );
            let mm2 = MultimapState::<String, i64>::new(
                b2.scoped("t"),
                "multimap",
                b"w".as_slice(),
                b"u".as_slice(),
            );
            let set2 = SetState::new(MapState::<String, ()>::new(
                b2.scoped("t"),
                "map",
                b"w".as_slice(),
                b"u".as_slice(),
            ));

            let keys: BTreeSet<String> =
                map2.keys_iter().unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(
                keys,
                BTreeSet::from([
                    "k1".to_string(),
                    "k3".to_string(),
                    "k4".to_string(),
                    "k5".to_string()
                ])
            );
            let set_keys: BTreeSet<String> =
                set2.iter().unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(set_keys, keys);

            let entries: BTreeMap<String, String> = map2.entries().unwrap().into_iter().collect();
            assert_eq!(
                entries,
                BTreeMap::from([
                    ("k1".to_string(), "v1".to_string()),
                    ("k3".to_string(), "v3".to_string()),
                    ("k4".to_string(), "v4".to_string()),
                    ("k5".to_string(), "v5".to_string()),
                ])
            );

            let mm_vals: Vec<i64> = mm2
                .get_iter(&"m".to_string())
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(mm_vals, vec![1, 2, 3, 4, 5, 6, 7]);
        },
    );
}

#[test]
fn default_state_cache_bytes_is_positive() {
    assert!(default_state_cache_bytes() > 0);
}
