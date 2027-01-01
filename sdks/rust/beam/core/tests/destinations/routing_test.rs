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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam_core::coders::{PaneInfo, WindowedHeader};
use beam_core::destinations::{
    Direct, DirectRouting, Keyed, ResolveCache, RouteKeyFn, RoutingError, RoutingMode, Sharding,
    encode_key_bytes, encode_key_fn, resolve_decoded, row_route, template_resolve,
};
use beam_core::schema::{FieldType, FieldValue, Row, RowElement, Schema};

type Routing = DirectRouting<String, &'static str>;

#[test]
fn a_second_routing_setting_is_an_error() {
    let route: RouteKeyFn<String> = encode_key_fn(|s: &String| s.len() as i64);
    let routed = Routing::replace(
        Ok(Routing::Static),
        DirectRouting::Route {
            route,
            resolve: "r",
        },
    );
    assert!(routed.is_ok());
    let twice = Routing::replace(routed, DirectRouting::Template("t_{x}".to_string()));
    assert_eq!(twice.err(), Some(RoutingError::AlreadySet));
    let keyed = Routing::into_keyed(Ok(DirectRouting::Template("t".to_string())), "r");
    assert_eq!(keyed.err(), Some(RoutingError::AlreadySet));
    assert_eq!(
        Routing::into_keyed(Ok(Routing::Static), "r").ok(),
        Some("r")
    );
}

#[test]
fn a_new_element_type_keeps_only_a_static_routing() {
    let retyped = Routing::retype::<i64>(Ok(Routing::Static));
    assert!(matches!(retyped, Ok(DirectRouting::Static)));
    let template = Routing::retype::<i64>(Ok(DirectRouting::Template("t_{x}".to_string())));
    assert_eq!(template.err(), Some(RoutingError::InputChanged));
    let twice = Routing::retype::<i64>(Err(RoutingError::AlreadySet));
    assert_eq!(twice.err(), Some(RoutingError::AlreadySet));
}

#[test]
fn split_writes_the_key_of_each_input_mode() {
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let route: RouteKeyFn<String> = encode_key_fn(|s: &String| s.clone());
    let mut key = vec![9];
    let (record, routed) = Direct::split("abc".to_string(), Some(&route), &header, &mut key);
    routed.unwrap();
    let mut expected = Vec::new();
    encode_key_bytes(&"abc".to_string(), &mut expected).unwrap();
    assert_eq!(
        (record.as_str(), key.as_slice()),
        ("abc", expected.as_slice())
    );

    let (_, routed) = Direct::split("abc".to_string(), None, &header, &mut key);
    routed.unwrap();
    assert!(key.is_empty());

    let (record, routed) = Keyed::<i64>::split((7_i64, "v".to_string()), None, &header, &mut key);
    routed.unwrap();
    encode_key_bytes(&7_i64, &mut expected).unwrap();
    assert_eq!(
        (record.as_str(), key.as_slice()),
        ("v", expected.as_slice())
    );
}

#[test]
fn the_resolve_cache_calls_resolve_once_and_marks_the_first_use_in_a_bundle() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let mut cache = ResolveCache::new(resolve_decoded(
        "t".to_string(),
        move |k: &String, b: &String| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(format!("{b}_{k}"))
        },
    ));
    let mut key = Vec::new();
    encode_key_bytes(&"eu".to_string(), &mut key).unwrap();
    cache.start_bundle();
    let first = cache.get(&key).unwrap();
    let again = cache.get(&key).unwrap();
    cache.start_bundle();
    let next_bundle = cache.get(&key).unwrap();
    assert_eq!(first.name.as_str(), "t_eu");
    assert_eq!(
        (
            first.first_in_bundle,
            again.first_in_bundle,
            next_bundle.first_in_bundle
        ),
        (true, false, true)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn sharding_spreads_batches_evenly() {
    let sharding = Sharding::new(4);
    let mut next = 6;
    let shards: Vec<u32> = (0..8).map(|_| sharding.shard(&mut next)).collect();
    assert_eq!(shards, vec![2, 3, 0, 1, 2, 3, 0, 1]);
    assert_eq!(Sharding::new(0).shards(), 1);
}

#[test]
fn shard_ids_span_the_full_byte_range() {
    let sharding = Sharding::new(32);
    let mut next = 0;
    let ids: Vec<[u8; 8]> = (0..32).map(|_| sharding.shard_id(&mut next)).collect();
    let mut quarters = [0_usize; 4];
    for id in &ids {
        quarters[usize::from(id[0] >> 6)] += 1;
    }
    assert_eq!(quarters, [8, 8, 8, 8]);
    assert_eq!(ids[0][0], 0x04);
    assert_eq!(ids[31][0], 0xfc);
}

#[test]
fn row_route_and_template_resolve_handle_decoded_and_encoded_rows() {
    let schema = Arc::new(
        Schema::builder()
            .field("region", FieldType::string())
            .build()
            .expect("test schema"),
    );
    let route: RouteKeyFn<Row> = Arc::new(|row, _header, key| {
        key.clear();
        key.extend_from_slice(row.get_string("region")?.unwrap_or_default().as_bytes());
        Ok(())
    });
    let adapted = row_route(route, Arc::clone(&schema));
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let row = Row::new(schema, vec![Some(FieldValue::String("eu".to_string()))]).unwrap();
    let encoded = row.to_row_bytes().unwrap();

    let mut from_row = Vec::new();
    adapted(&RowElement::Row(row), &header, &mut from_row).unwrap();
    let mut from_bytes = Vec::new();
    adapted(&RowElement::Encoded(encoded), &header, &mut from_bytes).unwrap();

    assert_eq!(from_row, b"eu");
    assert_eq!(from_bytes, b"eu");
    let resolve = template_resolve();
    assert_eq!(resolve(&from_bytes).unwrap(), "eu");
}
