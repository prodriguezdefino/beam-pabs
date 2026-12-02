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

//! Tests for CoGroupByKey, KeyedPCollectionTuple, and relational joins.

use std::sync::Arc;

use crate::support;

use beam_core::coders::{BeamIterable, Coder, Context, DefaultCoder};
use beam_core::internals::RawUnionValue;
use beam_core::pipeline::{URN_FLATTEN, URN_GROUP_BY_KEY, URN_PAR_DO};
use beam_core::prelude::*;
use beam_core::schema::{FieldType, FieldValue};
use beam_core::transforms::display_data::DisplayDataBuilder;
use beam_core::transforms::{
    CoGroupByKey, FullOuterJoin, InnerJoin, KeyedPCollectionTuple, LeftJoin, RightJoin, TupleTag,
};
use beam_testing::{TestPipeline, passert};

fn encode_with<T, C: Coder<T>>(coder: &C, value: &T, context: Context) -> Vec<u8> {
    let mut buf = Vec::new();
    coder.encode(value, &mut buf, context).unwrap();
    buf
}

#[test]
fn raw_union_value_is_laid_out_as_a_kv_of_varint_and_bytes() {
    let value = RawUnionValue {
        tag: 42,
        value: vec![0xDE, 0xAD, 0xBE, 0xEF],
    };
    // The coder declares `beam:coder:kv:v1`. A runner decodes the bytes as
    // `KV<varint, bytes>`, so the layout must match exactly.
    assert_eq!(RawUnionValue::coder().urn(), "beam:coder:kv:v1");
    let nested = [0x2A, 0x04, 0xDE, 0xAD, 0xBE, 0xEF];
    assert_eq!(value.encode().unwrap(), nested);
    assert_eq!(
        value.encode().unwrap(),
        (42i32, vec![0xDEu8, 0xAD, 0xBE, 0xEF]).encode().unwrap()
    );
    for context in [Context::Nested, Context::WholeStream] {
        assert_eq!(
            encode_with(&RawUnionValue::coder(), &value, context),
            encode_with(
                &<(i32, Vec<u8>)>::coder(),
                &(42, vec![0xDE, 0xAD, 0xBE, 0xEF]),
                context
            ),
            "{context:?}"
        );
    }
    let mut elem = Vec::new();
    value.encode_element(&mut elem).unwrap();
    assert_eq!(elem, nested);

    assert_eq!(RawUnionValue::decode(&nested).unwrap(), value);
    assert_eq!(
        RawUnionValue::decode_element(&mut nested.as_slice()).unwrap(),
        value
    );
}

#[test]
fn raw_union_value_registers_the_kv_coder_proto() {
    let p = Pipeline::new();
    let id = RawUnionValue::register_coder(&p);
    assert_eq!(<(i32, Vec<u8>)>::register_coder(&p), id);
    assert_eq!(
        support::graph::coder_shape(&p.to_proto(), &id),
        "kv(varint,bytes)"
    );
}

/// Builds a `CoGbkResult` through its coder, from tag names and the encoded values of each tag.
fn cogbk_result(tag_names: &[&str], values_by_tag: Vec<Vec<Vec<u8>>>) -> CoGbkResult {
    let names: Vec<String> = tag_names.iter().map(|name| name.to_string()).collect();
    let entries: Vec<(i32, Vec<Vec<u8>>)> = values_by_tag
        .into_iter()
        .enumerate()
        .filter(|(_, values)| !values.is_empty())
        .map(|(index, values)| (i32::try_from(index).unwrap(), values))
        .collect();
    CoGbkResult::decode(&(names, entries).encode().unwrap()).unwrap()
}

fn sample_result() -> CoGbkResult {
    let values_by_tag = vec![
        vec![
            "Alice".to_string().encode().unwrap(),
            "Bob".to_string().encode().unwrap(),
        ],
        vec![95i64.encode().unwrap()],
    ];
    cogbk_result(&["names", "scores"], values_by_tag)
}

#[test]
fn tuple_tag_traits_do_not_require_bounds_on_the_value_type() {
    use std::collections::HashSet;

    struct Marker;

    let a = TupleTag::<Marker>::new("events");
    let b = a.clone();
    let c = TupleTag::<Marker>::new("other");
    assert_eq!(a.name(), "events");
    assert_eq!(a.to_string(), "events");
    assert_eq!(format!("{a:?}"), "TupleTag(\"events\")");
    assert_eq!(a, b);
    assert_ne!(a, c);

    let set = HashSet::from([a, b, c]);
    assert_eq!(set.len(), 2);
}

#[test]
fn cogbk_result_accessors_decode_each_tag() {
    let names_tag = TupleTag::<String>::new("names");
    let scores_tag = TupleTag::<i64>::new("scores");
    let unknown_tag = TupleTag::<i64>::new("unknown");

    let result = sample_result();
    assert_eq!(result.tag_names(), &["names", "scores"]);
    assert!(!result.is_empty());

    let names: BeamIterable<String> = result.get(&names_tag).expect("names tag lookup");
    assert_eq!(names.into_vec().unwrap(), vec!["Alice", "Bob"]);
    assert_eq!(result.get_vec(&scores_tag).unwrap(), vec![95]);
    assert_eq!(
        result.get_by_index::<i64>(1).unwrap().into_vec().unwrap(),
        vec![95]
    );
    // An index with no values gives an empty result, not an error.
    assert!(
        result
            .get_by_index::<i64>(7)
            .unwrap()
            .into_vec()
            .unwrap()
            .is_empty()
    );

    let err = result.get(&unknown_tag).unwrap_err();
    assert_eq!(
        err.to_string(),
        r#"Tag 'unknown' not found in CoGbkResult schema: ["names", "scores"]"#
    );

    // Bytes that do not decode report the tag index. 0xFF is a truncated VarInt.
    let broken = cogbk_result(&["n"], vec![vec![vec![0xFF]]]);
    let n_tag = TupleTag::<i64>::new("n");
    let err = broken.get_vec(&n_tag).unwrap_err();
    assert!(
        err.to_string()
            .starts_with("Failed to decode CoGbkResult value for tag index 0"),
        "{err}"
    );

    // A declared tag without values returns an empty vector.
    let empty = cogbk_result(&["a", "orders"], Vec::new());
    let orders_tag = TupleTag::<i64>::new("orders");
    assert!(empty.get_vec(&orders_tag).unwrap().is_empty());
    assert!(empty.is_empty());
}

#[test]
fn cogbk_result_bytes_are_the_declared_kv_layout() {
    let result = sample_result();
    assert_eq!(CoGbkResult::coder().urn(), "beam:coder:kv:v1");

    // The layout is `KV<iterable<string>, iterable<KV<varint, iterable<bytes>>>>`. Entries
    // are in dense tag order, so the wire format is deterministic.
    let as_kv = (
        vec!["names".to_string(), "scores".to_string()],
        vec![
            (
                0i32,
                vec![
                    "Alice".to_string().encode().unwrap(),
                    "Bob".to_string().encode().unwrap(),
                ],
            ),
            (1i32, vec![95i64.encode().unwrap()]),
        ],
    );
    let expected = as_kv.encode().unwrap();
    assert_eq!(result.encode().unwrap(), expected);
    for context in [Context::Nested, Context::WholeStream] {
        assert_eq!(
            encode_with(&CoGbkResult::coder(), &result, context),
            encode_with(
                &<(Vec<String>, Vec<(i32, Vec<Vec<u8>>)>)>::coder(),
                &as_kv,
                context
            ),
            "{context:?}"
        );
    }

    // Check the leading bytes: the iterable count (4-byte big-endian), then the
    // length-prefixed tag names.
    assert_eq!(
        &expected[..17],
        &[
            0, 0, 0, 2, 5, b'n', b'a', b'm', b'e', b's', 6, b's', b'c', b'o', b'r', b'e', b's'
        ]
    );

    let names_tag = TupleTag::<String>::new("names");
    let decoded = CoGbkResult::decode(&expected).unwrap();
    assert_eq!(decoded, result);
    assert_eq!(decoded.get_vec(&names_tag).unwrap(), vec!["Alice", "Bob"]);

    let p = Pipeline::new();
    let id = CoGbkResult::register_coder(&p);
    assert_eq!(
        support::graph::coder_shape(&p.to_proto(), &id),
        "kv(iterable(string_utf8),iterable(kv(varint,iterable(bytes))))"
    );
}

#[test]
fn cogbk_result_with_a_tag_index_outside_its_tags_does_not_decode() {
    for index in [1i32, -1] {
        let bytes = (vec!["a".to_string()], vec![(index, vec![vec![1u8]])])
            .encode()
            .unwrap();
        let err = CoGbkResult::decode(&bytes).unwrap_err();
        assert!(
            err.to_string()
                .contains(&format!("tag index {index} is outside its 1 tags")),
            "{err}"
        );
    }
}

#[test]
fn cogbk_expands_to_tag_flatten_gbk_construct_chain() {
    let p = Pipeline::new();
    let users = p.apply(
        "CreateUsers",
        Create::new(vec![(1i64, "Alice".to_string()), (2i64, "Bob".to_string())]),
    );
    let orders = p.apply(
        "CreateOrders",
        Create::new(vec![(1i64, 100i64), (1i64, 250i64), (3i64, 50i64)]),
    );

    let users_tag = TupleTag::<String>::new("users");
    let orders_tag = TupleTag::<i64>::new("orders");
    let grouped = KeyedPCollectionTuple::of(&users_tag, &users)
        .and(&orders_tag, &orders)
        .apply("JoinUsersOrders", CoGroupByKey::new());

    let proto = p.to_proto();

    // A separate ParDo in the scope of the CoGroupByKey tags each input.
    for (tag, source) in [
        ("JoinUsersOrders/Tag[users]", "CreateUsers/Reshuffle/Expand"),
        (
            "JoinUsersOrders/Tag[orders]",
            "CreateOrders/Reshuffle/Expand",
        ),
    ] {
        assert_eq!(
            support::graph::urn(support::graph::transform(&proto, tag)),
            URN_PAR_DO
        );
        assert_eq!(support::graph::input_producer_names(&proto, tag), [source]);
        assert_eq!(
            support::graph::output_coder(&proto, tag),
            "kv(varint,kv(varint,bytes))"
        );
    }
    // A Flatten merges the tagged collections.
    let flatten = "JoinUsersOrders/Flatten";
    assert_eq!(
        support::graph::urn(support::graph::transform(&proto, flatten)),
        URN_FLATTEN
    );
    assert_eq!(
        support::graph::input_producer_names(&proto, flatten),
        ["JoinUsersOrders/Tag[orders]", "JoinUsersOrders/Tag[users]"]
    );
    assert_eq!(
        support::graph::output_coder(&proto, flatten),
        "kv(varint,kv(varint,bytes))"
    );
    // A GroupByKey groups the merged collection.
    let gbk = "JoinUsersOrders/GroupByKey";
    assert_eq!(
        support::graph::urn(support::graph::transform(&proto, gbk)),
        URN_GROUP_BY_KEY
    );
    assert_eq!(support::graph::input_producer_names(&proto, gbk), [flatten]);
    assert_eq!(
        support::graph::output_coder(&proto, gbk),
        "kv(varint,iterable(kv(varint,bytes)))"
    );
    // A ParDo converts each group into a `CoGbkResult`.
    let construct = "JoinUsersOrders/ConstructCoGbkResult";
    assert_eq!(
        support::graph::urn(support::graph::transform(&proto, construct)),
        URN_PAR_DO
    );
    assert_eq!(
        support::graph::input_producer_names(&proto, construct),
        [gbk]
    );
    assert_eq!(
        support::graph::single_output(&proto, construct),
        grouped.id()
    );
    assert_eq!(
        support::graph::pcoll_coder(&proto, grouped.id()),
        "kv(varint,kv(iterable(string_utf8),iterable(kv(varint,iterable(bytes)))))"
    );
}

/// Returns `(key, sorted users, sorted orders)` for each grouped element.
fn flatten_result((k, res): (i64, CoGbkResult)) -> (i64, (Vec<String>, Vec<i64>)) {
    let users_tag = TupleTag::<String>::new("users");
    let orders_tag = TupleTag::<i64>::new("orders");
    let mut users = res.get_vec(&users_tag).unwrap();
    let mut orders = res.get_vec(&orders_tag).unwrap();
    users.sort();
    orders.sort();
    (k, (users, orders))
}

#[tokio::test]
async fn cogbk_groups_every_input_by_key() {
    let p = TestPipeline::new();
    let users = p.apply(
        "CreateUsers",
        Create::new(vec![(1i64, "Alice".to_string()), (2i64, "Bob".to_string())]),
    );
    let orders = p.apply(
        "CreateOrders",
        Create::new(vec![(1i64, 250i64), (1i64, 100i64), (3i64, 50i64)]),
    );
    let users_tag = TupleTag::<String>::new("users");
    let orders_tag = TupleTag::<i64>::new("orders");
    let grouped = KeyedPCollectionTuple::of(&users_tag, &users)
        .and(&orders_tag, &orders)
        .apply("Grouped", CoGroupByKey::new());
    let rows = grouped.apply("Flatten", Map::new(flatten_result));

    passert::that("AssertRows", &rows).contains_in_any_order([
        (1i64, (vec!["Alice".to_string()], vec![100i64, 250])),
        (2i64, (vec!["Bob".to_string()], vec![])),
        (3i64, (vec![], vec![50i64])),
    ]);
    p.run().await.expect("pipeline and assertions");
}

/// The values of a dynamic `Row` input decode with the schema of that input.
#[tokio::test]
async fn cogbk_decodes_dynamic_row_values_with_their_schema() {
    let schema = Arc::new(
        Schema::builder()
            .field("name", FieldType::string())
            .build()
            .expect("test schema"),
    );
    let user = |name: &str| {
        Row::new(
            Arc::clone(&schema),
            vec![Some(FieldValue::String(name.to_string()))],
        )
        .expect("the value matches the schema")
    };
    let p = TestPipeline::new();
    let users = p.apply(
        "CreateUsers",
        Create::new(vec![(1i64, user("Alice")), (2i64, user("Bob"))]),
    );
    let orders = p.apply("CreateOrders", Create::new(vec![(1i64, 250i64)]));
    let users_tag = TupleTag::<Row>::new("users");
    let orders_tag = TupleTag::<i64>::new("orders");
    let grouped = KeyedPCollectionTuple::of(&users_tag, &users)
        .and(&orders_tag, &orders)
        .apply("Grouped", CoGroupByKey::new());
    let names = grouped.apply(
        "Names",
        Map::new(move |(k, res): (i64, CoGbkResult)| {
            let users = res.get_vec(&users_tag).unwrap();
            let names: Vec<String> = users
                .iter()
                .map(|row| row.get_string("name").unwrap().unwrap().to_string())
                .collect();
            (k, (names, res.get_vec(&orders_tag).unwrap()))
        }),
    );

    passert::that("AssertNames", &names).contains_in_any_order([
        (1i64, (vec!["Alice".to_string()], vec![250i64])),
        (2i64, (vec!["Bob".to_string()], vec![])),
    ]);
    p.run().await.expect("pipeline and assertions");
}

#[test]
fn cogbk_display_data_names_the_transform_kind() {
    let cogbk = CoGroupByKey::new();
    let mut builder = DisplayDataBuilder::new();
    PTransform::<KeyedPCollectionTuple<i64>>::populate_display_data(&cogbk, &mut builder);
    let items: Vec<_> = builder
        .build()
        .into_iter()
        .map(|d| (d.key, d.value.to_string()))
        .collect();
    assert_eq!(
        items,
        [("transform".to_string(), "CoGroupByKey".to_string())]
    );
}

/// A duplicate tag is a construction error that `validate` returns; the tuple keeps the
/// first collection under the tag.
#[test]
fn keyed_tuple_rejects_duplicate_tags() {
    let p = Pipeline::new();
    let a = p.apply("A", Create::new(vec![(1i64, 1i64)]));
    let dup = TupleTag::<i64>::new("dup");
    let _ = KeyedPCollectionTuple::of(&dup, &a).and(&dup, &a);
    let err = p.validate().unwrap_err();
    assert!(
        err.to_string()
            .contains("duplicate tag 'dup' in KeyedPCollectionTuple"),
        "{err}"
    );
}

#[test]
fn cogbk_rejects_an_empty_tuple() {
    let p = Pipeline::new();
    let _ = KeyedPCollectionTuple::<i64>::empty(p.clone()).apply("Empty", CoGroupByKey::new());
    let err = p.validate().unwrap_err();
    assert!(
        err.to_string()
            .contains("the KeyedPCollectionTuple is empty"),
        "{err}"
    );
}

#[tokio::test]
async fn relational_joins_produce_exact_rows() {
    let p = TestPipeline::new();
    let left = p.apply(
        "Left",
        Create::new(vec![(1i64, "L1".to_string()), (2i64, "L2".to_string())]),
    );
    let right = p.apply(
        "Right",
        Create::new(vec![(1i64, 10i64), (1i64, 11i64), (3i64, 30i64)]),
    );
    let l1 = || "L1".to_string();

    let inner = left.apply("Inner", InnerJoin::new(&right));
    passert::that("AssertInner", &inner)
        .contains_in_any_order([(1i64, (l1(), 10i64)), (1, (l1(), 11))]);

    let left_joined = left.apply("LeftJoin", LeftJoin::new(&right));
    passert::that("AssertLeft", &left_joined).contains_in_any_order([
        (1i64, (l1(), Some(10i64))),
        (1, (l1(), Some(11))),
        (2, ("L2".to_string(), None)),
    ]);

    let right_joined = left.apply("RightJoin", RightJoin::new(&right));
    passert::that("AssertRight", &right_joined).contains_in_any_order([
        (1i64, (Some(l1()), 10i64)),
        (1, (Some(l1()), 11)),
        (3, (None, 30)),
    ]);

    let full = left.apply("FullOuter", FullOuterJoin::new(&right));
    passert::that("AssertFullOuter", &full).contains_in_any_order([
        (1i64, (Some(l1()), Some(10i64))),
        (1, (Some(l1()), Some(11))),
        (2, (Some("L2".to_string()), None)),
        (3, (None, Some(30))),
    ]);

    p.run().await.expect("pipeline and assertions");
}
