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

//! Integration tests for the Unified Display Data architecture in `beam-core`.
//!
//! Tests verify display data collection, typed values, protocol buffer conversion,
//! round-trip decoding and transform integration. `options_snapshot_test.rs` tests the
//! display data of pipeline options.

use std::collections::HashMap;
use std::time::Duration;

use beam_core::pipeline::{Pipeline, ResourceHints};
use beam_core::prelude::*;
use beam_core::transforms::display_data::{
    DisplayDataBuilder, DisplayDataItem, DisplayDataValue, URN_DISPLAY_DATA_LABELLED,
};
use beam_core::transforms::{
    BatchElements, BroadcastInnerJoin, BroadcastLeftJoin, CoGbkResult, CoGroupByKey, Filter,
    FlatMap, FullOuterJoin, InnerJoin, Inspect, KeyedPCollectionTuple, LeftJoin, Map, Partition,
    PeriodicImpulse, Reshuffle, RightJoin, TryMap, TryPTransform, TupleTag, WithResourceHints,
    WithResourceHintsExt, expand_as,
};
use beam_core::values::{PBegin, PCollectionList};
use beam_model::pipeline as proto;

#[test]
fn test_builder_typed_items() {
    let mut builder = DisplayDataBuilder::with_namespace("test_ns");
    builder
        .add_text("str_key", "hello")
        .add_text_with_label("str_labeled", "world", "World Label")
        .add_integer("int_key", 42)
        .add_integer_with_label("int_labeled", 100, "Century")
        .add_boolean("bool_key", true)
        .add_boolean_with_label("bool_labeled", false, "Flag")
        .add_float("float_key", 12.5)
        .add_float_with_label("float_labeled", 99.5, "CustomLabel");

    let items = builder.build();
    assert_eq!(items.len(), 8);

    assert_eq!(items[0].key, "str_key");
    assert_eq!(items[0].namespace, "test_ns");
    assert_eq!(items[0].item_type(), "STRING");
    assert_eq!(items[0].value, DisplayDataValue::Text("hello".to_string()));
    assert_eq!(items[0].label, None);

    assert_eq!(items[1].key, "str_labeled");
    assert_eq!(items[1].label.as_deref(), Some("World Label"));

    assert_eq!(items[2].key, "int_key");
    assert_eq!(items[2].item_type(), "INTEGER");
    assert_eq!(items[2].value, DisplayDataValue::Integer(42));

    assert_eq!(items[4].key, "bool_key");
    assert_eq!(items[4].item_type(), "BOOLEAN");
    assert_eq!(items[4].value, DisplayDataValue::Boolean(true));

    assert_eq!(items[6].key, "float_key");
    assert_eq!(items[6].item_type(), "FLOAT");
    assert_eq!(items[6].value, DisplayDataValue::Float(12.5));
}

#[test]
fn test_proto_roundtrip_labelled() {
    let original = vec![
        DisplayDataItem::text("k1", "ns1", "val1").with_label("Label 1"),
        DisplayDataItem::integer("k2", "ns1", 999),
        DisplayDataItem::boolean("k3", "ns2", true),
        DisplayDataItem::float("k4", "ns2", 1.25),
    ];

    for item in original {
        let proto = item.to_proto();
        assert_eq!(proto.urn, URN_DISPLAY_DATA_LABELLED);

        let decoded = DisplayDataItem::from_proto(&proto).expect("failed to decode proto");
        assert_eq!(decoded.key, item.key);
        assert_eq!(decoded.namespace, item.namespace);
        assert_eq!(decoded.item_type(), item.item_type());
        assert_eq!(decoded.value, item.value);
        assert_eq!(decoded.label, item.label);
    }
}

#[test]
fn test_proto_non_labelled_urn_fallback() {
    let custom_proto = proto::DisplayData {
        urn: "beam:display_data:custom:v1".to_string(),
        payload: b"custom payload".to_vec(),
    };

    let item = DisplayDataItem::from_proto(&custom_proto).expect("decode fallback");
    assert_eq!(item.key, "beam:display_data:custom:v1");
    assert_eq!(item.namespace, "urn");
    assert_eq!(
        item.value,
        DisplayDataValue::Text("custom payload".to_string())
    );
}

struct CustomTransformWithoutDisplayData;

impl PTransform<PCollection<i64>> for CustomTransformWithoutDisplayData {
    type Output = PCollection<i64>;

    fn expand(self, input: &PCollection<i64>) -> Self::Output {
        input.apply("Double", Map::new(|x: i64| x * 2))
    }
}

struct CustomTransformWithDisplayData {
    multiplier: i64,
}

impl PTransform<PCollection<i64>> for CustomTransformWithDisplayData {
    type Output = PCollection<i64>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_integer("multiplier", self.multiplier);
    }

    fn expand(self, input: &PCollection<i64>) -> Self::Output {
        let mult = self.multiplier;
        input.apply("Multiply", Map::new(move |x: i64| x * mult))
    }
}

#[test]
fn test_display_data_optionality_on_custom_transforms() {
    let p = Pipeline::new();
    let col = p.apply("Create", Create::new(vec![1i64, 2, 3]));

    // Transforms using the default hook compile without display data.
    let res1 = col.apply(
        "CustomTransformWithoutDisplayData",
        CustomTransformWithoutDisplayData,
    );
    assert!(!res1.id().is_empty());

    // Transforms overriding `populate_display_data` record it automatically.
    let res2 = col.apply(
        "CustomTransformWithDisplayData",
        CustomTransformWithDisplayData { multiplier: 10 },
    );
    assert!(!res2.id().is_empty());

    let components = p.to_proto().components.expect("components present");
    assert!(display_data_for(&components, "CustomTransformWithoutDisplayData").is_empty());
    assert_eq!(
        display_data_for(&components, "CustomTransformWithDisplayData")
            .get("multiplier")
            .map(String::as_str),
        Some("10")
    );
}

/// Decodes display data for the named transform in the pipeline protocol buffer.
fn display_data_for(components: &proto::Components, unique_name: &str) -> HashMap<String, String> {
    let transform = components
        .transforms
        .values()
        .find(|t| t.unique_name == unique_name)
        .unwrap_or_else(|| {
            let present: Vec<&str> = components
                .transforms
                .values()
                .map(|t| t.unique_name.as_str())
                .collect();
            panic!("no transform named '{unique_name}'; pipeline has {present:?}")
        });

    let mut items = HashMap::new();
    for raw in &transform.display_data {
        let item = DisplayDataItem::from_proto(raw).expect("display data must decode");
        assert!(
            items
                .insert(item.key.clone(), item.value.to_string())
                .is_none(),
            "duplicate display data key '{}' on '{unique_name}'",
            item.key
        );
    }
    items
}

/// Transforms expanding to a `ParDo` must attach display data directly to the `ParDo` node.
#[test]
fn test_par_do_transforms_attach_display_data_to_their_proto_node() {
    let p = Pipeline::new();
    let col = p.apply(
        "Create",
        Create::new(vec!["hello".to_string(), "world".to_string()]),
    );
    let filtered = col.apply("FilterNonEmpty", Filter::new(|s: &String| !s.is_empty()));
    let split = filtered.apply(
        "SplitChars",
        FlatMap::new(|s: String| s.chars().map(|c| c.to_string()).collect::<Vec<_>>()),
    );
    let mapped = split.apply("Upper", Map::new(|s: String| s.to_uppercase()));
    let _inspected = mapped.apply("InspectElements", Inspect::new(|_: &String| {}));

    let components = p.to_proto().components.expect("components present");

    for (unique_name, kind) in [
        ("FilterNonEmpty", "Filter"),
        ("SplitChars", "FlatMap"),
        ("Upper", "Map"),
        ("InspectElements", "Inspect"),
    ] {
        let items = display_data_for(&components, unique_name);

        assert_eq!(
            items.get("transform").map(String::as_str),
            Some(kind),
            "'{unique_name}' should report its transform kind; got {items:?}"
        );
    }
}

#[test]
fn test_composite_and_wrapper_transforms_record_display_data() {
    let p = Pipeline::new();
    let left = p.apply("Left", Create::new(vec![("a".to_string(), 1i64)]));
    let right = p.apply("Right", Create::new(vec![("a".to_string(), 2i64)]));

    let _ = KeyedPCollectionTuple::of(&TupleTag::new("left"), &left)
        .and(&TupleTag::new("right"), &right)
        .apply("CoGbk", CoGroupByKey::new());
    let _ = left.apply("Inner", InnerJoin::new(&right));
    let _ = left.apply("LeftOuter", LeftJoin::new(&right));
    let _ = left.apply("RightOuter", RightJoin::new(&right));
    let _ = left.apply("FullOuter", FullOuterJoin::new(&right));
    let _ = left.apply("BcastInner", BroadcastInnerJoin::new(&right));
    let _ = left.apply("BcastLeft", BroadcastLeftJoin::new(&right));

    let numbers = p.apply("Numbers", Create::new(vec![1i64, 2, 3]));
    let _ = numbers.apply("Parts", Partition::new(3, |x: &i64| (*x as usize) % 3));
    let _ = numbers.apply(
        "Batched",
        BatchElements::new(2, 5).with_max_batch_duration(Duration::from_secs(1)),
    );
    let _ = p.apply(
        "Ticks",
        PeriodicImpulse::new(Duration::from_millis(500))
            .with_max_read_time(Duration::from_secs(2))
            .with_limit(4),
    );
    let _ = numbers.apply("Shuffled", Reshuffle::new().with_num_buckets(7));
    let _ = numbers.apply("Total", CombineGlobally::new(Sum::new()).with_fanout(3));
    let _ = left.apply(
        "TotalPerKey",
        CombinePerKey::new(Sum::new()).with_hot_key_fanout(4),
    );

    let components = p.to_proto().components.expect("components present");
    for (unique_name, kind) in [
        ("CoGbk", "CoGroupByKey"),
        ("Inner", "InnerJoin"),
        ("LeftOuter", "LeftJoin"),
        ("RightOuter", "RightJoin"),
        ("FullOuter", "FullOuterJoin"),
        ("BcastInner", "BroadcastInnerJoin"),
        ("BcastLeft", "BroadcastLeftJoin"),
    ] {
        let items = display_data_for(&components, unique_name);
        assert_eq!(items.get("transform").map(String::as_str), Some(kind));
    }

    let parts = display_data_for(&components, "Parts");
    assert_eq!(
        parts.get("transform").map(String::as_str),
        Some("Partition")
    );
    assert_eq!(parts.get("num_partitions").map(String::as_str), Some("3"));
    assert!(!parts.contains_key("num_outputs"));
    assert!(!parts.contains_key("output_tag_0"));

    let batched = display_data_for(&components, "Batched");
    assert_eq!(
        batched.get("transform").map(String::as_str),
        Some("BatchElements")
    );
    assert_eq!(batched.get("min_batch_size").map(String::as_str), Some("2"));
    assert_eq!(batched.get("max_batch_size").map(String::as_str), Some("5"));
    assert_eq!(
        batched.get("max_batch_duration").map(String::as_str),
        Some("1s")
    );

    let ticks = display_data_for(&components, "Ticks");
    assert_eq!(
        ticks.get("transform").map(String::as_str),
        Some("PeriodicImpulse")
    );
    assert_eq!(ticks.get("interval_ms").map(String::as_str), Some("500"));
    assert_eq!(
        ticks.get("max_read_time_ms").map(String::as_str),
        Some("2000")
    );
    assert_eq!(ticks.get("limit").map(String::as_str), Some("4"));
    assert!(!ticks.contains_key("start"));

    let shuffled = display_data_for(&components, "Shuffled");
    assert_eq!(
        shuffled.get("transform").map(String::as_str),
        Some("Reshuffle")
    );
    assert_eq!(shuffled.get("num_buckets").map(String::as_str), Some("7"));

    for (unique_name, kind, fanout) in [
        ("Total", "CombineGlobally", "3"),
        ("TotalPerKey", "CombinePerKey", "4"),
    ] {
        let items = display_data_for(&components, unique_name);
        assert_eq!(items.get("transform").map(String::as_str), Some(kind));
        assert!(
            items.get("combine_fn").is_some_and(|f| f.contains("Sum")),
            "{unique_name}: {items:?}"
        );
        assert_eq!(items.get("fanout").map(String::as_str), Some(fanout));
    }
}

#[test]
fn test_display_data_typed_json_serialization() {
    let int_item = DisplayDataItem::integer("num_workers", "beam:option:worker:v1", 4);
    let int_json = serde_json::to_value(&int_item).expect("Serialize to JSON");
    assert_eq!(int_json["type"], "INTEGER");
    assert_eq!(int_json["value"], serde_json::json!(4)); // Integer value must remain numeric.

    let bool_item = DisplayDataItem::boolean("streaming", "beam:option:core:v1", true);
    let bool_json = serde_json::to_value(&bool_item).expect("Serialize to JSON");
    assert_eq!(bool_json["type"], "BOOLEAN");
    assert_eq!(bool_json["value"], serde_json::json!(true)); // Boolean value must remain boolean.

    let float_item = DisplayDataItem::float("threshold", "custom:ns", 12.5);
    let float_json = serde_json::to_value(&float_item).expect("Serialize to JSON");
    assert_eq!(float_json["type"], "FLOAT");
    assert_eq!(float_json["value"], serde_json::json!(12.5));

    let str_item = DisplayDataItem::text("name", "custom:ns", "val");
    let str_json = serde_json::to_value(&str_item).expect("Serialize to JSON");
    assert_eq!(str_json["type"], "STRING");
    assert_eq!(str_json["value"], serde_json::json!("val"));

    // Verify deserialization back to `DisplayDataItem`.
    let roundtripped_int: DisplayDataItem =
        serde_json::from_value(int_json).expect("Deserialize int item");
    assert_eq!(roundtripped_int.value, DisplayDataValue::Integer(4));
    assert_eq!(roundtripped_int.item_type(), "INTEGER");
}

struct FallibleTransform {
    factor: i64,
}

impl TryPTransform<PCollection<i64>> for FallibleTransform {
    type Output = PCollection<i64>;
    type Error = &'static str;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_integer("factor", self.factor);
    }

    fn try_expand(self, input: &PCollection<i64>) -> Result<PCollection<i64>, Self::Error> {
        let factor = self.factor;
        Ok(input.apply("Scale", Map::new(move |x: i64| x * factor)))
    }
}

struct InheritingWrapper {
    multiplier: i64,
}

impl PTransform<PCollection<i64>> for InheritingWrapper {
    type Output = PCollection<i64>;

    fn expand(self, input: &PCollection<i64>) -> PCollection<i64> {
        expand_as(
            input,
            CustomTransformWithDisplayData {
                multiplier: self.multiplier,
            },
        )
    }
}

struct OverridingWrapper {
    multiplier: i64,
}

impl PTransform<PCollection<i64>> for OverridingWrapper {
    type Output = PCollection<i64>;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text("wrapper", "custom");
    }

    fn expand(self, input: &PCollection<i64>) -> PCollection<i64> {
        expand_as(
            input,
            CustomTransformWithDisplayData {
                multiplier: self.multiplier,
            },
        )
    }
}

struct NestedInheritingWrapper {
    multiplier: i64,
}

impl PTransform<PCollection<i64>> for NestedInheritingWrapper {
    type Output = PCollection<i64>;

    fn expand(self, input: &PCollection<i64>) -> PCollection<i64> {
        expand_as(
            input,
            InheritingWrapper {
                multiplier: self.multiplier,
            },
        )
    }
}

struct FallibleRootTransform {
    seed: i64,
}

impl TryPTransform<PBegin> for FallibleRootTransform {
    type Output = PCollection<i64>;
    type Error = &'static str;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_integer("seed", self.seed);
    }

    fn try_expand(self, input: &PBegin) -> Result<PCollection<i64>, Self::Error> {
        Ok(input.apply("Create", Create::new(vec![self.seed])))
    }
}

struct FallibleListTransform {
    label: &'static str,
}

impl TryPTransform<PCollectionList<i64>> for FallibleListTransform {
    type Output = PCollection<i64>;
    type Error = &'static str;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text("list_label", self.label);
    }

    fn try_expand(self, input: &PCollectionList<i64>) -> Result<PCollection<i64>, Self::Error> {
        Ok(input.apply("Flatten", Flatten::new()))
    }
}

struct FallibleTupleTransform {
    label: &'static str,
}

impl TryPTransform<KeyedPCollectionTuple<String>> for FallibleTupleTransform {
    type Output = PCollection<(String, CoGbkResult)>;
    type Error = &'static str;

    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text("tuple_label", self.label);
    }

    fn try_expand(
        self,
        input: &KeyedPCollectionTuple<String>,
    ) -> Result<Self::Output, Self::Error> {
        Ok(input.apply("CoGbk", CoGroupByKey::new()))
    }
}

#[test]
fn test_try_apply_resource_hints_and_expand_as_display_data() {
    let p = Pipeline::new();
    let col = p
        .try_apply("FallibleRoot", FallibleRootTransform { seed: 42 })
        .expect("fallible root expands");
    let _ = col
        .try_apply("Fallible", FallibleTransform { factor: 5 })
        .expect("fallible transform expands");
    let hints = ResourceHints::new()
        .with_min_ram("4GB")
        .expect("valid min_ram");
    let _ = col
        .try_apply(
            "HintedFallible",
            WithResourceHints::new(FallibleTransform { factor: 6 }, hints.clone()),
        )
        .expect("hinted fallible transform expands");
    let _ = col.apply(
        "Hinted",
        CustomTransformWithDisplayData { multiplier: 7 }.with_resource_hints(hints.clone()),
    );
    let _ = col.apply(
        "HintedInheriting",
        InheritingWrapper { multiplier: 8 }.with_resource_hints(hints.clone()),
    );
    let _ = col.apply("Inherited", InheritingWrapper { multiplier: 3 });
    let _ = col.apply("NestedInherited", NestedInheritingWrapper { multiplier: 4 });
    let _ = col.apply("Overridden", OverridingWrapper { multiplier: 9 });
    let _ = col.apply(
        "TryMapped",
        TryMap::new(|x: &i64| -> Result<i64, &'static str> { Ok(*x) }),
    );
    let _ = col.apply(
        "HintedTryMapped",
        TryMap::new(|x: &i64| -> Result<i64, &'static str> { Ok(*x) })
            .with_resource_hints(hints.clone()),
    );
    let _ = col.apply(
        "HintedParts",
        Partition::new(2, |x: &i64| (*x as usize) % 2).with_resource_hints(hints),
    );
    let _ = PCollectionList::of(col.clone())
        .try_apply("FallibleList", FallibleListTransform { label: "l" })
        .expect("fallible list expands");
    let keyed = col.apply("Key", Map::new(|x: i64| ("k".to_string(), x)));
    let _ = KeyedPCollectionTuple::of(&TupleTag::new("v"), &keyed)
        .try_apply("FallibleTuple", FallibleTupleTransform { label: "t" })
        .expect("fallible tuple expands");

    let components = p.to_proto().components.expect("components present");
    assert_eq!(
        display_data_for(&components, "FallibleRoot")
            .get("seed")
            .map(String::as_str),
        Some("42")
    );
    assert_eq!(
        display_data_for(&components, "Fallible")
            .get("factor")
            .map(String::as_str),
        Some("5")
    );
    assert_eq!(
        display_data_for(&components, "HintedFallible")
            .get("factor")
            .map(String::as_str),
        Some("6")
    );
    assert_eq!(
        display_data_for(&components, "Hinted")
            .get("multiplier")
            .map(String::as_str),
        Some("7")
    );
    assert_eq!(
        display_data_for(&components, "HintedInheriting")
            .get("multiplier")
            .map(String::as_str),
        Some("8")
    );
    assert_eq!(
        display_data_for(&components, "Inherited")
            .get("multiplier")
            .map(String::as_str),
        Some("3")
    );
    assert_eq!(
        display_data_for(&components, "NestedInherited")
            .get("multiplier")
            .map(String::as_str),
        Some("4")
    );
    let overridden = display_data_for(&components, "Overridden");
    assert_eq!(
        overridden.get("wrapper").map(String::as_str),
        Some("custom")
    );
    assert!(!overridden.contains_key("multiplier"));

    for name in ["TryMapped", "HintedTryMapped"] {
        let try_mapped = display_data_for(&components, name);
        assert_eq!(
            try_mapped.get("transform").map(String::as_str),
            Some("TryMap")
        );
        assert_eq!(try_mapped.get("num_outputs").map(String::as_str), Some("2"));
        assert_eq!(
            try_mapped.get("output_tag_0").map(String::as_str),
            Some("errors")
        );
        assert_eq!(
            try_mapped.get("output_tag_1").map(String::as_str),
            Some("output")
        );
    }

    let hinted_parts = display_data_for(&components, "HintedParts");
    assert_eq!(
        hinted_parts.get("transform").map(String::as_str),
        Some("Partition")
    );
    assert_eq!(
        hinted_parts.get("num_partitions").map(String::as_str),
        Some("2")
    );
    assert!(!hinted_parts.contains_key("num_outputs"));
    assert!(!hinted_parts.contains_key("output_tag_0"));

    assert_eq!(
        display_data_for(&components, "FallibleList")
            .get("list_label")
            .map(String::as_str),
        Some("l")
    );
    assert_eq!(
        display_data_for(&components, "FallibleTuple")
            .get("tuple_label")
            .map(String::as_str),
        Some("t")
    );
}
