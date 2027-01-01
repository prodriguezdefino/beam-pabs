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

//! Output coders of the core transforms that keep their elements: the elements keep the
//! coder of the input, so a [`Row`] keeps its schema without a `with_row_schema` call.

use beam_core::coders::{
    URN_ITERABLE, URN_KV, URN_LENGTH_PREFIX, URN_ROW, URN_STRING_UTF8, coder_urn,
};
use beam_core::internals::PipelineInternals;
use beam_core::pipeline::Pipeline;
use beam_core::schema::{FieldType, FieldValue, Row, Schema};
use beam_core::transforms::{
    Create, Filter, Flatten, GroupByKey, Inspect, Map, Partition, Reshuffle, WithKeys,
};
use beam_core::values::{PCollection, PCollectionList};

fn schema() -> Schema {
    Schema::builder()
        .field("id", FieldType::int64())
        .nullable_field("name", FieldType::string())
        .build()
        .expect("test schema")
}

fn rows(p: &Pipeline) -> PCollection<Row> {
    let schema = schema();
    let rows: Vec<Row> = (0..3)
        .map(|id| {
            Row::new(
                schema.clone().into(),
                vec![Some(FieldValue::Int64(id)), None],
            )
            .unwrap()
        })
        .collect();
    p.apply("Rows", Create::new(rows)).with_row_schema(&schema)
}

/// The component coder ids of `coder_id`, after a check of its URN.
fn components(p: &Pipeline, coder_id: &str, urn: &str) -> Vec<String> {
    let inner = p.lock();
    let coder = &inner.components.coders[coder_id];
    assert_eq!(coder_urn(coder), urn, "coder {coder_id}");
    coder.component_coder_ids.clone()
}

#[test]
fn pass_through_transforms_keep_the_row_coder() {
    let p = Pipeline::new();
    let input = rows(&p);
    let filtered = input.apply("Filter", Filter::new(|_: &Row| true));
    let inspected = filtered.apply("Inspect", Inspect::new(|_: &Row| {}));
    let reshuffled = inspected.apply("Reshuffle", Reshuffle::new());
    let parts = reshuffled.apply("Partition", Partition::new(2, |_: &Row| 0));
    let flattened = parts.apply("Flatten", Flatten::new());

    for output in [&filtered, &inspected, &reshuffled, &flattened] {
        assert_eq!(output.coder_id(), input.coder_id(), "{}", output.id());
        assert_eq!(output.row_schema().as_deref(), Some(&schema()));
    }
}

#[test]
fn with_keys_and_group_by_key_build_their_coders_from_the_input() {
    let p = Pipeline::new();
    let input = rows(&p);
    let keyed = input.apply("Key", WithKeys::new(|_: &Row| 7i32));
    let [key, value] = components(&p, &keyed.coder_id(), URN_KV)
        .try_into()
        .unwrap();
    assert_eq!(value, input.coder_id());

    let grouped = keyed.apply("Group", GroupByKey::new());
    let [grouped_key, values] = components(&p, &grouped.coder_id(), URN_KV)
        .try_into()
        .unwrap();
    assert_eq!(grouped_key, key);
    assert_eq!(components(&p, &values, URN_ITERABLE), [input.coder_id()]);
}

#[test]
fn flatten_takes_the_coder_of_the_first_input() {
    let p = Pipeline::new();
    let first = rows(&p);
    let second = p.apply("More", Create::new(Vec::<Row>::new()));
    let flattened =
        PCollectionList::from_vec(p, vec![first.clone(), second]).apply("Flatten", Flatten::new());
    assert_eq!(flattened.coder_id(), first.coder_id());
}

#[test]
fn create_takes_the_schema_of_its_rows() {
    let p = Pipeline::new();
    let schema = schema();
    let row = |id| {
        Row::new(
            schema.clone().into(),
            vec![Some(FieldValue::Int64(id)), None],
        )
        .unwrap()
    };

    let rows = p.apply("Rows", Create::new(vec![row(1), row(2)]));
    assert_eq!(rows.row_schema().as_deref(), Some(&schema));

    let keyed = p.apply("Keyed", Create::new(vec![("a".to_string(), row(1))]));
    let [_, value] = components(&p, &keyed.coder_id(), URN_KV)
        .try_into()
        .unwrap();
    assert_eq!(value, rows.coder_id());
}

#[test]
fn a_row_collection_without_a_schema_fails_validation() {
    use beam_core::pipeline::PipelineError;

    let p = Pipeline::new();
    // No element gives the schema, so the coder has none.
    let rows = p.apply("Empty", Create::new(Vec::<Row>::new()));
    assert!(matches!(
        p.validate(),
        Err(PipelineError::SchemalessRowCoder { .. })
    ));

    let _ = rows.with_row_schema(&schema());
    p.validate().expect("a row coder with a schema is valid");
}

#[test]
fn a_clone_created_before_with_row_schema_observes_the_live_coder_and_schema() {
    let p = Pipeline::new();
    let rows = p.apply("Empty", Create::new(Vec::<Row>::new()));
    let before = rows.clone();
    let initial_coder_id = before.coder_id();
    assert!(before.row_schema().is_none());

    let schema = schema();
    let updated = rows.with_row_schema(&schema);
    assert_ne!(updated.coder_id(), initial_coder_id);
    assert_eq!(before.coder_id(), updated.coder_id());
    assert_eq!(before.row_schema().as_deref(), Some(&schema));
    assert_eq!(before.as_row_elements().coder_id(), updated.coder_id());
    assert!(format!("{before:?}").contains(&updated.coder_id()));
}

#[test]
fn with_value_row_schema_sets_value_coder_and_keeps_key_coder() {
    let val_schema = schema();
    let key_schema = Schema::builder()
        .field("k", FieldType::string())
        .build()
        .expect("key schema");

    let p = Pipeline::new();
    let keyed = p
        .apply("EmptyKeyed", Create::new(Vec::<(String, Row)>::new()))
        .with_value_row_schema(&val_schema);
    let [key_id, val_id] = components(&p, &keyed.coder_id(), URN_KV)
        .try_into()
        .unwrap();
    assert_eq!(
        coder_urn(&p.lock().components.coders[&key_id]),
        URN_STRING_UTF8
    );
    assert_eq!(val_id, p.register_row_coder(&val_schema));

    // A `(Row, Row)` collection keeps the key's existing row coder.
    let key_rows = p
        .apply("KeyRows", Create::new(Vec::<Row>::new()))
        .with_row_schema(&key_schema);
    let row_keyed = key_rows
        .apply("Pair", Map::new(|k: Row| (k.clone(), k)))
        .with_coder_derived_from(&key_rows, |pipeline, key_coder| {
            let placeholder = pipeline.register_row_coder(&key_schema);
            pipeline.register_coder(URN_KV, vec![key_coder.to_string(), placeholder])
        })
        .with_value_row_schema(&val_schema);
    let [rk_key, rk_val] = components(&p, &row_keyed.coder_id(), URN_KV)
        .try_into()
        .unwrap();
    assert_eq!(rk_key, key_rows.coder_id());
    assert_eq!(rk_val, p.register_row_coder(&val_schema));

    p.validate().expect("keyed row collections validate");
}

#[test]
fn row_schema_reads_schema_from_any_pcollection_type() {
    let p = Pipeline::new();
    let row_elements = rows(&p).as_row_elements();
    assert_eq!(row_elements.row_schema().as_deref(), Some(&schema()));

    let ints = p.apply("Ints", Create::new(vec![1i64, 2]));
    assert!(ints.row_schema().is_none());
}

#[test]
fn create_on_rows_registers_no_schemaless_row_coder() {
    let p = Pipeline::new();
    let _ = rows(&p);
    let inner = p.lock();
    let has_schemaless_row = inner.components.coders.values().any(|coder| {
        coder
            .spec
            .as_ref()
            .is_some_and(|spec| spec.urn == URN_ROW && spec.payload.is_empty())
    });
    assert!(
        !has_schemaless_row,
        "Create on Row must not leak a schemaless row coder into components.coders"
    );
}

#[test]
fn with_value_row_schema_peels_length_prefixed_kv_coder() {
    let key_schema = Schema::builder()
        .field("k", FieldType::string())
        .build()
        .expect("key schema");
    let val_schema = schema();

    let p = Pipeline::new();
    let key_rows = p
        .apply("KeyRows", Create::new(Vec::<Row>::new()))
        .with_row_schema(&key_schema);
    let lp_kv = key_rows
        .apply("Pair", Map::new(|k: Row| (k.clone(), k)))
        .with_coder_derived_from(&key_rows, |pipeline, key_coder| {
            let placeholder = pipeline.register_row_coder(&key_schema);
            let kv = pipeline.register_coder(URN_KV, vec![key_coder.to_string(), placeholder]);
            pipeline.register_coder(URN_LENGTH_PREFIX, vec![kv])
        })
        .with_value_row_schema(&val_schema);

    let [rk_key, rk_val] = components(&p, &lp_kv.coder_id(), URN_KV)
        .try_into()
        .unwrap();
    assert_eq!(rk_key, key_rows.coder_id());
    assert_eq!(rk_val, p.register_row_coder(&val_schema));
    p.validate().expect("length-prefixed keyed rows validate");
}
