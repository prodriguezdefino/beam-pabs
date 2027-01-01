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

//! Tests of the `filter` parser and the configuration of the Iceberg read provider.

use std::collections::HashMap;
use std::sync::Arc;

use beam::io::iceberg::catalog::file_io;
use beam::io::iceberg::read::plan::plan_tasks;
use beam::io::iceberg::read::reader::read_task;
use beam::io::iceberg::storage::FileSystemStorageFactory;
use beam::io::iceberg::write::commit::{Commit, commit};
use beam::io::iceberg::write::encode::Encoder;
use beam::io::iceberg::write::files::TableWriter;
use beam::io::iceberg::write::table::prepare;
use beam::io::iceberg::{Catalog, ReadOptions, WriteOptions};
use beam::io::managed::urns;
use beam::schema::{Field, FieldType, FieldValue, Row, RowElement, Schema};
use beam_expansion::SchemaTransformProvider;
use beam_io_arrow::arrow_array::cast::AsArray;
use beam_io_arrow::arrow_array::types::Int64Type;
use beam_io_arrow::{FieldSelection, SchemaRowCodec};
use beam_io_iceberg_expansion::{
    IcebergReadConfig, IcebergReadProvider, IcebergWriteProvider, parse_filter,
};
use iceberg::CatalogBuilder;
use iceberg::expr::{Bind, Predicate, Reference};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{Datum, NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use tempfile::TempDir;

use crate::common::{CATALOG_URI, catalog_props};

fn non_null(name: &str, pred: Predicate) -> Predicate {
    Reference::new(name).is_not_null().and(pred)
}

fn read_config() -> IcebergReadConfig {
    IcebergReadConfig {
        table: "db.events".to_string(),
        catalog_properties: Some(catalog_props(&[("uri", CATALOG_URI)])),
        ..Default::default()
    }
}

fn read_error(config: IcebergReadConfig) -> String {
    config
        .read_options()
        .expect_err("configuration is not valid")
}

#[test]
fn filter_comparisons_and_logic() {
    let id = || Reference::new("id");
    let name = || Reference::new("name");
    let cases = [
        ("id = 5", id().equal_to(Datum::long(5))),
        ("id <> 5", non_null("id", id().not_equal_to(Datum::long(5)))),
        ("5 < id", non_null("id", id().greater_than(Datum::long(5)))),
        (
            "id <= -2",
            non_null("id", id().less_than_or_equal_to(Datum::long(-2))),
        ),
        (
            "2.5 >= id",
            non_null("id", id().less_than_or_equal_to(Datum::double(2.5))),
        ),
        (
            "id > 1 AND (name = 'a' OR NOT name IS NULL)",
            non_null("id", id().greater_than(Datum::long(1)))
                .and(name().equal_to(Datum::string("a")).or(name().is_not_null())),
        ),
        ("name IS NOT NULL", name().is_not_null()),
        ("NOT name IS NOT NULL", name().is_null()),
        ("id IN (1, 2)", id().is_in([Datum::long(1), Datum::long(2)])),
        (
            "id NOT IN (3)",
            non_null("id", id().is_not_in([Datum::long(3)])),
        ),
        ("name LIKE 'ab%'", name().starts_with(Datum::string("ab"))),
        (
            "name NOT LIKE 'ab%'",
            non_null("name", name().not_starts_with(Datum::string("ab"))),
        ),
        ("name LIKE 'ab'", name().equal_to(Datum::string("ab"))),
        (
            "name NOT LIKE 'ab'",
            non_null("name", name().not_equal_to(Datum::string("ab"))),
        ),
        (
            "t.flag = true",
            Reference::new("t.flag").equal_to(Datum::bool(true)),
        ),
        (
            "NOT (id = 5 AND name = 'a')",
            non_null("id", id().not_equal_to(Datum::long(5)))
                .or(non_null("name", name().not_equal_to(Datum::string("a")))),
        ),
        (
            "NOT (id < 5 OR name LIKE 'ab%')",
            non_null("id", id().greater_than_or_equal_to(Datum::long(5))).and(non_null(
                "name",
                name().not_starts_with(Datum::string("ab")),
            )),
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(parse_filter(sql), Ok(expected), "{sql}");
    }
}

#[test]
fn filter_bare_boolean_columns() {
    let flag = || Reference::new("flag");
    let nested = || Reference::new("t.active");
    let id = || Reference::new("id");
    let cases = [
        ("flag", flag().equal_to(Datum::bool(true))),
        ("(flag)", flag().equal_to(Datum::bool(true))),
        ("t.active", nested().equal_to(Datum::bool(true))),
        ("NOT flag", flag().equal_to(Datum::bool(false))),
        (
            "flag AND id > 1",
            flag()
                .equal_to(Datum::bool(true))
                .and(non_null("id", id().greater_than(Datum::long(1)))),
        ),
        (
            "id = 1 OR NOT t.active",
            id().equal_to(Datum::long(1))
                .or(nested().equal_to(Datum::bool(false))),
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(parse_filter(sql), Ok(expected), "{sql}");
    }
}

#[test]
fn filter_nan_predicates() {
    let score = || Reference::new("score");
    let nested = || Reference::new("t.score");
    let flag = || Reference::new("flag");
    let cases = [
        ("score IS NAN", score().is_nan()),
        ("score is nan", score().is_nan()),
        ("score IS NOT NAN", non_null("score", score().is_not_nan())),
        ("score Is Not NaN", non_null("score", score().is_not_nan())),
        ("NOT score IS NAN", non_null("score", score().is_not_nan())),
        ("NOT score IS NOT NAN", score().is_nan()),
        ("score = NaN", score().is_nan()),
        ("NaN = score", score().is_nan()),
        ("score != NaN", non_null("score", score().is_not_nan())),
        ("score <> nan", non_null("score", score().is_not_nan())),
        ("NaN != score", non_null("score", score().is_not_nan())),
        ("t.score IS NAN", nested().is_nan()),
        (
            "score IS NOT NAN AND flag",
            non_null("score", score().is_not_nan()).and(flag().equal_to(Datum::bool(true))),
        ),
        (
            "name = 'score IS NAN'",
            Reference::new("name").equal_to(Datum::string("score IS NAN")),
        ),
        (
            "name = 'NaN'",
            Reference::new("name").equal_to(Datum::string("NaN")),
        ),
        (
            "\"NaN\" = 1",
            Reference::new("NaN").equal_to(Datum::long(1)),
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(parse_filter(sql), Ok(expected), "{sql}");
    }
}

#[test]
fn filter_typed_date_time_and_timestamp_literals() {
    let day = || Reference::new("day");
    let clock = || Reference::new("clock");
    let ts = || Reference::new("ts");
    let date = Datum::date_from_str("2024-01-15").unwrap();
    let date2 = Datum::date_from_str("2024-01-16").unwrap();
    let time_sec = Datum::time_from_str("12:34:56").unwrap();
    let time_micro = Datum::time_from_str("12:34:56.789012").unwrap();
    let ts_naive = Datum::timestamp_from_str("2024-01-15T12:34:56").unwrap();
    let ts_naive_micro = Datum::timestamp_from_str("2024-01-15T12:34:56.123456").unwrap();
    let ts_utc = Datum::timestamptz_from_str("2024-01-15T12:34:56Z").unwrap();
    let ts_offset = Datum::timestamptz_from_str("2024-01-15T12:34:56.123456+02:00").unwrap();
    let cases = [
        ("day = DATE '2024-01-15'", day().equal_to(date.clone())),
        (
            "DATE '2024-01-15' < day",
            non_null("day", day().greater_than(date.clone())),
        ),
        (
            "day IN (DATE '2024-01-15', DATE '2024-01-16')",
            day().is_in([date, date2]),
        ),
        (
            "clock >= TIME '12:34:56'",
            non_null("clock", clock().greater_than_or_equal_to(time_sec.clone())),
        ),
        (
            "clock < TIME '12:34:56.789012'",
            non_null("clock", clock().less_than(time_micro)),
        ),
        (
            "clock = TIME WITHOUT TIME ZONE '12:34:56'",
            clock().equal_to(time_sec),
        ),
        (
            "ts = TIMESTAMP '2024-01-15T12:34:56'",
            ts().equal_to(ts_naive.clone()),
        ),
        (
            "ts >= TIMESTAMP '2024-01-15 12:34:56.123456'",
            non_null("ts", ts().greater_than_or_equal_to(ts_naive_micro)),
        ),
        (
            "ts = TIMESTAMP WITHOUT TIME ZONE '2024-01-15 12:34:56'",
            ts().equal_to(ts_naive),
        ),
        (
            "ts > TIMESTAMP '2024-01-15T12:34:56Z'",
            non_null("ts", ts().greater_than(ts_utc.clone())),
        ),
        (
            "ts <= TIMESTAMP '2024-01-15 12:34:56.123456+02:00'",
            non_null("ts", ts().less_than_or_equal_to(ts_offset.clone())),
        ),
        (
            "ts = TIMESTAMP WITH TIME ZONE '2024-01-15 12:34:56Z'",
            ts().equal_to(ts_utc),
        ),
        (
            "ts = TIMESTAMPTZ '2024-01-15T12:34:56.123456+02:00'",
            ts().equal_to(ts_offset),
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(parse_filter(sql), Ok(expected), "{sql}");
    }
}

#[test]
fn filter_rejects_other_forms() {
    for sql in [
        "id = ",
        "id = 1 extra",
        "id + 1 = 2",
        "id = other",
        "1 = 2",
        "name LIKE '%ab'",
        "name LIKE 'a_b'",
        "name LIKE 'a%b%'",
        "id * 2",
        "NaN",
        "NaN = NaN",
        "1 IS NAN",
        "IS NAN",
        "score < NaN",
        "score >= NaN",
        "score IN (NaN)",
        "day = DATE 'not-a-date'",
        "clock = TIME '25:00:00'",
        "clock = TIME WITH TIME ZONE '12:00:00Z'",
        "ts = TIMESTAMP '2024-01-15'",
        "ts = TIMESTAMP WITH TIME ZONE '2024-01-15 12:00:00'",
        "ts = TIMESTAMP WITHOUT TIME ZONE '2024-01-15T12:00:00Z'",
        "id = INT '1'",
    ] {
        let error = parse_filter(sql).expect_err(sql);
        assert!(
            error.starts_with(&format!("Invalid filter '{sql}'")),
            "{error}"
        );
    }
}

#[test]
fn read_options_accept_a_full_configuration() {
    let config = IcebergReadConfig {
        keep: Some(vec!["id".to_string()]),
        filter: Some("id > 3".to_string()),
        snapshot_id: Some(7),
        batch_size: Some(100),
        ..read_config()
    };
    config.read_options().expect("configuration is valid");
}

#[test]
fn read_options_reject_conflicts_and_bad_values() {
    let cases = [
        (
            IcebergReadConfig {
                table: " ".to_string(),
                ..read_config()
            },
            "Set table",
        ),
        (
            IcebergReadConfig {
                keep: Some(vec!["a".to_string()]),
                drop: Some(vec!["b".to_string()]),
                ..read_config()
            },
            "Set at most one of keep and drop",
        ),
        (
            IcebergReadConfig {
                snapshot_id: Some(1),
                as_of_timestamp_millis: Some(2),
                ..read_config()
            },
            "Set at most one of snapshot_id and as_of_timestamp_millis",
        ),
        (
            IcebergReadConfig {
                batch_size: Some(0),
                ..read_config()
            },
            "batch_size must be positive, got 0",
        ),
        (
            IcebergReadConfig {
                config_properties: Some(catalog_props(&[("a", "b")])),
                ..read_config()
            },
            "config_properties is not supported",
        ),
        (
            IcebergReadConfig {
                filter: Some("id +".to_string()),
                ..read_config()
            },
            "Invalid filter 'id +'",
        ),
    ];
    for (config, expected) in cases {
        let error = read_error(config);
        assert!(error.starts_with(expected), "{error}");
    }
}

#[test]
fn providers_answer_the_managed_iceberg_urns() {
    assert_eq!(
        IcebergReadProvider.managed_identifiers(),
        [urns::ICEBERG_READ]
    );
    assert_eq!(
        IcebergWriteProvider.managed_identifiers(),
        [urns::ICEBERG_WRITE]
    );
    assert!(IcebergReadProvider.input_tags().is_empty());
    assert_eq!(IcebergReadProvider.output_tags(), ["output", "errors"]);
}

#[test]
fn required_columns_drop_the_not_null_guard_on_bind() {
    let required = Arc::new(
        IcebergSchema::builder()
            .with_fields([
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "score", Type::Primitive(PrimitiveType::Double)).into(),
            ])
            .build()
            .expect("schema"),
    );
    for (sql, bare) in [
        ("id <> 5", Reference::new("id").not_equal_to(Datum::long(5))),
        ("id < 5", Reference::new("id").less_than(Datum::long(5))),
        (
            "id <= 5",
            Reference::new("id").less_than_or_equal_to(Datum::long(5)),
        ),
        ("id > 5", Reference::new("id").greater_than(Datum::long(5))),
        (
            "id >= 5",
            Reference::new("id").greater_than_or_equal_to(Datum::long(5)),
        ),
        (
            "id NOT IN (5)",
            Reference::new("id").is_not_in([Datum::long(5)]),
        ),
        (
            "name NOT LIKE 'ab%'",
            Reference::new("name").not_starts_with(Datum::string("ab")),
        ),
        ("score IS NOT NAN", Reference::new("score").is_not_nan()),
    ] {
        let bound = parse_filter(sql)
            .expect(sql)
            .bind(Arc::clone(&required), true)
            .expect("bind");
        let expected = bare.bind(Arc::clone(&required), true).expect("bind bare");
        assert_eq!(bound, expected, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_filter_leaves_out_null_rows_under_three_valued_logic() {
    let warehouse = TempDir::new().expect("temp warehouse");
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(FileSystemStorageFactory))
        .load(
            "test",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                format!("file://{}", warehouse.path().display()),
            )]),
        )
        .await
        .expect("memory catalog");

    let table = "ns.nullable_events";
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("id", FieldType::int64()),
            Field::nullable("num", FieldType::int64()),
            Field::nullable("small", FieldType::int32()),
            Field::nullable("name", FieldType::string()),
            Field::nullable("flag", FieldType::boolean()),
            Field::nullable("score", FieldType::double()),
            Field::nullable("fscore", FieldType::float()),
        ])
        .expect("valid schema"),
    );
    let write_opts = WriteOptions::new(Catalog::rest("http://unused"), table);
    let info = prepare(&catalog, &write_opts, &schema)
        .await
        .expect("table prepared");
    let writer = TableWriter::new(&info, None).expect("writer");
    let encoder = Encoder::new(
        Arc::clone(&schema),
        &FieldSelection::All,
        writer.metadata().current_schema(),
    )
    .expect("encoder");
    let codec = SchemaRowCodec::new(Arc::clone(&schema));
    let rows = vec![
        RowElement::Row(
            Row::new(
                Arc::clone(&schema),
                vec![
                    Some(FieldValue::Int64(0)),
                    Some(FieldValue::Int64(1)),
                    Some(FieldValue::Int32(1)),
                    Some(FieldValue::String("ab1".to_string())),
                    Some(FieldValue::Boolean(true)),
                    Some(FieldValue::Double(1.0)),
                    Some(FieldValue::Float(1.0)),
                ],
            )
            .expect("row 0"),
        ),
        RowElement::Row(
            Row::new(
                Arc::clone(&schema),
                vec![
                    Some(FieldValue::Int64(1)),
                    Some(FieldValue::Int64(5)),
                    Some(FieldValue::Int32(5)),
                    Some(FieldValue::String("xy1".to_string())),
                    Some(FieldValue::Boolean(false)),
                    Some(FieldValue::Double(f64::NAN)),
                    Some(FieldValue::Float(5.0)),
                ],
            )
            .expect("row 1"),
        ),
        RowElement::Row(
            Row::new(
                Arc::clone(&schema),
                vec![
                    Some(FieldValue::Int64(2)),
                    Some(FieldValue::Int64(10)),
                    Some(FieldValue::Int32(10)),
                    None,
                    None,
                    None,
                    None,
                ],
            )
            .expect("row 2"),
        ),
        RowElement::Row(
            Row::new(
                Arc::clone(&schema),
                vec![
                    Some(FieldValue::Int64(3)),
                    None,
                    None,
                    Some(FieldValue::String("ab2".to_string())),
                    None,
                    Some(FieldValue::Double(5.0)),
                    Some(FieldValue::Float(10.0)),
                ],
            )
            .expect("row 3"),
        ),
    ];
    let (_, batch) = encoder
        .encode(&codec, &rows)
        .expect("encode")
        .batch
        .expect("batch");
    let files = writer
        .write(file_io([]), "null-filter-test".to_string(), vec![batch])
        .await
        .expect("write");
    let read_base = ReadOptions::new(Catalog::rest("http://unused"), table);
    let ident = read_base.table_ident().expect("ident");
    let Commit::New(_) = commit(
        &catalog,
        &ident,
        files.clone(),
        &vec![writer.partition_spec_id(); files.len()],
    )
    .await
    .expect("commit") else {
        panic!("expected new snapshot");
    };

    let cases: &[(&str, &[i64])] = &[
        ("num < 5", &[0]),
        ("num <= 5", &[0, 1]),
        ("5 > num", &[0]),
        ("5 >= num", &[0, 1]),
        ("num > 5", &[2]),
        ("num >= 5", &[1, 2]),
        ("num = 5", &[1]),
        ("num <> 5", &[0, 2]),
        ("num != 5", &[0, 2]),
        ("small > -3000000000", &[0, 1, 2]),
        ("small >= -3000000000", &[0, 1, 2]),
        ("NOT (small <= -3000000000)", &[0, 1, 2]),
        ("small < 3000000000", &[0, 1, 2]),
        ("fscore > -1e100", &[0, 1, 3]),
        ("fscore >= -1e100", &[0, 1, 3]),
        ("num IN (1, 10)", &[0, 2]),
        ("num NOT IN (1, 10)", &[1]),
        ("num IS NULL", &[3]),
        ("num IS NOT NULL", &[0, 1, 2]),
        ("num IS NULL OR num < 5", &[0, 3]),
        ("name LIKE 'ab%'", &[0, 3]),
        ("name NOT LIKE 'ab%'", &[1]),
        ("NOT (name LIKE 'ab%')", &[1]),
        ("NOT (name NOT LIKE 'ab%')", &[0, 3]),
        ("name LIKE 'ab1'", &[0]),
        ("name NOT LIKE 'ab1'", &[1, 3]),
        ("flag", &[0]),
        ("NOT flag", &[1]),
        ("NOT (num = 5)", &[0, 2]),
        ("NOT (num < 5)", &[1, 2]),
        ("NOT (num >= 5)", &[0]),
        ("NOT (num IN (1, 10))", &[1]),
        ("NOT (num NOT IN (1, 10))", &[0, 2]),
        ("NOT (num IS NULL)", &[0, 1, 2]),
        ("NOT (num IS NOT NULL)", &[3]),
        ("NOT (num = 5 AND name = 'xy1')", &[0, 2, 3]),
        ("NOT (num = 10 AND name = 'xy1')", &[0, 1, 3]),
        ("NOT (num = 5 OR name = 'ab2')", &[0]),
        ("score IS NAN", &[1]),
        ("score IS NOT NAN", &[0, 3]),
        ("score != NaN", &[0, 3]),
        ("NOT (score IS NAN)", &[0, 3]),
        ("NOT (score IS NOT NAN)", &[1]),
        ("NOT (score != NaN)", &[1]),
    ];

    for &(sql, expected) in cases {
        let filter = parse_filter(sql).expect(sql);
        let opts = read_base.clone().with_filter(filter);
        let tasks = plan_tasks(&catalog, &opts, &FieldSelection::All)
            .await
            .expect(sql);
        let mut ids = Vec::new();
        for task in tasks {
            for batch in read_task(&file_io([]), &task, 1024).await.expect(sql) {
                ids.extend(
                    batch
                        .column(0)
                        .as_primitive::<Int64Type>()
                        .values()
                        .iter()
                        .copied(),
                );
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, expected, "SQL filter: {sql}");
    }
}
