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

//! Routed Parquet writes: `Write::with_destination` and a `WriteRows` template.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use beam::prelude::*;
use beam::schema::{BeamRow, FieldType, FieldValue, Row, Schema};
use beam::transforms::Reshuffle;
use beam_io_parquet::parquetio;
use beam_testing::{TestPipeline, passert};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "beam_parquet_routed_{tag}_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, rel: &str) -> String {
        self.0.join(rel).to_string_lossy().into_owned()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, BeamRow)]
struct RegionalEvent {
    id: i64,
    region: String,
}

#[tokio::test]
async fn write_with_destination_routes_typed_records_to_per_region_files() {
    let dir = TempDir::new("typed");
    let items = vec![
        RegionalEvent {
            id: 1,
            region: "us".into(),
        },
        RegionalEvent {
            id: 2,
            region: "eu".into(),
        },
        RegionalEvent {
            id: 3,
            region: "us".into(),
        },
    ];

    let write_p = TestPipeline::new();
    let files = write_p.apply("Create", Create::new(items)).apply(
        "WriteByRegion",
        parquetio::Write::<RegionalEvent>::new(dir.path("events"))
            .with_destination(
                |e: &RegionalEvent| e.region.clone(),
                |region: &String, base: &str| Ok(format!("{base}/{region}/part")),
            )
            .without_sharding(),
    );
    passert::that("Files", &files).contains_in_any_order(vec![
        dir.path("events/eu/part.parquet"),
        dir.path("events/us/part.parquet"),
    ]);
    write_p
        .run()
        .await
        .expect("routed Parquet write must succeed");

    let read_p = TestPipeline::new();
    let us = read_p.apply(
        "ReadUs",
        parquetio::Read::<RegionalEvent>::new(dir.path("events/us/*.parquet")),
    );
    let eu = read_p.apply(
        "ReadEu",
        parquetio::Read::<RegionalEvent>::new(dir.path("events/eu/*.parquet")),
    );
    passert::that("UsRecords", &us).contains_in_any_order(vec![
        RegionalEvent {
            id: 1,
            region: "us".into(),
        },
        RegionalEvent {
            id: 3,
            region: "us".into(),
        },
    ]);
    passert::that("EuRecords", &eu).contains_in_any_order(vec![RegionalEvent {
        id: 2,
        region: "eu".into(),
    }]);
    read_p.run().await.expect("Parquet read-back must succeed");
}

#[tokio::test]
async fn write_rows_with_destination_template_interpolates_encoded_rows() {
    let dir = TempDir::new("template");
    let schema = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .field("region", FieldType::string())
            .build()
            .expect("unique fields"),
    );
    let row = |id: i64, region: &str| {
        Row::new(
            Arc::clone(&schema),
            vec![
                Some(FieldValue::Int64(id)),
                Some(FieldValue::String(region.into())),
            ],
        )
        .unwrap()
    };
    let rows = vec![row(10, "ap"), row(20, "us"), row(30, "ap")];

    let template = format!("{}/{{region}}/rows", dir.path("by_tpl"));
    let write_p = TestPipeline::new();
    // `Reshuffle` encodes the rows, so the template reads `RowElement::Encoded`.
    let files = write_p
        .apply("CreateRows", Create::new(rows))
        .with_row_schema(&schema)
        .apply("EncodeWire", Reshuffle::new())
        .apply(
            "WriteRowsByTemplate",
            parquetio::WriteRows::new(dir.path("by_tpl"))
                .with_destination_template(template)
                .without_sharding(),
        );
    passert::that("TemplateFiles", &files).contains_in_any_order(vec![
        dir.path("by_tpl/ap/rows.parquet"),
        dir.path("by_tpl/us/rows.parquet"),
    ]);
    write_p
        .run()
        .await
        .expect("template Parquet WriteRows must succeed");

    let read_p = TestPipeline::new();
    let ap = read_p.apply(
        "ReadAp",
        parquetio::Read::<RegionalEvent>::new(dir.path("by_tpl/ap/*.parquet")),
    );
    let us = read_p.apply(
        "ReadUs",
        parquetio::Read::<RegionalEvent>::new(dir.path("by_tpl/us/*.parquet")),
    );
    passert::that("ApRows", &ap).contains_in_any_order(vec![
        RegionalEvent {
            id: 10,
            region: "ap".into(),
        },
        RegionalEvent {
            id: 30,
            region: "ap".into(),
        },
    ]);
    passert::that("UsRows", &us).contains_in_any_order(vec![RegionalEvent {
        id: 20,
        region: "us".into(),
    }]);
    read_p
        .run()
        .await
        .expect("template Parquet read-back must succeed");
}

#[tokio::test]
async fn write_rows_template_rejects_a_field_value_that_is_not_a_path_part() {
    let dir = TempDir::new("bad_path");
    let schema = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .field("region", FieldType::string())
            .build()
            .expect("unique fields"),
    );
    let row = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::Int64(1)),
            Some(FieldValue::String("..".into())),
        ],
    )
    .unwrap();

    let template = format!("{}/{{region}}/rows", dir.path("bad"));
    let p = TestPipeline::new();
    p.apply("CreateRows", Create::new(vec![row]))
        .with_row_schema(&schema)
        .apply(
            "WriteRowsByTemplate",
            parquetio::WriteRows::new(dir.path("bad")).with_destination_template(template),
        );
    let err = p
        .run()
        .await
        .expect_err("a '..' path part must fail the write");
    let message = err.to_string();
    assert!(
        message.contains("'..'") && message.contains("'region'"),
        "{message}"
    );
}
