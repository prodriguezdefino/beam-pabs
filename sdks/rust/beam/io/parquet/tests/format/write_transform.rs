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

//! Parquet write transform configuration tests.

use std::collections::BTreeMap;
use std::sync::Arc;

use beam::pipeline::Pipeline;
use beam::prelude::*;
use beam::schema::{FieldType, Row, Schema};
use beam::transforms::display_data::{DisplayDataBuilder, DisplayDataItem};
use beam::values::PInput;
use beam_io_file::WriteFiles;
use beam_io_parquet::parquetio::{self, Compression};
use parquet::basic::Compression as Codec;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::FileReader;

use crate::common::{Simple, TempDir, column_codecs, open, simples, write_file};

fn display_data<I: PInput, T: PTransform<I>>(transform: &T) -> BTreeMap<String, String> {
    let mut builder = DisplayDataBuilder::new();
    transform.populate_display_data(&mut builder);
    builder
        .build()
        .into_iter()
        .map(|item| (item.key, item.value.to_string()))
        .collect()
}

fn kv(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn write_defaults_to_parquet_suffix_and_runner_sharding() {
    let write = parquetio::Write::<Simple>::new("/out/events");
    let expected = kv(&[
        ("filenamePrefix", "/out/events"),
        ("stream_compression", "UNCOMPRESSED"),
        ("fileSuffix", ".parquet"),
        ("numShards", "0"),
        ("shardNameTemplate", "-SSSSS-of-NNNNN"),
    ]);
    assert_eq!(display_data(&write.write_files()), expected);
    assert_eq!(display_data(&write), expected);
    assert!(!write.write_files().is_windowed_writes());

    let static_rows = parquetio::WriteRows::new("/out/rows");
    assert_eq!(
        display_data::<PCollection<Row>, _>(&static_rows).get("destination_template"),
        None
    );

    let write_rows =
        parquetio::WriteRows::new("/out/rows").with_destination_template("out/{region}/data");
    assert_eq!(
        display_data::<PCollection<Row>, _>(&write_rows)
            .get("destination_template")
            .map(String::as_str),
        Some("out/{region}/data")
    );

    let schema = Schema::builder()
        .field("region", FieldType::string())
        .build()
        .expect("unique fields");
    let p = Pipeline::new();
    let rows = p
        .apply("Rows", Create::new(Vec::<Row>::new()))
        .with_row_schema(&schema);
    rows.apply("WriteTemplatedRows", write_rows);
    let components = p.to_proto().components.expect("components");
    let proto_items: BTreeMap<String, String> = components.transforms["WriteTemplatedRows"]
        .display_data
        .iter()
        .map(|d| DisplayDataItem::from_proto(d).expect("display data decodes"))
        .map(|item| (item.key, item.value.to_string()))
        .collect();
    assert_eq!(
        proto_items.get("destination_template").map(String::as_str),
        Some("out/{region}/data")
    );
}

#[test]
fn write_builder_options_reach_write_files() {
    let files = parquetio::Write::<Simple>::new("/out/events")
        .with_suffix(".pq")
        .with_num_shards(7)
        .with_shard_template("-SS")
        .with_max_records_per_file(10)
        .with_max_bytes_per_file(4096)
        .with_temp_directory("/out/tmp")
        .with_windowed_writes()
        .write_files();
    assert!(files.is_windowed_writes());
    assert_eq!(
        display_data(&files),
        kv(&[
            ("filenamePrefix", "/out/events"),
            ("stream_compression", "UNCOMPRESSED"),
            ("fileSuffix", ".pq"),
            ("numShards", "7"),
            ("shardNameTemplate", "-SS"),
            ("maxRecordsPerFile", "10"),
            ("maxBytesPerFile", "4096"),
            ("windowedWrites", "true"),
        ])
    );
    let single = parquetio::Write::<Simple>::new("/out/one").without_sharding();
    let dd = display_data(&single.write_files());
    assert_eq!(dd.get("numShards").map(String::as_str), Some("1"));
    assert_eq!(dd.get("shardNameTemplate"), None);
}

fn transform_names(p: &Pipeline) -> Vec<String> {
    let mut names: Vec<String> = p
        .to_proto()
        .components
        .unwrap()
        .transforms
        .values()
        .map(|t| t.unique_name.clone())
        .filter(|n| n.starts_with("ParquetIO.Write"))
        .collect();
    names.sort();
    names
}

#[test]
fn fixed_sharding_and_windowed_writes_change_the_expanded_graph() {
    let p = Pipeline::new();
    p.apply("Create", Create::new(simples())).apply(
        "ParquetIO.Write",
        parquetio::Write::<Simple>::new("/tmp/beam_parquet_graph/a"),
    );
    assert_eq!(
        transform_names(&p),
        [
            "ParquetIO.Write",
            "ParquetIO.Write/Finalize",
            "ParquetIO.Write/FinalizeImpulse",
            "ParquetIO.Write/RewindowIntoGlobal",
            "ParquetIO.Write/WriteBundles",
        ]
    );

    let p = Pipeline::new();
    p.apply("Create", Create::new(simples())).apply(
        "ParquetIO.Write",
        parquetio::Write::<Simple>::new("/tmp/beam_parquet_graph/b")
            .with_num_shards(2)
            .with_windowed_writes(),
    );
    assert_eq!(
        transform_names(&p),
        [
            "ParquetIO.Write",
            "ParquetIO.Write/AssignShard",
            "ParquetIO.Write/DiscardingMode",
            "ParquetIO.Write/Finalize",
            "ParquetIO.Write/GatherResults",
            "ParquetIO.Write/GroupByShard",
            "ParquetIO.Write/KeyResults",
            "ParquetIO.Write/WriteShards",
        ]
    );
}

#[test]
fn write_sink_options_are_applied_to_the_file() {
    let dir = TempDir::new("write_sink");
    let path = dir.file("out.parquet");
    let write = parquetio::Write::<Simple>::new("/unused")
        .with_compression(Compression::UNCOMPRESSED)
        .with_batch_size(3)
        .with_row_group_size(4);
    let items: Vec<Simple> = (0..10)
        .map(|i| Simple {
            id: i,
            ..simples()[0].clone()
        })
        .collect();
    write_file(&write.sink(), &path, &items);
    let reader = open(&path);
    let meta = reader.metadata();
    let rows: Vec<i64> = meta.row_groups().iter().map(|rg| rg.num_rows()).collect();
    assert_eq!(rows, [4, 4, 2]);
    assert!(
        column_codecs(&path)
            .iter()
            .all(|c| *c == Codec::UNCOMPRESSED)
    );

    // Custom writer properties replace compression/row-group settings wholesale.
    let props = WriterProperties::builder()
        .set_compression(Codec::SNAPPY)
        .set_max_row_group_row_count(Some(5))
        .build();
    let write = parquetio::Write::<Simple>::new("/unused").with_writer_properties(props);
    write_file(&write.sink(), &path, &items);
    let reader = open(&path);
    let rows: Vec<i64> = reader
        .metadata()
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();
    assert_eq!(rows, [5, 5]);
    assert!(column_codecs(&path).iter().all(|c| *c == Codec::SNAPPY));

    for codec in [
        Compression::SNAPPY,
        Compression::GZIP(Default::default()),
        Compression::LZ4_RAW,
        Compression::ZSTD(Default::default()),
    ] {
        let write = parquetio::Write::<Simple>::new("/unused").with_compression(codec);
        write_file(&write.sink(), &path, &items);
        assert!(
            column_codecs(&path).iter().all(|c| *c == codec),
            "expected all columns to use {codec:?}"
        );
    }
}

#[test]
fn row_sink_uses_the_given_schema() {
    let schema = Arc::new(
        Schema::builder()
            .field("k", FieldType::string())
            .nullable_field("v", FieldType::int32())
            .build()
            .expect("unique fields"),
    );
    let sink = parquetio::ParquetSink::for_rows(Arc::clone(&schema));
    assert_eq!(sink.schema(), &schema);
}

#[test]
fn write_rows_needs_a_row_schema_on_its_input() -> Result {
    let schema = Schema::builder()
        .field("k", FieldType::string())
        .build()
        .expect("unique fields");
    let p = Pipeline::new();
    let rows = p.apply("Rows", Create::new(Vec::<Row>::new()));
    let write = parquetio::WriteRows::new("/out/rows");
    rows.apply("ParquetIO.Write", write.clone());
    let err = p.validate().unwrap_err();
    assert!(
        err.to_string().contains("the input has no row schema"),
        "{err}"
    );

    let p = Pipeline::new();
    let rows = p.apply("Rows", Create::new(Vec::<Row>::new()));
    rows.with_row_schema(&schema)
        .apply("ParquetIO.Write", write);
    p.validate()?;
    Ok(())
}

/// Parquet compresses inside the file, so `WriteFiles` rejects a stream codec.
#[test]
fn write_files_rejects_stream_compression() {
    let p = Pipeline::new();
    p.apply("Create", Create::new(Vec::<Simple>::new())).apply(
        "Write",
        WriteFiles::new("/out/events", parquetio::ParquetSink::<Simple>::new())
            .with_compression(beam_io_file::Compression::Gzip),
    );
    let err = p.validate().expect_err("stream compression must fail");
    assert!(
        err.to_string().contains(
            "the sink does not accept GZIP stream compression: Parquet compresses inside the \
             file; set the codec with ParquetSink::with_compression"
        ),
        "{err}"
    );
}

#[test]
fn write_rows_validates_destination_template_against_schema() -> Result {
    let schema = Schema::builder()
        .field("region", FieldType::string())
        .build()
        .expect("unique fields");

    let p = Pipeline::new();
    p.apply("Rows", Create::new(Vec::<Row>::new()))
        .with_row_schema(&schema)
        .apply(
            "ParquetIO.Write",
            parquetio::WriteRows::new("/out").with_destination_template("/out/{missing}/part"),
        );
    let err = p
        .validate()
        .expect_err("missing field in template must fail");
    assert!(err.to_string().contains("missing"), "{err}");

    let p = Pipeline::new();
    p.apply("Rows", Create::new(Vec::<Row>::new()))
        .with_row_schema(&schema)
        .apply(
            "ParquetIO.Write",
            parquetio::WriteRows::new("/out").with_destination_template("/out/{region}/part"),
        );
    p.validate()?;
    Ok(())
}
