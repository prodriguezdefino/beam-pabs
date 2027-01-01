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

//! The routed Bigtable write against the mock server: targets, failure rows, writer limits
//! and permanent target errors.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use beam::Instant;
use beam::coders::{PaneInfo, WindowedHeader};
use beam::destinations::{DEFAULT_MAX_OPEN_WRITERS, DestinationErrors, routed_failure_schema};
use beam::internals::{BundleHandler, HandlerContext, PipelineInternals, TypedElement};
use beam::metrics::MetricResults;
use beam::pipeline::Pipeline;
use beam::schema::{BeamRow, Field, FieldType, FieldValue, Row, Schema};
use beam::transforms::{Create, WithKeys};
use beam_io_gcp::bigtable::{
    BigtableMutation, Write, WriteOptions, WriteRows, WriteTarget, mutation_schema,
};
use bytes::Bytes;
use tonic::Status;

use crate::common::{MockBigtableState, VecSink, start_mock_bigtable};

/// Runs one bundle of the routed write step `{scope}/WriteMutations`. `process` feeds the
/// inputs. Returns the failure rows and the metrics of the step.
fn try_run_routed_stage(
    pipeline: &Pipeline,
    scope: &str,
    process: impl FnOnce(&mut dyn BundleHandler, &mut VecSink),
) -> Result<(Vec<Vec<u8>>, MetricResults), String> {
    let step = format!("{scope}/WriteMutations");
    let mut writer = pipeline
        .transform_handlers()
        .get(&step)
        .expect("WriteMutations handler registered")
        .instantiate();
    let container = Arc::new(beam::internals::MetricsContainer::new());
    let mut sink = VecSink::default();
    {
        let _scope =
            beam::internals::MetricsScope::enter(Arc::clone(&container), Arc::from(step.as_str()));
        writer.start_bundle()?;
        process(&mut *writer, &mut sink);
        let mut hctx = HandlerContext::new(&mut sink);
        writer.finish_bundle(&mut hctx)?;
    }
    Ok((sink.0, MetricResults::from_container(&container)))
}

fn run_routed_stage(
    pipeline: &Pipeline,
    scope: &str,
    process: impl FnOnce(&mut dyn BundleHandler, &mut VecSink),
) -> (Vec<Vec<u8>>, MetricResults) {
    try_run_routed_stage(pipeline, scope, process).expect("routed bundle succeeds")
}

/// Feeds `value` to `writer` as a decoded element.
fn feed<T: beam::coders::DefaultCoder>(
    writer: &mut dyn BundleHandler,
    sink: &mut VecSink,
    value: T,
) {
    let mut slot = Some(value);
    let mut hctx = HandlerContext::new(sink);
    writer
        .process_value(TypedElement::new(&mut slot), &mut hctx)
        .unwrap();
}

fn sink_lineage(metrics: &MetricResults) -> Vec<String> {
    let mut sinks: Vec<String> = metrics
        .string_set(
            beam::metrics::LINEAGE_NAMESPACE,
            beam::metrics::LINEAGE_SINKS,
        )
        .expect("sink lineage recorded")
        .values()
        .iter()
        .cloned()
        .collect();
    sinks.sort();
    sinks
}

fn error_rows(schema: &Arc<Schema>, raw: &[Vec<u8>]) -> Vec<Row> {
    raw.iter()
        .map(|b| Row::from_row_bytes(schema, b).unwrap())
        .collect()
}

fn message(row: &Row) -> &str {
    row.get_string("error_message").unwrap().unwrap()
}

fn destination(row: &Row) -> &str {
    row.get_string("destination").unwrap().unwrap()
}

#[derive(Clone, Debug, PartialEq, Eq, BeamRow)]
struct TypedSetCell {
    key: Bytes,
    r#type: String,
    value: Option<Bytes>,
    column_qualifier: Option<Bytes>,
    family_name: Option<String>,
    timestamp_micros: Option<i64>,
    start_timestamp_micros: Option<i64>,
    end_timestamp_micros: Option<i64>,
}

impl TypedSetCell {
    fn new(
        key: &'static str,
        family: &'static str,
        qualifier: &'static str,
        val: &'static str,
    ) -> Self {
        Self {
            key: Bytes::from_static(key.as_bytes()),
            r#type: "SetCell".to_string(),
            value: Some(Bytes::from_static(val.as_bytes())),
            column_qualifier: Some(Bytes::from_static(qualifier.as_bytes())),
            family_name: Some(family.to_string()),
            timestamp_micros: None,
            start_timestamp_micros: None,
            end_timestamp_micros: None,
        }
    }
}

fn mutation_rows(p: &Pipeline) -> beam::values::PCollection<Row> {
    p.apply(
        "SeedRows",
        Create::new(vec![Row::from(BigtableMutation::set_cell(
            "k", "cf", "q", "v",
        ))]),
    )
    .with_row_schema(&mutation_schema())
}

#[test]
fn write_with_destination_routes_across_targets_and_tags_failures_and_lineage() {
    let state = Arc::new(MockBigtableState::default());
    let endpoint = start_mock_bigtable(Arc::clone(&state));
    let opts = WriteOptions::from_table("p", "i", "default_tbl")
        .with_app_profile_id("routed-prof")
        .with_endpoint(&endpoint);

    let p = Pipeline::new();
    let seed = p.apply(
        "Seed",
        Create::new(vec![TypedSetCell::new("ok", "us", "q", "v")]),
    );
    let written = seed.apply(
        "RoutedTyped",
        Write::new(opts).with_destination(
            |m: &TypedSetCell| m.family_name.clone().unwrap_or_default(),
            |tenant: &String, _base: &WriteTarget| match tenant.as_str() {
                "us" => Ok(WriteTarget::table("p", "i", "tbl_us")),
                "eu" => Ok(WriteTarget::authorized_view("p", "i", "tbl_eu", "av_eu")),
                "empty" => Ok(WriteTarget::table("p", "i", "")),
                other => Err(beam::Error::msg(format!("unknown tenant {other}"))),
            },
        ),
    );
    p.validate().unwrap();
    let err_schema = written.failures.row_schema().unwrap();
    assert_eq!(
        err_schema,
        Arc::new(routed_failure_schema(FieldType::row(
            TypedSetCell::beam_schema()
        )))
    );

    let items = [
        TypedSetCell::new("ok-us", "us", "q", "v1"),
        TypedSetCell::new("bad-key", "us", "q", "v2"),
        TypedSetCell::new("ok-eu", "eu", "q", "v3"),
        TypedSetCell::new("unrouted", "broken", "q", "v4"),
        TypedSetCell::new("invalid-target", "empty", "q", "v5"),
    ];
    let (raw_errs, metrics) = run_routed_stage(&p, "RoutedTyped", |writer, sink| {
        for item in items {
            feed(writer, sink, item);
        }
    });

    // Two targets receive `MutateRows` requests (`tbl_us` and `tbl_eu/av_eu`).
    let reqs = state.mutate_requests.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert!(
        reqs.iter()
            .any(|r| r.table_name == "projects/p/instances/i/tables/tbl_us" && r.entries.len() == 2)
    );
    assert!(reqs.iter().any(|r| {
        r.authorized_view_name == "projects/p/instances/i/tables/tbl_eu/authorizedViews/av_eu"
            && r.entries.len() == 1
    }));
    let headers = state.routing_headers.lock().unwrap();
    assert!(headers.iter().any(|h| {
        h == "table_name=projects%2Fp%2Finstances%2Fi%2Ftables%2Ftbl_us&app_profile_id=routed-prof"
    }));
    assert!(headers.iter().any(|h| {
        h == "table_name=projects%2Fp%2Finstances%2Fi%2Ftables%2Ftbl_eu&app_profile_id=routed-prof"
    }));

    // A resolve error and a target that is not valid have no destination. A rejected row
    // names its target.
    let err_rows = error_rows(&err_schema, &raw_errs);
    assert_eq!(err_rows.len(), 3);
    let find = |text: &str| {
        err_rows
            .iter()
            .find(|r| message(r).contains(text))
            .unwrap_or_else(|| panic!("no failure row with {text}"))
    };
    assert_eq!(destination(find("unknown tenant broken")), "");
    assert_eq!(destination(find("table_id")), "");
    assert_eq!(
        destination(find("bad row key")),
        "projects/p/instances/i/tables/tbl_us"
    );

    assert_eq!(
        sink_lineage(&metrics),
        ["bigtable:p.i.tbl_eu", "bigtable:p.i.tbl_us"]
    );
}

#[test]
fn write_and_write_rows_with_routed_input_and_row_destination_route_to_targets() {
    let state = Arc::new(MockBigtableState::default());
    let endpoint = start_mock_bigtable(Arc::clone(&state));
    let opts = WriteOptions::from_table("p", "i", "base").with_endpoint(&endpoint);

    let p = Pipeline::new();
    let keyed_typed = p.apply(
        "SeedKeyedTyped",
        Create::new(vec![(
            "t_alpha".to_string(),
            TypedSetCell::new("k1", "cf", "q", "v"),
        )]),
    );
    let _ = keyed_typed.apply(
        "KeyedTypedWrite",
        Write::new(opts.clone())
            .with_routed_input(|k: &String, _| Ok(WriteTarget::table("p", "i", k))),
    );

    let rows = mutation_rows(&p);
    let _ = rows.apply(
        "RowDestWrite",
        WriteRows::new(opts.clone()).with_destination(
            |r: &Row| {
                r.get_string("family_name")
                    .unwrap()
                    .unwrap_or_default()
                    .to_string()
            },
            |fam: &String, _| Ok(WriteTarget::table("p", "i", format!("by_{fam}"))),
        ),
    );
    let keyed_rows = rows.apply("KeyRows", WithKeys::new(|_: &Row| "t_beta".to_string()));
    let keyed_rows_res = keyed_rows.apply(
        "KeyedRowsWrite",
        WriteRows::new(opts).with_routed_input(|k: &String, _| Ok(WriteTarget::table("p", "i", k))),
    );
    p.validate().unwrap();
    let err_schema = keyed_rows_res.failures.row_schema().unwrap();

    let (errs1, _) = run_routed_stage(&p, "KeyedTypedWrite", |writer, sink| {
        let element = (
            "t_alpha".to_string(),
            TypedSetCell::new("k1", "cf", "q", "v1"),
        );
        feed(writer, sink, element);
    });
    assert!(errs1.is_empty());

    let (errs2, _) = run_routed_stage(&p, "RowDestWrite", |writer, sink| {
        feed(
            writer,
            sink,
            Row::from(BigtableMutation::set_cell("k2", "cf", "q", "v2")),
        );
    });
    assert!(errs2.is_empty());

    let (errs3, metrics3) = run_routed_stage(&p, "KeyedRowsWrite", |writer, sink| {
        for key in ["ok-beta", "bad-key"] {
            let row = Row::from(BigtableMutation::set_cell(key, "cf", "q", "v3"));
            feed(writer, sink, ("t_beta".to_string(), row));
        }
    });
    let err_rows = error_rows(&err_schema, &errs3);
    assert_eq!(err_rows.len(), 1);
    assert_eq!(
        destination(&err_rows[0]),
        "projects/p/instances/i/tables/t_beta"
    );
    assert_eq!(sink_lineage(&metrics3), ["bigtable:p.i.t_beta"]);

    let reqs = state.mutate_requests.lock().unwrap();
    let targets: Vec<&str> = reqs.iter().map(|r| r.table_name.as_str()).collect();
    assert!(targets.contains(&"projects/p/instances/i/tables/t_alpha"));
    assert!(targets.contains(&"projects/p/instances/i/tables/by_cf"));
    assert!(targets.contains(&"projects/p/instances/i/tables/t_beta"));
}

#[test]
fn write_rows_with_destination_template_interpolates_encoded_bytes_and_routes_failures() {
    let state = Arc::new(MockBigtableState::default());
    let endpoint = start_mock_bigtable(Arc::clone(&state));
    let opts = WriteOptions::from_table("base_p", "base_i", "base_t").with_endpoint(&endpoint);

    let mut fields = mutation_schema().fields().to_vec();
    fields.push(Field::nullable("dest", FieldType::string()));
    let schema = Arc::new(Schema::new(fields).expect("valid schema"));
    let make_row = |key: &[u8], dest: Option<&str>| -> Row {
        let mut vals = Row::from(BigtableMutation::set_cell(key, "cf", "q", "v")).into_values();
        vals.push(dest.map(|s| FieldValue::String(s.to_string())));
        Row::new(Arc::clone(&schema), vals).unwrap()
    };

    let p = Pipeline::new();
    let input = p
        .apply(
            "Seed",
            Create::new(vec![make_row(b"seed", Some("orders_us"))]),
        )
        .with_row_schema(&schema);
    let res = input.apply(
        "TplWrite",
        WriteRows::new(opts.clone()).with_destination_template("{dest}"),
    );
    let ts_res = mutation_rows(&p).apply(
        "TsTplWrite",
        WriteRows::new(opts).with_destination_template("{family_name}_{$YYYY}_{$MM}_{$DD}"),
    );
    p.validate().unwrap();
    let err_schema = res.failures.row_schema().unwrap();
    let ts_err_schema = ts_res.failures.row_schema().unwrap();

    let encoded_rows = [
        make_row(b"k-bare", Some("orders_us")),
        make_row(b"bad-key", Some("orders_us")),
        make_row(b"k-full", Some("projects/p2/instances/i2/tables/orders_eu")),
        make_row(
            b"k-av",
            Some("projects/p2/instances/i2/tables/orders_ap/authorizedViews/av_1"),
        ),
        make_row(b"k-null", None),
        make_row(b"k-malformed", Some("projects/not_valid")),
    ];
    let header = WindowedHeader::global(1_705_320_000_000, PaneInfo::NO_FIRING);
    let (raw_errs, metrics) = run_routed_stage(&p, "TplWrite", |writer, sink| {
        for r in &encoded_rows {
            let bytes = r.to_row_bytes().unwrap();
            let mut hctx = HandlerContext::new(&mut *sink).with_header(&header);
            writer.process(&bytes, &mut hctx).unwrap();
        }
    });

    // Three valid targets receive `MutateRows`: bare table, full table, and authorized view.
    let reqs = state.mutate_requests.lock().unwrap();
    assert!(
        reqs.iter()
            .any(|r| r.table_name == "projects/base_p/instances/base_i/tables/orders_us")
    );
    assert!(
        reqs.iter()
            .any(|r| r.table_name == "projects/p2/instances/i2/tables/orders_eu")
    );
    assert!(reqs.iter().any(|r| {
        r.authorized_view_name == "projects/p2/instances/i2/tables/orders_ap/authorizedViews/av_1"
    }));
    drop(reqs);

    // A null field and a malformed name have no destination. A rejected row names its target.
    let err_rows = error_rows(&err_schema, &raw_errs);
    assert_eq!(err_rows.len(), 3);
    assert_eq!(
        err_rows
            .iter()
            .filter(|r| destination(r).is_empty())
            .count(),
        2
    );
    assert!(
        err_rows
            .iter()
            .any(|r| destination(r) == "projects/base_p/instances/base_i/tables/orders_us")
    );
    assert_eq!(
        sink_lineage(&metrics),
        [
            "bigtable:base_p.base_i.orders_us",
            "bigtable:p2.i2.orders_ap",
            "bigtable:p2.i2.orders_eu",
        ]
    );

    // Date tokens read the timestamp. A timestamp out of range is a template error.
    let good_header = WindowedHeader::global(1_705_320_000_000, PaneInfo::NO_FIRING); // 2024-01-15 UTC
    let bad_ts_header = WindowedHeader::global(Instant::MIN.as_millis(), PaneInfo::NO_FIRING);
    let row_bytes = Row::from(BigtableMutation::set_cell("k-date", "cf", "q", "v"))
        .to_row_bytes()
        .unwrap();
    let (ts_errs, _) = run_routed_stage(&p, "TsTplWrite", |writer, sink| {
        for hdr in [&good_header, &bad_ts_header] {
            let mut hctx = HandlerContext::new(&mut *sink).with_header(hdr);
            writer.process(&row_bytes, &mut hctx).unwrap();
        }
    });
    let ts_errs = error_rows(&ts_err_schema, &ts_errs);
    assert_eq!(ts_errs.len(), 1);
    assert_eq!(destination(&ts_errs[0]), "");
    assert!(message(&ts_errs[0]).contains("out of UTC range"));
    let reqs = state.mutate_requests.lock().unwrap();
    assert!(
        reqs.iter()
            .any(|r| r.table_name == "projects/base_p/instances/base_i/tables/cf_2024_1_15")
    );
}

#[test]
fn routed_write_closes_the_least_recently_used_target_at_the_writer_and_byte_limits() {
    let state = Arc::new(MockBigtableState::default());
    let endpoint = start_mock_bigtable(Arc::clone(&state));
    // One batch in flight at a time: a closed writer has sent its batch when `feed` returns.
    let opts = WriteOptions::from_table("p", "i", "base")
        .with_max_in_flight_requests(1)
        .with_endpoint(&endpoint);

    let p = Pipeline::new();
    let keyed = mutation_rows(&p).apply("KeyRows", WithKeys::new(|_: &Row| String::new()));
    let _ = keyed.apply(
        "Counted",
        WriteRows::new(opts.clone())
            .with_routed_input(|t: &String, _| Ok(WriteTarget::table("p", "i", t))),
    );
    let _ = keyed.apply(
        "Sized",
        WriteRows::new(opts.with_max_bytes_per_batch(60))
            .with_routed_input(|t: &String, _| Ok(WriteTarget::table("p", "i", t))),
    );
    p.validate().unwrap();

    // The writer for one target more than the limit closes `t00`, the least recently used.
    let (errs, _) = run_routed_stage(&p, "Counted", |writer, sink| {
        for i in 0..=DEFAULT_MAX_OPEN_WRITERS {
            let row = Row::from(BigtableMutation::set_cell(format!("k{i}"), "cf", "q", "v"));
            feed(writer, sink, (format!("t{i:02}"), row));
        }
        let reqs = state.mutate_requests.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].table_name, "projects/p/instances/i/tables/t00");
    });
    assert!(errs.is_empty());
    assert_eq!(
        state.mutate_requests.lock().unwrap().len(),
        DEFAULT_MAX_OPEN_WRITERS + 1
    );

    // The byte limit holds one 53-byte entry, so the entry of `b2` closes `b1`. The next
    // entry of `b1` opens a new writer, and lineage names each target one time.
    state.mutate_requests.lock().unwrap().clear();
    let (errs, metrics) = run_routed_stage(&p, "Sized", |writer, sink| {
        for (target, key) in [("b1", "key-01"), ("b2", "key-02"), ("b1", "key-03")] {
            let row = Row::from(BigtableMutation::set_cell(
                key,
                "family",
                "qual",
                "value-payload",
            ));
            feed(writer, sink, (target.to_string(), row));
        }
        let reqs = state.mutate_requests.lock().unwrap();
        assert_eq!(reqs[0].table_name, "projects/p/instances/i/tables/b1");
    });
    assert!(errs.is_empty());
    let reqs = state.mutate_requests.lock().unwrap();
    let b1_entries: usize = reqs
        .iter()
        .filter(|r| r.table_name == "projects/p/instances/i/tables/b1")
        .map(|r| r.entries.len())
        .sum();
    assert_eq!(b1_entries, 2);
    assert_eq!(
        sink_lineage(&metrics),
        ["bigtable:p.i.b1", "bigtable:p.i.b2"]
    );
}

#[test]
fn routed_write_sends_the_rows_of_a_missing_table_to_failures_only_with_to_failures() {
    let not_found = || vec![Err(Status::not_found("table missing not found"))];
    let state = Arc::new(MockBigtableState {
        mutate_scripts: Mutex::new(VecDeque::from([not_found()])),
        ..MockBigtableState::default()
    });
    let endpoint = start_mock_bigtable(Arc::clone(&state));
    let opts = WriteOptions::from_table("p", "i", "base").with_endpoint(&endpoint);

    let p = Pipeline::new();
    let keyed = mutation_rows(&p).apply("KeyRows", WithKeys::new(|_: &Row| String::new()));
    let res = keyed.apply(
        "ToFailures",
        WriteRows::new(opts.clone())
            .with_routed_input(|t: &String, _| Ok(WriteTarget::table("p", "i", t)))
            .with_destination_errors(DestinationErrors::ToFailures),
    );
    let _ = keyed.apply(
        "Fails",
        WriteRows::new(opts).with_routed_input(|t: &String, _| Ok(WriteTarget::table("p", "i", t))),
    );
    p.validate().unwrap();
    let err_schema = res.failures.row_schema().unwrap();
    let missing_row = |key: &str| {
        (
            "missing".to_string(),
            Row::from(BigtableMutation::set_cell(key, "cf", "q", "v")),
        )
    };

    let (raw_errs, _) = run_routed_stage(&p, "ToFailures", |writer, sink| {
        feed(writer, sink, missing_row("k1"));
        feed(writer, sink, missing_row("k2"));
    });
    let err_rows = error_rows(&err_schema, &raw_errs);
    assert_eq!(err_rows.len(), 2);
    for row in &err_rows {
        assert_eq!(destination(row), "projects/p/instances/i/tables/missing");
        assert!(
            message(row).contains("table missing not found"),
            "{}",
            message(row)
        );
    }

    state.mutate_scripts.lock().unwrap().push_back(not_found());
    let err = try_run_routed_stage(&p, "Fails", |writer, sink| {
        feed(writer, sink, missing_row("k3"));
    })
    .expect_err("a missing table fails the bundle by default");
    assert!(err.contains("table missing not found"), "{err}");
}
