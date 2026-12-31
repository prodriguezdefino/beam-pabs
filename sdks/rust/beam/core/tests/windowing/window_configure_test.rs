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

//! Graph, strategy, and window-header checks for [`WindowInto::configure`] and [`WindowedHeader`].

use std::time::Duration;

use beam_core::coders::{
    Coder, Context, IntervalWindowCoder, PaneInfo, URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW,
    WindowedHeader,
};
use beam_core::pipeline::{
    URN_FLATTEN, URN_WINDOW_FN_FIXED_WINDOWS, URN_WINDOW_FN_GLOBAL_WINDOWS,
    URN_WINDOW_FN_SESSION_WINDOWS,
};
use beam_core::prelude::*;
use beam_core::schema::{FieldType, FieldValue, Row, Schema};
use beam_core::values::PCollection;
use beam_core::windowing::{
    AccumulationMode, BoundedWindow, ClosingBehavior, FixedWindows, GlobalWindow, GlobalWindows,
    IntervalWindow, MergeStatus, OnTimeBehavior, OutputTime, Sessions, Trigger, WindowInto,
    WindowingStrategy,
};
use beam_model::pipeline as proto;

fn strategy_of<T: 'static>(
    pcoll: &PCollection<T>,
) -> (proto::WindowingStrategy, WindowingStrategy) {
    let proto_pipeline = pcoll.pipeline().to_proto();
    let components = proto_pipeline.components.expect("components");
    let raw = components.windowing_strategies[&pcoll.windowing_strategy_id()].clone();
    let decoded = WindowingStrategy::from_proto(&raw).expect("decode strategy");
    (raw, decoded)
}

#[test]
fn configure_keeps_window_fn_and_overrides_only_set_fields() {
    let p = Pipeline::new();
    let trigger = Trigger::repeatedly(Trigger::after_count(3));
    let windowed = p.apply("Create", Create::new(vec![1i64])).apply(
        "Fixed",
        WindowInto::new(FixedWindows::of(Duration::from_secs(10)))
            .with_trigger(trigger.clone())
            .with_accumulation_mode(AccumulationMode::Accumulating)
            .with_allowed_lateness(Duration::from_secs(60))
            .with_output_time(OutputTime::LatestInPane)
            .with_closing_behavior(ClosingBehavior::EmitAlways)
            .with_on_time_behavior(OnTimeBehavior::FireAlways),
    );
    let configured = windowed.apply(
        "Discarding",
        WindowInto::configure().with_accumulation_mode(AccumulationMode::Discarding),
    );
    let sibling = windowed.apply("Sibling", Map::new(|x: i64| x + 1));

    p.validate().expect("configured pipeline validates");

    let (in_raw, in_ws) = strategy_of(&windowed);
    let (out_raw, out_ws) = strategy_of(&configured);
    let (_, sibling_ws) = strategy_of(&sibling);

    assert_eq!(in_ws.accumulation_mode, AccumulationMode::Accumulating);
    assert_eq!(sibling_ws.accumulation_mode, AccumulationMode::Accumulating);
    assert_eq!(out_ws.accumulation_mode, AccumulationMode::Discarding);

    assert_eq!(out_raw.window_fn, in_raw.window_fn);
    assert_eq!(out_raw.window_coder_id, in_raw.window_coder_id);
    assert_eq!(out_ws.window_fn.urn(), URN_WINDOW_FN_FIXED_WINDOWS);
    assert_eq!(out_ws.window_fn.window_coder_urn(), URN_INTERVAL_WINDOW);
    assert_eq!(out_ws.trigger, trigger);
    assert_eq!(out_ws.allowed_lateness, Duration::from_secs(60));
    assert_eq!(out_ws.output_time, OutputTime::LatestInPane);
    assert_eq!(out_ws.closing_behavior, ClosingBehavior::EmitAlways);
    assert_eq!(out_ws.on_time_behavior, OnTimeBehavior::FireAlways);
}

#[test]
fn configure_overrides_all_strategy_fields_and_keeps_merging_window_fn() {
    let p = Pipeline::new();
    let sessions = p.apply("Create", Create::new(vec![1i64])).apply(
        "Sessions",
        WindowInto::new(Sessions::of(Duration::from_secs(5))),
    );
    let trigger = Trigger::after_end_of_window().with_early_firings(Trigger::after_count(2));
    let configured = sessions.apply(
        "Configure",
        WindowInto::configure()
            .with_trigger(trigger.clone())
            .with_accumulation_mode(AccumulationMode::Accumulating)
            .with_allowed_lateness(Duration::from_secs(30))
            .with_output_time(OutputTime::EarliestInPane)
            .with_closing_behavior(ClosingBehavior::EmitAlways)
            .with_on_time_behavior(OnTimeBehavior::FireAlways),
    );

    p.validate().expect("configured session pipeline validates");

    let (in_raw, _) = strategy_of(&sessions);
    let (out_raw, out_ws) = strategy_of(&configured);

    assert_eq!(out_raw.window_fn, in_raw.window_fn);
    assert_eq!(out_raw.window_coder_id, in_raw.window_coder_id);
    assert_eq!(out_raw.merge_status, in_raw.merge_status);
    assert_eq!(out_raw.assigns_to_one_window, in_raw.assigns_to_one_window);
    assert_eq!(out_ws.window_fn.urn(), URN_WINDOW_FN_SESSION_WINDOWS);
    assert_eq!(out_ws.window_fn.merge_status(), MergeStatus::NeedsMerge);
    assert_eq!(out_ws.trigger, trigger.into());
    assert_eq!(out_ws.accumulation_mode, AccumulationMode::Accumulating);
    assert_eq!(out_ws.allowed_lateness, Duration::from_secs(30));
    assert_eq!(out_ws.output_time, OutputTime::EarliestInPane);
    assert_eq!(out_ws.closing_behavior, ClosingBehavior::EmitAlways);
    assert_eq!(out_ws.on_time_behavior, OnTimeBehavior::FireAlways);
}

#[test]
fn configure_preserves_row_schema_coder() {
    let schema = Schema::builder()
        .field("id", FieldType::int64())
        .build()
        .expect("test schema");
    let row = Row::new(schema.clone().into(), vec![Some(FieldValue::Int64(1))]).unwrap();

    let p = Pipeline::new();
    let rows = p
        .apply("Rows", Create::new(vec![row]))
        .with_row_schema(&schema);
    let configured = rows.apply(
        "Configure",
        WindowInto::configure().with_accumulation_mode(AccumulationMode::Discarding),
    );

    p.validate().expect("configured row pipeline validates");
    assert_eq!(configured.coder_id(), rows.coder_id());
    assert_eq!(configured.row_schema().as_deref(), Some(&schema));
}

#[test]
fn configure_with_no_overrides_and_on_global_and_already_merged_sessions() {
    let p = Pipeline::new();
    let global = p
        .apply("Create", Create::new(vec![("k".to_string(), 1i64)]))
        .apply(
            "Global",
            WindowInto::new(GlobalWindows)
                .with_trigger(Trigger::repeatedly(Trigger::after_count(1))),
        );
    let unchanged = global.apply("NoOverrides", WindowInto::configure());
    let (global_raw, _) = strategy_of(&global);
    let (unchanged_raw, unchanged_ws) = strategy_of(&unchanged);
    assert_eq!(unchanged_raw, global_raw);
    assert_eq!(unchanged_ws.window_fn.urn(), URN_WINDOW_FN_GLOBAL_WINDOWS);
    assert_eq!(unchanged_ws.window_fn.window_coder_urn(), URN_GLOBAL_WINDOW);

    // GroupByKey on Sessions transitions merge_status to AlreadyMerged; configure keeps it.
    let merged = global
        .apply(
            "Sessions",
            WindowInto::new(Sessions::of(Duration::from_secs(5))),
        )
        .apply("Group", GroupByKey::new());
    let configured = merged.apply(
        "ConfigureAfterGbk",
        WindowInto::configure().with_accumulation_mode(AccumulationMode::Discarding),
    );
    p.validate()
        .expect("configured post-GBK session pipeline validates");
    let (merged_raw, _) = strategy_of(&merged);
    let (configured_raw, _) = strategy_of(&configured);
    assert_eq!(
        merged_raw.merge_status,
        proto::merge_status::Enum::AlreadyMerged as i32
    );
    assert_eq!(configured_raw.merge_status, merged_raw.merge_status);
}

#[test]
fn single_window_accepts_empty_and_global_and_rejects_malformed_headers() {
    let w = IntervalWindow::new(Instant::from_millis(0), Instant::from_millis(10));
    let mut encoded = Vec::new();
    IntervalWindowCoder
        .encode(&w, &mut encoded, Context::Nested)
        .unwrap();

    assert_eq!(
        WindowedHeader::EMPTY.single_window().unwrap(),
        BoundedWindow::Global(GlobalWindow)
    );
    assert_eq!(
        WindowedHeader::global(0, PaneInfo::NO_FIRING)
            .single_window()
            .unwrap(),
        BoundedWindow::Global(GlobalWindow)
    );
    assert_eq!(
        WindowedHeader::new(0, std::slice::from_ref(&encoded), PaneInfo::NO_FIRING)
            .single_window()
            .unwrap(),
        BoundedWindow::Interval(w)
    );

    let mut trailing = encoded.clone();
    trailing.push(0xff);
    let mut negative_count = [0u8; 13];
    negative_count[8..12].copy_from_slice(&(-1i32).to_be_bytes());
    let mut missing_pane = [0u8; 12];
    missing_pane[8..12].copy_from_slice(&1i32.to_be_bytes());
    let mut bad_pane_offset = [0u8; 13];
    bad_pane_offset[8..12].copy_from_slice(&1i32.to_be_bytes());
    for (name, header) in [
        ("truncated", WindowedHeader::from_wire(&[0; 10], 10)),
        ("missing pane", WindowedHeader::from_wire(&missing_pane, 12)),
        (
            "pane_start before windows",
            WindowedHeader::from_wire(&bad_pane_offset, 0),
        ),
        (
            "pane_start past end",
            WindowedHeader::from_wire(&bad_pane_offset, 20),
        ),
        (
            "negative count",
            WindowedHeader::from_wire(&negative_count, 12),
        ),
        (
            "zero windows",
            WindowedHeader::new(0, &[], PaneInfo::NO_FIRING),
        ),
        (
            "multi window",
            WindowedHeader::new(0, &[encoded.clone(), encoded], PaneInfo::NO_FIRING),
        ),
        (
            "trailing bytes",
            WindowedHeader::new(0, &[trailing], PaneInfo::NO_FIRING),
        ),
        (
            "bad window bytes",
            WindowedHeader::new(0, &[vec![1, 2, 3]], PaneInfo::NO_FIRING),
        ),
    ] {
        assert!(
            header.single_window().is_err(),
            "single_window must reject {name}"
        );
    }
}

#[test]
fn configure_claims_single_flatten_node_and_preserves_custom_coder_without_default_coder() {
    struct CustomElement;

    let p = Pipeline::new();
    let placeholder_input = PCollection::<CustomElement>::new(
        "external_pcoll".to_string(),
        "custom_unregistered_coder".to_string(),
        p.clone(),
    );
    let configured = placeholder_input.apply(
        "ConfigureOnly",
        WindowInto::configure().with_accumulation_mode(AccumulationMode::Discarding),
    );

    assert_eq!(configured.coder_id(), "custom_unregistered_coder");

    let components = p.to_proto().components.expect("components");
    let transform = &components.transforms["ConfigureOnly"];
    assert_eq!(
        transform.spec.as_ref().map(|s| s.urn.as_str()),
        Some(URN_FLATTEN)
    );
    assert!(
        transform.subtransforms.is_empty(),
        "WindowInto::configure() must claim one primitive node; got {:?}",
        transform.subtransforms
    );
}
