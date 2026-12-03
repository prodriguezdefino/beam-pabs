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

//! Element-wise, grouping and combining transforms, plus DoFn lifecycle and DAG shape.
//!
//! Every check is an in-graph [`passert`] assertion, so the validators run on any runner,
//! not only on a loopback one.

use beam::metrics::MetricFilter;
use beam::prelude::*;
use beam::runners::PipelineResult;
use beam::testing::{TestPipeline, TestPipelineError, passert};
use beam::transforms::{Compose, Max, Mean, Min, Sum};
use rust_decimal::Decimal;

use crate::RunnerKind;
use crate::dofns::*;

mod collections;

pub use collections::*;
pub(crate) use collections::{Shuffle, sorted_groups};
/// Validates element-wise `map` and `filter` operations.
pub fn build_map_and_filter(p: &TestPipeline) {
    let out = p
        .apply("Create", Create::new(vec![1i64, 2, 3, 4, 5]))
        .map("TimesTen", |x: i64| x * 10)
        .filter("GreaterThanTwenty", |x: &i64| *x > 20);
    passert::that("AssertOut", &out).contains_in_any_order([30, 40, 50]);
}

/// Validates 1-to-many `flat_map` tokenization, including an element producing nothing.
pub fn build_flat_map(p: &TestPipeline) {
    let words = p
        .apply(
            "Create",
            Create::new(vec![
                "hello world".to_string(),
                String::new(),
                "beam rust beam".to_string(),
            ]),
        )
        .flat_map("Tokenize", |line: String| {
            line.split_whitespace()
                .map(String::from)
                .collect::<Vec<_>>()
        });
    passert::that("AssertWords", &words)
        .contains_in_any_order(["hello", "world", "beam", "rust", "beam"].map(String::from));
}

/// Validates shuffle and grouping with `group_by_key`: exact groups, not only sums.
pub fn build_group_by_key(p: &TestPipeline) {
    let grouped = p
        .apply(
            "Create",
            Create::new(vec![
                ("k1".to_string(), 1i64),
                ("k2".to_string(), 10i64),
                ("k1".to_string(), 2i64),
                ("k2".to_string(), 20i64),
                ("k3".to_string(), 7i64),
            ]),
        )
        .group_by_key("Group");
    passert::that("PAssert", &sorted_groups(&grouped, "SortGroups")).contains_in_any_order([
        ("k1".to_string(), vec![1, 2]),
        ("k2".to_string(), vec![10, 20]),
        ("k3".to_string(), vec![7]),
    ]);
}

/// Validates associative aggregation with `combine_per_key` (including combine lifting).
pub fn build_combine_per_key(p: &TestPipeline) {
    let sums = p
        .apply(
            "Create",
            Create::new(vec![
                ("a".to_string(), 1i64),
                ("b".to_string(), 10i64),
                ("a".to_string(), 2i64),
                ("b".to_string(), 20i64),
                ("a".to_string(), 3i64),
            ]),
        )
        .combine_per_key("SumByKey", Sum::new());
    passert::that("AssertSums", &sums)
        .contains_in_any_order([("a".to_string(), 6), ("b".to_string(), 30)]);
}

/// Validates `Max` and `Min`, per key and globally.
///
/// All values are negative, to catch an accumulator that starts at zero instead of at the
/// identity (`i64::MIN` / `i64::MAX`). The empty global inputs check the identity itself.
pub fn build_combine_max_min(p: &TestPipeline) {
    let values = p.apply(
        "Values",
        Create::new(vec![
            ("a".to_string(), -5i64),
            ("a".to_string(), -1),
            ("a".to_string(), -9),
            ("b".to_string(), -30),
        ]),
    );
    passert::that(
        "AssertMaxPerKey",
        &values.combine_per_key("MaxPerKey", Max::new()),
    )
    .contains_in_any_order([("a".to_string(), -1), ("b".to_string(), -30)]);
    passert::that(
        "AssertMinPerKey",
        &values.combine_per_key("MinPerKey", Min::new()),
    )
    .contains_in_any_order([("a".to_string(), -9), ("b".to_string(), -30)]);

    let flat = values.map("DropKeys", |(_, v): (String, i64)| v);
    passert::that_singleton(
        "AssertMaxGlobally",
        &flat.combine_globally("MaxGlobally", Max::new()),
    )
    .is_equal_to(-1);
    passert::that_singleton(
        "AssertMinGlobally",
        &flat.combine_globally("MinGlobally", Min::new()),
    )
    .is_equal_to(-30);

    let nothing = flat.filter("DropAll", |_: &i64| false);
    passert::that_singleton(
        "AssertMaxOfEmpty",
        &nothing.combine_globally("MaxOfEmpty", Max::new()),
    )
    .is_equal_to(i64::MIN);
    passert::that_singleton(
        "AssertMinOfEmpty",
        &nothing.combine_globally("MinOfEmpty", Min::new()),
    )
    .is_equal_to(i64::MAX);
}

// The pre-shuffle partial combine table has DEFAULT_TABLE_MAX_BYTES = 64 MiB (67,108,864 bytes).
// Each entry in AccumulatorTable<String, i64> takes:
// - slot_bytes = 1.5 * (size_of::<String>() + size_of::<KeyAccumulator<i64>>()) + 1 = 1.5 * (24 + 24) + 1 = 73 bytes.
// - heap_bytes = encoded_len(&key) + encoded_len(&accum) ~= 700 bytes (key) + 8 bytes (i64 varint) ~= 708 bytes.
// Total entry_bytes ~= 781 bytes.
// For KEYS = 100_001 distinct keys:
// estimated_bytes = 100_001 * 781 ~= 78.1 MiB > 64 MiB (DEFAULT_TABLE_MAX_BYTES).
// This guarantees the accumulator table reaches capacity and triggers LRU eviction during the bundle.
const COMBINE_EVICTION_KEYS: i64 = 100_001;

/// Validates that lifted combine evicts accumulators when reaching table capacity (64 MiB)
/// and correctly merges flushed partial accumulators post-shuffle without element loss.
///
/// Each key appears twice, more than a table's capacity apart, so evicted partial accumulators
/// cross the shuffle and merge into the final count of 2.
pub fn build_combine_flushes_accumulators_at_capacity(p: &TestPipeline) {
    const KEYS: i64 = COMBINE_EVICTION_KEYS;

    let counts = p
        .apply(
            "One", // One restriction, so a runner that does not split sees one large bundle.
            GenerateSequence::new(0)
                .with_end(2 * KEYS)
                .with_split_size(2 * KEYS),
        )
        // Pad key to 700 bytes so 100_001 keys exceed 64 MiB table limit and trigger eviction.
        .map("KeyModuloPadded", |i: i64| {
            let key_num = i % KEYS;
            let key = format!("k_{key_num:010}_{:0<688}", "");
            (key, 1i64)
        })
        .combine_per_key("CountPerKey", Sum::new());

    // Summarise instead of asserting on 100k elements: a histogram of the counts.
    let histogram = counts
        .map("CountOnly", |(_, count): (String, i64)| count)
        .count_per_element("Histogram");
    passert::that("AssertHistogram", &histogram).contains_in_any_order([(2i64, KEYS)]);
}

/// Validates `count_per_element`.
pub fn build_count_per_element(p: &TestPipeline) {
    let counts = p
        .apply(
            "Create",
            Create::new(["x", "y", "x", "z", "x", "y"].map(String::from).to_vec()),
        )
        .count_per_element("Count");
    passert::that("AssertCounts", &counts).contains_in_any_order([
        ("x".to_string(), 3),
        ("y".to_string(), 2),
        ("z".to_string(), 1),
    ]);
}

/// Validates global associative aggregation with `combine_globally`.
pub fn build_combine_globally(p: &TestPipeline) {
    let total = p
        .apply("Create", Create::new(vec![10i64, 25, 3, 42, 15]))
        .combine_globally("GlobalSum", Sum::new());
    passert::that_singleton("AssertTotal", &total).is_equal_to(95);
}

/// Validates `count_globally`, including the zero of an empty input.
pub fn build_count_globally(p: &TestPipeline) {
    let words = p.apply(
        "Create",
        Create::new(
            ["alpha", "beta", "gamma", "delta"]
                .map(String::from)
                .to_vec(),
        ),
    );
    passert::that_singleton("AssertCountAll", &words.count_globally("CountAll")).is_equal_to(4);
    let none = words.filter("DropAll", |_: &String| false);
    passert::that_singleton("AssertCountNone", &none.count_globally("CountNone")).is_equal_to(0);
}

/// Validates `fold_values` (sequential, non-lifted), `fold_per_key` and
/// `fold_globally` (both built on `FoldCombineFn`).
///
/// The per-key folds build a string (accumulator type differs from input type) and sort it
/// in the merge, so the result does not depend on bundle order.
pub fn build_folds(p: &TestPipeline) {
    let scores = p.apply(
        "Scores",
        Create::new(vec![
            ("a".to_string(), 3i64),
            ("b".to_string(), 10),
            ("a".to_string(), 4),
            ("a".to_string(), 5),
        ]),
    );

    // fold_values sees every value of a key in one call; the product proves every
    // value was folded exactly once, starting from the zero.
    let products = scores.fold_values("ProductValues", 1i64, |acc, v| acc * v);
    passert::that("FoldValues", &products)
        .contains_in_any_order([("a".to_string(), 60), ("b".to_string(), 10)]);

    let listed = scores.fold_per_key(
        "ListPerKey",
        Vec::<i64>::new(),
        |mut acc, v| {
            acc.push(v);
            acc
        },
        |mut left, right| {
            left.extend(right);
            left
        },
    );
    let listed = listed.map("SortLists", |(k, mut v): (String, Vec<i64>)| {
        v.sort_unstable();
        (k, v)
    });
    passert::that("FoldPerKey", &listed).contains_in_any_order([
        ("a".to_string(), vec![3, 4, 5]),
        ("b".to_string(), vec![10]),
    ]);

    // (count, sum): a merge that dropped a partial accumulator would lose count.
    let stats = scores
        .map("Values", |(_, v): (String, i64)| v)
        .fold_globally(
            "CountAndSum",
            (0i64, 0i64),
            |(n, s), v| (n + 1, s + v),
            |(n1, s1), (n2, s2)| (n1 + n2, s1 + s2),
        );
    passert::that_singleton("FoldGlobally", &stats).is_equal_to((4, 22));
}

/// Values of the one key in [`build_group_by_key_large_iterable`].
const LARGE_GROUP_VALUES: i64 = 65_536;

/// Bytes of each value in [`build_group_by_key_large_iterable`].
const LARGE_GROUP_PAYLOAD: usize = 4_096;

/// Validates a `GroupByKey` over one key with 256 MiB of values, read by `fold_values`.
///
/// Dataflow sends about 100 MiB of a group inline and the rest as a state-backed iterable, so
/// the harness reads at least two pages through the State API. Prism sends every group
/// inline. Each value is its index, padded with zeros. The fold counts the values and sums
/// their indexes and bytes, so a lost, repeated or truncated page changes the result.
pub fn build_group_by_key_large_iterable(p: &TestPipeline) {
    let totals = p
        .apply(
            "Values",
            GenerateSequence::new(0).with_end(LARGE_GROUP_VALUES),
        )
        .map("OneKey", |i: i64| {
            ("hot".to_string(), format!("{i:0>LARGE_GROUP_PAYLOAD$}"))
        })
        .fold_values(
            "CountSumBytes",
            (0i64, 0i64, 0i64),
            |(count, sum, bytes), payload: String| {
                let index: i64 = payload.parse().unwrap_or(-1);
                (count + 1, sum + index, bytes + payload.len() as i64)
            },
        );
    let n = LARGE_GROUP_VALUES;
    passert::that("AssertTotals", &totals).contains_in_any_order([(
        "hot".to_string(),
        (n, n * (n - 1) / 2, n * LARGE_GROUP_PAYLOAD as i64),
    )]);
}

/// Checks that [`build_group_by_key_large_iterable`] succeeds. On Dataflow, it also checks
/// that the harness read the group in two or more State API pages.
pub fn check_group_by_key_large_iterable(
    runner: RunnerKind,
    result: Result<PipelineResult, TestPipelineError>,
) {
    let result = result.expect("the pipeline should succeed");
    match runner {
        RunnerKind::Prism => {}
        RunnerKind::Dataflow => {
            // The harness records this counter for every State API GET (`beam_harness::state`).
            let filter = MetricFilter::default()
                .with_namespace("beam-harness")
                .with_name("state_get_pages");
            let pages: i64 = result
                .metrics()
                .expect("runner reports metrics")
                .query_counters(&filter)
                .into_iter()
                .filter_map(|cell| cell.attempted.or(cell.committed))
                .sum();
            assert!(pages >= 2, "state_get_pages: {pages}, want 2 or more");
        }
    }
}

/// A reading of [`build_combine_composed_accumulators`]: a count, a measure and an amount.
type Reading = (i64, f64, Decimal);

/// Validates the tuple and `Decimal` coders across the Fn API: a per-key `Compose` whose
/// accumulator is a tuple with a nested 6-tuple, `f64` means and `Decimal` sums.
///
/// The elements are 3-tuples, and a lifted combine shuffles the accumulators, so the runner
/// decodes the nested KV coders that the tuples register and the bytes coder of `Decimal`.
/// A coder that loses or reorders a value changes a result.
pub fn build_combine_composed_accumulators(p: &TestPipeline) {
    let readings = p.apply(
        "Readings",
        Create::new(vec![
            ("a".to_string(), (1i64, 0.5f64, Decimal::new(105, 2))),
            ("a".to_string(), (4, 1.5, Decimal::new(250, 2))),
            ("a".to_string(), (7, 2.5, Decimal::new(-35, 2))),
            ("b".to_string(), (10, 4.0, Decimal::new(1, 0))),
        ]),
    );
    let stats = readings.combine_per_key(
        "Stats",
        Compose::new((
            Sum::new().on(|r: &Reading| r.0),
            Mean::new().on(|r: &Reading| r.1),
            Sum::new().on(|r: &Reading| r.2),
            Compose::new((
                Min::new().on(|r: &Reading| r.0),
                Max::new().on(|r: &Reading| r.0),
                Min::new().on(|r: &Reading| r.1),
                Max::new().on(|r: &Reading| r.1),
                Min::new().on(|r: &Reading| r.2),
                Max::new().on(|r: &Reading| r.2),
            )),
        )),
    );
    passert::that("AssertStats", &stats).contains_in_any_order([
        (
            "a".to_string(),
            (
                12,
                1.5,
                Decimal::new(320, 2),
                (1, 7, 0.5, 2.5, Decimal::new(-35, 2), Decimal::new(250, 2)),
            ),
        ),
        (
            "b".to_string(),
            (
                10,
                4.0,
                Decimal::new(1, 0),
                (10, 10, 4.0, 4.0, Decimal::new(1, 0), Decimal::new(1, 0)),
            ),
        ),
    ]);
}

/// Validates that `DoFn` lifecycle methods are called in order, once per element.
///
/// [`LifecycleDoFn`] fails the bundle on an out-of-order call and reports the element count
/// of each bundle. Each element is processed once and the per-bundle counts add up.
pub fn build_dofn_lifecycle(p: &TestPipeline) {
    let out = p
        .apply(
            "Create",
            Create::new(vec!["elem1".to_string(), "elem2".to_string()]),
        )
        .apply("Lifecycle", ParDo::new(LifecycleDoFn::default()));
    passert::that("AssertOut", &out).satisfies(|lines: &[String]| {
        let mut processed: Vec<&str> = lines
            .iter()
            .filter_map(|l| l.strip_prefix("process:"))
            .collect();
        processed.sort_unstable();
        if processed != ["elem1", "elem2"] {
            return Err(format!("each element must be processed once: {lines:?}").into());
        }
        let finished: Vec<usize> = lines
            .iter()
            .filter_map(|l| l.strip_prefix("finish:"))
            .map(|n| n.parse().map_err(|e| format!("bad finish line {n}: {e}")))
            .collect::<Result<_, _>>()?;
        if finished.is_empty() || finished.iter().sum::<usize>() != 2 {
            return Err(format!(
                "finish_bundle must report every processed element once: {lines:?}"
            )
            .into());
        }
        if processed.len() + finished.len() != lines.len() {
            return Err(format!("unexpected output: {lines:?}").into());
        }
        Ok(())
    });
}

/// Validates diamond DAGs where a single PCollection is consumed by multiple downstream
/// branches, which then join again.
pub fn build_diamond_dag(p: &TestPipeline) {
    let source = p.apply("Create", Create::new(vec![1i64, 2, 3]));
    let doubled = source.map("Double", |x: i64| x * 2);
    let tripled = source.map("Triple", |x: i64| x * 3);
    passert::that("Doubled", &doubled).contains_in_any_order([2, 4, 6]);
    passert::that("Tripled", &tripled).contains_in_any_order([3, 6, 9]);
    passert::that("Rejoined", &doubled.flatten("Rejoin", &tripled))
        .contains_in_any_order([2, 4, 6, 3, 6, 9]);
}

/// Validates multi-output ParDo emitting to multiple tagged PCollections.
pub fn build_multi_output_pardo(p: &TestPipeline) {
    let numbers = p.apply("Create", Create::new(vec![1i64, 2, 3, 4, 5]));
    let ParityPCollections { evens, odds } = numbers.par_do("SplitTags", SplitTagsDoFn);
    passert::that("Evens", &evens).contains_in_any_order(["even:2", "even:4"].map(String::from));
    passert::that("Odds", &odds)
        .contains_in_any_order(["odd:1", "odd:3", "odd:5"].map(String::from));
}
