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

//! Flatten, reshuffle, redistribute, partition, batching, sequence, and large-key pipelines.

use beam::coders::DefaultCoder;
use beam::prelude::*;
use beam::testing::{TestPipeline, passert};
use beam::transforms::Sum;

use crate::Expectation;
use crate::dofns::*;

/// Validates `Flatten` of several inputs, including an empty one and duplicates across
/// inputs, which must all be kept.
pub fn build_flatten_many(p: &TestPipeline) {
    let a = p.apply("A", Create::new(vec![1i64, 2]));
    let b = p.apply("B", Create::new(vec![2i64, 3]));
    let c = p.apply("C", Create::new(vec![4i64]));
    let empty = p
        .apply("Empty", Create::new(vec![0i64]))
        .filter("DropAll", |_: &i64| false);

    let merged = a.flatten("MergeAll", &[&b, &c, &empty]);
    passert::that("AssertMerged", &merged).contains_in_any_order([1, 2, 2, 3, 4]);
}

/// A transform that spreads the elements of a keyed collection and keeps each element.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Shuffle {
    Reshuffle,
    RedistributeArbitrarily,
    RedistributeByKey,
}

impl Shuffle {
    /// The two `Redistribute` transforms.
    pub(crate) const REDISTRIBUTE: [Self; 2] =
        [Self::RedistributeArbitrarily, Self::RedistributeByKey];

    /// The name of the transform. It is the name scope of the steps of one case.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Reshuffle => "Reshuffle",
            Self::RedistributeArbitrarily => "RedistributeArbitrarily",
            Self::RedistributeByKey => "RedistributeByKey",
        }
    }

    /// Applies the transform to `input` with the step name `name`.
    pub(crate) fn apply<K, V>(
        self,
        name: impl Into<String>,
        input: &PCollection<(K, V)>,
    ) -> PCollection<(K, V)>
    where
        K: DefaultCoder + Clone,
        V: DefaultCoder,
    {
        match self {
            Self::Reshuffle => input.reshuffle(name),
            Self::RedistributeArbitrarily => input.redistribute_arbitrarily(name),
            Self::RedistributeByKey => input.redistribute_by_key(name),
        }
    }
}

/// Checks that `shuffle` keeps each keyed element, also equal ones, and its timestamp.
fn assert_shuffle_keeps_timestamps(p: &TestPipeline, shuffle: Shuffle) {
    let name = shuffle.name();
    let timestamped = p
        .apply(
            format!("{name}/Keyed"),
            Create::new(vec![
                ("a".to_string(), (1i64, 1_000i64)),
                ("a".to_string(), (1, 2_000)),
                ("b".to_string(), (2, 3_000)),
            ]),
        )
        .par_do(format!("{name}/TimestampKeyed"), AssignTimestampDoFn);
    let keyed = shuffle
        .apply(format!("{name}/ShuffleKeyed"), &timestamped)
        .par_do_fn(
            format!("{name}/ReadTimestamp"),
            |(k, v): (String, i64), ctx| ctx.emit((k, (v, ctx.timestamp()))),
        );
    passert::that(format!("{name}/AssertKeyed"), &keyed).contains_in_any_order([
        ("a".to_string(), (1, Instant::from_millis(1_000))),
        ("a".to_string(), (1, Instant::from_millis(2_000))),
        ("b".to_string(), (2, Instant::from_millis(3_000))),
    ]);
}

/// Validates that `Reshuffle` redistributes elements without dropping, duplicating or
/// altering any, for both keyed and unkeyed input.
pub fn build_reshuffle(p: &TestPipeline) {
    let numbers: Vec<i64> = (0..200).chain([7, 7]).collect();
    let reshuffled = p
        .apply("Numbers", Create::new(numbers.clone()))
        .reshuffle("Reshuffle");
    passert::that("Unkeyed", &reshuffled).contains_in_any_order(numbers);

    assert_shuffle_keeps_timestamps(p, Shuffle::Reshuffle);
}

/// Validates that `RedistributeArbitrarily` and `RedistributeByKey` keep each element and
/// its timestamp, for unkeyed and keyed input.
///
/// Covers `RedistributeTest.testJustRedistribute` and
/// `RedistributeTest.testRedistributePreservesTimestamps`.
pub fn build_redistribute(p: &TestPipeline) {
    let numbers: Vec<i64> = (0..200).chain([7, 7]).collect();
    let redistributed = p
        .apply("Numbers", Create::new(numbers.clone()))
        .redistribute_arbitrarily("Redistribute");
    passert::that("Unkeyed", &redistributed).contains_in_any_order(numbers);

    for shuffle in Shuffle::REDISTRIBUTE {
        assert_shuffle_keeps_timestamps(p, shuffle);
    }
}

/// Validates `Partition` routing: each element lands in exactly the partition its
/// function names, and a partition nothing is routed to is empty.
pub fn build_partition(p: &TestPipeline) {
    let parts = p
        .apply("Create", Create::new((0..10i64).collect::<Vec<_>>()))
        .partition("ByRemainder", 4, |x: &i64| match x % 3 {
            0 => 0,
            1 => 1,
            _ => 3,
        });
    assert_eq!(parts.len(), 4);
    passert::that("Partition0", &parts[0]).contains_in_any_order([0, 3, 6, 9]);
    passert::that("Partition1", &parts[1]).contains_in_any_order([1, 4, 7]);
    passert::that("Partition2", &parts[2]).empty();
    passert::that("Partition3", &parts[3]).contains_in_any_order([2, 5, 8]);
}

/// Validates `Partition` routing with twelve partitions, element `i` going to partition `i`.
/// The tags `"10"` and `"11"` sort before `"2"`, which catches ordering by tag string.
pub fn build_partition_many(p: &TestPipeline) {
    const PARTITIONS: usize = 12;
    let parts = p
        .apply(
            "Create",
            Create::new((0..PARTITIONS as i64).collect::<Vec<_>>()),
        )
        .partition("Identity", PARTITIONS, |x: &i64| *x as usize);
    assert_eq!(parts.len(), PARTITIONS);
    for i in 0..PARTITIONS {
        passert::that(format!("Partition{i}"), &parts[i]).contains_in_any_order([i as i64]);
    }
}

/// A partition function returning an index outside `0..num_partitions` fails the pipeline.
/// The error states the bad index.
pub const PARTITION_OUT_OF_RANGE_FAILS: Expectation =
    Expectation::FailsWith(&["out-of-range index 5"]);

/// Builds a pipeline whose partition function returns an out-of-range index; see
/// [`PARTITION_OUT_OF_RANGE_FAILS`].
pub fn build_partition_out_of_range_fails(p: &TestPipeline) {
    let parts =
        p.apply("Create", Create::new(vec![1i64, 5]))
            .partition("OutOfRange", 2, |x: &i64| *x as usize);
    // Only reached if routing succeeds: element 5 must not appear anywhere.
    passert::that("Partition0", &parts[0]).empty();
    passert::that("Partition1", &parts[1]).contains_in_any_order([1]);
}

/// Validates a bounded `GenerateSequence` split into many small restrictions: every value
/// is emitted exactly once.
pub fn build_generate_sequence(p: &TestPipeline) {
    let doubled = p
        .apply(
            "GenerateSequence",
            GenerateSequence::new(1).with_end(21).with_split_size(3),
        )
        .map("Double", |x: i64| x * 2);
    passert::that("AssertDoubled", &doubled).contains_in_any_order((1..=20).map(|x| x * 2));
}

/// Validates a rate-limited `GenerateSequence` in fixed windows: every element is on time, so
/// the grouping drops none. The sequence checkpoints every 5 elements, so the watermark
/// crosses checkpoints.
pub fn build_generate_sequence_with_rate_in_fixed_windows(p: &TestPipeline) {
    const ELEMENTS: i64 = 40;
    let per_window = p
        .apply(
            "GenerateSequence",
            GenerateSequence::new(0)
                .with_end(ELEMENTS)
                .with_rate(20, std::time::Duration::from_secs(1))
                .with_split_size(5),
        )
        .apply(
            "FixedWindows",
            WindowInto::new(FixedWindows::of(std::time::Duration::from_secs(1))),
        )
        .map("KeyAll", |_: i64| ("all".to_string(), 1i64))
        .combine_per_key("CountPerWindow", Sum::new())
        .apply("ToGlobal", WindowInto::new(GlobalWindows))
        .map("Count", |(_, count): (String, i64)| count)
        .combine_globally("Total", Sum::new());
    passert::that_singleton("AssertTotal", &per_window).is_equal_to(ELEMENTS);
}

/// Validates `PeriodicImpulse` with a limit: it emits `0..limit` once each and then stops,
/// so the global window closes and the assertions run.
pub fn build_periodic_impulse(p: &TestPipeline) {
    let ticks = p.apply(
        "PeriodicImpulse",
        PeriodicImpulse::new(std::time::Duration::from_millis(10)).with_limit(5),
    );
    passert::that("AssertTicks", &ticks).contains_in_any_order([0, 1, 2, 3, 4]);
}

/// Flattening a single PCollection produces an output collection with identical elements.
pub fn build_flatten_singleton_list(p: &TestPipeline) {
    let input = p.apply("Create", Create::new(vec![1i64, 2, 3]));
    let output = input.flatten("FlattenSingle", &[]);
    passert::that("AssertSingleFlatten", &output).contains_in_any_order([1, 2, 3]);
}

/// Flattening multiple collections and following immediately with a ParDo
/// elementwise transform.
pub fn build_flatten_then_pardo(p: &TestPipeline) {
    let a = p.apply("A", Create::new(vec![1i64, 2]));
    let b = p.apply("B", Create::new(vec![3i64, 4]));
    let merged = a.flatten("Merge", &[&b]).map("Double", |x: i64| x * 2);

    passert::that("AssertMergedDoubled", &merged).contains_in_any_order([2, 4, 6, 8]);
}

/// Flattening the exact same PCollection with itself duplicates every element.
pub fn build_flatten_multiple_copies(p: &TestPipeline) {
    let a = p.apply("A", Create::new(vec![10i64, 20]));
    let duplicated = a.flatten("DuplicateSelf", &[&a]);

    passert::that("AssertDuplicated", &duplicated).contains_in_any_order([10, 10, 20, 20]);
}

/// Creating an empty collection produces zero elements and downstream asserts pass.
pub fn build_create_empty(p: &TestPipeline) {
    let empty: PCollection<String> = p.apply("Empty", Create::new(Vec::<String>::new()));
    passert::that("AssertEmpty", &empty).empty();
}

/// Swapping key and value on a KV pair collection.
pub fn build_kv_swap(p: &TestPipeline) {
    let swapped = p
        .apply(
            "Create",
            Create::new(vec![("a".to_string(), 1i64), ("b".to_string(), 2i64)]),
        )
        .map("Swap", |(k, v): (String, i64)| (v, k));

    passert::that("AssertSwapped", &swapped)
        .contains_in_any_order([(1i64, "a".to_string()), (2i64, "b".to_string())]);
}

/// Sorts the values of every group, so grouped output can be compared exactly.
pub(crate) fn sorted_groups<K, V>(
    grouped: &PCollection<(K, BeamIterable<V>)>,
    name: &str,
) -> PCollection<(K, Vec<V>)>
where
    K: DefaultCoder,
    V: DefaultCoder + Ord,
    Vec<V>: DefaultCoder,
    (K, Vec<V>): DefaultCoder,
{
    grouped.par_do_fn(name, |(k, values): (K, BeamIterable<V>), ctx| {
        let mut values = values.into_vec().map_err(|e| e.to_string())?;
        values.sort();
        ctx.emit((k, values))
    })
}

/// Validates the `beam:coder:sharded_key:v1` coder across the Fn API: `GroupIntoBatches`
/// with a sharded key keys its state and its output on a `ShardedKey`.
pub fn build_group_into_batches_sharded_key(p: &TestPipeline) {
    let values: Vec<(String, i64)> = (0..10)
        .flat_map(|v| [("a".to_string(), v), ("b".to_string(), 100 + v)])
        .collect();
    let batches = p
        .apply("Create", Create::new(values.clone()))
        .apply("Batch", GroupIntoBatches::new(3).with_sharded_key());
    passert::that("AssertShardedBatches", &batches).all(
        "batches with an 8-byte shard id and at most 3 values",
        |(key, batch): &(beam::coders::ShardedKey<String>, Vec<i64>)| {
            key.shard_id.len() == 8 && (1..=3).contains(&batch.len())
        },
    );
    let unbatched = batches.flat_map(
        "Explode",
        |(key, batch): (beam::coders::ShardedKey<String>, Vec<i64>)| {
            batch
                .into_iter()
                .map(|v| (key.key.clone(), v))
                .collect::<Vec<_>>()
        },
    );
    passert::that("AssertEachValueOnce", &unbatched).contains_in_any_order(values);
}

/// Validates `GroupByKey` on an empty input: it emits no group.
///
/// Covers `GroupByKeyTest$BasicTests.testGroupByKeyEmpty`.
pub fn build_group_by_key_empty(p: &TestPipeline) {
    let grouped = p
        .apply("Create", Create::new(Vec::<(String, i64)>::new()))
        .group_by_key("Group");
    passert::that("AssertNoGroups", &sorted_groups(&grouped, "SortGroups")).empty();
}

/// Groups the values `a`, `a` and `b` on keys of `key_bytes` copies of the value.
///
/// The keys are made on the worker, so the pipeline proto stays small. The assertion reads
/// the first byte and the length of each key, not the key.
fn group_by_large_keys(p: &TestPipeline, key_bytes: usize) {
    let counts = p
        .apply(
            "Create",
            Create::new(["a", "a", "b"].map(String::from).to_vec()),
        )
        .map("Expand", move |v: String| (v.repeat(key_bytes), v))
        .group_by_key("Group")
        .par_do_fn(
            "CountPerKey",
            |(key, values): (String, BeamIterable<String>), ctx| {
                let count = values
                    .into_iter()
                    .map(|v| v.map(|_| 1i64))
                    .sum::<Result<i64>>()?;
                let prefix = key.get(..1).ok_or("the key is empty")?;
                if !key.trim_start_matches(prefix).is_empty() {
                    return Err(format!("the key that starts with {prefix} changed").into());
                }
                ctx.emit((prefix.to_string(), (key.len() as i64, count)))
            },
        );
    let len = key_bytes as i64;
    passert::that("AssertCounts", &counts)
        .contains_in_any_order([("a".to_string(), (len, 2)), ("b".to_string(), (len, 1))]);
}

/// Validates `GroupByKey` on 10 KiB keys.
///
/// Covers `GroupByKeyTest$BasicTests.testLargeKeys10KB`.
pub fn build_group_by_key_large_keys_10kb(p: &TestPipeline) {
    group_by_large_keys(p, 10 << 10);
}

/// Validates `GroupByKey` on 100 KiB keys.
///
/// Covers `GroupByKeyTest$BasicTests.testLargeKeys100KB`.
pub fn build_group_by_key_large_keys_100kb(p: &TestPipeline) {
    group_by_large_keys(p, 100 << 10);
}

/// Validates `GroupByKey` on 1 MiB keys.
///
/// Covers `GroupByKeyTest$BasicTests.testLargeKeys1MB`.
pub fn build_group_by_key_large_keys_1mb(p: &TestPipeline) {
    group_by_large_keys(p, 1 << 20);
}

/// Validates `GroupByKey` on 10 MiB keys.
///
/// Covers `GroupByKeyTest$BasicTests.testLargeKeys10MB`.
pub fn build_group_by_key_large_keys_10mb(p: &TestPipeline) {
    group_by_large_keys(p, 10 << 20);
}

/// Validates `GroupByKey` on 100 MiB keys.
///
/// Covers `GroupByKeyTest$BasicTests.testLargeKeys100MB`.
pub fn build_group_by_key_large_keys_100mb(p: &TestPipeline) {
    group_by_large_keys(p, 100 << 20);
}

/// The timestamp, window and pane of the current element, as text to compare.
fn element_metadata<T>(ctx: &ProcessContext<'_, T>, window: &BoundedWindow) -> String {
    format!("{:?} {window:?} {:?}", ctx.timestamp(), ctx.pane())
}

/// Records the metadata of each element, applies `shuffle`, and emits each value with the
/// metadata that changed (empty if none changed).
fn shuffle_and_compare_metadata(
    input: &PCollection<(String, i64)>,
    shuffle: Shuffle,
    name: &str,
) -> PCollection<((String, i64), String)> {
    let recorded = input.par_do_fn(
        format!("{name}/Record"),
        |Windowed { value, window }: Windowed<(String, i64)>, ctx| {
            let before = element_metadata(ctx, &window);
            ctx.emit((value, before))
        },
    );
    shuffle
        .apply(format!("{name}/Shuffle"), &recorded)
        .par_do_fn(
            format!("{name}/Compare"),
            |Windowed {
                 value: (value, before),
                 window,
             }: Windowed<((String, i64), String)>,
             ctx| {
                let after = element_metadata(ctx, &window);
                let changed = if before == after {
                    String::new()
                } else {
                    format!("before: {before}, after: {after}")
                };
                ctx.emit((value, changed))
            },
        )
}

/// Checks that `shuffle` keeps the timestamp, the window and the pane of each element.
///
/// The global window input has timestamps at both ends of time. The fixed window input comes
/// from a `CombinePerKey`, so its elements have an on-time pane and an interval window.
fn assert_shuffle_keeps_element_metadata(p: &TestPipeline, shuffle: Shuffle) {
    let name = shuffle.name();
    let global = p
        .apply(
            format!("{name}/Global"),
            Create::new(vec![
                ("foo".to_string(), (0i64, Instant::MIN.as_millis())),
                ("foo".to_string(), (1, 0)),
                ("bar".to_string(), (2, 33)),
                (
                    "bar".to_string(),
                    (3, Instant::END_OF_GLOBAL_WINDOW.as_millis()),
                ),
            ]),
        )
        .par_do(format!("{name}/GlobalTimestamps"), AssignTimestampDoFn);
    passert::that(
        format!("{name}/AssertGlobal"),
        &shuffle_and_compare_metadata(&global, shuffle, &format!("{name}/GlobalWindow")),
    )
    .contains_in_any_order(
        [("foo", 0), ("foo", 1), ("bar", 2), ("bar", 3)]
            .map(|(k, v)| ((k.to_string(), v), String::new())),
    );

    let fixed = p
        .apply(
            format!("{name}/Fixed"),
            Create::new(vec![
                ("a".to_string(), (1i64, 1_000i64)),
                ("a".to_string(), (2, 2_000)),
                ("a".to_string(), (4, 11_000)),
            ]),
        )
        .par_do(format!("{name}/FixedTimestamps"), AssignTimestampDoFn)
        .apply(
            format!("{name}/FixedWindows"),
            WindowInto::new(FixedWindows::of(std::time::Duration::from_secs(10))),
        )
        .combine_per_key(format!("{name}/SumPerWindow"), Sum::new());
    passert::that(
        format!("{name}/AssertFixed"),
        &shuffle_and_compare_metadata(&fixed, shuffle, &format!("{name}/FixedWindow")),
    )
    .contains_in_any_order([("a", 3), ("a", 4)].map(|(k, v)| ((k.to_string(), v), String::new())));
}

/// Validates that `Reshuffle` keeps the timestamp, the window and the pane of each element.
///
/// Covers `ReshuffleTest.testReshufflePreservesMetadata`.
pub fn build_reshuffle_keeps_element_metadata(p: &TestPipeline) {
    assert_shuffle_keeps_element_metadata(p, Shuffle::Reshuffle);
}

/// Validates that `RedistributeArbitrarily` and `RedistributeByKey` keep the timestamp, the
/// window and the pane of each element.
///
/// Covers `RedistributeTest.testRedistributePreservesMetadata`.
pub fn build_redistribute_keeps_element_metadata(p: &TestPipeline) {
    for shuffle in Shuffle::REDISTRIBUTE {
        assert_shuffle_keeps_element_metadata(p, shuffle);
    }
}

/// Validates `Flatten` of inputs that are all empty, then a `ParDo`: no element comes out.
pub fn build_flatten_empty_inputs_then_pardo(p: &TestPipeline) {
    let a = p.apply("A", Create::new(Vec::<String>::new()));
    let b = p.apply("B", Create::new(Vec::<String>::new()));
    let flattened = a.flatten("FlattenEmpty", &[&b]);
    passert::that("AssertFlattened", &flattened).empty();
    let suffixed = flattened.map("Suffix", |s: String| s + "x");
    passert::that("AssertSuffixed", &suffixed).empty();
}

/// Validates `Flatten` of an empty list: the output has no elements.
///
/// Covers `FlattenTest.testFlattenPCollectionsEmpty`.
pub fn build_flatten_empty_list(p: &TestPipeline) {
    let flattened = PCollectionList::<String>::empty(p.pipeline().clone()).flatten("Flatten");
    passert::that("AssertEmpty", &flattened).empty();
}

/// Validates `Flatten` of an empty list, then a `ParDo`: no element comes out.
///
/// Covers `FlattenTest.testFlattenPCollectionsEmptyThenParDo`.
pub fn build_flatten_empty_list_then_pardo(p: &TestPipeline) {
    let output = PCollectionList::<String>::empty(p.pipeline().clone())
        .flatten("Flatten")
        .map("Identity", |s: String| s);
    passert::that("AssertEmpty", &output).empty();
}

/// Validates `GroupIntoBatches` with a count limit and a byte limit in one transform.
///
/// Each `big` value encodes to 10 bytes, so the byte limit of 25 closes a batch at 3 values.
/// Each `small` value encodes to 3 bytes, so the count limit of 5 closes a batch first. The
/// batch sizes per key do not depend on the element order.
///
/// Covers `GroupIntoBatchesTest.testMultipleLimitsAtOnceInGlobalWindowBatchSizeCountAndBatchSizeByteSize`.
pub fn build_group_into_batches_count_and_byte_limits(p: &TestPipeline) {
    let values: Vec<(String, String)> = (0..7)
        .map(|i| ("big".to_string(), format!("big-{i:05}")))
        .chain((0..10).map(|i| ("small".to_string(), format!("s{i}"))))
        .collect();
    let batches = p
        .apply("Create", Create::new(values.clone()))
        .apply("Batch", GroupIntoBatches::new(5).with_byte_size(25));
    let sizes = batches.map("BatchSize", |(key, batch): (String, Vec<String>)| {
        (key, batch.len() as i64)
    });
    passert::that("AssertBatchSizes", &sizes).contains_in_any_order([
        ("big".to_string(), 3),
        ("big".to_string(), 3),
        ("big".to_string(), 1),
        ("small".to_string(), 5),
        ("small".to_string(), 5),
    ]);
    let unbatched = batches.flat_map("Explode", |(key, batch): (String, Vec<String>)| {
        batch
            .into_iter()
            .map(|v| (key.clone(), v))
            .collect::<Vec<_>>()
    });
    passert::that("AssertEachValueOnce", &unbatched).contains_in_any_order(values);
}

/// Validates `CombineGlobally::without_defaults` on an empty input: no element comes out.
///
/// Covers `CombineTest$WindowingTests.testWindowedCombineEmpty` in the global window.
pub fn build_combine_globally_empty_without_defaults(p: &TestPipeline) {
    let sums = p.apply("Create", Create::new(Vec::<i64>::new())).apply(
        "SumAll",
        CombineGlobally::new(Sum::new()).without_defaults(),
    );
    passert::that("AssertEmpty", &sums).empty();
}

/// Validates a global and a per-key combine of an empty input: the global combine emits the
/// default value of the combine, and the per-key combine emits nothing.
///
/// Java: `CombineTest$BasicTests.testSimpleCombineEmpty`.
pub fn build_simple_combine_empty(p: &TestPipeline) {
    let input = p.apply("Create", Create::new(Vec::<(String, i64)>::new()));
    let sum = input
        .map("Values", |(_, v): (String, i64)| v)
        .combine_globally("SumGlobally", Sum::new());
    let sum_per_key = input.combine_per_key("SumPerKey", Sum::new());
    passert::that("AssertGlobalSum", &sum).contains_in_any_order([0_i64]);
    passert::that("AssertPerKeySums", &sum_per_key).empty();
}
