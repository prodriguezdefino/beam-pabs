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

//! Tests for `OffsetRange` and the restriction trackers: splits, claims and progress.

use beam_core::coders::{Coder, Context, DefaultCoder, URN_KV};
use beam_core::prelude::*;
use beam_core::transforms::sdf::{
    OffsetRange, OffsetRangeTracker, RestrictionError, RestrictionTracker, WatermarkedTracker,
};
use beam_core::windowing::ManualWatermarkEstimator;

#[test]
fn offset_ranges_and_trackers_work_at_the_ends_of_the_i64_range() {
    let full = OffsetRange::new(i64::MIN, i64::MAX);
    assert_eq!(
        full.size(),
        (i128::from(i64::MAX) - i128::from(i64::MIN)) as f64
    );
    assert_eq!(OffsetRange::new(i64::MAX, i64::MIN).size(), 0.0);
    let halves = full.even_splits(2);
    assert_eq!(halves.len(), 2);
    assert_eq!((halves[0].start, halves[1].end), (i64::MIN, i64::MAX));
    assert_eq!(halves[0].end, halves[1].start);

    let tail = OffsetRange::new(i64::MAX - 3, i64::MAX);
    assert_eq!(tail.sized_splits(2).last().unwrap().end, i64::MAX);

    // `i64::MIN` is a valid first position, not "nothing attempted".
    let tracker = OffsetRangeTracker::new(OffsetRange::new(i64::MIN, i64::MIN + 4));
    assert!(tracker.try_claim(&i64::MIN));
    assert_eq!(tracker.last_claimed(), Some(i64::MIN));
    assert!(
        !tracker.try_claim(&i64::MIN),
        "a repeated claim is not monotonic"
    );

    let untouched = OffsetRangeTracker::new(full);
    let (primary, residual) = untouched.try_split(0.5).expect("a split of the full range");
    assert_eq!((primary.start, residual.end), (i64::MIN, i64::MAX));
    assert!(untouched.current_progress().work_remaining > 0.0);
}

#[test]
fn test_offset_range_properties() {
    let range = OffsetRange::new(10, 50);
    assert_eq!(range.start, 10);
    assert_eq!(range.end, 50);
    assert_eq!(range.size(), 40.0);
    assert!(!range.is_empty());
    assert!(range.contains(10));
    assert!(range.contains(49));
    assert!(!range.contains(50));
    assert!(!range.contains(9));

    let empty = OffsetRange::new(50, 50);
    assert!(empty.is_empty());
    assert_eq!(empty.size(), 0.0);

    let inverted = OffsetRange::new(50, 10);
    assert!(inverted.is_empty());
    assert_eq!(inverted.size(), 0.0);
}

#[test]
fn test_offset_range_even_splits() {
    let range = OffsetRange::new(0, 10);

    let splits = range.even_splits(2);
    assert_eq!(
        splits,
        vec![OffsetRange::new(0, 5), OffsetRange::new(5, 10)]
    );

    let splits = range.even_splits(3);
    assert_eq!(
        splits,
        vec![
            OffsetRange::new(0, 3),
            OffsetRange::new(3, 6),
            OffsetRange::new(6, 10)
        ]
    );

    // Verify union of even splits equals original without gaps
    let range = OffsetRange::new(7, 103);
    let splits = range.even_splits(5);
    assert_eq!(splits.first().unwrap().start, 7);
    assert_eq!(splits.last().unwrap().end, 103);
    for window in splits.windows(2) {
        assert_eq!(window[0].end, window[1].start);
    }

    // An empty range comes back whole, even one whose size would overflow.
    let inverted = OffsetRange::new(i64::MAX, i64::MIN);
    assert_eq!(inverted.even_splits(2), vec![inverted]);
}

#[test]
fn test_offset_range_sized_splits() {
    let range = OffsetRange::new(0, 24);
    let splits = range.sized_splits(10);
    assert_eq!(
        splits,
        vec![
            OffsetRange::new(0, 10),
            OffsetRange::new(10, 20),
            OffsetRange::new(20, 24)
        ]
    );

    let splits = range.sized_splits(50);
    assert_eq!(splits, vec![OffsetRange::new(0, 24)]);

    // A range that divides evenly gets no trailing empty split.
    assert_eq!(
        OffsetRange::new(0, 20).sized_splits(10),
        vec![OffsetRange::new(0, 10), OffsetRange::new(10, 20)]
    );

    // A non-positive size returns the range whole. `i64::MIN` comes first: stepping by
    // it overflows at once, where stepping by 0 would loop forever.
    for size in [i64::MIN, 0] {
        assert_eq!(range.sized_splits(size), vec![range], "size {size}");
    }
}

#[test]
fn test_offset_range_coder_roundtrip() {
    let original = OffsetRange::new(1024, 2048);
    let encoded = original.encode().expect("Encoding must succeed");
    let decoded = OffsetRange::decode(&encoded).expect("Decoding must succeed");
    assert_eq!(original, decoded);

    // The standalone coder declares and writes the same KV<varint, varint> encoding.
    let coder = OffsetRange::coder();
    assert_eq!(coder.urn(), URN_KV);
    let mut written = Vec::new();
    coder
        .encode(&original, &mut written, Context::Nested)
        .expect("Encoding must succeed");
    assert_eq!(written, (1024i64, 2048i64).encode().unwrap());
    assert_eq!(
        coder
            .decode(&mut written.as_slice(), Context::Nested)
            .unwrap(),
        original
    );
}

#[test]
fn test_tracker_claim_progression() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, 5));

    assert_eq!(tracker.last_claimed(), None);
    assert!(tracker.try_claim(&0));
    assert_eq!(tracker.last_claimed(), Some(0));
    assert!(tracker.try_claim(&1));
    assert!(tracker.try_claim(&2));
    assert!(tracker.try_claim(&3));
    assert!(tracker.try_claim(&4));
    assert_eq!(tracker.last_claimed(), Some(4));

    // Claiming beyond range ends work
    assert!(!tracker.try_claim(&5));
    assert!(tracker.check_done().is_ok());
}

#[test]
fn test_tracker_out_of_bounds_claim() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(10, 20));
    assert!(!tracker.try_claim(&5));
    assert!(matches!(
        tracker.error(),
        Some(RestrictionError::OutOfBounds(_))
    ));
    assert!(tracker.check_done().is_err());
}

#[test]
fn test_tracker_non_monotonic_claim() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, 10));
    assert!(tracker.try_claim(&2));
    assert!(!tracker.try_claim(&1));
    assert!(matches!(
        tracker.error(),
        Some(RestrictionError::NonMonotonicClaim(_, _))
    ));
}

#[test]
fn test_tracker_incomplete_work_fails_check_done() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, 10));
    assert!(tracker.try_claim(&0));
    assert!(tracker.try_claim(&1));
    // Stopped at 1 without attempting up to 9
    let err = tracker.check_done().unwrap_err();
    assert!(matches!(err, RestrictionError::IncompleteWork(_)));

    let empty_tracker = OffsetRangeTracker::new(OffsetRange::new(0, 0));
    assert!(empty_tracker.check_done().is_ok());

    // Claiming the last offset completes the work; no failed claim past the end is needed.
    let exact = OffsetRangeTracker::new(OffsetRange::new(0, 3));
    (0..3).for_each(|i| assert!(exact.try_claim(&i)));
    assert!(exact.check_done().is_ok());
}

#[test]
fn test_tracker_progress_reporting() {
    // A non-zero start checks that progress is measured from it.
    let tracker = OffsetRangeTracker::new(OffsetRange::new(10, 20));

    // Initially
    let p = tracker.current_progress();
    assert_eq!(p.work_completed, 0.0);
    assert_eq!(p.work_remaining, 10.0);
    assert_eq!(p.fraction_completed(), 0.0);

    // After claiming 4 elements (10, 11, 12, 13)
    assert!(tracker.try_claim(&10));
    assert!(tracker.try_claim(&11));
    assert!(tracker.try_claim(&12));
    assert!(tracker.try_claim(&13));

    let p = tracker.current_progress();
    assert_eq!(p.work_completed, 4.0);
    assert_eq!(p.work_remaining, 6.0);
    assert_eq!(p.fraction_completed(), 0.4);
}

/// A claim after the end of the range fails, and the completed work is the size of the range.
#[test]
fn progress_after_a_failed_claim_stays_in_the_range() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(10, 20));
    assert!(tracker.try_claim(&10));
    assert!(!tracker.try_claim(&1_000));

    let p = tracker.current_progress();
    assert_eq!(p.work_completed, 10.0);
    assert_eq!(p.work_remaining, 0.0);
    assert_eq!(p.fraction_completed(), 1.0);
}

/// A `NaN` fraction gives no split, and the tracker keeps its restriction.
#[test]
fn a_nan_fraction_does_not_split() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, 10));
    assert!(tracker.try_claim(&0));

    assert_eq!(tracker.try_split(f64::NAN), None);
    assert_eq!(tracker.current_restriction(), OffsetRange::new(0, 10));
}

#[test]
fn test_tracker_dynamic_split_before_processing() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, 10));

    // Split at 50% remainder before claiming
    let (primary, residual) = tracker
        .try_split(0.5)
        .expect("Split before processing must succeed");
    assert_eq!(primary, OffsetRange::new(0, 5));
    assert_eq!(residual, OffsetRange::new(5, 10));
    assert_eq!(tracker.current_restriction(), OffsetRange::new(0, 5));

    // A split that would leave the residual empty is refused.
    assert_eq!(tracker.try_split(1.0), None);
    assert_eq!(tracker.current_restriction(), OffsetRange::new(0, 5));

    // Process primary
    for i in 0..5 {
        assert!(tracker.try_claim(&i));
    }
    assert!(!tracker.try_claim(&5));
    assert!(tracker.check_done().is_ok());
}

#[test]
fn test_tracker_dynamic_split_mid_stream() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, 10));

    assert!(tracker.try_claim(&0));
    assert!(tracker.try_claim(&1));
    assert!(tracker.try_claim(&2));

    // Split remainder: work remaining is [3, 10) (7 units).
    // fraction 0.5 of 7 is 3.5 -> ceil(3.5) = 4.
    // split point is 2 + 4 = 6.
    let (primary, residual) = tracker
        .try_split(0.5)
        .expect("Mid-stream split must succeed");
    assert_eq!(primary, OffsetRange::new(0, 6));
    assert_eq!(residual, OffsetRange::new(6, 10));

    assert!(tracker.try_claim(&3));
    assert!(tracker.try_claim(&4));
    assert!(tracker.try_claim(&5));
    assert!(!tracker.try_claim(&6));
    assert!(tracker.check_done().is_ok());
}

/// A `WatermarkedTracker` splits as the tracker that it wraps.
#[test]
fn test_watermarked_tracker_splits_as_the_tracker_it_wraps() {
    let tracker = WatermarkedTracker::new(
        OffsetRangeTracker::new(OffsetRange::new(0, 10)),
        ManualWatermarkEstimator::new(Instant::from_millis(0)),
    );
    for i in 0..3 {
        assert!(tracker.try_claim(&i));
    }
    assert_eq!(
        tracker.try_split(0.5),
        Some((OffsetRange::new(0, 6), OffsetRange::new(6, 10)))
    );
    assert_eq!(tracker.current_restriction(), OffsetRange::new(0, 6));
}

#[test]
fn test_tracker_checkpoint_split_fraction_zero() {
    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, 10));

    assert!(tracker.try_claim(&0));
    assert!(tracker.try_claim(&1));

    // Self-checkpointing split at fraction 0.0: should stop as soon as possible
    let (primary, residual) = tracker
        .try_split(0.0)
        .expect("Checkpoint split must succeed");
    assert_eq!(primary, OffsetRange::new(0, 2));
    assert_eq!(residual, OffsetRange::new(2, 10));

    // Immediate stop
    assert!(!tracker.try_claim(&2));
    assert!(tracker.check_done().is_ok());
}

/// Every way a split can interleave with a claim loop leaves the claimed offsets in the
/// primary and hands out only unclaimed ones in the residual.
///
/// `try_claim` and `try_split` each run under the tracker's lock, so any concurrent run
/// is equivalent to some sequential order. This test enumerates all of them: a split
/// after each possible claim count, at fractions from checkpoint (0) to all (1).
#[test]
fn a_split_at_any_point_of_a_claim_loop_partitions_the_range() {
    const END: i64 = 16;
    for claims_before_split in 0..=END {
        for fraction in [0.0, 0.25, 0.5, 0.99, 1.0] {
            let case = format!("split after {claims_before_split} claims at {fraction}");
            let tracker = OffsetRangeTracker::new(OffsetRange::new(0, END));
            for pos in 0..claims_before_split {
                assert!(tracker.try_claim(&pos), "{case}: claim {pos}");
            }
            assert_eq!(
                tracker.last_attempted(),
                (claims_before_split > 0).then(|| claims_before_split - 1),
                "{case}"
            );

            let split = tracker.try_split(fraction);

            let mut claimed = (0..claims_before_split).collect::<Vec<_>>();
            let mut pos = claims_before_split;
            while tracker.try_claim(&pos) {
                claimed.push(pos);
                pos += 1;
            }
            assert!(tracker.check_done().is_ok(), "{case}");

            let primary_end = match split {
                Some((primary, residual)) => {
                    assert_eq!(primary, OffsetRange::new(0, residual.start), "{case}");
                    assert_eq!(residual.end, END, "{case}");
                    assert!(
                        claims_before_split <= residual.start,
                        "{case}: residual {residual:?} overlaps a claimed offset"
                    );
                    residual.start
                }
                None => END,
            };
            assert_eq!(
                tracker.current_restriction(),
                OffsetRange::new(0, primary_end),
                "{case}"
            );
            assert_eq!(claimed, (0..primary_end).collect::<Vec<_>>(), "{case}");
        }
    }
}

/// One round of a claimer thread racing a splitter on real threads. Returns the last
/// offset claimed and the residual handed back, if any.
fn race_claim_against_split(end: i64) -> (Option<i64>, Option<OffsetRange>) {
    use std::sync::{Arc, Barrier};

    let tracker = OffsetRangeTracker::new(OffsetRange::new(0, end));
    let barrier = Arc::new(Barrier::new(2));
    let claimer = {
        let tracker = tracker.clone();
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || {
            barrier.wait();
            let mut pos = 0;
            while tracker.try_claim(&pos) {
                pos += 1;
            }
        })
    };
    barrier.wait();
    let mut residual = None;
    // Bounded by the claimer, not by tracker state, so a broken tracker cannot hang it.
    while residual.is_none() && !claimer.is_finished() {
        residual = tracker.try_split(0.0).map(|(_, residual)| residual);
    }
    claimer.join().unwrap();
    (tracker.last_claimed(), residual)
}

/// Smoke test that the lock really serialises claims and splits across threads; the
/// interleavings themselves are covered deterministically above.
#[test]
fn claimed_offsets_never_overlap_a_concurrent_split_residual() {
    for round in 0..200 {
        let (last_claimed, residual) = race_claim_against_split(64);
        if let (Some(claimed), Some(residual)) = (last_claimed, residual) {
            assert!(
                claimed < residual.start,
                "round {round}: offset {claimed} was claimed but also given to residual {residual:?}"
            );
        }
    }
}
