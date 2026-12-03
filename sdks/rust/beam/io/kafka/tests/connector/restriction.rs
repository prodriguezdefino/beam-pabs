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

//! Partition restriction, tracker, backlog sizing, and coder round-trip tests.

use beam::Instant;
use beam::coders::DefaultCoder;
use beam::transforms::sdf::RestrictionTracker;
use beam::values::IsBounded;
use beam_io_kafka::PartitionStart;
use beam_io_kafka::read::restriction::{PartitionBacklogs, PartitionRestriction, PartitionTracker};

fn restriction(start: i64, end: i64) -> PartitionRestriction {
    PartitionRestriction {
        start,
        end,
        watermark: Instant::from_millis(1_000),
    }
}

#[test]
fn only_a_split_by_the_runner_marks_the_tracker_as_split() {
    let finished = PartitionTracker::new(restriction(0, i64::MAX), IsBounded::Bounded);
    assert!(finished.try_claim(&3));
    finished.finish();
    assert!(!finished.was_split());
    assert!(!finished.try_claim(&4));

    let checkpointed = PartitionTracker::new(restriction(0, i64::MAX), IsBounded::Unbounded);
    assert!(checkpointed.try_claim(&3));
    assert!(!checkpointed.was_split());
    assert!(checkpointed.try_split(0.0).is_some());
    assert!(checkpointed.was_split());
    assert!(!checkpointed.try_claim(&4));
}

#[test]
fn the_restriction_and_the_partition_round_trip_through_their_coders() {
    let value = restriction(5, i64::MAX);
    let bytes = DefaultCoder::encode(&value).unwrap();
    assert_eq!(PartitionRestriction::decode(&bytes).unwrap(), value);

    [None, Some(Instant::from_millis(42))]
        .into_iter()
        .for_each(|stop_at| {
            let start = PartitionStart {
                topic: "events".to_string(),
                partition: 3,
                offset: 17,
                stop_at,
            };
            let bytes = DefaultCoder::encode(&start).unwrap();
            assert_eq!(PartitionStart::decode(&bytes).unwrap(), start);
        });
}

#[test]
fn the_backlog_ends_at_the_high_watermark_or_the_restriction_end() {
    assert_eq!(restriction(10, i64::MAX).backlog(Some(25)), 15.0);
    assert_eq!(restriction(10, 20).backlog(Some(25)), 10.0);
    assert_eq!(restriction(10, 20).backlog(None), 10.0);
    assert_eq!(restriction(10, i64::MAX).backlog(None), 0.0);
    assert_eq!(restriction(30, i64::MAX).backlog(Some(25)), 0.0);
}

#[test]
fn the_size_is_unknown_until_the_high_watermark_is_known() {
    let sizes = PartitionBacklogs::default();
    // Dataflow ignores a backlog of 1 byte, so an unknown size is not reported.
    assert_eq!(sizes.restriction_size(0, &restriction(10, i64::MAX)), 1.0);
    // A bounded restriction has records left, but no record size yet.
    assert_eq!(sizes.restriction_size(0, &restriction(10, 20)), 1.0);
    sizes.observe_records(0, 500, 5);
    assert_eq!(sizes.restriction_size(0, &restriction(10, 20)), 1_000.0);
}

#[test]
fn the_size_is_the_record_backlog_times_the_average_record_bytes() {
    let sizes = PartitionBacklogs::default();
    sizes.set_high_watermark(3, 1_010);
    sizes.observe_records(3, 3_000, 10);
    assert_eq!(
        sizes.restriction_size(3, &restriction(10, i64::MAX)),
        300_000.0
    );
    // Another partition keeps its own average, and has none yet.
    sizes.set_high_watermark(4, 20);
    assert_eq!(sizes.restriction_size(4, &restriction(10, i64::MAX)), 1.0);
}

#[test]
fn the_average_record_bytes_move_toward_recent_batches() {
    let sizes = PartitionBacklogs::default();
    sizes.set_high_watermark(0, 1_000);
    sizes.observe_records(0, 100 * 1_000, 1_000);
    sizes.observe_records(0, 300 * 1_000, 1_000);
    let avg = sizes.restriction_size(0, &restriction(999, i64::MAX));
    assert!(avg > 100.0 && avg < 300.0, "average {avg}");
}

#[test]
fn a_caught_up_partition_has_a_size_of_zero() {
    let sizes = PartitionBacklogs::default();
    sizes.set_high_watermark(0, 500);
    // Zero, not 1: Dataflow keeps the last backlog when the source reports 1 byte. No record
    // size is needed when no record is left.
    assert_eq!(sizes.restriction_size(0, &restriction(500, i64::MAX)), 0.0);
}

#[test]
fn claims_accept_gaps_and_a_checkpoint_resumes_after_the_last_claim() {
    let tracker = PartitionTracker::new(restriction(10, i64::MAX), IsBounded::Unbounded);
    assert!(tracker.try_claim(&10));
    assert!(tracker.try_claim(&14), "an offset after a gap");
    assert!(!tracker.try_claim(&12), "an earlier offset");
    let tracker = PartitionTracker::new(restriction(10, i64::MAX), IsBounded::Unbounded);
    assert!(tracker.try_claim(&10) && tracker.try_claim(&14));
    tracker.advance_watermark(Instant::from_millis(5_000));
    let residual = tracker.try_checkpoint().expect("work is left");
    assert_eq!(
        residual,
        PartitionRestriction {
            start: 15,
            end: i64::MAX,
            watermark: Instant::from_millis(5_000),
        }
    );
    assert_eq!(tracker.current_restriction().end, 15);
    assert!(
        !tracker.try_claim(&15),
        "the primary ends at the checkpoint"
    );
    assert_eq!(tracker.last_claimed(), Some(14));
}

#[test]
fn only_checkpoints_split_a_partition() {
    let tracker = PartitionTracker::new(restriction(0, 100), IsBounded::Bounded);
    assert!(tracker.try_claim(&0));
    assert_eq!(tracker.try_split(0.5), None);
    assert_eq!(tracker.current_restriction().end, 100);
}

#[test]
fn the_watermark_starts_from_the_restriction_and_never_moves_back() {
    let tracker = PartitionTracker::new(restriction(0, i64::MAX), IsBounded::Unbounded);
    assert_eq!(
        tracker.current_watermark(),
        Some(Instant::from_millis(1_000))
    );
    tracker.advance_watermark(Instant::from_millis(500));
    assert_eq!(
        tracker.current_watermark(),
        Some(Instant::from_millis(1_000))
    );
    tracker.advance_watermark(Instant::from_millis(3_000));
    assert_eq!(
        tracker.current_watermark(),
        Some(Instant::from_millis(3_000))
    );
}

#[test]
fn progress_counts_the_records_left_to_the_high_watermark() {
    let tracker = PartitionTracker::new(restriction(10, i64::MAX), IsBounded::Unbounded);
    assert!(!tracker.is_caught_up(), "no high watermark yet");
    tracker.set_high_watermark(20);
    assert!(tracker.try_claim(&13));
    let progress = tracker.current_progress();
    assert_eq!(
        (progress.work_completed, progress.work_remaining),
        (4.0, 6.0)
    );
    assert!(!tracker.is_caught_up());
    assert!(tracker.try_claim(&19));
    assert!(tracker.is_caught_up());
}

#[test]
fn a_new_partition_has_no_watermark_until_it_gets_one() {
    let tracker = PartitionTracker::new(PartitionRestriction::from_offset(0), IsBounded::Unbounded);
    assert_eq!(tracker.current_watermark(), None);
    tracker.advance_watermark(Instant::from_millis(2_000));
    assert_eq!(
        tracker.current_watermark(),
        Some(Instant::from_millis(2_000))
    );
}

#[test]
fn a_caught_up_partition_has_work_until_its_restriction_ends() {
    let progress = |tracker: &PartitionTracker| {
        let progress = tracker.current_progress();
        (progress.work_completed, progress.work_remaining)
    };
    let untouched = PartitionTracker::new(restriction(10, i64::MAX), IsBounded::Unbounded);
    untouched.set_high_watermark(10);
    assert_eq!(progress(&untouched), (0.0, 1.0));
    assert_eq!(untouched.current_progress().fraction_completed(), 0.0);

    let caught_up = PartitionTracker::new(restriction(10, i64::MAX), IsBounded::Bounded);
    caught_up.set_high_watermark(13);
    assert!(caught_up.try_claim(&12));
    assert_eq!(progress(&caught_up), (3.0, 1.0));
    caught_up.finish();
    assert_eq!(
        progress(&caught_up),
        (3.0, 0.0),
        "the restriction ends at 13"
    );
}

#[test]
fn finish_ends_a_bounded_restriction_after_the_claimed_offsets() {
    let tracker = PartitionTracker::new(restriction(10, i64::MAX), IsBounded::Bounded);
    assert!(tracker.check_done().is_err());
    assert!(tracker.try_claim(&12));
    tracker.finish();
    assert!(tracker.check_done().is_ok());
    assert_eq!(tracker.current_restriction().end, 13);

    let untouched = PartitionTracker::new(restriction(10, i64::MAX), IsBounded::Bounded);
    untouched.finish();
    assert!(
        untouched.check_done().is_ok(),
        "nothing claimed, nothing left"
    );
    assert_eq!(untouched.boundedness(), IsBounded::Bounded);
}
