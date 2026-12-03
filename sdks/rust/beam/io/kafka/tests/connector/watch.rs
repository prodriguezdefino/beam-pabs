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

//! Dynamic partition discovery restriction, tracker, and diff tests.

use std::collections::BTreeSet;

use beam::Instant;
use beam::coders::DefaultCoder;
use beam::transforms::sdf::RestrictionTracker;
use beam::values::IsBounded;
use beam_io_kafka::StartOffset;
use beam_io_kafka::read::watch::{
    PartitionWatchRestriction, PartitionWatchTracker, new_partitions, start_offset_for_poll,
};

#[test]
fn partition_watch_restriction_and_tracker_deduplicate_and_checkpoint() {
    let initial = PartitionWatchRestriction {
        seen: vec![0, 2, 5],
        watermark: Instant::from_millis(12_345),
    };
    let bytes = DefaultCoder::encode(&initial).unwrap();
    assert_eq!(PartitionWatchRestriction::decode(&bytes).unwrap(), initial);

    let tracker =
        PartitionWatchTracker::new(PartitionWatchRestriction::empty(), IsBounded::Unbounded);
    assert_eq!(tracker.boundedness(), IsBounded::Unbounded);
    assert_eq!(tracker.current_watermark(), None);
    assert!(tracker.check_done().is_err());

    assert!(tracker.try_claim(&0));
    assert!(tracker.try_claim(&1));
    // Already seen partitions cannot be claimed twice.
    assert!(!tracker.try_claim(&1));
    assert_eq!(tracker.seen(), BTreeSet::from([0, 1]));

    // Mid-poll splits are refused so only one watcher owns the topic.
    assert!(tracker.try_split(0.5).is_none());

    tracker.advance_watermark(Instant::from_millis(5_000));
    tracker.advance_watermark(Instant::from_millis(4_000));
    assert_eq!(
        tracker.current_watermark(),
        Some(Instant::from_millis(5_000))
    );

    let (primary, residual) = tracker.try_split(0.0).expect("checkpoint succeeds");
    assert_eq!(primary.seen, vec![0, 1]);
    assert_eq!(primary.watermark, Instant::from_millis(5_000));
    assert_eq!(residual, primary);
    assert!(tracker.was_checkpointed());
    assert!(tracker.check_done().is_ok());
    // Further claims and duplicate checkpoints are refused.
    assert!(!tracker.try_claim(&2));
    assert!(tracker.try_split(0.0).is_none());

    let bounded =
        PartitionWatchTracker::new(PartitionWatchRestriction::empty(), IsBounded::Bounded);
    assert_eq!(bounded.boundedness(), IsBounded::Bounded);
    assert!(bounded.try_claim(&0));
    bounded.finish();
    assert!(!bounded.was_checkpointed());
    assert!(bounded.check_done().is_ok());
    assert!(!bounded.try_claim(&1));
    assert!(bounded.try_split(0.0).is_none());
}

#[test]
fn partition_watch_diffs_new_partitions_and_starts_them_from_earliest() {
    let seen = BTreeSet::from([0, 2]);
    assert_eq!(new_partitions(&[3, 1, 2, 0, 3], &seen), vec![1, 3]);
    assert!(new_partitions(&[0, 2], &seen).is_empty());

    assert_eq!(
        start_offset_for_poll(StartOffset::Latest, true),
        StartOffset::Latest
    );
    assert_eq!(
        start_offset_for_poll(StartOffset::Committed, true),
        StartOffset::Committed
    );
    for configured in [
        StartOffset::Earliest,
        StartOffset::Latest,
        StartOffset::Committed,
    ] {
        assert_eq!(
            start_offset_for_poll(configured, false),
            StartOffset::Earliest
        );
    }
}
