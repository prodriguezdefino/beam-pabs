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

//! Timestamp policies, watermark delay, and idle high-watermark checks.

use std::time::{Duration, Instant};

use beam::transforms::sdf::RestrictionTracker;
use beam::values::IsBounded;
use beam_io_kafka::TimestampPolicy;
use beam_io_kafka::read::call::{
    BROKER_REQUEST_INTERVAL, IdleCheck, RecordTimestamp, idle_check, idle_watermark,
    record_timestamps,
};
use beam_io_kafka::read::restriction::{PartitionRestriction, PartitionTracker};

const IDLE: Duration = Duration::from_secs(1);

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

#[test]
fn a_fetched_assignment_trusts_its_cached_high_watermark() {
    let now = Instant::now();
    assert_eq!(idle_check(true, None, now), IdleCheck::Cached);
    assert_eq!(idle_check(true, Some(now), now), IdleCheck::Cached);
}

#[test]
fn an_assignment_with_no_record_asks_the_broker_at_most_once_in_the_interval() {
    // Before a record, the cached high watermark can come from before the assignment: a
    // stale value that would move the watermark ahead of records.
    let now = Instant::now();
    assert_eq!(idle_check(false, None, now), IdleCheck::Broker);
    assert_eq!(
        idle_check(false, Some(now), now + BROKER_REQUEST_INTERVAL - ms(1)),
        IdleCheck::Skip
    );
    assert_eq!(
        idle_check(false, Some(now), now + BROKER_REQUEST_INTERVAL),
        IdleCheck::Broker
    );
}

#[test]
fn an_idle_partition_holds_its_watermark_one_fetch_wait_behind_the_wall_clock() {
    let now = beam::Instant::from_millis(10_000);
    let default_policy = TimestampPolicy::default();
    assert_eq!(
        idle_watermark(default_policy, now, ms(500)),
        beam::Instant::from_millis(9_500)
    );
    assert_eq!(idle_watermark(default_policy, now, Duration::ZERO), now);
    assert_eq!(
        idle_watermark(
            TimestampPolicy::CreateTime {
                max_delay: ms(2_000),
            },
            now,
            ms(500),
        ),
        beam::Instant::from_millis(7_500)
    );
    assert_eq!(
        idle_watermark(TimestampPolicy::LogAppendTime, now, ms(500)),
        beam::Instant::from_millis(9_500)
    );
    assert_eq!(
        idle_watermark(TimestampPolicy::ProcessingTime, now, ms(500)),
        now
    );
}

#[test]
fn timestamp_policies_assign_element_timestamps_and_watermarks() {
    let t0 = beam::Instant::from_millis(10_000);
    let t_earlier = beam::Instant::from_millis(7_000);
    let now = beam::Instant::from_millis(20_000);

    // CreateTime with a 5 s delay keeps a record 3 s out of order on time.
    let delayed = TimestampPolicy::CreateTime {
        max_delay: ms(5_000),
    };
    let tracker = PartitionTracker::new(PartitionRestriction::from_offset(0), IsBounded::Unbounded);
    let (ts1, wm1) = record_timestamps(
        delayed,
        RecordTimestamp::CreateTime(t0),
        || now,
        "events",
        0,
        1,
    )
    .unwrap();
    assert_eq!(ts1, t0);
    assert_eq!(wm1, beam::Instant::from_millis(5_000));
    tracker.advance_watermark(wm1);

    let (ts2, wm2) = record_timestamps(
        delayed,
        RecordTimestamp::CreateTime(t_earlier),
        || now,
        "events",
        0,
        2,
    )
    .unwrap();
    assert_eq!(ts2, t_earlier);
    assert!(ts2 >= tracker.current_watermark().unwrap());
    tracker.advance_watermark(wm2);
    assert_eq!(
        tracker.current_watermark(),
        Some(beam::Instant::from_millis(5_000))
    );

    // NotAvailable falls back to wall clock under CreateTime.
    let (ts3, wm3) = record_timestamps(
        delayed,
        RecordTimestamp::NotAvailable,
        || now,
        "events",
        0,
        3,
    )
    .unwrap();
    assert_eq!(ts3, now);
    assert_eq!(wm3, beam::Instant::from_millis(15_000));

    // LogAppendTime accepts broker append timestamps and rejects other types.
    let (ts_log, wm_log) = record_timestamps(
        TimestampPolicy::LogAppendTime,
        RecordTimestamp::LogAppendTime(t0),
        || now,
        "events",
        1,
        4,
    )
    .unwrap();
    assert_eq!((ts_log, wm_log), (t0, t0));
    for bad in [
        RecordTimestamp::CreateTime(t0),
        RecordTimestamp::NotAvailable,
    ] {
        let err = record_timestamps(TimestampPolicy::LogAppendTime, bad, || now, "events", 1, 5)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("LogAppendTime")
                && err.contains("partition 1")
                && err.contains("offset 5"),
            "{err}"
        );
    }

    // ProcessingTime always uses the wall clock.
    for record_ts in [
        RecordTimestamp::CreateTime(t0),
        RecordTimestamp::LogAppendTime(t0),
        RecordTimestamp::NotAvailable,
    ] {
        let (ts, wm) = record_timestamps(
            TimestampPolicy::ProcessingTime,
            record_ts,
            || now,
            "events",
            0,
            6,
        )
        .unwrap();
        assert_eq!((ts, wm), (now, now));
    }
}

#[test]
fn an_empty_partition_moves_its_watermark_at_each_idle_call_after_its_end_event() {
    // The first call of a new assignment: no record and no fetch response yet.
    let t0 = Instant::now();
    assert_eq!(idle_check(false, None, t0), IdleCheck::Broker);
    // That call or the next one gets the end of the partition, so each idle call 1 s apart
    // uses the cached high watermark, also right after the broker request.
    let watermarks: Vec<beam::Instant> = (1..=3)
        .map(|n| {
            let now = t0 + IDLE * n;
            assert_eq!(idle_check(true, Some(t0), now), IdleCheck::Cached);
            idle_watermark(
                TimestampPolicy::default(),
                beam::Instant::from_millis(10_000 + 1_000 * i64::from(n)),
                ms(500),
            )
        })
        .collect();
    assert!(
        watermarks.windows(2).all(|pair| pair[0] < pair[1]),
        "{watermarks:?}"
    );
}
