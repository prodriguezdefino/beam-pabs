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

//! The server splits of the stream tracker of the Storage Read connector, against a fake
//! Storage Read service.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use beam::internals::{MetricsContainer, MetricsScope};
use beam::metrics::{
    MetricResults, RETRY_WAIT_COUNTER_NAME, THROTTLE_TIME_COUNTER_NAME, THROTTLE_TIME_NAMESPACE,
};
use beam::transforms::sdf::RestrictionTracker;
use beam_io_gcp::bigquery::METRICS;
use beam_io_gcp::bigquery::read::{StreamRestriction, StreamTracker};
use google_cloud_bigquery::client::Read;
use google_cloud_bigquery::model::{
    ReadRowsRequest, ReadRowsResponse, ReadStream, SplitReadStreamRequest, SplitReadStreamResponse,
};
use google_cloud_gax::error::Error;
use google_cloud_gax::error::rpc::{Code, Status};
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::response::Response;
use google_cloud_gax::streaming::ResponseStream;
use tokio::sync::{Notify, mpsc};

use crate::common::{bq_api_request_count, rpc_error};

fn stream(start: i64) -> StreamRestriction {
    StreamRestriction {
        start,
        ..StreamRestriction::new("streams/0", 1_000, 1)
    }
}

fn claim(end: i64) -> (String, i64) {
    ("streams/0".to_string(), end)
}

/// A Storage Read service that splits `streams/0` into `streams/0/p` and `streams/0/r`. With
/// `release`, a split call reports on `entered` and then waits for `release`.
#[derive(Debug, Default)]
struct FakeSplits {
    split: bool,
    primary_readable: bool,
    errors: Mutex<VecDeque<Code>>,
    fractions: Mutex<Vec<f64>>,
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: Option<Arc<Notify>>,
}

impl google_cloud_bigquery::stub::Read for FakeSplits {
    async fn split_read_stream(
        &self,
        req: SplitReadStreamRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<Response<SplitReadStreamResponse>> {
        self.fractions.lock().unwrap().push(req.fraction);
        if let Some(code) = self.errors.lock().unwrap().pop_front() {
            return Err(rpc_error(code));
        }
        if let Some(release) = &self.release {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                let _ = entered.send(());
            }
            release.notified().await;
        }
        let mut response = SplitReadStreamResponse::new();
        if self.split {
            response = response
                .set_primary_stream(ReadStream::new().set_name(format!("{}/p", req.name)))
                .set_remainder_stream(ReadStream::new().set_name(format!("{}/r", req.name)));
        }
        Ok(Response::from(response))
    }

    async fn read_rows(
        &self,
        _req: ReadRowsRequest,
        _options: RequestOptions,
    ) -> google_cloud_gax::Result<ResponseStream<ReadRowsResponse>> {
        let (sender, receiver) = mpsc::channel(1);
        if !self.primary_readable {
            let status = Status::default()
                .set_code(Code::OutOfRange)
                .set_message("past the end");
            sender.try_send(Err(Error::service(status))).unwrap();
        }
        Ok(ResponseStream::from(receiver))
    }
}

fn tracker_with(fake: FakeSplits) -> (StreamTracker, Arc<FakeSplits>) {
    let fake = Arc::new(fake);
    let client = Read::from_stub::<FakeSplits>(Arc::clone(&fake));
    (
        StreamTracker::new(stream(0)).with_client(Some(client)),
        fake,
    )
}

#[test]
fn a_split_continues_in_the_primary_stream() {
    let (tracker, fake) = tracker_with(FakeSplits {
        split: true,
        primary_readable: true,
        ..FakeSplits::default()
    });
    assert!(tracker.try_claim(&claim(100)));
    tracker.set_fraction(0.1);

    let (primary, residual) = tracker.try_split(0.5).unwrap();
    // Half of the 90% that is left is a split at 55% of the stream.
    assert_eq!(*fake.fractions.lock().unwrap(), [0.55]);
    assert_eq!(
        primary,
        StreamRestriction {
            stream: "streams/0/p".to_string(),
            estimated_rows: 550,
            ..stream(0)
        }
    );
    assert_eq!(residual, StreamRestriction::new("streams/0/r", 450, 1));
    assert!(
        !tracker.try_claim(&claim(150)),
        "rows of the split stream are not claimed"
    );
    assert!(tracker.try_claim(&("streams/0/p".to_string(), 150)));
}

#[test]
fn a_split_before_the_claimed_rows_is_refused() {
    let (tracker, _) = tracker_with(FakeSplits {
        split: true,
        primary_readable: false,
        ..FakeSplits::default()
    });
    assert!(tracker.try_claim(&claim(100)));
    assert_eq!(tracker.try_split(0.5), None);
    assert_eq!(tracker.current_restriction(), stream(0));
    assert!(
        tracker.try_claim(&claim(150)),
        "reading continues in the same stream"
    );
}

#[test]
fn a_split_that_the_server_declines_is_refused() {
    let (tracker, _) = tracker_with(FakeSplits {
        split: false,
        primary_readable: true,
        ..FakeSplits::default()
    });
    assert!(tracker.try_claim(&claim(100)));
    assert_eq!(tracker.try_split(0.5), None);
    assert!(tracker.check_done().is_err(), "the stream did not end");
}

/// Waits up to 10 seconds for `thread` to end.
fn ends_in_time<T>(thread: &std::thread::ScopedJoinHandle<'_, T>) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !thread.is_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    thread.is_finished()
}

#[test]
fn progress_does_not_wait_for_a_server_split_and_claims_do() {
    let release = Arc::new(Notify::new());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (tracker, _) = tracker_with(FakeSplits {
        split: true,
        primary_readable: true,
        entered: Mutex::new(Some(entered_tx)),
        release: Some(Arc::clone(&release)),
        ..FakeSplits::default()
    });
    assert!(tracker.try_claim(&claim(100)));

    std::thread::scope(|s| {
        let split = s.spawn(|| tracker.try_split(0.5));
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let progress = s.spawn(|| (tracker.current_restriction(), tracker.current_progress()));
        assert!(
            ends_in_time(&progress),
            "progress does not wait for the split"
        );
        assert_eq!(progress.join().unwrap().0, stream(0));

        let claim = s.spawn(|| tracker.try_claim(&("streams/0/p".to_string(), 150)));
        std::thread::sleep(Duration::from_millis(50));
        assert!(!claim.is_finished(), "a claim waits for the split");
        release.notify_one();
        assert!(split.join().unwrap().is_some());
        assert!(claim.join().unwrap(), "the claim reads the primary stream");
    });
}

#[test]
fn a_checkpointed_restriction_is_not_split_by_the_server() {
    let (tracker, fake) = tracker_with(FakeSplits {
        split: true,
        primary_readable: true,
        ..FakeSplits::default()
    });
    assert!(tracker.try_claim(&claim(100)));
    tracker.try_split(0.0).unwrap();
    assert_eq!(tracker.try_split(0.5), None);
    assert!(fake.fractions.lock().unwrap().is_empty());
}

/// Work completed plus work remaining, in rows, of the restrictions that the tracker reports.
fn total_work(tracker: &StreamTracker) -> f64 {
    let progress = tracker.current_progress();
    progress.work_completed + progress.work_remaining
}

#[test]
fn a_split_keeps_the_total_work() {
    let (tracker, _) = tracker_with(FakeSplits {
        split: true,
        primary_readable: true,
        ..FakeSplits::default()
    });
    // The server reports 200 rows as 10% of the stream, so it has 2,000 rows, not the 1,000
    // of the session estimate.
    assert!(tracker.try_claim(&claim(200)));
    tracker.set_fraction(0.1);
    assert_eq!(total_work(&tracker), 2_000.0);

    let (primary, residual) = tracker.try_split(0.5).unwrap();
    assert_eq!(
        (primary.estimated_rows, residual.estimated_rows),
        (1_100, 900)
    );
    assert_eq!(
        total_work(&tracker) + residual.rows_after(residual.start) as f64,
        2_000.0,
        "the primary and the residual hold the work of the stream"
    );
}

#[test]
fn split_read_stream_retries_throttling_and_transient_errors() {
    let fake = Arc::new(FakeSplits {
        split: true,
        primary_readable: true,
        errors: Mutex::new(VecDeque::from([Code::ResourceExhausted, Code::Unavailable])),
        ..FakeSplits::default()
    });
    let client = Read::from_stub::<FakeSplits>(Arc::clone(&fake));
    let restriction = StreamRestriction::new(
        "projects/p/locations/us/sessions/split-retry/streams/0",
        1_000,
        1,
    );
    let tracker = StreamTracker::new(restriction).with_client(Some(client));
    assert!(tracker.try_claim(&(
        "projects/p/locations/us/sessions/split-retry/streams/0".to_string(),
        100,
    )));

    let container = Arc::new(MetricsContainer::new());
    let split = {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("SplitStreamStep"));
        tracker.try_split(0.5)
    };
    assert!(split.is_some(), "split succeeds after retries");
    assert_eq!(fake.fractions.lock().unwrap().len(), 3);

    let metrics = MetricResults::from_container(&container);
    let throttled = metrics
        .counter_for_transform(
            "SplitStreamStep",
            THROTTLE_TIME_NAMESPACE,
            THROTTLE_TIME_COUNTER_NAME,
        )
        .unwrap_or(0);
    let retry_wait = metrics
        .counter_for_transform("SplitStreamStep", METRICS, RETRY_WAIT_COUNTER_NAME)
        .unwrap_or(0);
    assert!(throttled >= 100, "throttling-msecs was {throttled}");
    assert!(retry_wait >= 200, "retry_wait_msecs was {retry_wait}");

    let resource = "//bigquery.googleapis.com/projects/p/locations/us/sessions/split-retry";
    assert_eq!(
        bq_api_request_count(resource, "SplitReadStream", "resource_exhausted"),
        Some(1)
    );
    assert_eq!(
        bq_api_request_count(resource, "SplitReadStream", "unavailable"),
        Some(1)
    );
    assert_eq!(
        bq_api_request_count(resource, "SplitReadStream", "ok"),
        Some(1)
    );
}
