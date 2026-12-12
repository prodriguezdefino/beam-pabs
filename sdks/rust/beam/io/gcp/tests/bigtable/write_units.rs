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

//! Unit tests for the write path: [`BatchBuffer`], [`partition_outcomes`], and
//! [`rate_limit_backoff`].

use std::sync::Arc;
use std::time::Duration;

use beam::schema::{Row, RowElement};
use beam_io_gcp::bigtable::proto::mutate_rows_response::Entry as RespEntry;
use beam_io_gcp::bigtable::proto::{
    Duration as ProtoDuration, MutateRowsResponse, RateLimitInfo, Status,
};
use beam_io_gcp::bigtable::write::batch::{
    BatchBuffer, BatchOutcome, partition_outcomes, rate_limit_backoff,
};
use beam_io_gcp::bigtable::write::decode::{MutationInputKind, decode_mutation_row};
use beam_io_gcp::bigtable::{BigtableMutation, mutation_schema, write_failure_schema};

#[test]
fn batch_buffer_and_partition_outcomes_separate_succeeded_retryable_and_rejected_entries() {
    let schema = mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&schema));
    let make_entry = |k: &[u8]| {
        let row = Row::from(BigtableMutation::set_cell(k, "cf", "q", "v"));
        decode_mutation_row(
            RowElement::Row(row),
            MutationInputKind::Flat,
            &schema,
            &err_schema,
        )
        .unwrap()
        .unwrap()
    };

    let mut buffer = BatchBuffer::new(2, 1024 * 1024);
    assert!(buffer.push(make_entry(b"k1")).is_none());
    assert!(!buffer.is_ready());
    assert!(buffer.push(make_entry(b"k2")).is_none());
    assert!(buffer.is_ready());
    let flushed = buffer.push(make_entry(b"k3")).expect("flushes k1, k2");
    assert_eq!(flushed.entries.len(), 2);
    let tail = buffer.flush().expect("flushes k3");
    assert_eq!(tail.entries.len(), 1);

    // Partition 3 entries: index 0 -> OK (0), index 1 -> UNAVAILABLE (14, retryable),
    // index 2 -> INVALID_ARGUMENT (3, permanent).
    let entries = vec![make_entry(b"k1"), make_entry(b"k2"), make_entry(b"k3")];
    let resp = MutateRowsResponse {
        entries: vec![
            RespEntry {
                index: 0,
                status: Some(Status {
                    code: 0,
                    message: String::new(),
                    ..Default::default()
                }),
            },
            RespEntry {
                index: 1,
                status: Some(Status {
                    code: 14,
                    message: "tablet busy".to_string(),
                    ..Default::default()
                }),
            },
            RespEntry {
                index: 2,
                status: Some(Status {
                    code: 3,
                    message: "bad family".to_string(),
                    ..Default::default()
                }),
            },
        ],
        rate_limit_info: Some(RateLimitInfo {
            period: Some(ProtoDuration {
                seconds: 2,
                nanos: 0,
            }),
            factor: 0.7,
        }),
    };

    let outcome = partition_outcomes(entries, vec![resp], true);
    let BatchOutcome::Partial {
        retryable,
        rejected,
        server_backoff,
        throttled,
    } = outcome
    else {
        panic!("expected Partial outcome");
    };
    assert_eq!(retryable.len(), 1);
    assert_eq!(retryable[0].entry.row_key.as_ref(), b"k2");
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0].0.entry.row_key.as_ref(), b"k3");
    assert_eq!(rejected[0].1.code, 3);
    assert!(server_backoff.unwrap() >= Duration::from_millis(500));
    assert!(!throttled, "UNAVAILABLE is not RESOURCE_EXHAUSTED");

    // RateLimitInfo with factor >= 1.0 produces no backoff.
    assert!(
        rate_limit_backoff(&RateLimitInfo {
            period: Some(ProtoDuration {
                seconds: 5,
                nanos: 0,
            }),
            factor: 1.2,
        })
        .is_none()
    );
}

#[test]
fn partition_outcomes_preserves_server_backoff_on_all_succeeded() {
    let schema = mutation_schema();
    let err_schema = Arc::new(write_failure_schema(&schema));
    let make_entry = || {
        let row = Row::from(BigtableMutation::set_cell(b"k1", "cf", "q", "v"));
        decode_mutation_row(
            RowElement::Row(row),
            MutationInputKind::Flat,
            &schema,
            &err_schema,
        )
        .unwrap()
        .unwrap()
    };
    let resp = MutateRowsResponse {
        entries: vec![RespEntry {
            index: 0,
            status: Some(Status {
                code: 0,
                message: String::new(),
                ..Default::default()
            }),
        }],
        rate_limit_info: Some(RateLimitInfo {
            period: Some(ProtoDuration {
                seconds: 2,
                nanos: 0,
            }),
            factor: 0.7,
        }),
    };

    let BatchOutcome::AllSucceeded { server_backoff } =
        partition_outcomes(vec![make_entry()], vec![resp.clone()], true)
    else {
        panic!("expected AllSucceeded");
    };
    assert!(server_backoff.unwrap() >= Duration::from_millis(500));

    let BatchOutcome::AllSucceeded { server_backoff } =
        partition_outcomes(vec![make_entry()], vec![resp], false)
    else {
        panic!("expected AllSucceeded");
    };
    assert!(server_backoff.is_none());
}
