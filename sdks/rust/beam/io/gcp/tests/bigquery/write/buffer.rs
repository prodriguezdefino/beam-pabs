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

//! The row limit of a write buffer: the first batch, and the limit that each batch measures.

use beam_io_arrow::EncodedBatch;
use beam_io_gcp::bigquery::write::buffer::{
    APPEND_BYTES, APPEND_ROWS, FIRST_BATCH_ROWS, MAX_REQUEST_BYTES, RowBuffer,
};

/// Pushes rows without a byte estimate until the buffer is full, and returns the row count.
fn rows_until_full(buffer: &mut RowBuffer<u32>) -> usize {
    (1..=APPEND_ROWS + 1)
        .find(|_| buffer.push(0, None))
        .expect("the buffer is full at APPEND_ROWS rows")
}

fn batch(bytes: usize, rows: i64) -> EncodedBatch {
    EncodedBatch {
        bytes: vec![0; bytes],
        rows,
    }
}

#[test]
fn a_buffer_without_estimates_is_full_after_the_first_batch_rows() {
    let mut buffer = RowBuffer::default();
    assert_eq!(rows_until_full(&mut buffer), FIRST_BATCH_ROWS);
}

#[test]
fn an_empty_batch_keeps_the_row_limit() {
    let mut buffer = RowBuffer::default();
    rows_until_full(&mut buffer);
    buffer.finish_batch(&[]);
    assert!(buffer.is_empty());
    assert_eq!(rows_until_full(&mut buffer), FIRST_BATCH_ROWS);
}

#[test]
fn a_batch_of_rows_that_all_failed_keeps_the_row_limit() {
    let mut buffer = RowBuffer::default();
    rows_until_full(&mut buffer);
    buffer.finish_batch(&[batch(0, 0)]);
    assert_eq!(rows_until_full(&mut buffer), FIRST_BATCH_ROWS);
}

#[test]
fn a_huge_row_makes_the_next_buffer_full_at_one_row() {
    let mut buffer = RowBuffer::default();
    buffer.push(0, None);
    buffer.finish_batch(&[batch(MAX_REQUEST_BYTES, 1)]);
    assert!(buffer.push(0, None));
}

#[test]
fn a_huge_estimated_row_fills_the_buffer() {
    let mut buffer = RowBuffer::default();
    assert!(buffer.push(0, Some(MAX_REQUEST_BYTES)));
    assert_eq!(buffer.buffered_bytes(), MAX_REQUEST_BYTES);
}

#[test]
fn small_rows_grow_the_row_limit_to_the_bytes_of_an_append() {
    let mut buffer = RowBuffer::default();
    rows_until_full(&mut buffer);
    buffer.finish_batch(&[batch(1_024, 64)]);
    assert_eq!(rows_until_full(&mut buffer), APPEND_BYTES / 16);
}

#[test]
fn tiny_rows_clamp_the_row_limit_to_append_rows() {
    let mut buffer = RowBuffer::default();
    rows_until_full(&mut buffer);
    buffer.finish_batch(&[batch(64, 64)]);
    assert_eq!(rows_until_full(&mut buffer), APPEND_ROWS);
}

#[test]
fn estimated_rows_clamp_to_append_rows() {
    let mut buffer = RowBuffer::default();
    let full = (1..=APPEND_ROWS + 1)
        .find(|_| buffer.push(0, Some(1)))
        .expect("the buffer is full at APPEND_ROWS rows");
    assert_eq!(full, APPEND_ROWS);
}

#[test]
fn estimated_bytes_fill_the_buffer_at_the_bytes_of_an_append() {
    let mut buffer = RowBuffer::default();
    let full = (1..=APPEND_ROWS)
        .find(|_| buffer.push(0, Some(APPEND_BYTES / 4)))
        .expect("the buffer is full at APPEND_BYTES");
    assert_eq!(full, 4);
}
