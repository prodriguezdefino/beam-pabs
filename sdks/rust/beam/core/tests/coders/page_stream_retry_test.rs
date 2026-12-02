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

//! Buffer-doubling retry, EOF leftover, and page-error tests for paged state streams.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::vec;

use beam_core::coders::{
    BeamIterable, BeamIterableTryIntoIter, Coder, CoderError, CoderRegistry, Context, DefaultCoder,
    IterableCoder, StateStreamReader, URN_ITERABLE, VarIntCoder,
};

use super::common::{
    counting_reader, fn_reader, state_backed_iterable, state_stream_message, with_reader,
};

thread_local! {
    static DECODE_ATTEMPTS: AtomicUsize = const { AtomicUsize::new(0) };
}

fn reset_attempts() {
    DECODE_ATTEMPTS.with(|c| c.store(0, Ordering::Relaxed));
}

fn decode_attempts() -> usize {
    DECODE_ATTEMPTS.with(|c| c.load(Ordering::Relaxed))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CountingVec(Vec<i64>);

struct CountingVecCoder;

impl Coder<CountingVec> for CountingVecCoder {
    fn urn(&self) -> &'static str {
        URN_ITERABLE
    }

    fn encode(
        &self,
        value: &CountingVec,
        writer: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        IterableCoder::new(VarIntCoder).encode(&value.0, writer, context)
    }

    fn decode(&self, reader: &mut &[u8], context: Context) -> Result<CountingVec, CoderError> {
        DECODE_ATTEMPTS.with(|c| c.fetch_add(1, Ordering::Relaxed));
        IterableCoder::new(VarIntCoder)
            .decode(reader, context)
            .map(CountingVec)
    }
}

impl DefaultCoder for CountingVec {
    type Coder = CountingVecCoder;

    fn coder() -> Self::Coder {
        CountingVecCoder
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        CountingVecCoder.encode(self, writer, Context::Nested)
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        CountingVecCoder.decode(reader, Context::Nested)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        Vec::<i64>::register_coder(registry)
    }
}

/// Non-fused page stream that panics if polled again after `None` or `Err`.
struct PanicAfterEnd {
    inner: vec::IntoIter<Result<Vec<u8>, String>>,
    ended: bool,
    eof_seen: Arc<AtomicBool>,
}

impl Iterator for PanicAfterEnd {
    type Item = Result<Vec<u8>, CoderError>;

    fn next(&mut self) -> Option<Self::Item> {
        assert!(!self.ended, "page stream polled after end or error");
        let item = self.inner.next();
        match &item {
            None => {
                self.ended = true;
                self.eof_seen.store(true, Ordering::Relaxed);
            }
            Some(Err(_)) => {
                self.ended = true;
            }
            Some(Ok(_)) => {}
        }
        item.map(|page| page.map_err(CoderError::StateStream))
    }
}

fn panic_after_end_reader(
    pages: Vec<Result<Vec<u8>, String>>,
    eof_seen: Arc<AtomicBool>,
) -> Arc<dyn StateStreamReader> {
    fn_reader(move |_| {
        Ok(Box::new(PanicAfterEnd {
            inner: pages.clone().into_iter(),
            ended: false,
            eof_seen: Arc::clone(&eof_seen),
        }))
    })
}

fn encode_nested_vec(values: &[i64]) -> Vec<u8> {
    let mut bytes = Vec::new();
    values.to_vec().encode_element(&mut bytes).unwrap();
    bytes
}

fn open_state_iter<T: DefaultCoder>(
    reader: &Arc<dyn StateStreamReader>,
) -> BeamIterableTryIntoIter<T> {
    let encoded = state_backed_iterable(&[], b"retry-tok");
    let mut cursor = encoded.as_slice();
    BeamIterable::<T>::decode_in_context(&mut cursor, Context::Nested, &with_reader(reader))
        .unwrap()
        .try_into_iter()
}

#[test]
fn multi_page_doubling_decodes_trailing_element_after_eof() {
    reset_attempts();
    // 69-byte payload and 5-byte tail on 4-byte pages double past EOF (64 -> 128).
    let payload: Vec<i64> = (1..=65).collect();
    let tail_elem: Vec<i64> = vec![99];
    let mut multi_bytes = encode_nested_vec(&payload);
    assert_eq!(multi_bytes.len(), 69);
    multi_bytes.extend(encode_nested_vec(&tail_elem));
    assert_eq!(multi_bytes.len(), 74);

    let pages: Vec<Result<Vec<u8>, String>> =
        multi_bytes.chunks(4).map(|c| Ok(c.to_vec())).collect();
    assert_eq!(pages.len(), 19);

    let eof_seen = Arc::new(AtomicBool::new(false));
    let reader = panic_after_end_reader(pages, Arc::clone(&eof_seen));
    let mut it = open_state_iter::<CountingVec>(&reader);

    let first = it.next().expect("payload").expect("payload decodes");
    assert_eq!(first.0, payload);
    assert!(
        eof_seen.load(Ordering::Relaxed),
        "doubling should hit EOF while buffering trailing bytes"
    );
    // Attempts on 4, 8, 16, 32, 64, and 74 bytes.
    assert_eq!(decode_attempts(), 6);

    let second = it.next().expect("tail").expect("tail decodes");
    assert_eq!(second.0, tail_elem);
    assert_eq!(decode_attempts(), 7);

    // Exhausted iterator stays fused without polling the non-fused page stream.
    assert!(it.next().is_none());
    assert!(it.next().is_none());
}

#[test]
fn multi_page_doubling_reports_truncated_element_in_leftover_buffer() {
    let payload: Vec<i64> = (1..=65).collect();
    let tail_elem: Vec<i64> = vec![99];
    let mut multi_bytes = encode_nested_vec(&payload);
    multi_bytes.extend(encode_nested_vec(&tail_elem));

    // cut=10 truncates payload; cut=2 leaves payload complete and 3 bytes of tail_elem.
    for (cut, expect_payload) in [(10usize, false), (2usize, true)] {
        let truncated = &multi_bytes[..multi_bytes.len() - cut];
        let pages: Vec<Result<Vec<u8>, String>> =
            truncated.chunks(4).map(|c| Ok(c.to_vec())).collect();
        let eof_seen = Arc::new(AtomicBool::new(false));
        let reader = panic_after_end_reader(pages, Arc::clone(&eof_seen));
        let mut it = open_state_iter::<Vec<i64>>(&reader);

        if expect_payload {
            let first = it.next().expect("payload").expect("payload decodes");
            assert_eq!(first, payload);
            assert!(
                eof_seen.load(Ordering::Relaxed),
                "doubling should hit EOF before the leftover truncation check"
            );
        }

        let err = it.next().expect("truncation error");
        let msg = state_stream_message(err);
        assert!(msg.contains("truncated element"), "{msg}");
        assert!(it.next().is_none());
    }
}

#[test]
fn mid_doubling_page_error_yields_complete_buffered_elements_first() {
    let elem1: Vec<i64> = (1..=25).collect();
    let elem1_bytes = encode_nested_vec(&elem1);
    assert_eq!(elem1_bytes.len(), 29);

    // 10 + 10 + 9 bytes finish elem1 before target 40 pulls the failing 4th page.
    let pages = vec![
        Ok(elem1_bytes[..10].to_vec()),
        Ok(elem1_bytes[10..20].to_vec()),
        Ok(elem1_bytes[20..].to_vec()),
        Err("stream reset".to_string()),
    ];
    let eof_seen = Arc::new(AtomicBool::new(false));
    let reader = panic_after_end_reader(pages, Arc::clone(&eof_seen));
    let mut it = open_state_iter::<Vec<i64>>(&reader);

    assert_eq!(it.next().expect("elem1").expect("elem1 decodes"), elem1);
    let msg = state_stream_message(it.next().expect("page error"));
    assert_eq!(msg, "Runner state stream error: stream reset");
    assert!(!eof_seen.load(Ordering::Relaxed));
    assert!(it.next().is_none());

    // A second complete element on page 3 decodes before the error surfaces.
    let elem2 = vec![99];
    let mut page3 = elem1_bytes[20..].to_vec();
    page3.extend(encode_nested_vec(&elem2));
    let pages = vec![
        Ok(elem1_bytes[..10].to_vec()),
        Ok(elem1_bytes[10..20].to_vec()),
        Ok(page3),
        Err("stream reset".to_string()),
    ];
    let eof_seen = Arc::new(AtomicBool::new(false));
    let reader = panic_after_end_reader(pages, Arc::clone(&eof_seen));
    let mut it = open_state_iter::<Vec<i64>>(&reader);

    assert_eq!(it.next().expect("elem1").expect("elem1 decodes"), elem1);
    assert_eq!(it.next().expect("elem2").expect("elem2 decodes"), elem2);
    let msg = state_stream_message(it.next().expect("page error"));
    assert_eq!(msg, "Runner state stream error: stream reset");
    assert!(!eof_seen.load(Ordering::Relaxed));
    assert!(it.next().is_none());
}

#[test]
fn mid_doubling_page_error_surfaces_instead_of_truncation_for_incomplete_element() {
    let elem: Vec<i64> = (1..=36).collect();
    let elem_bytes = encode_nested_vec(&elem);
    assert_eq!(elem_bytes.len(), 40);

    // 29 bytes leave the 40-byte element incomplete when page 4 fails during doubling.
    let pages = vec![
        Ok(elem_bytes[..10].to_vec()),
        Ok(elem_bytes[10..20].to_vec()),
        Ok(elem_bytes[20..29].to_vec()),
        Err("stream reset".to_string()),
    ];
    let eof_seen = Arc::new(AtomicBool::new(false));
    let reader = panic_after_end_reader(pages, Arc::clone(&eof_seen));
    let mut it = open_state_iter::<Vec<i64>>(&reader);

    let msg = state_stream_message(it.next().expect("page error"));
    assert_eq!(msg, "Runner state stream error: stream reset");
    assert!(!eof_seen.load(Ordering::Relaxed));
    assert!(it.next().is_none());

    // A partial trailing element after a complete one also surfaces the deferred page error.
    let complete: Vec<i64> = (1..=25).collect();
    let complete_bytes = encode_nested_vec(&complete);
    let mut page3 = complete_bytes[20..].to_vec();
    page3.extend_from_slice(&encode_nested_vec(&[99])[..2]);
    let pages = vec![
        Ok(complete_bytes[..10].to_vec()),
        Ok(complete_bytes[10..20].to_vec()),
        Ok(page3),
        Err("stream reset".to_string()),
    ];
    let eof_seen = Arc::new(AtomicBool::new(false));
    let reader = panic_after_end_reader(pages, Arc::clone(&eof_seen));
    let mut it = open_state_iter::<Vec<i64>>(&reader);

    assert_eq!(it.next().expect("complete").expect("decodes"), complete);
    let msg = state_stream_message(it.next().expect("page error"));
    assert_eq!(msg, "Runner state stream error: stream reset");
    assert!(!eof_seen.load(Ordering::Relaxed));
    assert!(it.next().is_none());
}

#[test]
fn first_split_pulls_one_page_before_doubling() {
    let elem1: Vec<i64> = (1..=8).collect();
    let elem2: Vec<i64> = vec![99];
    let elem1_bytes = encode_nested_vec(&elem1);
    assert_eq!(elem1_bytes.len(), 12);

    // 12-byte element split as 10B + 2B finishes on page 2 without pulling page 3.
    let pulls = Arc::new(AtomicUsize::new(0));
    let reader = counting_reader(
        vec![
            elem1_bytes[..10].to_vec(),
            elem1_bytes[10..].to_vec(),
            encode_nested_vec(&elem2),
        ],
        Arc::clone(&pulls),
    );
    let mut it = open_state_iter::<Vec<i64>>(&reader);

    assert_eq!(it.next().expect("elem1").expect("elem1 decodes"), elem1);
    assert_eq!(pulls.load(Ordering::Relaxed), 2);
    assert_eq!(it.next().expect("elem2").expect("elem2 decodes"), elem2);
    assert_eq!(pulls.load(Ordering::Relaxed), 3);
    assert!(it.next().is_none());
}
