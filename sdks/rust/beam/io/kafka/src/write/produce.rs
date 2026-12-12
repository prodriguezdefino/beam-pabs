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

//! Sends records to topics through the shared producer of the connector.
//!
//! Each writer copy caches one `rd_kafka_topic_t` handle per topic and produces with
//! `RD_KAFKA_VTYPE_RKT`, avoiding per-record `CString` allocation and librdkafka's
//! producer-wide topic lookup write lock.

#![expect(
    unsafe_code,
    reason = "rdkafka has no safe API for cached rd_kafka_topic_t handles with rd_kafka_producev"
)]

use std::collections::HashMap;
use std::ffi::{CString, c_char, c_void};
use std::mem::ManuallyDrop;
use std::ptr::{self, NonNull};
use std::sync::Arc;

use rdkafka::bindings::{
    RD_KAFKA_MSG_F_COPY, rd_kafka_header_add, rd_kafka_headers_destroy, rd_kafka_headers_new,
    rd_kafka_headers_t, rd_kafka_last_error, rd_kafka_producev, rd_kafka_topic_destroy,
    rd_kafka_topic_new, rd_kafka_topic_t, rd_kafka_vtype_t,
};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::producer::Producer as _;
use rdkafka::types::RDKafkaRespErr;
use rdkafka::util::IntoOpaque;

use super::delivery::DeliveryTarget;
use crate::client::Producer;
use crate::codec::Outgoing;

/// Valid non-null byte address for zero-length slices so `RD_KAFKA_MSG_F_COPY` distinguishes
/// empty payloads from tombstones without passing a dangling pointer to C.
static EMPTY_BYTES: [u8; 1] = [0];

/// Unassigned partition constant (`RD_KAFKA_PARTITION_UA`), letting librdkafka partition.
const PARTITION_UA: i32 = -1;

/// Maximum topic handles cached in one [`RecordProducer`] before clearing the cache.
const MAX_CACHED_TOPICS: usize = 1024;

/// A cached `rd_kafka_topic_t` handle bound to one shared producer.
///
/// Rust runs `Drop::drop` before dropping struct fields, so `rd_kafka_topic_destroy` always
/// completes while `_producer` keeps the parent `rd_kafka_t` alive.
struct TopicHandle {
    rkt: NonNull<rd_kafka_topic_t>,
    _producer: Arc<Producer>,
}

// SAFETY: librdkafka allows concurrent `rd_kafka_producev` calls with a shared
// `rd_kafka_topic_t`, and `TopicHandle` destroys its handle only in `Drop` when exclusively
// owned.
unsafe impl Send for TopicHandle {}
// SAFETY: See above; `TopicHandle` exposes no unsynchronized mutation of `rkt`.
unsafe impl Sync for TopicHandle {}

impl TopicHandle {
    fn new(producer: &Arc<Producer>, topic: &str) -> Result<Self, RDKafkaErrorCode> {
        let name = CString::new(topic).map_err(|_| RDKafkaErrorCode::InvalidTopic)?;
        // SAFETY: `native_ptr` is the live `rd_kafka_t` of `producer`, kept alive by
        // `_producer` until after `Drop` destroys `rkt`. `name` is NUL-terminated for the
        // call, and librdkafka copies it. A NULL topic conf uses default topic settings.
        let rkt = unsafe {
            rd_kafka_topic_new(
                producer.client().native_ptr(),
                name.as_ptr(),
                ptr::null_mut(),
            )
        };
        match NonNull::new(rkt) {
            Some(rkt) => Ok(Self {
                rkt,
                _producer: Arc::clone(producer),
            }),
            None => {
                // SAFETY: Reads the thread-local error of the failed `rd_kafka_topic_new`.
                let err = unsafe { rd_kafka_last_error() };
                Err(err.into())
            }
        }
    }
}

impl Drop for TopicHandle {
    fn drop(&mut self) {
        // SAFETY: `self.rkt` came from `rd_kafka_topic_new` on `self._producer`. Rust calls
        // `Drop::drop` before dropping struct fields, so `self._producer` keeps the parent
        // `rd_kafka_t` alive until after `rd_kafka_topic_destroy` returns. In-flight
        // messages hold their own internal librdkafka reference count on the topic object.
        unsafe { rd_kafka_topic_destroy(self.rkt.as_ptr()) };
    }
}

/// Owned `rd_kafka_headers_t` freed on drop unless transferred to librdkafka on a successful
/// `rd_kafka_producev` call.
struct NativeHeaders(NonNull<rd_kafka_headers_t>);

impl NativeHeaders {
    fn from_slice(headers: &[(&str, Option<&[u8]>)]) -> Result<Option<Self>, RDKafkaErrorCode> {
        if headers.is_empty() {
            return Ok(None);
        }
        // SAFETY: Allocates a new header list owned by the caller until freed or passed to
        // a successful `rd_kafka_producev`.
        let raw = unsafe { rd_kafka_headers_new(headers.len()) };
        let list = NonNull::new(raw).map(Self).ok_or(RDKafkaErrorCode::Fail)?;
        for &(name, value) in headers {
            let name_len =
                isize::try_from(name.len()).map_err(|_| RDKafkaErrorCode::InvalidArgument)?;
            let (val_ptr, val_len) = match value {
                None => (ptr::null(), 0_isize),
                Some([]) => (EMPTY_BYTES.as_ptr().cast::<c_void>(), 0_isize),
                Some(bytes) => {
                    let len = isize::try_from(bytes.len())
                        .map_err(|_| RDKafkaErrorCode::InvalidArgument)?;
                    (bytes.as_ptr().cast::<c_void>(), len)
                }
            };
            // SAFETY: `list.0` is a valid header list. `name` points to `name_len` readable
            // bytes, and `val_ptr` is NULL or points to `val_len` readable bytes. librdkafka
            // copies both before returning.
            let err = unsafe {
                rd_kafka_header_add(
                    list.0.as_ptr(),
                    name.as_ptr().cast::<c_char>(),
                    name_len,
                    val_ptr,
                    val_len,
                )
            };
            if err != RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR {
                return Err(err.into());
            }
        }
        Ok(Some(list))
    }

    fn as_ptr(&self) -> *mut rd_kafka_headers_t {
        self.0.as_ptr()
    }

    /// Relinquishes ownership to librdkafka after a successful `rd_kafka_producev`.
    fn into_librdkafka(self) {
        let _transferred = ManuallyDrop::new(self);
    }
}

impl Drop for NativeHeaders {
    fn drop(&mut self) {
        // SAFETY: `self.0` came from `rd_kafka_headers_new` and was not transferred to
        // librdkafka.
        unsafe { rd_kafka_headers_destroy(self.0.as_ptr()) };
    }
}

/// Converts an optional byte slice into `(ptr, len)` for `rd_kafka_producev`.
fn slice_parts(bytes: Option<&[u8]>) -> (*mut c_void, usize) {
    match bytes {
        None => (ptr::null_mut(), 0),
        Some([]) => (EMPTY_BYTES.as_ptr().cast::<c_void>().cast_mut(), 0),
        Some(bytes) => (bytes.as_ptr().cast::<c_void>().cast_mut(), bytes.len()),
    }
}

/// Sends outgoing records to any topic on a shared producer with cached topic handles.
pub struct RecordProducer {
    // Declared before `producer` so cached handles also drop before `RecordProducer`'s own
    // `Arc<Producer>` reference (in addition to each `TopicHandle` holding `Arc<Producer>`).
    topics: HashMap<String, TopicHandle, foldhash::fast::RandomState>,
    producer: Arc<Producer>,
}

impl RecordProducer {
    /// Wraps `producer`.
    pub fn new(producer: Arc<Producer>) -> Self {
        Self {
            topics: HashMap::default(),
            producer,
        }
    }

    /// Number of cached `rd_kafka_topic_t` handles held by this producer wrapper.
    pub fn cached_topics(&self) -> usize {
        self.topics.len()
    }

    fn topic_handle(&mut self, topic: &str) -> Result<NonNull<rd_kafka_topic_t>, RDKafkaErrorCode> {
        if let Some(handle) = self.topics.get(topic) {
            return Ok(handle.rkt);
        }
        let handle = TopicHandle::new(&self.producer, topic)?;
        let rkt = handle.rkt;
        if self.topics.len() >= MAX_CACHED_TOPICS {
            self.topics.clear();
        }
        self.topics.insert(topic.to_string(), handle);
        Ok(rkt)
    }

    /// Sends `record` to `topic`. The delivery callback gets `target` with the result.
    ///
    /// # Errors
    ///
    /// Fails with the code of librdkafka when it refuses the record at once, for example
    /// when its queue is full. The record is not sent, and `target` drops.
    pub fn send(
        &mut self,
        topic: &str,
        record: &Outgoing<'_>,
        target: Arc<DeliveryTarget>,
    ) -> Result<(), RDKafkaErrorCode> {
        let Outgoing {
            key,
            value,
            headers,
            timestamp,
        } = record;
        let rkt = self.topic_handle(topic)?;
        let native_headers = NativeHeaders::from_slice(headers)?;
        let (payload_ptr, payload_len) = slice_parts(*value);
        let (key_ptr, key_len) = slice_parts(key.as_deref());
        let headers_ptr = native_headers
            .as_ref()
            .map_or(ptr::null_mut(), NativeHeaders::as_ptr);
        let timestamp_ms = timestamp.map_or(0_i64, |t| t.as_millis());
        let opaque_ptr = target.into_ptr();
        // SAFETY: `native_ptr` is the live `rd_kafka_t` of `self.producer`, and `rkt` is a
        // valid `rd_kafka_topic_t` created from it and held in `self.topics` for the duration
        // of this call. `RD_KAFKA_MSG_F_COPY` makes librdkafka copy payload and key bytes
        // before returning, and both pointers are either NULL (with length 0) or point to
        // valid readable bytes of the given length. `opaque_ptr` came from
        // `Arc<DeliveryTarget>::into_ptr`; on `RD_KAFKA_RESP_ERR_NO_ERROR` librdkafka passes
        // it to `KafkaContext::delivery` (which calls `from_ptr`), and on error this function
        // reconstructs and drops it below. `headers_ptr` is NULL or a valid header list that
        // librdkafka takes ownership of only on `RD_KAFKA_RESP_ERR_NO_ERROR`.
        let err = unsafe {
            rd_kafka_producev(
                self.producer.client().native_ptr(),
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_RKT,
                rkt.as_ptr(),
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_PARTITION,
                PARTITION_UA,
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_MSGFLAGS,
                RD_KAFKA_MSG_F_COPY,
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_VALUE,
                payload_ptr,
                payload_len,
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_KEY,
                key_ptr,
                key_len,
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_OPAQUE,
                opaque_ptr,
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_TIMESTAMP,
                timestamp_ms,
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_HEADERS,
                headers_ptr,
                rd_kafka_vtype_t::RD_KAFKA_VTYPE_END,
            )
        };
        if err == RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR {
            if let Some(headers) = native_headers {
                headers.into_librdkafka();
            }
            Ok(())
        } else {
            // SAFETY: `rd_kafka_producev` returned an error, so librdkafka did not enqueue
            // the message and will never invoke the delivery callback for `opaque_ptr`.
            drop(unsafe { <Arc<DeliveryTarget> as IntoOpaque>::from_ptr(opaque_ptr) });
            Err(err.into())
        }
    }

    /// Moves accumulated broker throttling time to `Metrics::throttling_msecs` on this thread.
    pub fn record_throttling(&self) {
        self.producer.client().context().record_throttling();
    }
}
