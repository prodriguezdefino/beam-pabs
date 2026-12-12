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

//! Resumable decoding for inbound elements split across chunks.

use std::io::ErrorKind;
use std::mem;

use beam::coders::{
    SkipCursor, SkipStep, VarIntCoder, WindowedHeader, strip_nested_row_length_prefixes,
};

use super::{
    ElementFraming, HeaderFraming, Payload, PortFraming, RawElement, offset, read_wire_header,
};
use crate::bundle_processor::BundleError;

/// The bytes of an unfinished element that one data stream carries from a chunk to the
/// next, with the saved decode state of the element.
#[derive(Default)]
pub(in crate::bundle_processor) struct StreamCarry {
    pub(super) bytes: Vec<u8>,
    pub(super) partial: Option<Box<PartialElement>>,
}

impl StreamCarry {
    /// The carried bytes.
    pub(in crate::bundle_processor) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// Saved decode state for an element split across inbound data chunks.
///
/// Byte offsets are relative to index 0 of the carry buffer, which stays un-drained until
/// this element completes.
pub(super) enum PartialElement {
    /// Waiting for the `beam:coder:windowed_value:v1` header to finish.
    Header,
    /// Header completed; waiting for the payload starting at `payload_start` to finish.
    Payload {
        header: WindowedHeader,
        payload_start: usize,
        state: PartialPayload,
    },
}

pub(super) enum PartialPayload {
    /// `ElementFraming::LengthPrefixed`: waiting for the varint length prefix.
    LengthPrefixVarint,
    /// `ElementFraming::LengthPrefixed`: varint decoded; waiting for `expected_len` bytes.
    LengthPrefixedBody {
        data_start: usize,
        expected_len: usize,
    },
    /// `ElementFraming::Walked` or `ElementFraming::Row`: resumable structural skip.
    Walked(SkipCursor),
}

/// Outcome of [`PortFraming::resume_partial`].
pub(super) enum PartialStep {
    /// The element finished at byte offset `end` of the carry buffer.
    Complete { element: RawElement, end: usize },
    /// Input ended before the element finished.
    NeedMore,
}

impl PortFraming {
    /// Starts resumable decoding at byte 0 of `data`, after [`decode_next`](Self::decode_next)
    /// returned `Ok(None)` on a non-empty tail. Advances through every complete token in `data`.
    pub(super) fn begin_partial(&self, data: &[u8]) -> Result<PartialElement, BundleError> {
        let mut partial = self.start_partial();
        match self.resume_partial(&mut partial, data)? {
            PartialStep::NeedMore => Ok(partial),
            PartialStep::Complete { .. } => Err(BundleError::Coder(
                "Resumable decoder completed an element that the fast path marked incomplete"
                    .to_string(),
            )),
        }
    }

    /// Resumes decoding `partial` with the bytes accumulated in `data`.
    pub(super) fn resume_partial(
        &self,
        partial: &mut PartialElement,
        data: &[u8],
    ) -> Result<PartialStep, BundleError> {
        if matches!(partial, PartialElement::Header) {
            let HeaderFraming::Wire { window } = &self.header else {
                *partial = self.start_payload(WindowedHeader::default(), 0);
                return self.resume_partial(partial, data);
            };
            let mut cursor = data;
            match read_wire_header(&mut cursor, data, window) {
                Ok(header) => {
                    let payload_start = offset(data, cursor);
                    *partial = self.start_payload(header, payload_start);
                }
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
                    return Ok(PartialStep::NeedMore);
                }
                Err(e) => {
                    return Err(BundleError::Coder(format!(
                        "Failed to decode stream element: {e}"
                    )));
                }
            }
        }
        let PartialElement::Payload {
            header,
            payload_start,
            state,
        } = partial
        else {
            return Ok(PartialStep::NeedMore);
        };
        let payload_start = *payload_start;
        match state {
            PartialPayload::LengthPrefixVarint => {
                let mut cursor = data.get(payload_start..).unwrap_or_default();
                let len = match VarIntCoder::decode_varint(&mut cursor) {
                    Ok(len) => len,
                    Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
                        return Ok(PartialStep::NeedMore);
                    }
                    Err(e) => {
                        return Err(BundleError::Coder(format!(
                            "Failed to decode stream element: {e}"
                        )));
                    }
                };
                let expected_len = usize::try_from(len).map_err(|_| {
                    BundleError::Coder(format!(
                        "Failed to decode stream element: Negative length: {len}"
                    ))
                })?;
                let data_start = offset(data, cursor);
                if data.len().saturating_sub(data_start) < expected_len {
                    *state = PartialPayload::LengthPrefixedBody {
                        data_start,
                        expected_len,
                    };
                    return Ok(PartialStep::NeedMore);
                }
                let end = data_start + expected_len;
                let payload = self.finish_length_prefixed(data, data_start, end)?;
                let header = mem::take(header);
                Ok(PartialStep::Complete {
                    element: RawElement { header, payload },
                    end,
                })
            }
            PartialPayload::LengthPrefixedBody {
                data_start,
                expected_len,
            } => {
                let data_start = *data_start;
                let expected_len = *expected_len;
                if data.len().saturating_sub(data_start) < expected_len {
                    return Ok(PartialStep::NeedMore);
                }
                let end = data_start + expected_len;
                let payload = self.finish_length_prefixed(data, data_start, end)?;
                let header = mem::take(header);
                Ok(PartialStep::Complete {
                    element: RawElement { header, payload },
                    end,
                })
            }
            PartialPayload::Walked(cursor) => match cursor.advance(data) {
                Ok(SkipStep::NeedMore) => Ok(PartialStep::NeedMore),
                Ok(SkipStep::Complete(end)) => {
                    let payload = self.finish_walked(data, payload_start, end)?;
                    let header = mem::take(header);
                    Ok(PartialStep::Complete {
                        element: RawElement { header, payload },
                        end,
                    })
                }
                Err(e) => Err(BundleError::Coder(format!(
                    "Failed to decode stream element: {e}"
                ))),
            },
        }
    }

    fn start_partial(&self) -> PartialElement {
        match &self.header {
            HeaderFraming::Wire { .. } => PartialElement::Header,
            HeaderFraming::None => self.start_payload(WindowedHeader::default(), 0),
            // Cheap: WindowedHeader is inline or Arc-backed.
            HeaderFraming::Constant(header) => self.start_payload(header.clone(), 0),
        }
    }

    fn start_payload(&self, header: WindowedHeader, payload_start: usize) -> PartialElement {
        let state = match &self.element {
            ElementFraming::LengthPrefixed { .. } => PartialPayload::LengthPrefixVarint,
            ElementFraming::Row { plan } => {
                PartialPayload::Walked(plan.cursor(payload_start, true))
            }
            ElementFraming::Walked { plan, nested, .. } => {
                PartialPayload::Walked(plan.cursor(payload_start, *nested))
            }
        };
        PartialElement::Payload {
            header,
            payload_start,
            state,
        }
    }

    fn finish_length_prefixed(
        &self,
        data: &[u8],
        data_start: usize,
        end: usize,
    ) -> Result<Payload, BundleError> {
        let nested_rows = match &self.element {
            ElementFraming::LengthPrefixed { nested_rows } => nested_rows.as_deref(),
            ElementFraming::Row { .. } | ElementFraming::Walked { .. } => None,
        };
        match nested_rows {
            Some(inner_id) => strip_nested_row_length_prefixes(
                data.get(data_start..end).unwrap_or_default(),
                inner_id,
                &self.coders,
            )
            .map(Payload::Owned)
            .map_err(|e| BundleError::Coder(format!("Failed to decode stream element: {e}"))),
            None => Ok(Payload::Span(data_start, end)),
        }
    }

    fn finish_walked(
        &self,
        data: &[u8],
        payload_start: usize,
        end: usize,
    ) -> Result<Payload, BundleError> {
        match &self.element {
            ElementFraming::Walked {
                coder_id,
                nested_rows: true,
                ..
            } => strip_nested_row_length_prefixes(
                data.get(payload_start..end).unwrap_or_default(),
                coder_id,
                &self.coders,
            )
            .map(Payload::Owned)
            .map_err(|e| BundleError::Coder(format!("Failed to decode stream element: {e}"))),
            ElementFraming::Walked {
                nested_rows: false, ..
            }
            | ElementFraming::Row { .. }
            | ElementFraming::LengthPrefixed { .. } => Ok(Payload::Span(payload_start, end)),
        }
    }
}
