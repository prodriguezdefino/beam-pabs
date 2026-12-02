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

//! The runner framing of state and side input values.

use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use beam::coders::{
    SkipPlan, URN_BYTES, URN_LENGTH_PREFIX, VarIntCoder, add_nested_row_length_prefixes,
    add_nested_row_length_prefixes_into, coder_urn, has_nested_row_length_prefix,
    strip_nested_row_length_prefixes, take_bytes,
};
use beam::internals::StateBag;
use beam_model::pipeline::{Coder, FunctionSpec};
use bytes::{Buf, Bytes, BytesMut};

/// How the values of one runner coder are delimited in concatenated bytes.
enum Delimiter {
    /// Each value is a varint length followed by that many bytes.
    LengthPrefix,
    /// Each value is one value of the coder, read to find its end.
    Coder { coder_id: String, plan: SkipPlan },
}

/// A coder with runner length prefixes around nested rows, and the coders to read it.
struct NestedRows {
    coder_id: String,
    coders: Arc<HashMap<String, Coder>>,
}

/// The framing that a runner coder adds to the SDK encoding of a value: an outer length
/// prefix, length prefixes around nested rows, or both. A descriptor resolves it once for
/// each coder, so a value needs no coder lookup.
pub(crate) struct RunnerFraming {
    delimiter: Delimiter,
    nested_rows: Option<NestedRows>,
}

impl RunnerFraming {
    /// The framing of runner coder `coder_id`.
    pub(crate) fn new(coder_id: &str, coders: &Arc<HashMap<String, Coder>>) -> Self {
        let (delimiter, inner_id) = match coders
            .get(coder_id)
            .filter(|c| coder_urn(c) == URN_LENGTH_PREFIX)
        {
            Some(c) => (
                Delimiter::LengthPrefix,
                c.component_coder_ids.first().map_or("", String::as_str),
            ),
            None => (
                Delimiter::Coder {
                    coder_id: coder_id.to_string(),
                    plan: SkipPlan::new(coder_id, coders),
                },
                coder_id,
            ),
        };
        let nested_rows = has_nested_row_length_prefix(inner_id, coders).then(|| NestedRows {
            coder_id: inner_id.to_string(),
            coders: Arc::clone(coders),
        });
        Self {
            delimiter,
            nested_rows,
        }
    }

    /// The framing of the unit value of a set element: the nested encoding of empty bytes.
    /// The set spec names no coder for it.
    pub(crate) fn unit() -> Self {
        const CODER_ID: &str = "unit";
        let bytes = Coder {
            spec: Some(FunctionSpec {
                urn: URN_BYTES.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: Vec::new(),
        };
        let coders = HashMap::from([(CODER_ID.to_string(), bytes)]);
        Self {
            delimiter: Delimiter::Coder {
                coder_id: CODER_ID.to_string(),
                plan: SkipPlan::new(CODER_ID, &coders),
            },
            nested_rows: None,
        }
    }

    /// The runner encoding of the SDK-encoded `value`. Returns `value` with no copy when the
    /// runner adds no framing.
    pub(crate) fn frame<'a>(&self, value: Cow<'a, [u8]>) -> Result<Cow<'a, [u8]>, String> {
        let payload = self.frame_rows(value)?;
        match self.delimiter {
            Delimiter::LengthPrefix => {
                let mut framed = Vec::with_capacity(payload.len() + 10);
                VarIntCoder::encode_varint_to_vec(payload.len() as i64, &mut framed);
                framed.extend_from_slice(&payload);
                Ok(Cow::Owned(framed))
            }
            Delimiter::Coder { .. } => Ok(payload),
        }
    }

    /// Appends the runner encoding of the SDK-encoded `value` directly to `out`.
    pub(crate) fn frame_into(&self, value: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
        match (&self.delimiter, &self.nested_rows) {
            (Delimiter::Coder { .. }, None) => {
                out.extend_from_slice(value);
                Ok(())
            }
            (Delimiter::LengthPrefix, None) => {
                VarIntCoder::encode_varint_to_vec(value.len() as i64, out);
                out.extend_from_slice(value);
                Ok(())
            }
            (Delimiter::Coder { .. }, Some(NestedRows { coder_id, coders })) => {
                add_nested_row_length_prefixes_into(value, coder_id, coders, out)
                    .map_err(|e| format!("Failed to add the nested row prefixes: {e}"))
            }
            (Delimiter::LengthPrefix, Some(NestedRows { coder_id, coders })) => {
                let start = out.len();
                add_nested_row_length_prefixes_into(value, coder_id, coders, out)
                    .map_err(|e| format!("Failed to add the nested row prefixes: {e}"))?;
                let mut prefix = [0u8; 10];
                let unused = {
                    let mut writer = &mut prefix[..];
                    VarIntCoder::encode_varint((out.len() - start) as i64, &mut writer)
                        .map_err(|e| format!("Failed to encode length prefix: {e}"))?;
                    writer.len()
                };
                let prefix = &prefix[..prefix.len() - unused];
                out.splice(start..start, prefix.iter().copied());
                Ok(())
            }
        }
    }

    /// [`Self::frame`] without the outer length prefix. Use it where the protocol gives the
    /// length of each value, as an ordered list entry does.
    pub(crate) fn frame_rows<'a>(&self, value: Cow<'a, [u8]>) -> Result<Cow<'a, [u8]>, String> {
        match &self.nested_rows {
            Some(NestedRows { coder_id, coders }) => {
                add_nested_row_length_prefixes(&value, coder_id, coders)
                    .map(Cow::Owned)
                    .map_err(|e| format!("Failed to add the nested row prefixes: {e}"))
            }
            None => Ok(value),
        }
    }

    /// The SDK encoding of one runner `value` without its outer length prefix. Returns
    /// `value` with no copy when it has no nested row prefixes.
    pub(crate) fn unframe_rows<T: AsRef<[u8]> + From<Vec<u8>>>(
        &self,
        value: T,
    ) -> Result<T, String> {
        match &self.nested_rows {
            Some(NestedRows { coder_id, coders }) => {
                strip_nested_row_length_prefixes(value.as_ref(), coder_id, coders)
                    .map(T::from)
                    .map_err(|e| format!("Failed to strip the nested row prefixes: {e}"))
            }
            None => Ok(value),
        }
    }

    /// The first value of `data`: the range of its payload, and the number of bytes it uses.
    /// An error means that `data` does not hold a complete value.
    pub(crate) fn first_value(&self, data: &[u8]) -> Result<(Range<usize>, usize), String> {
        let mut cursor = data;
        let payload = self.take_value(&mut cursor)?.len();
        let used = data.len() - cursor.len();
        Ok((used - payload..used, used))
    }

    /// Splits concatenated runner `data` into SDK-encoded values.
    pub(crate) fn split(&self, data: &[u8]) -> Result<Vec<Vec<u8>>, String> {
        let spans = self.split_spans(data)?;
        match &self.nested_rows {
            Some(NestedRows { coder_id, coders }) => spans
                .into_iter()
                .map(|span| {
                    strip_nested_row_length_prefixes(&data[span], coder_id, coders)
                        .map_err(|e| format!("Failed to strip the nested row prefixes: {e}"))
                })
                .collect(),
            None => Ok(spans.into_iter().map(|span| data[span].to_vec()).collect()),
        }
    }

    /// Splits concatenated runner `data` into a packed [`StateBag`] of SDK-encoded values.
    pub(crate) fn split_bag(&self, data: Bytes) -> Result<StateBag, String> {
        if data.is_empty() {
            return Ok(StateBag::default());
        }
        let spans = self.split_spans(&data)?;
        match &self.nested_rows {
            None => {
                StateBag::from_packed(data, spans.into_boxed_slice()).map_err(|e| e.to_string())
            }
            Some(NestedRows { coder_id, coders }) => {
                let count = spans.len();
                let (buf, unframed_spans) = spans.into_iter().try_fold(
                    (Vec::with_capacity(data.len()), Vec::with_capacity(count)),
                    |(mut buf, mut out_spans), span| {
                        let start = buf.len();
                        let stripped =
                            strip_nested_row_length_prefixes(&data[span], coder_id, coders)
                                .map_err(|e| {
                                    format!("Failed to strip the nested row prefixes: {e}")
                                })?;
                        buf.extend_from_slice(&stripped);
                        out_spans.push(start..buf.len());
                        Ok::<_, String>((buf, out_spans))
                    },
                )?;
                StateBag::from_packed(Bytes::from(buf), unframed_spans.into_boxed_slice())
                    .map_err(|e| e.to_string())
            }
        }
    }

    /// Locates the payload byte range of each runner value in `data`.
    fn split_spans(&self, data: &[u8]) -> Result<Vec<Range<usize>>, String> {
        let mut cursor = data;
        std::iter::from_fn(|| {
            (!cursor.is_empty()).then(|| {
                let payload = self.take_value(&mut cursor)?.len();
                let end = data.len() - cursor.len();
                Ok(end - payload..end)
            })
        })
        .collect()
    }

    /// Takes the payload of the first value from `cursor`, without its outer length prefix.
    fn take_value<'a>(&self, cursor: &mut &'a [u8]) -> Result<&'a [u8], String> {
        match &self.delimiter {
            Delimiter::LengthPrefix => {
                let len = VarIntCoder::decode_varint(cursor)
                    .map_err(|e| format!("Failed to read length prefix: {e}"))?;
                let left = cursor.len();
                usize::try_from(len)
                    .ok()
                    .and_then(|len| take_bytes(cursor, len).ok())
                    .ok_or_else(|| {
                        format!("Length prefix {len} exceeds remaining data length {left}")
                    })
            }
            Delimiter::Coder { coder_id, plan } => {
                let start = *cursor;
                plan.skip(cursor, true)
                    .map_err(|e| format!("Failed to frame value with coder '{coder_id}': {e}"))?;
                Ok(&start[..start.len() - cursor.len()])
            }
        }
    }
}

/// Reads complete runner-framed elements across pages, joining partial values that span a
/// page boundary.
#[derive(Default)]
pub(crate) struct PagedElementBuffer {
    buffer: Bytes,
}

impl PagedElementBuffer {
    pub(crate) fn new(first_page: Bytes) -> Self {
        Self { buffer: first_page }
    }

    /// Returns the next complete unframed element, pulling pages from `next_page` as needed.
    pub(crate) fn next_element<E>(
        &mut self,
        framing: &RunnerFraming,
        mut next_page: impl FnMut() -> Option<Result<Bytes, E>>,
        map_framing_err: impl FnOnce(String) -> E,
    ) -> Option<Result<Bytes, E>> {
        loop {
            let incomplete = if self.buffer.is_empty() {
                None
            } else {
                match framing.first_value(&self.buffer) {
                    Ok((element, used)) => {
                        let item = self.buffer.slice(element);
                        self.buffer.advance(used);
                        return Some(framing.unframe_rows(item).map_err(map_framing_err));
                    }
                    Err(reason) => Some(reason),
                }
            };
            match next_page() {
                Some(Ok(page)) if page.is_empty() => continue,
                Some(Ok(page)) => {
                    self.buffer = if incomplete.is_some() {
                        join_bytes(&self.buffer, &page)
                    } else {
                        page
                    };
                }
                Some(Err(err)) => {
                    self.buffer = Bytes::new();
                    return Some(Err(err));
                }
                None => {
                    self.buffer = Bytes::new();
                    return incomplete.map(|reason| Err(map_framing_err(reason)));
                }
            }
        }
    }
}

/// `head` followed by `tail` in one buffer.
fn join_bytes(head: &[u8], tail: &[u8]) -> Bytes {
    let mut joined = BytesMut::with_capacity(head.len() + tail.len());
    joined.extend_from_slice(head);
    joined.extend_from_slice(tail);
    joined.freeze()
}
