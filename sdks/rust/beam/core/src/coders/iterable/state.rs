// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Reads the inlined prefix of an iterable and the runner state pages after it.

use std::io;
use std::iter;

use super::{BeamIterable, PageStream, StateStreamReader};
use crate::coders::URN_STATE_BACKED_ITERABLE;
use crate::coders::standard::{VarIntCoder, cautious_reserve_count, read_be_i32, take_bytes};
use crate::coders::traits::CoderError;

/// Caps per-iterable element count when an element coder reads or writes no bytes (for example
/// `beam:coder:global_window:v1`), bounding hostile wire counts.
pub(in crate::coders) const MAX_EMPTY_ELEMENTS: usize = 1024;

/// Error message for a state-backed iterable when no state channel is configured.
fn state_backed_iterable_message(decoded_so_far: usize) -> String {
    format!(
        "iterable is state-backed ('{URN_STATE_BACKED_ITERABLE}'): {decoded_so_far} element(s) \
         were inlined and the rest require a runner state channel"
    )
}

const EMPTY_LIMIT_MSG: &str = "empty-encoded iterable element count exceeds limit 1024";
const _: () = assert!(MAX_EMPTY_ELEMENTS == 1024);

/// Error type produced while walking a wire iterable without wrapping `io::Error` in
/// [`CoderError`] on hot skip and decode paths.
trait IterableError: From<io::Error> {
    fn format(message: String) -> Self;
    fn format_static(message: &'static str) -> Self;
}

impl IterableError for CoderError {
    fn format(message: String) -> Self {
        Self::Format(message)
    }

    fn format_static(message: &'static str) -> Self {
        Self::Format(message.to_string())
    }
}

impl IterableError for io::Error {
    fn format(message: String) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, message)
    }

    fn format_static(message: &'static str) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, message)
    }
}

/// Runs `on_element` `count` times, stopping if empty-encoded elements exceed
/// `MAX_EMPTY_ELEMENTS` across the iterable or the callback replaces the slice with a longer one.
fn walk_elements<A, E: IterableError>(
    input: &mut &[u8],
    count: u64,
    empty_elements: &mut usize,
    acc: &mut A,
    mut on_element: impl FnMut(&mut A, &mut &[u8]) -> Result<(), E>,
) -> Result<(), E> {
    for _ in 0..count {
        let before = input.len();
        on_element(acc, input)?;
        let after = input.len();
        if after > before {
            return Err(E::format_static(
                "iterable element decoder replaced input with a longer slice",
            ));
        }
        if after == before {
            *empty_elements += 1;
            if *empty_elements > MAX_EMPTY_ELEMENTS {
                return Err(E::format_static(EMPTY_LIMIT_MSG));
            }
        }
    }
    Ok(())
}

/// Converts a signed wire byte length to `usize`, separating negative lengths (`Format`) from
/// positive lengths above `usize::MAX` (`UnexpectedEof`) so 32-bit and 64-bit targets match.
fn wire_len_to_usize<E: IterableError>(raw_len: i64, label: &str) -> Result<usize, E> {
    if raw_len < 0 {
        return Err(E::format(format!("Invalid {label}: {raw_len}")));
    }
    usize::try_from(raw_len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("{label} {raw_len} exceeds remaining input"),
        )
        .into()
    })
}

/// Parses one fixed-count, chunked, or state-backed iterable framing and returns any
/// continuation token bytes. Rejects `-1` continuation headers immediately when
/// `allow_continuation` is `false`.
fn walk_iterable<'a, A, E: IterableError>(
    input: &mut &'a [u8],
    allow_continuation: bool,
    acc: &mut A,
    mut on_block_len: impl FnMut(&mut A, usize, usize),
    on_element: impl FnMut(&mut A, &mut &[u8]) -> Result<(), E>,
) -> Result<Option<&'a [u8]>, E> {
    let raw_count = read_be_i32(input)?;
    match u32::try_from(raw_count) {
        Ok(count) => {
            on_block_len(
                acc,
                usize::try_from(count).unwrap_or(usize::MAX),
                input.len(),
            );
            let mut empty_elements = 0usize;
            walk_elements(
                input,
                u64::from(count),
                &mut empty_elements,
                acc,
                on_element,
            )?;
            Ok(None)
        }
        Err(_) if raw_count == -1 => {
            walk_chunked_iterable(input, allow_continuation, acc, on_block_len, on_element)
        }
        Err(_) => Err(E::format(format!("Invalid iterable count: {raw_count}"))),
    }
}

/// Parses a chunked (`-1`) or state-backed iterable after its `-1` length prefix.
fn walk_chunked_iterable<'a, A, E: IterableError>(
    input: &mut &'a [u8],
    allow_continuation: bool,
    acc: &mut A,
    mut on_block_len: impl FnMut(&mut A, usize, usize),
    mut on_element: impl FnMut(&mut A, &mut &[u8]) -> Result<(), E>,
) -> Result<Option<&'a [u8]>, E> {
    let mut empty_elements = 0usize;
    loop {
        match VarIntCoder::decode_varint(input)? {
            0 => return Ok(None),
            -1 => {
                if !allow_continuation {
                    return Err(E::format_static(
                        "inline iterable cannot carry a continuation token",
                    ));
                }
                let raw_len = VarIntCoder::decode_varint(input)?;
                let token_len = wire_len_to_usize::<E>(raw_len, "continuation token length")?;
                return Ok(Some(take_bytes(input, token_len)?));
            }
            n => match u64::try_from(n) {
                Ok(chunk_len) => {
                    on_block_len(
                        acc,
                        usize::try_from(chunk_len).unwrap_or(usize::MAX),
                        input.len(),
                    );
                    walk_elements(input, chunk_len, &mut empty_elements, acc, &mut on_element)?;
                }
                Err(_) => return Err(E::format(format!("Invalid iterable chunk header: {n}"))),
            },
        }
    }
}

/// Skips one wire iterable (fixed count, chunked, or state-backed with a token) without
/// allocating elements or opening a state stream.
pub(in crate::coders) fn skip_iterable(
    input: &mut &[u8],
    skip_element: impl Fn(&mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    walk_iterable(input, true, &mut (), |(), _, _| {}, |(), i| skip_element(i))?;
    Ok(())
}

/// Skips one wire iterable for `io::Error` callers, rejecting continuation headers immediately
/// when `allow_continuation` is `false`.
pub(in crate::coders) fn skip_iterable_io(
    input: &mut &[u8],
    allow_continuation: bool,
    mut skip_element: impl FnMut(&mut &[u8]) -> Result<(), io::Error>,
) -> Result<(), io::Error> {
    walk_iterable(
        input,
        allow_continuation,
        &mut (),
        |(), _, _| {},
        |(), i| skip_element(i),
    )?;
    Ok(())
}

/// Decodes an inline (fixed-count or chunked) iterable, rejecting continuation headers
/// immediately.
fn decode_strict_iterable<T, E: IterableError>(
    input: &mut &[u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, E>,
) -> Result<Vec<T>, E> {
    let mut result = Vec::new();
    walk_iterable::<_, E>(
        input,
        false,
        &mut result,
        |buf, n, remaining| buf.reserve(cautious_reserve_count::<T>(n, remaining)),
        |buf, i| {
            buf.push(decode_element(i)?);
            Ok(())
        },
    )?;
    Ok(result)
}

/// Decodes an inline (fixed-count or chunked) iterable for `io::Error` callers, rejecting
/// continuation headers immediately with `InvalidData`.
pub(in crate::coders) fn decode_inline_iterable_io<T>(
    input: &mut &[u8],
    decode_element: impl FnMut(&mut &[u8]) -> Result<T, io::Error>,
) -> Result<Vec<T>, io::Error> {
    decode_strict_iterable(input, decode_element)
}

/// Decodes an inline (fixed-count or chunked) iterable for `CoderError` callers, rejecting
/// continuation headers immediately with `CoderError::Format`.
pub(in crate::coders) fn decode_strict_inline_iterable<T>(
    input: &mut &[u8],
    decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<Vec<T>, CoderError> {
    decode_strict_iterable(input, decode_element)
}

/// Decodes a fixed-count or chunked iterable without a state channel.
pub(in crate::coders) fn decode_inline_iterable<T>(
    input: &mut &[u8],
    decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<Vec<T>, CoderError> {
    let (result, token) = read_iterable_prefix(input, decode_element)?;
    if token.is_some() {
        return Err(CoderError::StateStream(state_backed_iterable_message(
            result.len(),
        )));
    }
    Ok(result)
}

/// Reads the inlined elements of an iterable and returns `(elements, continuation_token)`.
pub(super) fn read_iterable_prefix<'a, T>(
    input: &mut &'a [u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<(Vec<T>, Option<&'a [u8]>), CoderError> {
    let mut prefix = Vec::new();
    let token = walk_iterable::<_, CoderError>(
        input,
        true,
        &mut prefix,
        // `n` is the upcoming block's count from the wire; cap each reservation to bound
        // hostile counts while keeping `Vec::reserve` geometric growth across chunks.
        |buf, n, remaining| buf.reserve(cautious_reserve_count::<T>(n, remaining)),
        |buf, i| {
            buf.push(decode_element(i)?);
            Ok(())
        },
    )?;
    Ok((prefix, token))
}

/// Opens runner state pages for `token`, or fails if no state reader is available.
fn open_state_pages(
    token: &[u8],
    inlined_len: usize,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<PageStream, CoderError> {
    tracing::debug!(
        token_len = token.len(),
        inlined_prefix_len = inlined_len,
        "Received state-backed continuation token from runner"
    );
    let Some(state_reader) = state_reader else {
        return Err(CoderError::StateStream(state_backed_iterable_message(
            inlined_len,
        )));
    };
    state_reader
        .stream_runner_pages(token)
        .map_err(|e| CoderError::StateStream(format!("Failed to open runner state stream: {e}")))
}

/// Opens the state-backed suffix for `token` and attaches it to `prefix`.
pub(super) fn open_beam_iterable_suffix<T: 'static>(
    prefix: Vec<T>,
    token: &[u8],
    decode_element: impl Fn(&mut &[u8]) -> Result<T, CoderError> + Send + 'static,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<BeamIterable<T>, CoderError> {
    let mut stream_reader =
        PageStreamReader::new(open_state_pages(token, prefix.len(), state_reader)?);
    let suffix_iter = iter::from_fn(move || stream_reader.decode_next(&decode_element));
    Ok(BeamIterable::with_suffix(prefix, Box::new(suffix_iter)))
}

/// Decodes an iterable into a `Vec<T>` and fetches all state suffix elements.
///
/// `decode_element` decodes elements in [`Context::Nested`](crate::coders::Context::Nested),
/// follows the [`Coder::decode`](crate::coders::Coder::decode) `UnexpectedEof` contract, and must
/// advance `input` by at least one byte on non-empty state pages. Decoding rejects more than 1,024
/// empty-encoded elements per iterable and fails if a token arrives when `state_reader` is `None`.
#[doc(hidden)]
pub fn decode_iterable_with_state<T>(
    input: &mut &[u8],
    decode_element: impl Fn(&mut &[u8]) -> Result<T, CoderError>,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<Vec<T>, CoderError> {
    let (mut result, token) = read_iterable_prefix(input, &decode_element)?;
    let Some(token) = token else {
        return Ok(result);
    };
    let page_iter = open_state_pages(token, result.len(), state_reader)?;
    let mut stream_reader = PageStreamReader::new(page_iter);
    while let Some(item) = stream_reader.decode_next(&decode_element) {
        result.push(item?);
    }
    Ok(result)
}

/// Pulls the next non-empty page from `page_iter`, or returns `Ok(None)` at stream end.
fn next_non_empty_page(page_iter: &mut PageStream) -> Result<Option<Vec<u8>>, CoderError> {
    for result in page_iter {
        let page = result
            .map_err(|e| CoderError::StateStream(format!("Runner state stream error: {e}")))?;
        if !page.is_empty() {
            return Ok(Some(page));
        }
    }
    Ok(None)
}

/// Reads runner State API pages as one byte stream. An element can continue on the next page:
/// when it does, this reader appends the next page and decodes the element again.
struct PageStreamReader {
    page_iter: Option<PageStream>,
    /// Bytes not yet decoded, from `pos` on.
    buf: Vec<u8>,
    pos: usize,
    last_element_len: usize,
}

impl PageStreamReader {
    fn new(page_iter: PageStream) -> Self {
        Self {
            page_iter: Some(page_iter),
            buf: Vec::new(),
            pos: 0,
            last_element_len: 0,
        }
    }

    /// Drops the page stream and buffer so EOF and errors free stream handles immediately.
    fn finish(&mut self) {
        self.page_iter = None;
        self.buf = Vec::new();
        self.pos = 0;
        self.last_element_len = 0;
    }

    /// Appends the next non-empty page to undecoded bytes, returning `false` at stream end.
    fn append_page(&mut self) -> Result<bool, CoderError> {
        let Some(page_iter) = self.page_iter.as_mut() else {
            return Ok(false);
        };
        let Some(page) = next_non_empty_page(page_iter)? else {
            return Ok(false);
        };
        tracing::debug!(
            page_len = page.len(),
            "Received a state page from the runner"
        );
        if self.pos == self.buf.len() {
            self.buf = page;
            self.pos = 0;
        } else {
            let compacted = self.pos > 0;
            if compacted {
                self.buf.drain(..self.pos);
                self.pos = 0;
            }
            self.buf.extend_from_slice(&page);
            let baseline = self.buf.len().max(self.last_element_len);
            // Release outlier capacity with 4x->2x hysteresis; keep geometric growth while one
            // element spans pages.
            if compacted && self.buf.capacity() > baseline.saturating_mul(4) {
                self.buf.shrink_to(baseline.saturating_mul(2));
            }
        }
        Ok(true)
    }

    /// Decodes the next element from the page stream, or returns `None` at end-of-stream.
    fn decode_next<T>(
        &mut self,
        decode: impl Fn(&mut &[u8]) -> Result<T, CoderError>,
    ) -> Option<Result<T, CoderError>> {
        self.page_iter.as_ref()?;
        loop {
            if self.pos == self.buf.len() {
                match self.append_page() {
                    Ok(true) => continue,
                    Ok(false) => {
                        self.finish();
                        return None;
                    }
                    Err(e) => {
                        self.finish();
                        return Some(Err(e));
                    }
                }
            }
            let mut rest = &self.buf[self.pos..];
            let remaining = rest.len();
            match decode(&mut rest) {
                Ok(value) => {
                    let Some(consumed) = remaining.checked_sub(rest.len()).filter(|&n| n > 0)
                    else {
                        self.finish();
                        return Some(Err(CoderError::Format(
                            "state-backed iterable element decoder did not advance input"
                                .to_string(),
                        )));
                    };
                    self.pos += consumed;
                    self.last_element_len = consumed;
                    if self.pos == self.buf.len() {
                        self.buf = Vec::new();
                        self.pos = 0;
                    }
                    return Some(Ok(value));
                }
                Err(CoderError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    match self.append_page() {
                        Ok(true) => {}
                        Ok(false) => {
                            self.finish();
                            return Some(Err(CoderError::StateStream(format!(
                                "Runner state stream error: truncated element at end of stream: {e}"
                            ))));
                        }
                        Err(page_error) => {
                            self.finish();
                            return Some(Err(page_error));
                        }
                    }
                }
                Err(e) => {
                    self.finish();
                    return Some(Err(e));
                }
            }
        }
    }
}
