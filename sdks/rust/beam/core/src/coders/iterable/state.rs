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
use std::mem;
use std::sync::Arc;

use super::{BeamIterable, PageStream, StateStreamReader, StreamOpener, StreamingSuffix};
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

/// Borrowed continuation token and raw inline chunks from a state-backed wire iterable.
#[derive(Clone, Copy)]
pub(in crate::coders) struct WireContinuation<'a> {
    token: &'a [u8],
    prefix_chunks: &'a [u8],
}

impl<'a> WireContinuation<'a> {
    pub(in crate::coders) fn token(&self) -> &'a [u8] {
        self.token
    }
}

/// Wire framing events emitted while walking an iterable.
pub(in crate::coders) enum IterableEvent<'a> {
    /// Fixed-length iterable header (`count >= 0`).
    FixedCount(usize),
    /// Start of a chunked iterable (`-1` header).
    ChunkedStart,
    /// Start of one positive-length chunk (`chunk_len > 0`).
    Chunk(usize),
    /// End of a chunked iterable (`0` terminator).
    ChunkedEnd,
    /// Continuation token ending a state-backed chunked iterable (`-1` + length + bytes).
    Continuation(WireContinuation<'a>),
}

/// Parses one fixed-count, chunked, or state-backed iterable framing and returns any
/// continuation token and raw inline chunk bytes. Rejects `-1` continuation headers immediately
/// when `allow_continuation` is `false`.
fn walk_iterable<'a, A, E: IterableError>(
    input: &mut &'a [u8],
    allow_continuation: bool,
    acc: &mut A,
    mut on_event: impl FnMut(&mut A, IterableEvent<'a>, usize) -> Result<(), E>,
    on_element: impl FnMut(&mut A, &mut &[u8]) -> Result<(), E>,
) -> Result<Option<WireContinuation<'a>>, E> {
    let raw_count = read_be_i32(input)?;
    match u32::try_from(raw_count) {
        Ok(count) => {
            on_event(
                acc,
                IterableEvent::FixedCount(usize::try_from(count).unwrap_or(usize::MAX)),
                input.len(),
            )?;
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
            walk_chunked_iterable(input, allow_continuation, acc, on_event, on_element)
        }
        Err(_) => Err(E::format(format!("Invalid iterable count: {raw_count}"))),
    }
}

/// Parses a chunked (`-1`) or state-backed iterable after its `-1` length prefix.
fn walk_chunked_iterable<'a, A, E: IterableError>(
    input: &mut &'a [u8],
    allow_continuation: bool,
    acc: &mut A,
    mut on_event: impl FnMut(&mut A, IterableEvent<'a>, usize) -> Result<(), E>,
    mut on_element: impl FnMut(&mut A, &mut &[u8]) -> Result<(), E>,
) -> Result<Option<WireContinuation<'a>>, E> {
    let mut empty_elements = 0usize;
    on_event(acc, IterableEvent::ChunkedStart, input.len())?;
    let chunks_start = *input;
    loop {
        let before_header = *input;
        match VarIntCoder::decode_varint(input)? {
            0 => {
                on_event(acc, IterableEvent::ChunkedEnd, input.len())?;
                return Ok(None);
            }
            -1 => {
                if !allow_continuation {
                    return Err(E::format_static(
                        "inline iterable cannot carry a continuation token",
                    ));
                }
                let raw_len = VarIntCoder::decode_varint(input)?;
                let token_len = wire_len_to_usize::<E>(raw_len, "continuation token length")?;
                let token = take_bytes(input, token_len)?;
                let prefix_len = chunks_start.len().saturating_sub(before_header.len());
                let continuation = WireContinuation {
                    token,
                    prefix_chunks: &chunks_start[..prefix_len],
                };
                on_event(acc, IterableEvent::Continuation(continuation), input.len())?;
                return Ok(Some(continuation));
            }
            n => match u64::try_from(n) {
                Ok(chunk_len) => {
                    on_event(
                        acc,
                        IterableEvent::Chunk(usize::try_from(chunk_len).unwrap_or(usize::MAX)),
                        input.len(),
                    )?;
                    walk_elements(input, chunk_len, &mut empty_elements, acc, &mut on_element)?;
                }
                Err(_) => return Err(E::format(format!("Invalid iterable chunk header: {n}"))),
            },
        }
    }
}

/// Walks one wire iterable for callers that report `io::Error`, preserving exact format messages
/// as `InvalidData` and enforcing the `MAX_EMPTY_ELEMENTS` guard.
pub(in crate::coders) fn walk_iterable_io<'a, A>(
    input: &mut &'a [u8],
    acc: &mut A,
    mut on_event: impl FnMut(&mut A, IterableEvent<'a>) -> io::Result<()>,
    mut on_element: impl FnMut(&mut A, &mut &[u8]) -> io::Result<()>,
) -> io::Result<Option<WireContinuation<'a>>> {
    walk_iterable(
        input,
        true,
        acc,
        |acc, event, _| on_event(acc, event),
        |acc, i| on_element(acc, i),
    )
}

/// Skips one wire iterable (fixed count, chunked, or state-backed with a token) without
/// allocating elements or opening a state stream.
pub(in crate::coders) fn skip_iterable(
    input: &mut &[u8],
    skip_element: impl Fn(&mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    walk_iterable(
        input,
        true,
        &mut (),
        |(), _, _| Ok(()),
        |(), i| skip_element(i),
    )?;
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
        |(), _, _| Ok(()),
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
        |buf, event, remaining| {
            if let IterableEvent::FixedCount(n) | IterableEvent::Chunk(n) = event {
                buf.reserve(cautious_reserve_count::<T>(n, remaining));
            }
            Ok(())
        },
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
pub(crate) fn decode_strict_inline_iterable<T>(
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
    let (result, continuation) = read_iterable_prefix(input, decode_element)?;
    if continuation.is_some() {
        return Err(CoderError::StateStream(state_backed_iterable_message(
            result.len(),
        )));
    }
    Ok(result)
}

/// Shared decoder closure for reopening a state-backed iterable.
type SharedDecoder<T> = Arc<dyn Fn(&mut &[u8]) -> Result<T, CoderError> + Send + Sync>;

/// Shared state needed to reopen a state-backed iterable from its first inline element.
struct ReopenSource<T> {
    prefix_chunks: Vec<u8>,
    token: Vec<u8>,
    reader: Arc<dyn StateStreamReader>,
    decode: SharedDecoder<T>,
}

/// Replays captured inline chunks before streaming runner state pages on a reopened pass.
struct ReopenedIter<T> {
    source: Arc<ReopenSource<T>>,
    prefix_pos: usize,
    chunk_remaining: usize,
    suffix: PageStreamReader,
}

impl<T> Iterator for ReopenedIter<T> {
    type Item = Result<T, CoderError>;

    fn next(&mut self) -> Option<Self::Item> {
        let prefix = self.source.prefix_chunks.as_slice();
        while self.chunk_remaining == 0 && self.prefix_pos < prefix.len() {
            let mut slice = &prefix[self.prefix_pos..];
            let chunk_len = match VarIntCoder::decode_varint(&mut slice) {
                Ok(n) => n,
                Err(e) => {
                    self.prefix_pos = prefix.len();
                    self.suffix.finish();
                    return Some(Err(e.into()));
                }
            };
            self.prefix_pos = prefix.len().saturating_sub(slice.len());
            match usize::try_from(chunk_len).ok().filter(|&n| n > 0) {
                Some(n) => self.chunk_remaining = n,
                None => {
                    self.prefix_pos = prefix.len();
                    self.suffix.finish();
                    return Some(Err(CoderError::Format(format!(
                        "Invalid iterable chunk header: {chunk_len}"
                    ))));
                }
            }
        }
        if self.chunk_remaining > 0 {
            self.chunk_remaining -= 1;
            let mut slice = &prefix[self.prefix_pos..];
            let item = (self.source.decode)(&mut slice);
            self.prefix_pos = prefix.len().saturating_sub(slice.len());
            if item.is_err() {
                self.chunk_remaining = 0;
                self.prefix_pos = prefix.len();
                self.suffix.finish();
            }
            return Some(item);
        }
        let decode = &self.source.decode;
        self.suffix.decode_next(|r| decode(r))
    }
}

/// Reads the inlined elements of an iterable and returns `(elements, continuation)`.
pub(super) fn read_iterable_prefix<'a, T>(
    input: &mut &'a [u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<(Vec<T>, Option<WireContinuation<'a>>), CoderError> {
    let mut prefix = Vec::new();
    let continuation = walk_iterable::<_, CoderError>(
        input,
        true,
        &mut prefix,
        // `n` is the upcoming block's count from the wire; cap each reservation to bound
        // hostile counts while keeping `Vec::reserve` geometric growth across chunks.
        |buf, event, remaining| {
            if let IterableEvent::FixedCount(n) | IterableEvent::Chunk(n) = event {
                buf.reserve(cautious_reserve_count::<T>(n, remaining));
            }
            Ok(())
        },
        |buf, i| {
            buf.push(decode_element(i)?);
            Ok(())
        },
    )?;
    Ok((prefix, continuation))
}

fn open_runner_pages(
    state_reader: &dyn StateStreamReader,
    token: &[u8],
) -> Result<PageStream, CoderError> {
    state_reader
        .stream_runner_pages(token)
        .map_err(|e| CoderError::StateStream(format!("Failed to open runner state stream: {e}")))
}

/// Opens runner state pages for `token`, or fails if no state reader is available.
fn open_state_pages<R>(
    token: &[u8],
    inlined_len: usize,
    state_reader: Option<R>,
    as_reader: impl FnOnce(&R) -> &dyn StateStreamReader,
) -> Result<(R, PageStream), CoderError> {
    tracing::debug!(
        token_len = token.len(),
        inlined_prefix_len = inlined_len,
        "Received state-backed continuation token from runner"
    );
    let state_reader = state_reader
        .ok_or_else(|| CoderError::StateStream(state_backed_iterable_message(inlined_len)))?;
    let page_iter = open_runner_pages(as_reader(&state_reader), token)?;
    Ok((state_reader, page_iter))
}

fn open_reopened<T: 'static>(
    source: &Arc<ReopenSource<T>>,
) -> Result<StreamingSuffix<T>, CoderError> {
    let page_iter = open_runner_pages(source.reader.as_ref(), &source.token)?;
    Ok(Box::new(ReopenedIter {
        source: Arc::clone(source),
        prefix_pos: 0,
        chunk_remaining: 0,
        suffix: PageStreamReader::new(page_iter),
    }))
}

/// Opens a reopenable state-backed suffix for `continuation` and attaches it to `prefix`.
pub(super) fn open_beam_iterable_reopenable_suffix<T: 'static>(
    prefix: Vec<T>,
    continuation: WireContinuation<'_>,
    decode_element: impl Fn(&mut &[u8]) -> Result<T, CoderError> + Send + Sync + 'static,
    state_reader: Option<&Arc<dyn StateStreamReader>>,
) -> Result<BeamIterable<T>, CoderError> {
    let (state_reader, page_iter) =
        open_state_pages(continuation.token, prefix.len(), state_reader, |reader| {
            reader.as_ref()
        })?;
    let decode: SharedDecoder<T> = Arc::new(decode_element);
    let pass1_decode = Arc::clone(&decode);
    let mut stream_reader = PageStreamReader::new(page_iter);
    let suffix_iter = iter::from_fn(move || stream_reader.decode_next(|r| pass1_decode(r)));
    let source = Arc::new(ReopenSource {
        prefix_chunks: continuation.prefix_chunks.to_vec(),
        token: continuation.token.to_vec(),
        reader: Arc::clone(state_reader),
        decode,
    });
    let reopen: StreamOpener<T> = Arc::new(move || open_reopened(&source));
    Ok(BeamIterable::with_reopenable_suffix(
        prefix,
        Box::new(suffix_iter),
        reopen,
    ))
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
    let (mut result, continuation) = read_iterable_prefix(input, &decode_element)?;
    let Some(WireContinuation { token, .. }) = continuation else {
        return Ok(result);
    };
    let (_, page_iter) = open_state_pages(token, result.len(), state_reader, |&reader| reader)?;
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

/// State of the underlying runner page iterator.
enum PageSource {
    Open(PageStream),
    Error(CoderError),
    Ended,
}

/// Reads runner State API pages as one byte stream.
///
/// Elements can span pages; this reader appends pages and retries on `UnexpectedEof`.
struct PageStreamReader {
    source: PageSource,
    /// Bytes not yet decoded, from `pos` on.
    buf: Vec<u8>,
    pos: usize,
    last_element_len: usize,
}

impl PageStreamReader {
    fn new(page_iter: PageStream) -> Self {
        Self {
            source: PageSource::Open(page_iter),
            buf: Vec::new(),
            pos: 0,
            last_element_len: 0,
        }
    }

    /// Drops the page stream and buffer so EOF and errors free stream handles immediately.
    fn finish(&mut self) {
        self.source = PageSource::Ended;
        self.buf = Vec::new();
        self.pos = 0;
        self.last_element_len = 0;
    }

    /// Appends the next non-empty page to undecoded bytes, returning `false` at stream end.
    fn append_page(&mut self) -> Result<bool, CoderError> {
        let page_iter = match &mut self.source {
            PageSource::Open(iter) => iter,
            PageSource::Ended => return Ok(false),
            PageSource::Error(_) => {
                return match mem::replace(&mut self.source, PageSource::Ended) {
                    PageSource::Error(err) => Err(err),
                    PageSource::Open(_) | PageSource::Ended => Ok(false),
                };
            }
        };
        let page = match next_non_empty_page(page_iter) {
            Ok(Some(page)) => page,
            Ok(None) => {
                self.source = PageSource::Ended;
                return Ok(false);
            }
            Err(err) => {
                self.source = PageSource::Ended;
                return Err(err);
            }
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

    /// Appends pages until undecoded bytes reach `target_bytes` or the stream ends.
    ///
    /// Returns `Ok(true)` if at least one non-empty page arrived. Defers a later page error
    /// so buffered elements decode before the error surfaces.
    fn append_pages_until(&mut self, target_bytes: usize) -> Result<bool, CoderError> {
        let mut appended = false;
        while self.buf.len() - self.pos < target_bytes {
            match self.append_page() {
                Ok(true) => appended = true,
                Ok(false) => break,
                Err(err) if appended => {
                    self.source = PageSource::Error(err);
                    break;
                }
                Err(err) => return Err(err),
            }
        }
        Ok(appended)
    }

    /// Decodes the next element from the page stream, or returns `None` at end-of-stream.
    fn decode_next<T>(
        &mut self,
        decode: impl Fn(&mut &[u8]) -> Result<T, CoderError>,
    ) -> Option<Result<T, CoderError>> {
        if matches!(self.source, PageSource::Ended) && self.pos == self.buf.len() {
            return None;
        }
        let mut retried = false;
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
                    // Pull 1 page on the first split, then double buffered bytes
                    // for O(log K) retries.
                    let target = if retried {
                        remaining.saturating_mul(2)
                    } else {
                        retried = true;
                        remaining.saturating_add(1)
                    };
                    match self.append_pages_until(target) {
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
