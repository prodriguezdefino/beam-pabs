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

//! Walks and skips encoded values of the Beam standard coders, driven by coder protos.

use std::collections::{HashMap, HashSet};
use std::io::{Error, ErrorKind};
use std::ptr;
use std::sync::Arc;

use beam_model::pipeline::Coder as ProtoCoder;

use super::iterable::{MAX_EMPTY_ELEMENTS, skip_iterable_io};
use super::pane::PaneInfo;
use super::standard::{
    VarIntCoder, consumed, read_array, read_bool_byte, read_length_prefixed_slow, take_bytes,
    try_read_short_length_prefixed,
};
use super::{
    RowCoder, URN_BOOL, URN_BYTES, URN_DOUBLE, URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW,
    URN_ITERABLE, URN_KV, URN_LENGTH_PREFIX, URN_NULLABLE, URN_PARAM_WINDOWED_VALUE, URN_ROW,
    URN_STATE_BACKED_ITERABLE, URN_STRING_UTF8, URN_TIMER, URN_VARINT, URN_WINDOWED_VALUE,
};
use crate::schema::Schema;

/// Returns the URN of `coder`, or `""` if it has no spec.
pub fn coder_urn(coder: &ProtoCoder) -> &str {
    coder.spec.as_ref().map_or("", |s| s.urn.as_str())
}

/// Returns the inner coder of a length-prefix coder, or `None` if not length-prefixed or missing.
pub fn length_prefix_component<'a>(
    coder: &ProtoCoder,
    coders: &'a HashMap<String, ProtoCoder>,
) -> Option<&'a ProtoCoder> {
    (coder_urn(coder) == URN_LENGTH_PREFIX)
        .then(|| coder.component_coder_ids.first())
        .flatten()
        .and_then(|id| coders.get(id))
}

/// Returns the coder beneath all resolvable length-prefix wrappers around `coder`.
///
/// Stops immediately if `coders` contains a length-prefix cycle.
pub fn peel_length_prefixes<'a>(
    coder: &'a ProtoCoder,
    coders: &'a HashMap<String, ProtoCoder>,
) -> &'a ProtoCoder {
    let mut current = coder;
    // Track short wrapper chains on the stack so normal 0-2 wrapper calls do not allocate.
    let mut inline_seen = [ptr::null::<ProtoCoder>(); 8];
    let mut inline_len = 1usize;
    inline_seen[0] = ptr::from_ref(current);
    let mut overflow: Option<HashSet<*const ProtoCoder>> = None;

    while let Some(next) = length_prefix_component(current, coders) {
        let next_ptr = ptr::from_ref(next);
        if let Some(visited) = overflow.as_mut() {
            if !visited.insert(next_ptr) {
                break;
            }
        } else if inline_seen[..inline_len].contains(&next_ptr) {
            break;
        } else if inline_len < inline_seen.len() {
            inline_seen[inline_len] = next_ptr;
            inline_len += 1;
        } else {
            let mut visited: HashSet<*const ProtoCoder> = inline_seen.into_iter().collect();
            visited.insert(next_ptr);
            overflow = Some(visited);
        }
        current = next;
    }
    current
}

/// Reads a varint length prefix and returns the delimited byte slice from `input`.
pub fn read_length_prefixed_slice<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    if let Some(bytes) = try_read_short_length_prefixed(input) {
        return Ok(bytes);
    }
    read_length_prefixed_slow(input).map_err(Into::into)
}

/// Moves `input` past a varint length prefix and the bytes it delimits.
pub fn skip_length_prefixed(input: &mut &[u8]) -> Result<(), Error> {
    read_length_prefixed_slice(input).map(|_| ())
}

/// Moves `input` past an encoded `PaneInfo` and any trailing element metadata blob.
pub fn skip_pane_info(input: &mut &[u8]) -> Result<(), Error> {
    let (_, element_metadata) = PaneInfo::decode(input)?;
    if element_metadata {
        skip_length_prefixed(input)?;
    }
    Ok(())
}

fn skip_to_end(input: &mut &[u8]) {
    *input = &[];
}

/// Returns the component coder ID at `index`, or `InvalidData` when missing.
fn require_component<'a>(
    coder: &'a ProtoCoder,
    coder_id: &str,
    index: usize,
) -> Result<&'a str, Error> {
    coder
        .component_coder_ids
        .get(index)
        .map(String::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidData,
                format!("coder '{coder_id}' is missing component {index}"),
            )
        })
}

/// Deepest coder nesting that [`skip_coder_value`] follows. A runner coder graph can have a
/// cycle, and unbounded recursion would overflow the stack and abort the whole harness.
const MAX_SKIP_DEPTH: usize = 64;

/// Tracks consecutive skip completions without consuming input across composites and iterables.
pub(super) struct EmptyStepCounter {
    steps: usize,
    last_len: usize,
}

impl EmptyStepCounter {
    pub(super) fn new(input_len: usize) -> Self {
        Self {
            steps: 0,
            last_len: input_len,
        }
    }

    fn reset_if_consumed(&mut self, current_len: usize) {
        if current_len < self.last_len {
            self.last_len = current_len;
            self.steps = 0;
        }
    }

    fn record_empty(&mut self, coder_id: &str) -> Result<(), Error> {
        self.steps += 1;
        if self.steps > MAX_EMPTY_ELEMENTS {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!(
                    "coder '{coder_id}' exceeded {MAX_EMPTY_ELEMENTS} empty skip steps without consuming input"
                ),
            ));
        }
        Ok(())
    }
}

/// Moves `input` past one value encoded with `coder_id`.
///
/// In whole-stream context (`nested = false`), an unknown or missing coder consumes the rest of
/// `input`. In nested context (`nested = true`), an unprefixed unknown or missing coder returns
/// `InvalidData` rather than guessing a boundary.
pub fn skip_coder_value(
    input: &mut &[u8],
    coder_id: &str,
    coders: &HashMap<String, ProtoCoder>,
    nested: bool,
) -> Result<(), Error> {
    let mut counter = EmptyStepCounter::new(input.len());
    skip_value(input, coder_id, coders, nested, 0, &mut counter)
}

/// Returns `true` if [`skip_coder_value`] finds the end of a nested value of `coder_id`
/// exactly. It is `false` for a coder that skips to the end of the slice: an unknown URN, a
/// missing coder, or a Row coder without a schema.
pub fn skips_exactly(coder_id: &str, coders: &HashMap<String, ProtoCoder>) -> bool {
    skips_exactly_at(coder_id, coders, 0)
}

fn skips_exactly_at(coder_id: &str, coders: &HashMap<String, ProtoCoder>, depth: usize) -> bool {
    let Some(coder) = coders.get(coder_id).filter(|_| depth <= MAX_SKIP_DEPTH) else {
        return false;
    };
    let components = || {
        coder
            .component_coder_ids
            .iter()
            .all(|id| skips_exactly_at(id, coders, depth + 1))
    };
    match coder_urn(coder) {
        URN_VARINT | URN_DOUBLE | URN_BOOL | URN_STRING_UTF8 | URN_BYTES | URN_LENGTH_PREFIX
        | URN_GLOBAL_WINDOW | URN_INTERVAL_WINDOW => true,
        URN_KV | URN_ITERABLE | URN_STATE_BACKED_ITERABLE | URN_NULLABLE => components(),
        URN_ROW => coder.spec.as_ref().is_some_and(|s| !s.payload.is_empty()),
        _ => false,
    }
}

fn skip_value(
    input: &mut &[u8],
    coder_id: &str,
    coders: &HashMap<String, ProtoCoder>,
    nested: bool,
    depth: usize,
    counter: &mut EmptyStepCounter,
) -> Result<(), Error> {
    if depth > MAX_SKIP_DEPTH {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!("coder '{coder_id}' nests deeper than {MAX_SKIP_DEPTH} levels"),
        ));
    }
    let Some(coder) = coders.get(coder_id) else {
        if nested {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("missing nested coder '{coder_id}'"),
            ));
        }
        skip_to_end(input);
        return Ok(());
    };

    counter.reset_if_consumed(input.len());
    let before_len = input.len();
    let urn = coder_urn(coder);
    let result = match urn {
        URN_VARINT => {
            VarIntCoder::decode_varint(input)?;
            Ok(())
        }
        URN_DOUBLE => {
            read_array::<8>(input)?;
            Ok(())
        }
        URN_BOOL => {
            read_bool_byte(input)?;
            Ok(())
        }
        URN_STRING_UTF8 | URN_BYTES => {
            if nested {
                skip_length_prefixed(input)
            } else {
                skip_to_end(input);
                Ok(())
            }
        }
        URN_LENGTH_PREFIX => skip_length_prefixed(input),
        URN_KV => {
            let [key_id, value_id, ..] = coder.component_coder_ids.as_slice() else {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    format!("KV coder '{coder_id}' has fewer than 2 components"),
                ));
            };
            skip_value(input, key_id, coders, true, depth + 1, counter)?;
            skip_value(input, value_id, coders, nested, depth + 1, counter)
        }
        URN_ITERABLE | URN_STATE_BACKED_ITERABLE => {
            let elem_id = require_component(coder, coder_id, 0)?;
            skip_iterable_io(input, true, |cursor| {
                skip_value(cursor, elem_id, coders, true, depth + 1, counter)
            })
        }
        URN_NULLABLE => {
            let inner_id = require_component(coder, coder_id, 0)?;
            if read_bool_byte(input)? {
                skip_value(input, inner_id, coders, nested, depth + 1, counter)
            } else {
                Ok(())
            }
        }
        URN_GLOBAL_WINDOW => Ok(()),
        URN_INTERVAL_WINDOW => {
            read_array::<8>(input)?;
            VarIntCoder::decode_varint(input)?;
            Ok(())
        }
        URN_WINDOWED_VALUE => {
            let elem_id = require_component(coder, coder_id, 0)?;
            let win_id = require_component(coder, coder_id, 1)?;
            read_array::<8>(input)?; // timestamp
            skip_iterable_io(input, false, |cursor| {
                skip_value(cursor, win_id, coders, true, depth + 1, counter)
            })?;
            skip_pane_info(input)?;
            skip_value(input, elem_id, coders, nested, depth + 1, counter)
        }
        // A param windowed value has only the inner element on the wire.
        URN_PARAM_WINDOWED_VALUE => {
            let elem_id = require_component(coder, coder_id, 0)?;
            skip_value(input, elem_id, coders, nested, depth + 1, counter)
        }
        URN_TIMER => {
            let key_id = require_component(coder, coder_id, 0)?;
            let win_id = require_component(coder, coder_id, 1)?;
            skip_value(input, key_id, coders, true, depth + 1, counter)?;
            skip_length_prefixed(input)?;
            skip_iterable_io(input, false, |cursor| {
                skip_value(cursor, win_id, coders, true, depth + 1, counter)
            })?;
            if !read_bool_byte(input)? {
                read_array::<8>(input)?;
                read_array::<8>(input)?;
                skip_pane_info(input)?;
            }
            Ok(())
        }
        URN_ROW => {
            let schema_bytes = coder
                .spec
                .as_ref()
                .map(|s| s.payload.as_slice())
                .unwrap_or(&[]);
            if schema_bytes.is_empty() {
                if nested {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        format!("row coder '{coder_id}' is missing its schema payload"),
                    ));
                }
                skip_to_end(input);
                Ok(())
            } else {
                // A caller on a hot path parses the schema once and calls `RowCoder::skip_row`.
                let schema = Schema::from_proto_bytes(schema_bytes)
                    .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
                RowCoder::skip_row(&schema, input)
            }
        }
        _ => {
            if nested {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    format!("unsupported nested coder '{coder_id}' (URN '{urn}')"),
                ));
            }
            skip_to_end(input);
            Ok(())
        }
    };
    result?;
    if input.len() < counter.last_len {
        counter.reset_if_consumed(input.len());
    } else if input.len() == before_len {
        counter.record_empty(coder_id)?;
    }
    Ok(())
}

/// Returns the key coder ID of a `KV` coder, or of a windowed value coder (with optional
/// outer length-prefix wrappers) wrapping a `KV` coder.
///
/// Returns `None` if `coder_id` is missing, wraps a `KV` directly in a length prefix, or
/// names a `KV` with fewer than two components.
pub fn kv_key_coder_id<'c>(
    coder_id: &str,
    coders: &'c HashMap<String, ProtoCoder>,
) -> Option<&'c str> {
    let inner_kv = |windowed: &'c ProtoCoder| {
        windowed
            .component_coder_ids
            .first()
            .and_then(|inner_id| coders.get(inner_id))
            .filter(|inner| coder_urn(inner) == URN_KV)
    };
    let coder = coders.get(coder_id)?;
    let kv_coder = match coder_urn(coder) {
        URN_KV => Some(coder),
        URN_WINDOWED_VALUE | URN_PARAM_WINDOWED_VALUE => inner_kv(coder),
        URN_LENGTH_PREFIX => {
            let peeled = peel_length_prefixes(coder, coders);
            match coder_urn(peeled) {
                URN_WINDOWED_VALUE | URN_PARAM_WINDOWED_VALUE => inner_kv(peeled),
                _ => None,
            }
        }
        _ => None,
    }?;
    match kv_coder.component_coder_ids.as_slice() {
        [key_id, _, ..] => Some(key_id.as_str()),
        _ => None,
    }
}

/// Returns the Row [`Schema`] of the rows in an element of `coder_id`.
///
/// Looks through length prefix, windowed value, nullable, iterable and key-value coders. The
/// harness gives this one schema to every row in the element. Returns `None` if the coder has
/// no Row coder with a valid schema, or Row coders with different schemas.
pub fn extract_row_schema(
    coder_id: &str,
    coders: &HashMap<String, ProtoCoder>,
) -> Option<Arc<Schema>> {
    let mut payloads = Vec::new();
    collect_row_payloads(coder_id, coders, &mut HashSet::new(), &mut payloads);
    match payloads.as_slice() {
        [payload] => Schema::from_proto_bytes(payload).ok().map(Arc::new),
        _ => None,
    }
}

/// Adds the distinct schema payloads of the Row coders under `coder_id` to `payloads`. Visits
/// each coder once, so a cyclic coder graph ends.
fn collect_row_payloads<'a>(
    coder_id: &'a str,
    coders: &'a HashMap<String, ProtoCoder>,
    visited: &mut HashSet<&'a str>,
    payloads: &mut Vec<&'a [u8]>,
) {
    if !visited.insert(coder_id) {
        return;
    }
    let Some(coder) = coders.get(coder_id) else {
        return;
    };
    match coder_urn(coder) {
        URN_ROW => {
            let payload = coder
                .spec
                .as_ref()
                .map_or(&[][..], |s| s.payload.as_slice());
            // A Row coder with no payload has no schema to give.
            if !payload.is_empty() && !payloads.contains(&payload) {
                payloads.push(payload);
            }
        }
        URN_WINDOWED_VALUE
        | URN_PARAM_WINDOWED_VALUE
        | URN_LENGTH_PREFIX
        | URN_NULLABLE
        | URN_ITERABLE
        | URN_STATE_BACKED_ITERABLE
        | URN_KV => coder
            .component_coder_ids
            .iter()
            .for_each(|id| collect_row_payloads(id, coders, visited, payloads)),
        _ => {}
    }
}

/// A coder compiled for skipping encoded values.
///
/// [`skip_coder_value`] looks up the coder and compares its URN for every value. A plan does
/// that once, so a hot path builds the plan once per coder and calls [`skip`](Self::skip) for
/// each value. Both find the same end of each value and fail on the same input.
#[derive(Clone, Debug)]
pub struct SkipPlan(Arc<SkipNode>);

#[derive(Debug)]
enum SkipNode {
    VarInt,
    Double,
    Bool,
    /// A string or bytes value: length-prefixed when nested, else the rest of the input.
    Bytes,
    LengthPrefix,
    GlobalWindow,
    IntervalWindow,
    Kv(Arc<SkipNode>, Arc<SkipNode>),
    Iterable(Arc<SkipNode>),
    Nullable(Arc<SkipNode>),
    WindowedValue {
        window: Arc<SkipNode>,
        value: Arc<SkipNode>,
    },
    Timer {
        key: Arc<SkipNode>,
        window: Arc<SkipNode>,
    },
    Row(Arc<Schema>),
    /// An unknown URN, a missing coder, or a Row coder without a schema: consumes the rest of
    /// `input` in whole-stream context and returns `InvalidData` in nested context.
    ToEnd(Arc<str>),
    /// A coder that [`skip_coder_value`] rejects when it reaches it. The plan fails at the
    /// same value, not when it is built.
    Invalid(Arc<str>),
}

impl SkipPlan {
    /// Compiles `coder_id`. A coder that occurs more than once at the same depth shares one
    /// plan, so a cycle unrolls to the depth limit with at most one node per coder and depth.
    pub fn new(coder_id: &str, coders: &HashMap<String, ProtoCoder>) -> Self {
        let mut built = HashMap::new();
        Self(compile(coder_id, coders, 0, &mut built))
    }

    /// Moves `input` past one value. `nested` has the meaning of [`skip_coder_value`].
    pub fn skip(&self, input: &mut &[u8], nested: bool) -> Result<(), Error> {
        let mut counter = EmptyStepCounter::new(input.len());
        skip_node(&self.0, input, nested, &mut counter)
    }

    /// Moves `input` past one value while sharing `counter` across repeated skip calls.
    pub(super) fn skip_with_counter(
        &self,
        input: &mut &[u8],
        nested: bool,
        counter: &mut EmptyStepCounter,
    ) -> Result<(), Error> {
        skip_node(&self.0, input, nested, counter)
    }

    /// Borrows the leading key out of an encoded KV `element`, with this plan as the key
    /// coder.
    pub fn key_slice<'e>(&self, element: &'e [u8]) -> Option<&'e [u8]> {
        if element.is_empty() {
            return None;
        }
        let mut cursor = element;
        self.skip(&mut cursor, true).ok()?;
        Some(consumed(element, cursor))
    }
}

fn invalid_data(message: &str) -> Error {
    Error::new(ErrorKind::InvalidData, message.to_string())
}

/// Compiles one coder at `depth`. `built` holds the nodes compiled so far, by coder ID and
/// depth. The depth is part of the key because the depth limit makes the same coder end at a
/// different level of a cycle.
fn compile<'a>(
    coder_id: &'a str,
    coders: &'a HashMap<String, ProtoCoder>,
    depth: usize,
    built: &mut HashMap<(&'a str, usize), Arc<SkipNode>>,
) -> Arc<SkipNode> {
    if depth > MAX_SKIP_DEPTH {
        return Arc::new(SkipNode::Invalid(Arc::from(format!(
            "coder '{coder_id}' nests deeper than {MAX_SKIP_DEPTH} levels"
        ))));
    }
    if let Some(node) = built.get(&(coder_id, depth)) {
        return Arc::clone(node);
    }
    let Some(coder) = coders.get(coder_id) else {
        return Arc::new(SkipNode::ToEnd(Arc::from(format!(
            "missing nested coder '{coder_id}'"
        ))));
    };
    let req_component = |index: usize, built: &mut HashMap<(&'a str, usize), Arc<SkipNode>>| {
        require_component(coder, coder_id, index).map(|id| compile(id, coders, depth + 1, built))
    };
    let urn = coder_urn(coder);
    let node = match urn {
        URN_VARINT => SkipNode::VarInt,
        URN_DOUBLE => SkipNode::Double,
        URN_BOOL => SkipNode::Bool,
        URN_STRING_UTF8 | URN_BYTES => SkipNode::Bytes,
        URN_LENGTH_PREFIX => SkipNode::LengthPrefix,
        URN_KV => match coder.component_coder_ids.as_slice() {
            [key_id, value_id, ..] => SkipNode::Kv(
                compile(key_id, coders, depth + 1, built),
                compile(value_id, coders, depth + 1, built),
            ),
            _ => SkipNode::Invalid(Arc::from(format!(
                "KV coder '{coder_id}' has fewer than 2 components"
            ))),
        },
        URN_ITERABLE | URN_STATE_BACKED_ITERABLE => match req_component(0, built) {
            Ok(elem) => SkipNode::Iterable(elem),
            Err(err) => SkipNode::Invalid(Arc::from(err.to_string())),
        },
        URN_NULLABLE => match req_component(0, built) {
            Ok(inner) => SkipNode::Nullable(inner),
            Err(err) => SkipNode::Invalid(Arc::from(err.to_string())),
        },
        URN_GLOBAL_WINDOW => SkipNode::GlobalWindow,
        URN_INTERVAL_WINDOW => SkipNode::IntervalWindow,
        URN_WINDOWED_VALUE => match (req_component(0, built), req_component(1, built)) {
            (Ok(value), Ok(window)) => SkipNode::WindowedValue { window, value },
            (Err(err), _) | (_, Err(err)) => SkipNode::Invalid(Arc::from(err.to_string())),
        },
        // A param windowed value has only the inner element on the wire.
        URN_PARAM_WINDOWED_VALUE => match req_component(0, built) {
            Ok(inner) => {
                built.insert((coder_id, depth), Arc::clone(&inner));
                return inner;
            }
            Err(err) => SkipNode::Invalid(Arc::from(err.to_string())),
        },
        URN_TIMER => match (req_component(0, built), req_component(1, built)) {
            (Ok(key), Ok(window)) => SkipNode::Timer { key, window },
            (Err(err), _) | (_, Err(err)) => SkipNode::Invalid(Arc::from(err.to_string())),
        },
        URN_ROW => {
            let schema_bytes = coder
                .spec
                .as_ref()
                .map_or(&[][..], |s| s.payload.as_slice());
            if schema_bytes.is_empty() {
                SkipNode::ToEnd(Arc::from(format!(
                    "row coder '{coder_id}' is missing its schema payload"
                )))
            } else {
                match Schema::from_proto_bytes(schema_bytes) {
                    Ok(schema) => SkipNode::Row(Arc::new(schema)),
                    Err(e) => SkipNode::Invalid(Arc::from(e.to_string())),
                }
            }
        }
        _ => SkipNode::ToEnd(Arc::from(format!(
            "unsupported nested coder '{coder_id}' (URN '{urn}')"
        ))),
    };
    let node = Arc::new(node);
    built.insert((coder_id, depth), Arc::clone(&node));
    node
}

fn skip_node(
    node: &SkipNode,
    input: &mut &[u8],
    nested: bool,
    counter: &mut EmptyStepCounter,
) -> Result<(), Error> {
    counter.reset_if_consumed(input.len());
    let before_len = input.len();
    let result = match node {
        SkipNode::VarInt => VarIntCoder::decode_varint(input).map(|_| ()),
        SkipNode::Double => read_array::<8>(input).map(|_| ()),
        SkipNode::Bool => read_bool_byte(input).map(|_| ()),
        SkipNode::Bytes if nested => skip_length_prefixed(input),
        SkipNode::Bytes => {
            skip_to_end(input);
            Ok(())
        }
        SkipNode::LengthPrefix => skip_length_prefixed(input),
        SkipNode::Kv(key, value) => {
            skip_node(key, input, true, counter)?;
            skip_node(value, input, nested, counter)
        }
        SkipNode::Iterable(element) => skip_iterable_io(input, true, |cursor| {
            skip_node(element, cursor, true, counter)
        }),
        SkipNode::Nullable(inner) => {
            if read_bool_byte(input)? {
                skip_node(inner, input, nested, counter)
            } else {
                Ok(())
            }
        }
        SkipNode::GlobalWindow => Ok(()),
        SkipNode::IntervalWindow => {
            read_array::<8>(input)?;
            VarIntCoder::decode_varint(input).map(|_| ())
        }
        SkipNode::WindowedValue { window, value } => {
            read_array::<8>(input)?; // timestamp
            skip_iterable_io(input, false, |cursor| {
                skip_node(window, cursor, true, counter)
            })?;
            skip_pane_info(input)?;
            skip_node(value, input, nested, counter)
        }
        SkipNode::Timer { key, window } => {
            skip_node(key, input, true, counter)?;
            skip_length_prefixed(input)?;
            skip_iterable_io(input, false, |cursor| {
                skip_node(window, cursor, true, counter)
            })?;
            if !read_bool_byte(input)? {
                read_array::<8>(input)?;
                read_array::<8>(input)?;
                skip_pane_info(input)?;
            }
            Ok(())
        }
        SkipNode::Row(schema) => RowCoder::skip_row(schema, input),
        SkipNode::ToEnd(message) => {
            if nested {
                return Err(invalid_data(message));
            }
            skip_to_end(input);
            Ok(())
        }
        SkipNode::Invalid(message) => Err(invalid_data(message)),
    };
    result?;
    if input.len() < counter.last_len {
        counter.reset_if_consumed(input.len());
    } else if input.len() == before_len {
        counter.record_empty("skip_plan")?;
    }
    Ok(())
}
