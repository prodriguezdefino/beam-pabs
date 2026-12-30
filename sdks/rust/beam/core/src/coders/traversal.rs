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
    VarIntCoder, read_array, read_bool_byte, read_length_prefixed_slow, take_bytes,
    try_read_short_length_prefixed,
};
use super::{
    URN_BOOL, URN_BYTES, URN_DOUBLE, URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW, URN_ITERABLE, URN_KV,
    URN_LENGTH_PREFIX, URN_NULLABLE, URN_PARAM_WINDOWED_VALUE, URN_ROW, URN_STATE_BACKED_ITERABLE,
    URN_STRING_UTF8, URN_TIMER, URN_VARINT, URN_WINDOWED_VALUE,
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

/// Moves `input` past one value while sharing `counter` across repeated skip calls.
pub(super) fn skip_coder_value_with_counter(
    input: &mut &[u8],
    coder_id: &str,
    coders: &HashMap<String, ProtoCoder>,
    nested: bool,
    counter: &mut EmptyStepCounter,
) -> Result<(), Error> {
    skip_value(input, coder_id, coders, nested, 0, counter)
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
                let schema = Schema::from_proto_bytes(schema_bytes)
                    .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
                super::RowCoder::skip_row(&schema, input)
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

/// Returns the [`Schema`] of a Row coder, unwrapping length-prefix, windowed, nullable, and
/// iterable layers.
///
/// Returns `None` if no valid Row schema is found or the coder graph cycles.
pub fn extract_row_schema(
    coder_id: &str,
    coders: &HashMap<String, ProtoCoder>,
) -> Option<Arc<Schema>> {
    let mut current_id = coder_id;
    let mut visited = HashSet::new();
    loop {
        if !visited.insert(current_id) {
            return None;
        }
        let coder = coders.get(current_id)?;
        match coder_urn(coder) {
            URN_ROW => {
                let spec = coder.spec.as_ref()?;
                if spec.payload.is_empty() {
                    return None;
                }
                let schema = Schema::from_proto_bytes(&spec.payload).ok()?;
                return Some(Arc::new(schema));
            }
            URN_WINDOWED_VALUE
            | URN_PARAM_WINDOWED_VALUE
            | URN_LENGTH_PREFIX
            | URN_NULLABLE
            | URN_ITERABLE
            | URN_STATE_BACKED_ITERABLE => {
                current_id = coder.component_coder_ids.first()?.as_str();
            }
            _ => return None,
        }
    }
}
