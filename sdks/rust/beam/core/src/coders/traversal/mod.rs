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

mod cursor;
mod keys;
mod plan;

pub use cursor::{SkipCursor, SkipStep};
pub use keys::{extract_row_schema, kv_key_coder_id};
pub use plan::SkipPlan;

use std::collections::{HashMap, HashSet};
use std::io::{Error, ErrorKind};
use std::ptr;

use beam_model::pipeline::Coder as ProtoCoder;

use super::iterable::MAX_EMPTY_ELEMENTS;
use super::pane::PaneInfo;
use super::standard::{read_length_prefixed_slow, try_read_short_length_prefixed};
use super::{
    URN_BOOL, URN_BYTES, URN_DOUBLE, URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW, URN_ITERABLE, URN_KV,
    URN_LENGTH_PREFIX, URN_NULLABLE, URN_ROW, URN_SHARDED_KEY, URN_STATE_BACKED_ITERABLE,
    URN_STRING_UTF8, URN_VARINT,
};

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

/// Reads a varint length prefix and returns the delimited byte slice.
pub fn read_length_prefixed_slice<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    if let Some(bytes) = try_read_short_length_prefixed(input) {
        return Ok(bytes);
    }
    read_length_prefixed_slow(input).map_err(Into::into)
}

/// Moves `input` past a varint length prefix and its payload bytes.
pub fn skip_length_prefixed(input: &mut &[u8]) -> Result<(), Error> {
    read_length_prefixed_slice(input).map(|_| ())
}

/// Moves `input` past an encoded [`PaneInfo`] and any trailing element metadata blob.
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
                format!(
                    "coder '{coder_id}' ({}) is missing component {index}",
                    coder_urn(coder)
                ),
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

    pub(super) fn reset_if_consumed(&mut self, current_len: usize) {
        if current_len < self.last_len {
            self.last_len = current_len;
            self.steps = 0;
        }
    }

    pub(super) fn record_empty(&mut self, coder_id: &str) -> Result<(), Error> {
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
    SkipPlan::new(coder_id, coders).skip(input, nested)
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
        URN_KV | URN_ITERABLE | URN_STATE_BACKED_ITERABLE | URN_NULLABLE | URN_SHARDED_KEY => {
            components()
        }
        URN_ROW => coder.spec.as_ref().is_some_and(|s| !s.payload.is_empty()),
        _ => false,
    }
}
