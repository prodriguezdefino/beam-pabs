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

//! [`SkipPlan`]: a coder compiled once to skip many encoded values.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use beam_model::pipeline::Coder as ProtoCoder;

use super::cursor::SkipCursor;
use super::{
    EmptyStepCounter, MAX_SKIP_DEPTH, coder_urn, require_component, skip_length_prefixed,
    skip_pane_info, skip_to_end,
};
use crate::coders::iterable::skip_iterable_io;
use crate::coders::row::header::{bit_is_null, read_row_header_io};
use crate::coders::row::{FieldWire, encoding_order, field_wire};
use crate::coders::standard::{
    VarIntCoder, consumed, read_array, read_bool_byte, read_count_io, read_i32_varint_io,
    read_presence_io, take_bytes,
};
use crate::coders::traits::CoderError;
use crate::coders::{
    URN_BOOL, URN_BYTES, URN_DOUBLE, URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW, URN_ITERABLE, URN_KV,
    URN_LENGTH_PREFIX, URN_NULLABLE, URN_PARAM_WINDOWED_VALUE, URN_ROW, URN_SHARDED_KEY,
    URN_STATE_BACKED_ITERABLE, URN_STRING_UTF8, URN_TIMER, URN_VARINT, URN_WINDOWED_VALUE,
};
use crate::schema::{FieldType, Schema};

/// Whether a compiled node tree contains any node that can finish without consuming bytes.
#[derive(Clone, Copy, Debug)]
struct EmptyFlags {
    nested: bool,
    whole: bool,
}

impl EmptyFlags {
    const NONE: Self = Self {
        nested: false,
        whole: false,
    };
}

/// A coder compiled for skipping encoded values.
///
/// [`skip_coder_value`](super::skip_coder_value) looks up the coder and compares its URN
/// for every value. A plan does that once, so a hot path builds the plan once per coder and
/// calls [`skip`](Self::skip) for each value. Both find the same end of each value and fail
/// on the same input.
#[derive(Clone, Debug)]
pub struct SkipPlan {
    root: Arc<SkipNode>,
    empty_flags: EmptyFlags,
}

/// A compiled row schema with its field plans in wire `encoding_position` order.
#[derive(Debug)]
pub(super) struct RowSkipNode {
    pub(super) fields: Box<[Arc<SkipNode>]>,
}

#[derive(Debug)]
pub(super) enum SkipNode {
    VarInt,
    VarInt32,
    Fixed(usize),
    /// Strict boolean wire byte (`0` or `1`).
    Bool,
    /// A string or bytes value: length-prefixed when nested, else the rest of the input.
    Bytes,
    LengthPrefix,
    GlobalWindow,
    IntervalWindow,
    Kv(Arc<SkipNode>, Arc<SkipNode>),
    Iterable(Arc<SkipNode>),
    Nullable(Arc<SkipNode>),
    /// A row container nullable: 0 is absent, 1 is present, any other byte is invalid data.
    StrictNullable(Arc<SkipNode>),
    /// A nested shard id, then the key.
    ShardedKey(Arc<SkipNode>),
    WindowedValue {
        window: Arc<SkipNode>,
        value: Arc<SkipNode>,
    },
    Timer {
        key: Arc<SkipNode>,
        window: Arc<SkipNode>,
    },
    /// A row map: 32-bit big-endian entry count, then that many key-value pairs.
    Map {
        key: Arc<SkipNode>,
        value: Arc<SkipNode>,
    },
    /// A row decimal logical type: varint scale, then length-prefixed big integer.
    Decimal,
    Row(Arc<RowSkipNode>),
    /// An unknown URN, a missing coder, or a Row coder without a schema: consumes the rest of
    /// `input` in whole-stream context and returns `InvalidData` in nested context.
    ToEnd(Arc<str>),
    /// A coder that [`skip_coder_value`](super::skip_coder_value) rejects when it reaches it.
    /// The plan fails at the same value, not when it is built.
    Invalid(Arc<str>),
}

impl SkipPlan {
    /// Compiles `coder_id`. A coder that occurs more than once at the same depth shares one
    /// plan, so a cycle unrolls to the depth limit with at most one node per coder and depth.
    pub fn new(coder_id: &str, coders: &HashMap<String, ProtoCoder>) -> Self {
        let mut built = HashMap::new();
        let (root, empty_flags) = compile(coder_id, coders, 0, &mut built);
        Self { root, empty_flags }
    }

    /// Compiles a row `schema` for skipping encoded rows.
    pub fn for_row(schema: &Schema) -> Self {
        let (root, empty_flags) = match compile_row(schema) {
            Ok((row, has_empty)) => (
                Arc::new(SkipNode::Row(row)),
                EmptyFlags {
                    nested: has_empty,
                    whole: has_empty,
                },
            ),
            Err(e) => (
                Arc::new(SkipNode::Invalid(Arc::from(e.to_string()))),
                EmptyFlags::NONE,
            ),
        };
        Self { root, empty_flags }
    }

    /// Returns true when this plan is a known empty fixed encoding (currently
    /// `beam:coder:global_window:v1`).
    #[doc(hidden)]
    #[must_use]
    pub fn is_empty_encoding(&self) -> bool {
        matches!(*self.root, SkipNode::GlobalWindow)
    }

    /// Returns true when this plan contains any node that can finish without consuming bytes
    /// in nested context.
    #[doc(hidden)]
    #[must_use]
    pub fn has_empty_nested(&self) -> bool {
        self.has_empty(true)
    }

    /// Skips a non-state-backed iterable of values encoded with this plan, enforcing chunk
    /// framing and empty-element limits.
    #[doc(hidden)]
    pub fn skip_window_iterable(&self, input: &mut &[u8]) -> io::Result<()> {
        if self.has_empty(true) {
            let mut counter = EmptyStepCounter::new(input.len());
            skip_iterable_io(input, false, |cursor| {
                skip_node(&self.root, cursor, true, &mut counter)
            })
        } else {
            skip_iterable_io(input, false, |cursor| {
                skip_node(&self.root, cursor, true, &mut NoEmptyTracking)
            })
        }
    }

    fn has_empty(&self, nested: bool) -> bool {
        if nested {
            self.empty_flags.nested
        } else {
            self.empty_flags.whole
        }
    }

    /// Moves `input` past one value. `nested` has the meaning of
    /// [`skip_coder_value`](super::skip_coder_value).
    pub fn skip(&self, input: &mut &[u8], nested: bool) -> Result<(), io::Error> {
        if self.has_empty(nested) {
            let mut counter = EmptyStepCounter::new(input.len());
            skip_node(&self.root, input, nested, &mut counter)
        } else {
            skip_node(&self.root, input, nested, &mut NoEmptyTracking)
        }
    }

    /// Moves `input` past one value while sharing `counter` across repeated skip calls.
    pub(in crate::coders) fn skip_with_counter(
        &self,
        input: &mut &[u8],
        nested: bool,
        counter: &mut EmptyStepCounter,
    ) -> Result<(), io::Error> {
        if self.has_empty(nested) {
            skip_node(&self.root, input, nested, counter)
        } else {
            skip_node(&self.root, input, nested, &mut NoEmptyTracking)?;
            counter.reset_if_consumed(input.len());
            Ok(())
        }
    }

    /// Starts a resumable skip at byte offset `start` in an element buffer. Use this only
    /// after [`skip`](Self::skip) returns `UnexpectedEof` on a partial element.
    pub fn cursor(&self, start: usize, nested: bool) -> SkipCursor {
        SkipCursor::new(Arc::clone(&self.root), start, nested)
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

pub(super) fn invalid_data(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn compile_row(schema: &Schema) -> Result<(Arc<RowSkipNode>, bool), CoderError> {
    let order = encoding_order(schema)?;
    let mut has_empty = false;
    let fields = (0..schema.num_fields())
        .map(|position| {
            let index = order.as_ref().map_or(position, |o| o[position]);
            let (node, field_empty) = compile_row_field_node(&schema.fields()[index].field_type)?;
            has_empty |= field_empty;
            Ok(Arc::new(node))
        })
        .collect::<Result<Box<[_]>, CoderError>>()?;
    Ok((Arc::new(RowSkipNode { fields }), has_empty))
}

fn compile_row_field_node(field_type: &FieldType) -> Result<(SkipNode, bool), CoderError> {
    Ok(match field_wire(field_type)? {
        FieldWire::Fixed(len) => (SkipNode::Fixed(len), len == 0),
        FieldWire::Bool => (SkipNode::Bool, false),
        FieldWire::VarInt32 => (SkipNode::VarInt32, false),
        FieldWire::VarInt => (SkipNode::VarInt, false),
        FieldWire::LengthPrefixed => (SkipNode::LengthPrefix, false),
        FieldWire::Decimal => (SkipNode::Decimal, false),
        FieldWire::Iterable(elem) => {
            let (node, empty) = compile_row_container_element(elem)?;
            (SkipNode::Iterable(node), empty)
        }
        FieldWire::Map(key, value) => {
            let (key, key_empty) = compile_row_container_element(key)?;
            let (value, value_empty) = compile_row_container_element(value)?;
            (SkipNode::Map { key, value }, key_empty || value_empty)
        }
        FieldWire::Row(inner) => {
            let (row, empty) = compile_row(inner)?;
            (SkipNode::Row(row), empty)
        }
    })
}

fn compile_row_container_element(elem: &FieldType) -> Result<(Arc<SkipNode>, bool), CoderError> {
    let (inner, empty) = compile_row_field_node(elem)?;
    let inner = Arc::new(inner);
    if elem.nullable {
        Ok((Arc::new(SkipNode::StrictNullable(inner)), empty))
    } else {
        Ok((inner, empty))
    }
}

type CompiledNode = (Arc<SkipNode>, EmptyFlags);

/// Compiles one coder at `depth`. `built` holds the nodes compiled so far, by coder ID and
/// depth. The depth is part of the key because the depth limit makes the same coder end at a
/// different level of a cycle.
fn compile<'a>(
    coder_id: &'a str,
    coders: &'a HashMap<String, ProtoCoder>,
    depth: usize,
    built: &mut HashMap<(&'a str, usize), CompiledNode>,
) -> CompiledNode {
    if depth > MAX_SKIP_DEPTH {
        return (
            Arc::new(SkipNode::Invalid(Arc::from(format!(
                "coder '{coder_id}' nests deeper than {MAX_SKIP_DEPTH} levels"
            )))),
            EmptyFlags::NONE,
        );
    }
    if let Some((node, flags)) = built.get(&(coder_id, depth)) {
        return (Arc::clone(node), *flags);
    }
    let Some(coder) = coders.get(coder_id) else {
        return (
            Arc::new(SkipNode::ToEnd(Arc::from(format!(
                "missing nested coder '{coder_id}'"
            )))),
            EmptyFlags {
                nested: false,
                whole: true,
            },
        );
    };
    let req_component = |index: usize, built: &mut HashMap<(&'a str, usize), CompiledNode>| {
        require_component(coder, coder_id, index).map(|id| compile(id, coders, depth + 1, built))
    };
    let urn = coder_urn(coder);
    let (node, flags) = match urn {
        URN_VARINT => (SkipNode::VarInt, EmptyFlags::NONE),
        URN_DOUBLE => (SkipNode::Fixed(8), EmptyFlags::NONE),
        URN_BOOL => (SkipNode::Bool, EmptyFlags::NONE),
        URN_STRING_UTF8 | URN_BYTES => (
            SkipNode::Bytes,
            EmptyFlags {
                nested: false,
                whole: true,
            },
        ),
        URN_LENGTH_PREFIX => (SkipNode::LengthPrefix, EmptyFlags::NONE),
        URN_KV => match coder.component_coder_ids.as_slice() {
            [key_id, value_id, ..] => {
                let (key, kf) = compile(key_id, coders, depth + 1, built);
                let (value, vf) = compile(value_id, coders, depth + 1, built);
                (
                    SkipNode::Kv(key, value),
                    EmptyFlags {
                        nested: kf.nested || vf.nested,
                        whole: kf.nested || vf.whole,
                    },
                )
            }
            _ => (
                SkipNode::Invalid(Arc::from(format!(
                    "KV coder '{coder_id}' has fewer than 2 components"
                ))),
                EmptyFlags::NONE,
            ),
        },
        URN_ITERABLE | URN_STATE_BACKED_ITERABLE => match req_component(0, built) {
            Ok((elem, ef)) => (
                SkipNode::Iterable(elem),
                EmptyFlags {
                    nested: ef.nested,
                    whole: ef.nested,
                },
            ),
            Err(err) => (
                SkipNode::Invalid(Arc::from(err.to_string())),
                EmptyFlags::NONE,
            ),
        },
        URN_NULLABLE => match req_component(0, built) {
            Ok((inner, if_)) => (SkipNode::Nullable(inner), if_),
            Err(err) => (
                SkipNode::Invalid(Arc::from(err.to_string())),
                EmptyFlags::NONE,
            ),
        },
        URN_SHARDED_KEY => match coder.component_coder_ids.first() {
            Some(key_id) => {
                let (key, kf) = compile(key_id, coders, depth + 1, built);
                (
                    SkipNode::ShardedKey(key),
                    EmptyFlags {
                        nested: kf.nested,
                        whole: kf.nested,
                    },
                )
            }
            None => (
                SkipNode::Invalid(Arc::from(format!(
                    "sharded key coder '{coder_id}' has no key component"
                ))),
                EmptyFlags::NONE,
            ),
        },
        URN_GLOBAL_WINDOW => (
            SkipNode::GlobalWindow,
            EmptyFlags {
                nested: true,
                whole: true,
            },
        ),
        URN_INTERVAL_WINDOW => (SkipNode::IntervalWindow, EmptyFlags::NONE),
        URN_WINDOWED_VALUE => match (req_component(0, built), req_component(1, built)) {
            (Ok((value, vf)), Ok((window, wf))) => (
                SkipNode::WindowedValue { window, value },
                EmptyFlags {
                    nested: wf.nested || vf.nested,
                    whole: wf.nested || vf.whole,
                },
            ),
            (Err(err), _) | (_, Err(err)) => (
                SkipNode::Invalid(Arc::from(err.to_string())),
                EmptyFlags::NONE,
            ),
        },
        // A param windowed value has only the inner element on the wire.
        URN_PARAM_WINDOWED_VALUE => match req_component(0, built) {
            Ok((inner, flags)) => {
                built.insert((coder_id, depth), (Arc::clone(&inner), flags));
                return (inner, flags);
            }
            Err(err) => (
                SkipNode::Invalid(Arc::from(err.to_string())),
                EmptyFlags::NONE,
            ),
        },
        URN_TIMER => match (req_component(0, built), req_component(1, built)) {
            (Ok((key, kf)), Ok((window, wf))) => {
                let empty = kf.nested || wf.nested;
                (
                    SkipNode::Timer { key, window },
                    EmptyFlags {
                        nested: empty,
                        whole: empty,
                    },
                )
            }
            (Err(err), _) | (_, Err(err)) => (
                SkipNode::Invalid(Arc::from(err.to_string())),
                EmptyFlags::NONE,
            ),
        },
        URN_ROW => {
            let schema_bytes = coder
                .spec
                .as_ref()
                .map_or(&[][..], |s| s.payload.as_slice());
            if schema_bytes.is_empty() {
                (
                    SkipNode::ToEnd(Arc::from(format!(
                        "row coder '{coder_id}' is missing its schema payload"
                    ))),
                    EmptyFlags {
                        nested: false,
                        whole: true,
                    },
                )
            } else {
                match Schema::from_proto_bytes(schema_bytes) {
                    Ok(schema) => match compile_row(&schema) {
                        Ok((row, empty)) => (
                            SkipNode::Row(row),
                            EmptyFlags {
                                nested: empty,
                                whole: empty,
                            },
                        ),
                        Err(e) => (
                            SkipNode::Invalid(Arc::from(e.to_string())),
                            EmptyFlags::NONE,
                        ),
                    },
                    Err(e) => (
                        SkipNode::Invalid(Arc::from(e.to_string())),
                        EmptyFlags::NONE,
                    ),
                }
            }
        }
        _ => (
            SkipNode::ToEnd(Arc::from(format!(
                "unsupported nested coder '{coder_id}' (URN '{urn}')"
            ))),
            EmptyFlags {
                nested: false,
                whole: true,
            },
        ),
    };
    let node = Arc::new(node);
    built.insert((coder_id, depth), (Arc::clone(&node), flags));
    (node, flags)
}

/// Strategy for empty-step tracking so non-empty plans compile with no tracking overhead.
trait StepTracker {
    fn before(&mut self, current_len: usize) -> usize;
    fn after(&mut self, before_len: usize, current_len: usize) -> Result<(), io::Error>;
}

struct NoEmptyTracking;

impl StepTracker for NoEmptyTracking {
    fn before(&mut self, _current_len: usize) -> usize {
        0
    }

    fn after(&mut self, _before_len: usize, _current_len: usize) -> Result<(), io::Error> {
        Ok(())
    }
}

impl StepTracker for EmptyStepCounter {
    fn before(&mut self, current_len: usize) -> usize {
        self.reset_if_consumed(current_len);
        current_len
    }

    fn after(&mut self, before_len: usize, current_len: usize) -> Result<(), io::Error> {
        if current_len < self.last_len {
            self.reset_if_consumed(current_len);
        } else if current_len == before_len {
            self.record_empty("skip_plan")?;
        }
        Ok(())
    }
}

fn skip_node<T: StepTracker>(
    node: &SkipNode,
    input: &mut &[u8],
    nested: bool,
    tracker: &mut T,
) -> Result<(), io::Error> {
    let before_len = tracker.before(input.len());
    let result = match node {
        SkipNode::VarInt => VarIntCoder::decode_varint(input).map(|_| ()),
        SkipNode::VarInt32 => read_i32_varint_io(input).map(|_| ()),
        SkipNode::Fixed(len) => take_bytes(input, *len).map(|_| ()),
        SkipNode::Bool => read_bool_byte(input).map(|_| ()),
        SkipNode::Bytes if nested => skip_length_prefixed(input),
        SkipNode::Bytes => {
            skip_to_end(input);
            Ok(())
        }
        SkipNode::LengthPrefix => skip_length_prefixed(input),
        SkipNode::Kv(key, value) => {
            skip_node(key, input, true, tracker)?;
            skip_node(value, input, nested, tracker)
        }
        SkipNode::Iterable(element) => skip_iterable_io(input, true, |cursor| {
            skip_node(element, cursor, true, tracker)
        }),
        SkipNode::Nullable(inner) => {
            if read_bool_byte(input)? {
                skip_node(inner, input, nested, tracker)
            } else {
                Ok(())
            }
        }
        SkipNode::StrictNullable(inner) => {
            if read_presence_io(input)? {
                skip_node(inner, input, true, tracker)
            } else {
                Ok(())
            }
        }
        SkipNode::ShardedKey(key) => {
            skip_length_prefixed(input)?;
            skip_node(key, input, true, tracker)
        }
        SkipNode::GlobalWindow => Ok(()),
        SkipNode::IntervalWindow => {
            read_array::<8>(input)?;
            VarIntCoder::decode_varint(input).map(|_| ())
        }
        SkipNode::WindowedValue { window, value } => {
            read_array::<8>(input)?; // timestamp
            skip_iterable_io(input, false, |cursor| {
                skip_node(window, cursor, true, tracker)
            })?;
            skip_pane_info(input)?;
            skip_node(value, input, nested, tracker)
        }
        SkipNode::Timer { key, window } => {
            skip_node(key, input, true, tracker)?;
            skip_length_prefixed(input)?;
            skip_iterable_io(input, false, |cursor| {
                skip_node(window, cursor, true, tracker)
            })?;
            if !read_bool_byte(input)? {
                read_array::<8>(input)?;
                read_array::<8>(input)?;
                skip_pane_info(input)?;
            }
            Ok(())
        }
        SkipNode::Map { key, value } => {
            let count = read_count_io(input)?;
            for _ in 0..count {
                skip_node(key, input, true, tracker)?;
                skip_node(value, input, true, tracker)?;
            }
            Ok(())
        }
        SkipNode::Decimal => {
            VarIntCoder::decode_varint(input)?;
            skip_length_prefixed(input)
        }
        SkipNode::Row(row) => {
            let null_bits = read_row_header_io(row.fields.len(), input)?;
            for (idx, field) in row.fields.iter().enumerate() {
                if !bit_is_null(null_bits, idx) {
                    skip_node(field, input, true, tracker)?;
                }
            }
            Ok(())
        }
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
    tracker.after(before_len, input.len())
}
