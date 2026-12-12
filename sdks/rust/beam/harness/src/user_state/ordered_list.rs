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

//! Cell view, framing, and bundle operations for ordered list user state.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::iter;

use beam::coders::{VarIntCoder, take_bytes};
use beam::internals::UserStateError;
use beam_model::fn_execution::{OrderedListRange, StateKey, state_key};

use crate::state::framing::RunnerFraming;
use crate::state::tables::{StateCellKey, with_cell};
use crate::user_state::bundle::BundleUserState;

/// A cell of ordered list user state.
#[derive(Default, Debug)]
pub(super) struct OrderedListCell {
    /// The bundle cleared the whole cell.
    cleared: bool,
    /// Half-open ranges `[from, to)` cleared in this bundle.
    cleared_ranges: Vec<(i64, i64)>,
    /// Values added during this bundle grouped by timestamp.
    appends: BTreeMap<i64, Vec<Vec<u8>>>,
}

impl OrderedListCell {
    /// True when the whole cell was cleared.
    pub(super) fn is_cleared(&self) -> bool {
        self.cleared
    }

    /// Combines fetched runner entries with local uncommitted appends and clears.
    pub(super) fn combine_with_fetched(
        &self,
        from: i64,
        to: i64,
        fetched: Vec<(i64, Vec<u8>)>,
    ) -> Vec<(i64, Vec<u8>)> {
        let runner_entries = if self.cleared {
            Vec::new()
        } else if self.cleared_ranges.is_empty() {
            fetched
        } else {
            fetched
                .into_iter()
                .filter(|(ts, _)| {
                    !self
                        .cleared_ranges
                        .iter()
                        .any(|&(start, end)| *ts >= start && *ts < end)
                })
                .collect()
        };

        let mut runner = runner_entries.into_iter().peekable();
        let mut local = self
            .appends
            .range(from..to)
            .flat_map(|(&ts, values)| values.iter().map(move |value| (ts, value.clone())))
            .peekable();
        iter::from_fn(|| match (runner.peek(), local.peek()) {
            (Some((runner_ts, _)), Some((local_ts, _))) if local_ts < runner_ts => local.next(),
            (Some(_), _) => runner.next(),
            (None, _) => local.next(),
        })
        .collect()
    }

    /// Adds an element at the given timestamp.
    pub(super) fn add(&mut self, timestamp: i64, element: Vec<u8>) {
        self.appends.entry(timestamp).or_default().push(element);
    }

    /// Clears entries within the half-open range `[from, to)`.
    pub(super) fn clear_range(&mut self, from: i64, to: i64) {
        if from >= to {
            return;
        }
        self.appends.retain(|&ts, _| ts < from || ts >= to);
        if !self.cleared {
            self.cleared_ranges.push((from, to));
        }
    }

    /// Clears all entries from this cell.
    pub(super) fn clear(&mut self) {
        self.cleared = true;
        self.cleared_ranges.clear();
        self.appends.clear();
    }

    /// The mutations of the cell at the end of the bundle.
    pub(super) fn into_commit(self) -> OrderedListCommit {
        OrderedListCommit {
            cleared: self.cleared,
            cleared_ranges: self.cleared_ranges,
            appends: self.appends,
        }
    }
}

/// The committed state changes of an ordered list cell.
pub(super) struct OrderedListCommit {
    /// True when the whole cell was cleared.
    pub(super) cleared: bool,
    /// Ranges `[from, to)` that the bundle cleared.
    pub(super) cleared_ranges: Vec<(i64, i64)>,
    /// Pending appends grouped by timestamp.
    pub(super) appends: BTreeMap<i64, Vec<Vec<u8>>>,
}

/// Splits ordered list entries (varint timestamp, length-prefixed value) into pairs, and
/// strips the runner prefixes of nested rows from each value.
pub(crate) fn split_ordered_list_elements(
    data: &[u8],
    framing: &RunnerFraming,
) -> Result<Vec<(i64, Vec<u8>)>, String> {
    let mut cursor = data;
    iter::from_fn(|| {
        (!cursor.is_empty()).then(|| {
            let ts = VarIntCoder::decode_varint(&mut cursor)
                .map_err(|e| format!("Failed to decode ordered list timestamp: {e}"))?;
            let len = VarIntCoder::decode_varint(&mut cursor)
                .map_err(|e| format!("Failed to decode ordered list value length: {e}"))?
                as usize;
            let left = cursor.len();
            let value = take_bytes(&mut cursor, len).map_err(|_| {
                format!("Ordered list value length {len} exceeds remaining bytes {left}")
            })?;
            Ok((ts, framing.unframe_rows(value.to_vec())?))
        })
    })
    .collect()
}

/// Encodes an ordered list state entry into an existing buffer.
pub(crate) fn encode_ordered_list_entry_into(timestamp: i64, element: &[u8], buf: &mut Vec<u8>) {
    VarIntCoder::encode_varint_to_vec(timestamp, buf);
    VarIntCoder::encode_varint_to_vec(element.len() as i64, buf);
    buf.extend_from_slice(element);
}

/// A planned state mutation on the Fn API State channel.
pub(crate) enum StateMutation {
    /// Clears the state key.
    Clear,
    /// Appends the byte payload to the state key.
    Append(Vec<u8>),
}

/// Builds the mutations of one ordered list cell: a whole clear or the range clears, then
/// one append with all added entries. `framing` adds the runner prefixes of nested rows.
pub(crate) fn ordered_list_mutations(
    cell_key: &StateCellKey,
    commit: OrderedListCommit,
    framing: &RunnerFraming,
) -> Result<Vec<(StateKey, StateMutation)>, String> {
    let OrderedListCommit {
        cleared,
        cleared_ranges,
        appends,
    } = commit;
    let clears = if cleared {
        vec![(i64::MIN, i64::MAX)]
    } else {
        cleared_ranges
    };
    let data = appends
        .iter()
        .flat_map(|(&ts, elements)| elements.iter().map(move |element| (ts, element)))
        .try_fold(Vec::new(), |mut data, (ts, element)| {
            let element = framing.frame_rows(Cow::Borrowed(element))?;
            encode_ordered_list_entry_into(ts, &element, &mut data);
            Ok::<_, String>(data)
        })?;
    Ok(clears
        .into_iter()
        .map(|(start, end)| {
            (
                cell_key.ordered_list_state_key(start, end),
                StateMutation::Clear,
            )
        })
        .chain((!data.is_empty()).then(|| {
            (
                cell_key.ordered_list_state_key(i64::MIN, i64::MAX),
                StateMutation::Append(data),
            )
        }))
        .collect())
}

impl BundleUserState {
    pub(super) fn get_ordered_list_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        from: i64,
        to: i64,
    ) -> Result<Vec<(i64, Vec<u8>)>, UserStateError> {
        let framing = &self
            .inner
            .ordered_list_coder(transform_id, state_id)?
            .framing;
        // `BTreeMap::range` panics on a reversed range, and such a range has no entries.
        if from >= to {
            return Ok(Vec::new());
        }
        let cell_key = (transform_id, state_id, window, key);
        {
            let mut guard = self.inner.lock_ordered_list_cells()?;
            let is_cleared = with_cell(
                &mut guard,
                cell_key,
                OrderedListCell::default,
                |cell: &mut OrderedListCell| cell.is_cleared(),
            );
            if is_cleared {
                return Ok(with_cell(
                    &mut guard,
                    cell_key,
                    OrderedListCell::default,
                    |cell: &mut OrderedListCell| cell.combine_with_fetched(from, to, Vec::new()),
                ));
            }
        }
        let state_key = StateKey {
            r#type: Some(state_key::Type::OrderedListUserState(
                state_key::OrderedListUserState {
                    transform_id: transform_id.to_string(),
                    user_state_id: state_id.to_string(),
                    window: window.to_vec(),
                    key: key.to_vec(),
                    range: Some(OrderedListRange {
                        start: from,
                        end: to,
                    }),
                },
            )),
        };
        let raw_bytes = self
            .inner
            .channel
            .get(state_key)
            .map_err(UserStateError::Runner)?;
        let fetched =
            split_ordered_list_elements(&raw_bytes, framing).map_err(UserStateError::Format)?;
        let mut guard = self.inner.lock_ordered_list_cells()?;
        let entries = with_cell(
            &mut guard,
            cell_key,
            OrderedListCell::default,
            |cell: &mut OrderedListCell| cell.combine_with_fetched(from, to, fetched),
        );
        Ok(entries)
    }

    pub(super) fn append_ordered_list_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        timestamp: i64,
        element: Vec<u8>,
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_ordered_list_cells()?;
        with_cell(
            &mut guard,
            (transform_id, state_id, window, key),
            OrderedListCell::default,
            |cell: &mut OrderedListCell| {
                cell.add(timestamp, element);
            },
        );
        Ok(())
    }

    pub(super) fn clear_ordered_list_range(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        from: i64,
        to: i64,
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_ordered_list_cells()?;
        with_cell(
            &mut guard,
            (transform_id, state_id, window, key),
            OrderedListCell::default,
            |cell: &mut OrderedListCell| {
                cell.clear_range(from, to);
            },
        );
        Ok(())
    }

    pub(super) fn clear_ordered_list_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_ordered_list_cells()?;
        with_cell(
            &mut guard,
            (transform_id, state_id, window, key),
            OrderedListCell::default,
            OrderedListCell::clear,
        );
        Ok(())
    }
}
