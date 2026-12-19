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

//! Tracks which managed stream instances feed each active instruction, so closing one stream
//! fails only its waiting bundles without matching reconnected streams by key.

use std::collections::HashMap;

/// Managed stream instance IDs attached to one instruction.
enum InstructionStreams {
    One(u64),
    Many(Vec<u64>),
}

impl InstructionStreams {
    fn insert(&mut self, stream_id: u64) {
        match self {
            Self::One(existing) if *existing == stream_id => {}
            Self::One(existing) => {
                *self = Self::Many(vec![*existing, stream_id]);
            }
            Self::Many(ids) => {
                if !ids.contains(&stream_id) {
                    ids.push(stream_id);
                }
            }
        }
    }

    fn contains(&self, target: u64) -> bool {
        match self {
            Self::One(id) => *id == target,
            Self::Many(ids) => ids.contains(&target),
        }
    }
}

/// Outcome of failing one managed stream instance in [`StreamBindings`].
pub(super) enum FailedStream {
    /// All active routes belonged solely to this stream; clear all open routes.
    AllActive,
    /// Specific instructions bound to this stream instance.
    Instructions(Vec<String>),
}

enum BindingState {
    /// Lazy-only manager before any instruction or managed stream is registered.
    Empty,
    /// Every active instruction reads solely from this one managed stream instance (zero
    /// per-bundle map ops or allocations under the routing lock).
    Single(u64),
    /// Active instructions span multiple streams, include unbound routes, or share the state
    /// with a pre-opened default stream.
    PerInstruction(HashMap<String, InstructionStreams>),
}

/// Maps each active instruction to the managed stream instance ID(s) it reads from.
pub(super) struct StreamBindings {
    state: BindingState,
}

impl StreamBindings {
    /// Uses the single-stream fast path when no pre-opened default stream exists.
    pub(super) fn new(has_default_stream: bool) -> Self {
        Self {
            state: if has_default_stream {
                BindingState::PerInstruction(HashMap::new())
            } else {
                BindingState::Empty
            },
        }
    }

    /// Leaves the single-stream fast path so an unbound instruction is never falsely tied to
    /// a managed stream. `existing_ids` must list all instructions already present in routes.
    pub(super) fn note_unbound(&mut self, existing_ids: impl FnOnce() -> Vec<String>) {
        match self.state {
            BindingState::Empty => {
                self.state = BindingState::PerInstruction(HashMap::new());
            }
            BindingState::Single(only) => {
                self.state = BindingState::PerInstruction(promote_entries(existing_ids(), only));
            }
            BindingState::PerInstruction(_) => {}
        }
    }

    /// Records that `instruction_id` reads from every stream instance in `stream_ids`.
    /// `existing_ids` must list all instructions already present in routes before inserting
    /// `instruction_id`.
    pub(super) fn bind_many(
        &mut self,
        instruction_id: &str,
        stream_ids: &[u64],
        existing_ids: impl FnOnce() -> Vec<String>,
    ) {
        let Some((&first_id, rest)) = stream_ids.split_first() else {
            self.note_unbound(existing_ids);
            return;
        };
        match &mut self.state {
            BindingState::Empty if rest.is_empty() => {
                if existing_ids().is_empty() {
                    self.state = BindingState::Single(first_id);
                } else {
                    let mut map = HashMap::new();
                    bind_in_map(&mut map, instruction_id, first_id);
                    self.state = BindingState::PerInstruction(map);
                }
            }
            BindingState::Empty => {
                let mut map = HashMap::new();
                for &stream_id in stream_ids {
                    bind_in_map(&mut map, instruction_id, stream_id);
                }
                self.state = BindingState::PerInstruction(map);
            }
            BindingState::Single(only) if rest.is_empty() && *only == first_id => {}
            BindingState::Single(only) => {
                let mut map = promote_entries(existing_ids(), *only);
                for &stream_id in stream_ids {
                    bind_in_map(&mut map, instruction_id, stream_id);
                }
                self.state = BindingState::PerInstruction(map);
            }
            BindingState::PerInstruction(map) => {
                for &stream_id in stream_ids {
                    bind_in_map(map, instruction_id, stream_id);
                }
            }
        }
    }

    /// Records `stream_id` for a live instruction whose inbound chunk arrived on that stream.
    /// `existing_ids` must list all instructions already present in routes before inserting
    /// `instruction_id`.
    pub(super) fn tag_instruction(
        &mut self,
        instruction_id: &str,
        stream_id: u64,
        existing_ids: impl FnOnce() -> Vec<String>,
    ) {
        match &mut self.state {
            BindingState::Single(only) if *only == stream_id => {}
            BindingState::Empty => {
                if existing_ids().is_empty() {
                    self.state = BindingState::Single(stream_id);
                } else {
                    let mut map = HashMap::new();
                    bind_in_map(&mut map, instruction_id, stream_id);
                    self.state = BindingState::PerInstruction(map);
                }
            }
            BindingState::Single(only) => {
                let mut map = promote_entries(existing_ids(), *only);
                bind_in_map(&mut map, instruction_id, stream_id);
                self.state = BindingState::PerInstruction(map);
            }
            BindingState::PerInstruction(map) => bind_in_map(map, instruction_id, stream_id),
        }
    }

    /// Removes all stream bindings for `instruction_id`.
    pub(super) fn remove(&mut self, instruction_id: &str) {
        if let BindingState::PerInstruction(map) = &mut self.state {
            map.remove(instruction_id);
        }
    }

    /// Removes and returns the instructions bound to `stream_id`.
    pub(super) fn take_stream(&mut self, stream_id: u64) -> FailedStream {
        match &mut self.state {
            BindingState::Empty => FailedStream::Instructions(Vec::new()),
            BindingState::Single(only) if *only == stream_id => {
                self.state = BindingState::Empty;
                FailedStream::AllActive
            }
            BindingState::Single(_) => FailedStream::Instructions(Vec::new()),
            BindingState::PerInstruction(map) => {
                let ids = map
                    .extract_if(|_, attached| attached.contains(stream_id))
                    .map(|(id, _)| id)
                    .collect();
                FailedStream::Instructions(ids)
            }
        }
    }
}

fn promote_entries(existing_ids: Vec<String>, first: u64) -> HashMap<String, InstructionStreams> {
    existing_ids
        .into_iter()
        .map(|id| (id, InstructionStreams::One(first)))
        .collect()
}

fn bind_in_map(
    map: &mut HashMap<String, InstructionStreams>,
    instruction_id: &str,
    stream_id: u64,
) {
    if let Some(existing) = map.get_mut(instruction_id) {
        existing.insert(stream_id);
    } else {
        map.insert(
            instruction_id.to_string(),
            InstructionStreams::One(stream_id),
        );
    }
}
