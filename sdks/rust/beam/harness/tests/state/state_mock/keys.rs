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

//! Hashable state key and recorded call types for [`super::StrictStateServer`].

use beam_model::fn_execution::{StateKey, state_key};

/// Every field of a `StateKey`, in a hashable form.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum FullKey {
    Bag {
        transform_id: String,
        state_id: String,
        window: Vec<u8>,
        key: Vec<u8>,
    },
    Multimap {
        transform_id: String,
        state_id: String,
        window: Vec<u8>,
        key: Vec<u8>,
        map_key: Vec<u8>,
    },
    MultimapKeys {
        transform_id: String,
        state_id: String,
        window: Vec<u8>,
        key: Vec<u8>,
    },
    IterableSideInput {
        transform_id: String,
        side_input_id: String,
        window: Vec<u8>,
    },
    MultimapSideInput {
        transform_id: String,
        side_input_id: String,
        window: Vec<u8>,
        key: Vec<u8>,
    },
    MultimapKeysSideInput {
        transform_id: String,
        side_input_id: String,
        window: Vec<u8>,
    },
    Runner {
        key: Vec<u8>,
    },
    OrderedList {
        transform_id: String,
        state_id: String,
        window: Vec<u8>,
        key: Vec<u8>,
        start: i64,
        end: i64,
    },
    Unsupported(String),
}

impl FullKey {
    pub(crate) fn bag(transform_id: &str, state_id: &str, window: &[u8], key: &[u8]) -> Self {
        Self::Bag {
            transform_id: transform_id.to_string(),
            state_id: state_id.to_string(),
            window: window.to_vec(),
            key: key.to_vec(),
        }
    }

    pub(crate) fn multimap(
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        map_key: &[u8],
    ) -> Self {
        Self::Multimap {
            transform_id: transform_id.to_string(),
            state_id: state_id.to_string(),
            window: window.to_vec(),
            key: key.to_vec(),
            map_key: map_key.to_vec(),
        }
    }

    pub(crate) fn multimap_keys(
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Self {
        Self::MultimapKeys {
            transform_id: transform_id.to_string(),
            state_id: state_id.to_string(),
            window: window.to_vec(),
            key: key.to_vec(),
        }
    }

    pub(crate) fn iterable_side_input(
        transform_id: &str,
        side_input_id: &str,
        window: &[u8],
    ) -> Self {
        Self::IterableSideInput {
            transform_id: transform_id.to_string(),
            side_input_id: side_input_id.to_string(),
            window: window.to_vec(),
        }
    }

    pub(crate) fn multimap_side_input(
        transform_id: &str,
        side_input_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Self {
        Self::MultimapSideInput {
            transform_id: transform_id.to_string(),
            side_input_id: side_input_id.to_string(),
            window: window.to_vec(),
            key: key.to_vec(),
        }
    }

    pub(crate) fn multimap_keys_side_input(
        transform_id: &str,
        side_input_id: &str,
        window: &[u8],
    ) -> Self {
        Self::MultimapKeysSideInput {
            transform_id: transform_id.to_string(),
            side_input_id: side_input_id.to_string(),
            window: window.to_vec(),
        }
    }

    pub(crate) fn ordered_list(
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        start: i64,
        end: i64,
    ) -> Self {
        Self::OrderedList {
            transform_id: transform_id.to_string(),
            state_id: state_id.to_string(),
            window: window.to_vec(),
            key: key.to_vec(),
            start,
            end,
        }
    }

    pub(super) fn from_proto(key: StateKey) -> Self {
        use state_key::Type;
        match key.r#type {
            Some(Type::BagUserState(k)) => Self::Bag {
                transform_id: k.transform_id,
                state_id: k.user_state_id,
                window: k.window,
                key: k.key,
            },
            Some(Type::MultimapUserState(k)) => Self::Multimap {
                transform_id: k.transform_id,
                state_id: k.user_state_id,
                window: k.window,
                key: k.key,
                map_key: k.map_key,
            },
            Some(Type::MultimapKeysUserState(k)) => Self::MultimapKeys {
                transform_id: k.transform_id,
                state_id: k.user_state_id,
                window: k.window,
                key: k.key,
            },
            Some(Type::IterableSideInput(k)) => Self::IterableSideInput {
                transform_id: k.transform_id,
                side_input_id: k.side_input_id,
                window: k.window,
            },
            Some(Type::MultimapSideInput(k)) => Self::MultimapSideInput {
                transform_id: k.transform_id,
                side_input_id: k.side_input_id,
                window: k.window,
                key: k.key,
            },
            Some(Type::MultimapKeysSideInput(k)) => Self::MultimapKeysSideInput {
                transform_id: k.transform_id,
                side_input_id: k.side_input_id,
                window: k.window,
            },
            Some(Type::Runner(k)) => Self::Runner { key: k.key },
            Some(Type::OrderedListUserState(k)) => {
                let (start, end) = k
                    .range
                    .map(|r| (r.start, r.end))
                    .unwrap_or((i64::MIN, i64::MAX));
                Self::OrderedList {
                    transform_id: k.transform_id,
                    state_id: k.user_state_id,
                    window: k.window,
                    key: k.key,
                    start,
                    end,
                }
            }
            other => Self::Unsupported(format!("{other:?}")),
        }
    }

    /// For a `Multimap` entry, the `MultimapKeys` key of the map it belongs to.
    pub(super) fn owning_map(&self) -> Option<(Self, Vec<u8>)> {
        match self {
            Self::Multimap {
                transform_id,
                state_id,
                window,
                key,
                map_key,
            } => Some((
                Self::multimap_keys(transform_id, state_id, window, key),
                map_key.clone(),
            )),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Get,
    Append,
    Clear,
}

/// One request the server received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Call {
    pub op: Op,
    pub key: FullKey,
    /// The GET continuation token (empty for a first page and for non-GETs).
    pub token: Vec<u8>,
    /// The APPEND payload (empty otherwise).
    pub data: Vec<u8>,
}

impl Call {
    pub(crate) fn get(key: FullKey) -> Self {
        Self::get_page(key, b"")
    }

    pub(crate) fn get_page(key: FullKey, token: &[u8]) -> Self {
        Self {
            op: Op::Get,
            key,
            token: token.to_vec(),
            data: Vec::new(),
        }
    }

    pub(crate) fn append(key: FullKey, data: &[u8]) -> Self {
        Self {
            op: Op::Append,
            key,
            token: Vec::new(),
            data: data.to_vec(),
        }
    }

    pub(crate) fn clear(key: FullKey) -> Self {
        Self {
            op: Op::Clear,
            key,
            token: Vec::new(),
            data: Vec::new(),
        }
    }
}
