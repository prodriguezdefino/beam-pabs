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

//! Reads and writes of the map, set and multimap cells of a bundle.

use std::borrow::Cow;

use beam::internals::{StateBytesIter, UserStateError};
use beam_model::fn_execution::{StateKey, state_key};
use bytes::Bytes;

use crate::state::channel::PendingReply;
use crate::state::tables::{StateCellKey, StateCellKeyParts, StateCellRef, with_cell};
use crate::user_state::bundle::BundleUserState;
use crate::user_state::map_cell::MapCell;
use crate::user_state::paging::{LazyMapEntryIter, LazyMapKeysIter, PageElementReader};

impl BundleUserState {
    fn map_entry_state_key(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        map_key: &[u8],
    ) -> Result<StateKey, UserStateError> {
        let coders = self.inner.map_coders(transform_id, state_id)?;
        let framed_map_key = coders
            .key
            .framing
            .frame(Cow::Borrowed(map_key))
            .map_err(UserStateError::Format)?
            .into_owned();
        Ok(StateKey {
            r#type: Some(state_key::Type::MultimapUserState(
                state_key::MultimapUserState {
                    transform_id: transform_id.to_string(),
                    user_state_id: state_id.to_string(),
                    window: window.to_vec(),
                    key: key.to_vec(),
                    map_key: framed_map_key,
                },
            )),
        })
    }

    fn map_keys_state_key(
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> StateKey {
        StateKey {
            r#type: Some(state_key::Type::MultimapKeysUserState(
                state_key::MultimapKeysUserState {
                    transform_id: transform_id.to_string(),
                    user_state_id: state_id.to_string(),
                    window: window.to_vec(),
                    key: key.to_vec(),
                },
            )),
        }
    }

    pub(super) fn prefetch_map_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        map_key: &[u8],
    ) -> Result<(), UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        if !self
            .inner
            .with_map_cell(cell_key, |cell| cell.needs_entry_prefetch(map_key))?
        {
            return Ok(());
        }
        let state_key = self.map_entry_state_key(transform_id, state_id, window, key, map_key)?;
        let reply = self
            .inner
            .channel
            .start_get(&state_key, Vec::new())
            .map_err(UserStateError::Runner)?;
        let mut guard = self.inner.lock_map_cells()?;
        with_cell(
            &mut guard,
            cell_key,
            MapCell::default,
            |cell: &mut MapCell| cell.set_pending_entry(map_key.to_vec(), reply),
        );
        Ok(())
    }

    fn take_map_pending_entry(
        &self,
        key: StateCellRef<'_>,
        map_key: &[u8],
    ) -> Result<Option<PendingReply>, UserStateError> {
        let mut guard = self.inner.lock_map_cells()?;
        Ok(guard
            .get_mut(&key as &dyn StateCellKeyParts)
            .and_then(|cell| cell.take_pending_entry(map_key)))
    }

    fn take_map_pending_keys(
        &self,
        key: StateCellRef<'_>,
    ) -> Result<Option<PendingReply>, UserStateError> {
        let mut guard = self.inner.lock_map_cells()?;
        Ok(guard
            .get_mut(&key as &dyn StateCellKeyParts)
            .and_then(MapCell::take_pending_keys))
    }

    pub(super) fn get_map_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        map_key: &[u8],
    ) -> Result<Vec<Vec<u8>>, UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        if let Some(elements) = self
            .inner
            .with_map_cell(cell_key, |cell| cell.get_if_present(map_key))?
        {
            return Ok(elements);
        }
        let prefetched = self.take_map_pending_entry(cell_key, map_key)?;
        let state_key = self.map_entry_state_key(transform_id, state_id, window, key, map_key)?;
        let raw_bytes = self
            .inner
            .channel
            .get_with_prefetched(&state_key, prefetched)
            .map_err(UserStateError::Runner)?;
        let fetched = self
            .inner
            .map_coders(transform_id, state_id)?
            .value
            .framing
            .split(&raw_bytes)
            .map_err(UserStateError::Format)?;
        let mut guard = self.inner.lock_map_cells()?;
        let elements = with_cell(
            &mut guard,
            cell_key,
            MapCell::default,
            |cell: &mut MapCell| cell.install_fetched_entry(map_key, fetched),
        );
        Ok(elements)
    }

    pub(super) fn iter_map_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        map_key: &[u8],
    ) -> Result<StateBytesIter, UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        let (prefetched, appends) = match self.inner.with_map_cell(cell_key, |cell| {
            cell.get_if_present(map_key).ok_or_else(|| {
                (
                    cell.take_pending_entry(map_key),
                    cell.pending_append_values(map_key),
                )
            })
        })? {
            Ok(elements) => {
                return Ok(Box::new(elements.into_iter().map(|v| Ok(Bytes::from(v)))));
            }
            Err(state) => state,
        };
        let state_key = self.map_entry_state_key(transform_id, state_id, window, key, map_key)?;
        let sent = match prefetched {
            Some(reply) => Ok(reply),
            None => self.inner.channel.start_get(&state_key, Vec::new()),
        };
        let (page1, next_token) = self
            .inner
            .channel
            .finish_get(&state_key, true, sent)
            .map_err(UserStateError::Runner)?;
        if next_token.is_none() {
            let fetched = self
                .inner
                .map_coders(transform_id, state_id)?
                .value
                .framing
                .split(&page1)
                .map_err(UserStateError::Format)?;
            let mut guard = self.inner.lock_map_cells()?;
            let elements = with_cell(
                &mut guard,
                cell_key,
                MapCell::default,
                |cell: &mut MapCell| cell.install_fetched_entry(map_key, fetched),
            );
            return Ok(Box::new(elements.into_iter().map(|v| Ok(Bytes::from(v)))));
        }
        let reader = PageElementReader::from_first_page(
            self.inner.channel.clone(),
            state_key,
            page1,
            next_token,
        );
        Ok(Box::new(LazyMapEntryIter::new(
            self.clone(),
            StateCellKey::new(transform_id, state_id, window, key),
            map_key.to_vec(),
            reader,
            self.retain_limit(),
            appends,
        )))
    }

    pub(super) fn put_map_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        map_key: Vec<u8>,
        element: Vec<u8>,
    ) -> Result<(), UserStateError> {
        self.inner
            .with_map_cell((transform_id, state_id, window, key), |cell| {
                cell.insert(map_key, element);
            })
    }

    pub(super) fn append_map_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        map_key: Vec<u8>,
        element: Vec<u8>,
    ) -> Result<(), UserStateError> {
        self.inner
            .with_map_cell((transform_id, state_id, window, key), |cell| {
                cell.append(map_key, element);
            })
    }

    pub(super) fn remove_map_key(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        map_key: &[u8],
    ) -> Result<(), UserStateError> {
        self.inner
            .with_map_cell((transform_id, state_id, window, key), |cell| {
                cell.remove(map_key);
            })
    }

    pub(super) fn clear_map_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_map_cells()?;
        with_cell(
            &mut guard,
            (transform_id, state_id, window, key),
            MapCell::default,
            MapCell::clear,
        );
        Ok(())
    }

    pub(super) fn prefetch_map_keys(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<(), UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        if !self
            .inner
            .with_map_cell(cell_key, |cell| cell.needs_keys_prefetch())?
        {
            return Ok(());
        }
        let state_key = Self::map_keys_state_key(transform_id, state_id, window, key);
        let reply = self
            .inner
            .channel
            .start_get(&state_key, Vec::new())
            .map_err(UserStateError::Runner)?;
        let mut guard = self.inner.lock_map_cells()?;
        with_cell(
            &mut guard,
            cell_key,
            MapCell::default,
            |cell: &mut MapCell| cell.set_pending_keys(reply),
        );
        Ok(())
    }

    pub(super) fn get_map_keys(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<Vec<Vec<u8>>, UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        if let Some(keys) = self
            .inner
            .with_map_cell(cell_key, |cell| cell.keys_if_present())?
        {
            return Ok(keys);
        }
        let prefetched = self.take_map_pending_keys(cell_key)?;
        let state_key = Self::map_keys_state_key(transform_id, state_id, window, key);
        let raw_bytes = self
            .inner
            .channel
            .get_with_prefetched(&state_key, prefetched)
            .map_err(UserStateError::Runner)?;
        let fetched = self
            .inner
            .map_coders(transform_id, state_id)?
            .key
            .framing
            .split(&raw_bytes)
            .map_err(UserStateError::Format)?;
        let mut guard = self.inner.lock_map_cells()?;
        let keys = with_cell(
            &mut guard,
            cell_key,
            MapCell::default,
            |cell: &mut MapCell| cell.install_fetched_keys(fetched),
        );
        Ok(keys)
    }

    pub(super) fn iter_map_keys(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<StateBytesIter, UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        let (prefetched, (cleared_keys, written_keys)) =
            match self.inner.with_map_cell(cell_key, |cell| {
                cell.keys_if_present()
                    .ok_or_else(|| (cell.take_pending_keys(), cell.cleared_and_written_keys()))
            })? {
                Ok(keys) => {
                    return Ok(Box::new(keys.into_iter().map(|k| Ok(Bytes::from(k)))));
                }
                Err(state) => state,
            };
        let state_key = Self::map_keys_state_key(transform_id, state_id, window, key);
        let sent = match prefetched {
            Some(reply) => Ok(reply),
            None => self.inner.channel.start_get(&state_key, Vec::new()),
        };
        let (page1, next_token) = self
            .inner
            .channel
            .finish_get(&state_key, true, sent)
            .map_err(UserStateError::Runner)?;
        if next_token.is_none() {
            let fetched = self
                .inner
                .map_coders(transform_id, state_id)?
                .key
                .framing
                .split(&page1)
                .map_err(UserStateError::Format)?;
            let mut guard = self.inner.lock_map_cells()?;
            let keys = with_cell(
                &mut guard,
                cell_key,
                MapCell::default,
                |cell: &mut MapCell| cell.install_fetched_keys(fetched),
            );
            return Ok(Box::new(keys.into_iter().map(|k| Ok(Bytes::from(k)))));
        }
        let _ = self.inner.map_coders(transform_id, state_id)?;
        let reader = PageElementReader::from_first_page(
            self.inner.channel.clone(),
            state_key,
            page1,
            next_token,
        );
        Ok(Box::new(LazyMapKeysIter::new(
            self.clone(),
            StateCellKey::new(transform_id, state_id, window, key),
            reader,
            self.retain_limit(),
            cleared_keys,
            written_keys,
        )))
    }
}
