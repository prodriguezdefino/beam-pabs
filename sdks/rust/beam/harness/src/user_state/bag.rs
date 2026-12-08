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

//! Reads, prefetches, and writes of the bag and value cells of a bundle.

use beam::internals::{StateBag, StateBytesIter, UserStateError};
use beam_model::fn_execution::{StateKey, state_key};
use bytes::{Bytes, BytesMut};

use crate::state::channel::PendingReply;
use crate::state::tables::{StateCellKey, StateCellKeyParts, StateCellRef, with_cell};
use crate::user_state::bag_cell::StateCell;
use crate::user_state::bundle::BundleUserState;
use crate::user_state::paging::{LazyBagIter, PageElementReader};

impl BundleUserState {
    fn bag_state_key(transform_id: &str, state_id: &str, window: &[u8], key: &[u8]) -> StateKey {
        StateKey {
            r#type: Some(state_key::Type::BagUserState(state_key::BagUserState {
                transform_id: transform_id.to_string(),
                user_state_id: state_id.to_string(),
                window: window.to_vec(),
                key: key.to_vec(),
            })),
        }
    }

    fn fetch_bag(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        prefetched: Option<PendingReply>,
    ) -> Result<StateBag, UserStateError> {
        let state_key = Self::bag_state_key(transform_id, state_id, window, key);
        let raw_bytes = self
            .inner
            .channel
            .get_with_prefetched(&state_key, prefetched)
            .map_err(UserStateError::Runner)?;
        self.inner
            .bag_coder(transform_id, state_id)?
            .framing
            .split_bag(Bytes::from(raw_bytes))
            .map_err(UserStateError::Format)
    }

    pub(super) fn prefetch_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<(), UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        if self
            .inner
            .with_bag_cell(cell_key, |cell| cell.has_initial_or_pending())?
        {
            return Ok(());
        }
        let state_key = Self::bag_state_key(transform_id, state_id, window, key);
        let reply = self
            .inner
            .channel
            .start_get(&state_key, Vec::new())
            .map_err(UserStateError::Runner)?;
        let mut guard = self.inner.lock_cells()?;
        with_cell(
            &mut guard,
            cell_key,
            StateCell::default,
            |cell: &mut StateCell| cell.set_pending(reply),
        );
        Ok(())
    }

    fn take_bag_pending(
        &self,
        key: StateCellRef<'_>,
    ) -> Result<Option<PendingReply>, UserStateError> {
        let mut guard = self.inner.lock_cells()?;
        Ok(guard
            .get_mut(&key as &dyn StateCellKeyParts)
            .and_then(StateCell::take_pending))
    }

    fn take_bag_pending_and_first(
        &self,
        key: StateCellRef<'_>,
    ) -> Result<(Option<PendingReply>, Option<Bytes>), UserStateError> {
        let mut guard = self.inner.lock_cells()?;
        Ok(guard
            .get_mut(&key as &dyn StateCellKeyParts)
            .map_or((None, None), |cell| {
                (cell.take_pending(), cell.first_append())
            }))
    }

    pub(super) fn get_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<StateBag, UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        if let Some(elements) = self
            .inner
            .with_bag_cell(cell_key, |cell| cell.read_if_present())?
        {
            return Ok(elements);
        }
        let prefetched = self.take_bag_pending(cell_key)?;
        let fetched = self.fetch_bag(transform_id, state_id, window, key, prefetched)?;
        let mut guard = self.inner.lock_cells()?;
        let elements = with_cell(
            &mut guard,
            cell_key,
            StateCell::default,
            |cell: &mut StateCell| cell.set_initial_and_read(fetched),
        );
        Ok(elements)
    }

    pub(super) fn iter_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<StateBytesIter, UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        let (prefetched, appends) = match self.inner.with_bag_cell(cell_key, |cell| {
            cell.read_if_present()
                .ok_or_else(|| (cell.take_pending(), cell.snapshot_appends()))
        })? {
            Ok(elements) => return Ok(Box::new(elements.into_bytes_iter().map(Ok))),
            Err(state) => state,
        };
        let state_key = Self::bag_state_key(transform_id, state_id, window, key);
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
                .bag_coder(transform_id, state_id)?
                .framing
                .split_bag(Bytes::from(page1))
                .map_err(UserStateError::Format)?;
            let mut guard = self.inner.lock_cells()?;
            let elements = with_cell(
                &mut guard,
                cell_key,
                StateCell::default,
                |cell: &mut StateCell| cell.set_initial_and_read(fetched),
            );
            return Ok(Box::new(elements.into_bytes_iter().map(Ok)));
        }
        let _ = self.inner.bag_coder(transform_id, state_id)?;
        let reader = PageElementReader::from_first_page(
            self.inner.channel.clone(),
            state_key,
            page1,
            next_token,
        );
        Ok(Box::new(LazyBagIter::new(
            self.clone(),
            StateCellKey::new(transform_id, state_id, window, key),
            reader,
            self.retain_limit(),
            appends,
        )))
    }

    pub(super) fn get_first_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<Option<Bytes>, UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        if let Some(first) = self
            .inner
            .with_bag_cell(cell_key, |cell| cell.read_first_if_present())?
        {
            return Ok(first);
        }
        let (prefetched, first_append) = self.take_bag_pending_and_first(cell_key)?;
        let state_key = Self::bag_state_key(transform_id, state_id, window, key);
        let sent = match prefetched {
            Some(reply) => Ok(reply),
            None => self.inner.channel.start_get(&state_key, Vec::new()),
        };
        let (page1, mut next_token) = self
            .inner
            .channel
            .finish_get(&state_key, true, sent)
            .map_err(UserStateError::Runner)?;
        let framing = &self.inner.bag_coder(transform_id, state_id)?.framing;
        if next_token.is_none() {
            let fetched = framing
                .split_bag(Bytes::from(page1))
                .map_err(UserStateError::Format)?;
            let mut guard = self.inner.lock_cells()?;
            let first = with_cell(
                &mut guard,
                cell_key,
                StateCell::default,
                |cell: &mut StateCell| cell.set_initial_and_read_first(fetched),
            );
            return Ok(first);
        }
        // Multi-page cell: read only as many pages as needed for the first element and do not
        // install a partial prefix into the bundle or shared cache.
        let mut buffer = Bytes::from(page1);
        loop {
            let incomplete = if buffer.is_empty() {
                None
            } else {
                match framing.first_value(&buffer) {
                    Ok((span, _)) => {
                        let first = framing
                            .unframe_rows(buffer.slice(span))
                            .map_err(UserStateError::Format)?;
                        return Ok(Some(first));
                    }
                    Err(reason) => Some(reason),
                }
            };
            let Some(token) = next_token.take() else {
                if let Some(reason) = incomplete {
                    return Err(UserStateError::Format(reason));
                }
                return Ok(first_append);
            };
            let (page, following) = self
                .inner
                .channel
                .fetch_page(&state_key, token)
                .map_err(UserStateError::Runner)?;
            next_token = following;
            if page.is_empty() {
                continue;
            }
            if incomplete.is_some() {
                let mut joined = BytesMut::with_capacity(buffer.len() + page.len());
                joined.extend_from_slice(&buffer);
                joined.extend_from_slice(&page);
                buffer = joined.freeze();
            } else {
                buffer = Bytes::from(page);
            }
        }
    }

    pub(super) fn append_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        element: Vec<u8>,
    ) -> Result<(), UserStateError> {
        self.inner
            .with_bag_cell((transform_id, state_id, window, key), |cell| {
                cell.append(element);
            })
    }

    pub(super) fn set_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
        element: Vec<u8>,
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_cells()?;
        with_cell(
            &mut guard,
            (transform_id, state_id, window, key),
            StateCell::default,
            |cell: &mut StateCell| cell.set(element),
        );
        Ok(())
    }

    pub(super) fn clear_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<(), UserStateError> {
        let mut guard = self.inner.lock_cells()?;
        with_cell(
            &mut guard,
            (transform_id, state_id, window, key),
            StateCell::default,
            StateCell::clear,
        );
        Ok(())
    }
}
