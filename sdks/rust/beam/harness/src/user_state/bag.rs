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

use beam::internals::{StateBag, UserStateError};
use beam_model::fn_execution::{StateKey, state_key};
use bytes::Bytes;

use crate::state::tables::{StateCellKey, StateCellKeyParts, StateCellRef, with_cell};
use crate::user_state::bag_cell::StateCell;
use crate::user_state::bundle::BundleUserState;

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
    ) -> Result<StateBag, UserStateError> {
        let state_key = Self::bag_state_key(transform_id, state_id, window, key);
        let raw_bytes = self
            .inner
            .channel
            .get(state_key)
            .map_err(UserStateError::Runner)?;
        self.inner
            .bag_coder(transform_id, state_id)?
            .framing
            .split_bag(Bytes::from(raw_bytes))
            .map_err(UserStateError::Format)
    }

    pub(super) fn get_state(
        &self,
        transform_id: &str,
        state_id: &str,
        window: &[u8],
        key: &[u8],
    ) -> Result<StateBag, UserStateError> {
        let cell_key = (transform_id, state_id, window, key);
        if let Some(elements) = self.inner.with_bag_cell(cell_key, |cell| cell.read_if_present())? {
            return Ok(elements);
        }
        let fetched = self.fetch_bag(transform_id, state_id, window, key)?;
        let mut guard = self.inner.lock_cells()?;
        let elements = with_cell(
            &mut guard,
            cell_key,
            StateCell::default,
            |cell: &mut StateCell| cell.set_initial_and_read(fetched),
        );
        Ok(elements)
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
