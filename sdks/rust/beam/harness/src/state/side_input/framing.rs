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

//! The pages of a side input cell, and the elements that the pages frame.

use std::sync::Arc;

use beam::internals::{SideInputError, SingletonBytes};
use bytes::{Buf, Bytes, BytesMut};

use super::specs::CellKind;
use crate::state::cache::{
    CacheKey, CacheKeyParts, CacheKeyRef, CachedPart, CachedValue, StateCache,
};
use crate::state::channel::StateChannel;
use crate::state::framing::RunnerFraming;
use crate::state::tables::{StateCellKey, StateCellKeyParts, StateCellRef};

/// The pages of one side input cell, in runner order.
pub(super) struct CachedPageIterator<'a> {
    pub(super) store: &'a StateCache,
    /// The runner cache token of the side input, or empty for a cache of one bundle.
    pub(super) cache_token: Bytes,
    pub(super) channel: &'a StateChannel,
    pub(super) kind: CellKind,
    pub(super) tag: &'a str,
    /// The first page, which the read loads when it starts.
    pub(super) first: Option<Result<Bytes, SideInputError>>,
    /// The owned key of the cell and the token of the next page; `None` after the last page.
    pub(super) rest: Option<(Arc<StateCellKey>, Bytes)>,
}

impl CachedPageIterator<'_> {
    /// The page of `cell` at `page_token` and the token of the next page, from the cache or
    /// from the runner. A page from the runner goes into the cache under the owned key in
    /// `owned`, which this call makes if it is `None`.
    pub(super) fn load(
        &self,
        cell: StateCellRef<'_>,
        owned: &mut Option<Arc<StateCellKey>>,
        page_token: &Bytes,
    ) -> Result<(Bytes, Option<Bytes>), SideInputError> {
        let part = CachedPart::SideInputPage(self.kind, page_token.clone());
        let key = CacheKeyRef {
            token: &self.cache_token,
            cell,
            part: &part,
        };
        // Only pages are stored under a page key, so another value is a miss too.
        if let Some(CachedValue::Page { data, next_token }) =
            self.store.get(&key as &dyn CacheKeyParts)
        {
            return Ok((data, next_token));
        }
        let (transform_id, state_id, window, user_key) = cell;
        let owned = owned.get_or_insert_with(|| {
            Arc::new(StateCellKey::new(transform_id, state_id, window, user_key))
        });
        let state_key = (self.kind.state_key_fn())(owned);
        let (data, next_token) = self
            .channel
            .fetch_page(&state_key, page_token.to_vec())
            .map_err(|reason| SideInputError::Runner {
                tag: self.tag.to_string(),
                reason,
            })?;
        let data = Bytes::from(data);
        let next_token = next_token.map(Bytes::from);
        self.store.insert(
            CacheKey {
                token: self.cache_token.clone(),
                cell: Arc::clone(owned),
                part,
            },
            CachedValue::Page {
                data: data.clone(),
                next_token: next_token.clone(),
            },
        );
        Ok((data, next_token))
    }
}

impl Iterator for CachedPageIterator<'_> {
    type Item = Result<Bytes, SideInputError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(first) = self.first.take() {
            return Some(first);
        }
        let (cell, page_token) = self.rest.take()?;
        let mut owned = Some(Arc::clone(&cell));
        let loaded = self.load(cell.parts(), &mut owned, &page_token);
        Some(loaded.map(|(data, next_token)| {
            self.rest = next_token.map(|token| (cell, token));
            data
        }))
    }
}

/// The elements of a side input cell that fits in one page.
pub(super) struct SinglePageFramingIterator<'a> {
    pub(super) framing: &'a RunnerFraming,
    /// Bytes of the page that are not yet returned.
    pub(super) buffer: Bytes,
    pub(super) tag: &'a str,
}

impl Iterator for SinglePageFramingIterator<'_> {
    type Item = Result<Bytes, SideInputError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buffer.is_empty() {
            return None;
        }
        match self.framing.first_value(&self.buffer) {
            Ok((element, used)) => {
                let item = self.buffer.slice(element);
                self.buffer.advance(used);
                Some(
                    self.framing
                        .unframe_rows(item)
                        .map_err(|reason| SideInputError::Framing {
                            tag: self.tag.to_string(),
                            reason,
                        }),
                )
            }
            Err(reason) => {
                self.buffer = Bytes::new();
                Some(Err(SideInputError::Framing {
                    tag: self.tag.to_string(),
                    reason,
                }))
            }
        }
    }
}

/// Parses one complete side input page as a singleton without boxing an iterator.
pub(super) fn parse_singleton_page(
    page: &Bytes,
    framing: &RunnerFraming,
    tag: &str,
) -> Result<SingletonBytes, SideInputError> {
    if page.is_empty() {
        return Ok(SingletonBytes::Empty);
    }
    let (element, used) = framing
        .first_value(page)
        .map_err(|reason| SideInputError::Framing {
            tag: tag.to_string(),
            reason,
        })?;
    let item = framing
        .unframe_rows(page.slice(element))
        .map_err(|reason| SideInputError::Framing {
            tag: tag.to_string(),
            reason,
        })?;
    if used == page.len() {
        return Ok(SingletonBytes::One(item));
    }
    let rest = page.slice(used..);
    let (second, _) = framing
        .first_value(&rest)
        .map_err(|reason| SideInputError::Framing {
            tag: tag.to_string(),
            reason,
        })?;
    let _ = framing
        .unframe_rows(rest.slice(second))
        .map_err(|reason| SideInputError::Framing {
            tag: tag.to_string(),
            reason,
        })?;
    Ok(SingletonBytes::Multiple)
}

/// The elements of a side input cell. An element can span pages.
pub(super) struct ElementFramingIterator<'a> {
    pub(super) pages: CachedPageIterator<'a>,
    pub(super) framing: &'a RunnerFraming,
    /// Bytes of the current page that are not yet returned.
    pub(super) buffer: Bytes,
    pub(super) tag: &'a str,
}

impl Iterator for ElementFramingIterator<'_> {
    type Item = Result<Bytes, SideInputError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let incomplete = if self.buffer.is_empty() {
                None
            } else {
                match self.framing.first_value(&self.buffer) {
                    Ok((element, used)) => {
                        let item = self.buffer.slice(element);
                        self.buffer.advance(used);
                        return Some(self.framing.unframe_rows(item).map_err(|reason| {
                            SideInputError::Framing {
                                tag: self.tag.to_string(),
                                reason,
                            }
                        }));
                    }
                    Err(reason) => Some(reason),
                }
            };
            match (self.pages.next(), incomplete) {
                (Some(Ok(page)), None) => self.buffer = page,
                (Some(Ok(page)), Some(_)) => self.buffer = join(&self.buffer, &page),
                (Some(Err(e)), _) => return Some(Err(e)),
                (None, None) => return None,
                (None, Some(reason)) => {
                    self.buffer = Bytes::new();
                    return Some(Err(SideInputError::Framing {
                        tag: self.tag.to_string(),
                        reason,
                    }));
                }
            }
        }
    }
}

/// `head` followed by `tail` in one buffer.
fn join(head: &[u8], tail: &[u8]) -> Bytes {
    let mut joined = BytesMut::with_capacity(head.len() + tail.len());
    joined.extend_from_slice(head);
    joined.extend_from_slice(tail);
    joined.freeze()
}
