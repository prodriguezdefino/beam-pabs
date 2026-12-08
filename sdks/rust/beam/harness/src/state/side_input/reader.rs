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

//! The reader of the side inputs of one bundle.

use std::borrow::Cow;
use std::sync::{Arc, OnceLock};

use beam::internals::{SideInputElements, SideInputError, SideInputReader, SingletonBytes};
use beam::values::SideInputWindowing;
use bytes::Bytes;

use super::SIDE_INPUT_CACHE_MAX_BYTES;
use super::framing::{
    CachedPageIterator, ElementFramingIterator, SinglePageFramingIterator, parse_singleton_page,
};
use super::memo::{MemoBudget, MemoSlot};
use super::specs::{CellKind, SideInputMeta, SideInputSpecs};
use crate::state::cache::StateCache;
use crate::state::channel::StateChannel;
use crate::state::framing::RunnerFraming;
use crate::state::tables::{FastHashMap, StateCellKey, StateCellRef};

/// Reads the side inputs of one bundle from the runner, and caches their pages.
pub struct FnApiSideInputReader {
    specs: Arc<SideInputSpecs>,
    channel: Option<StateChannel>,
    /// The runner cache token of each side input, in the order of the specs. Empty if the
    /// runner sent no tokens.
    cache_tokens: Vec<Option<Bytes>>,
    /// Pages of side inputs without a cache token. They live for one bundle.
    bundle_pages: OnceLock<StateCache>,
    /// Pages of side inputs with a cache token. They live across bundles.
    shared_pages: Option<Arc<StateCache>>,
    /// The memo of each side input, in the order of the specs. It lives for one bundle,
    /// as the reader does.
    memos: Box<[MemoSlot]>,
    memo_bytes: MemoBudget,
}

impl FnApiSideInputReader {
    /// A reader for one bundle. Without `channel`, every read returns an error.
    pub fn new(specs: Arc<SideInputSpecs>, channel: Option<StateChannel>) -> Self {
        let memos = specs.metas.iter().map(|_| MemoSlot::default()).collect();
        Self {
            specs,
            channel,
            cache_tokens: Vec::new(),
            bundle_pages: OnceLock::new(),
            shared_pages: None,
            memos,
            memo_bytes: MemoBudget::default(),
        }
    }

    /// Keeps the pages of side inputs with a token in `tokens` in `cache`, for later bundles.
    pub fn with_shared_cache(
        mut self,
        cache: Arc<StateCache>,
        tokens: &FastHashMap<(String, String), Bytes>,
    ) -> Self {
        self.cache_tokens = self
            .specs
            .metas
            .iter()
            .map(|meta| {
                tokens
                    .get(&(meta.transform_id.clone(), meta.side_input_id.clone()))
                    .cloned()
            })
            .collect();
        self.shared_pages = Some(cache);
        self
    }

    /// Builds a [`CachedPageIterator`] ready to load pages of `kind` for side input `index`.
    fn page_iterator<'a>(
        &'a self,
        index: usize,
        tag: &'a str,
        kind: CellKind,
    ) -> Result<CachedPageIterator<'a>, SideInputError> {
        let channel = self
            .channel
            .as_ref()
            .ok_or_else(|| SideInputError::Runner {
                tag: tag.to_string(),
                reason: "ProcessBundleDescriptor has no state_api_service_descriptor".to_string(),
            })?;
        let (store, cache_token) = match (&self.shared_pages, self.cache_tokens.get(index)) {
            (Some(shared), Some(Some(token))) => (shared.as_ref(), token.clone()),
            _ => (
                self.bundle_pages
                    .get_or_init(|| StateCache::new(SIDE_INPUT_CACHE_MAX_BYTES)),
                Bytes::new(),
            ),
        };
        Ok(CachedPageIterator {
            store,
            cache_token,
            channel,
            kind,
            tag,
            first: None,
            rest: None,
        })
    }

    /// Starts a read of one side input cell. The first page comes from the memo, the cache
    /// or the runner at once, so a cell of one cached page needs no owned key. Later pages
    /// come when the iterator reaches them.
    fn read_cell<'a>(
        &'a self,
        index: usize,
        meta: &'a SideInputMeta,
        cell: StateCellRef<'_>,
        kind: CellKind,
        framing: &'a RunnerFraming,
    ) -> Result<SideInputElements<'a>, SideInputError> {
        let tag = meta.side_input_id.as_str();
        let (transform_id, state_id, window, key) = cell;
        let memo = self.memos.get(index);
        if let Some(data) = memo.and_then(|memo| memo.recall(kind, window, key)) {
            return Ok(Box::new(SinglePageFramingIterator {
                framing,
                buffer: data,
                tag,
            }));
        }
        let mut pages = self.page_iterator(index, tag, kind)?;
        let mut owned = None;
        match pages.load(cell, &mut owned, &Bytes::new()) {
            Ok((data, None)) => {
                if let Some(memo) = memo {
                    memo.remember(kind, window, key, &data, &self.memo_bytes);
                }
                Ok(Box::new(SinglePageFramingIterator {
                    framing,
                    buffer: data,
                    tag,
                }))
            }
            Ok((data, Some(token))) => {
                let cell = owned.unwrap_or_else(|| {
                    Arc::new(StateCellKey::new(transform_id, state_id, window, key))
                });
                pages.first = Some(Ok(data));
                pages.rest = Some((cell, token));
                Ok(Box::new(ElementFramingIterator {
                    pages,
                    framing,
                    buffer: Bytes::new(),
                    tag,
                }))
            }
            Err(err) => {
                pages.first = Some(Err(err));
                Ok(Box::new(ElementFramingIterator {
                    pages,
                    framing,
                    buffer: Bytes::new(),
                    tag,
                }))
            }
        }
    }
}

impl SideInputReader for FnApiSideInputReader {
    fn get_iterable<'a>(
        &'a self,
        tag: &str,
        window_bytes: &[u8],
    ) -> Result<SideInputElements<'a>, SideInputError> {
        self.get_iterable_for_transform("", tag, window_bytes)
    }

    fn get_singleton(
        &self,
        tag: &str,
        window_bytes: &[u8],
    ) -> Result<SingletonBytes, SideInputError> {
        self.get_singleton_for_transform("", tag, window_bytes)
    }

    fn get_multimap<'a>(
        &'a self,
        tag: &str,
        window_bytes: &[u8],
        key_bytes: &[u8],
    ) -> Result<SideInputElements<'a>, SideInputError> {
        self.get_multimap_for_transform("", tag, window_bytes, key_bytes)
    }

    fn get_multimap_keys<'a>(
        &'a self,
        tag: &str,
        window_bytes: &[u8],
    ) -> Result<SideInputElements<'a>, SideInputError> {
        self.get_multimap_keys_for_transform("", tag, window_bytes)
    }

    fn window_mapping(&self, tag: &str) -> Result<&SideInputWindowing, SideInputError> {
        self.window_mapping_for_transform("", tag)
    }

    fn window_mapping_for_transform(
        &self,
        transform_id: &str,
        tag: &str,
    ) -> Result<&SideInputWindowing, SideInputError> {
        let (_, meta) = self
            .specs
            .resolve((!transform_id.is_empty()).then_some(transform_id), tag)?;
        meta.windowing
            .as_ref()
            .map_err(|reason| SideInputError::Windowing {
                tag: tag.to_string(),
                reason: reason.clone(),
            })
    }

    fn get_iterable_for_transform<'a>(
        &'a self,
        transform_id: &str,
        tag: &str,
        window_bytes: &[u8],
    ) -> Result<SideInputElements<'a>, SideInputError> {
        let (index, meta) = self
            .specs
            .resolve((!transform_id.is_empty()).then_some(transform_id), tag)?;
        self.read_cell(
            index,
            meta,
            (&meta.transform_id, &meta.side_input_id, window_bytes, &[]),
            CellKind::Iterable,
            &meta.elem_framing,
        )
    }

    fn get_singleton_for_transform(
        &self,
        transform_id: &str,
        tag: &str,
        window_bytes: &[u8],
    ) -> Result<SingletonBytes, SideInputError> {
        let (index, meta) = self
            .specs
            .resolve((!transform_id.is_empty()).then_some(transform_id), tag)?;
        let side_tag = meta.side_input_id.as_str();
        let memo = self.memos.get(index);
        if let Some(page) = memo.and_then(|memo| memo.recall(CellKind::Iterable, window_bytes, &[]))
        {
            return parse_singleton_page(&page, &meta.elem_framing, side_tag);
        }
        let mut pages = self.page_iterator(index, side_tag, CellKind::Iterable)?;
        let cell: StateCellRef<'_> = (&meta.transform_id, &meta.side_input_id, window_bytes, &[]);
        let mut owned = None;
        let (page, next_token) = pages.load(cell, &mut owned, &Bytes::new())?;
        let Some(token) = next_token else {
            if let Some(memo) = memo {
                memo.remember(
                    CellKind::Iterable,
                    window_bytes,
                    &[],
                    &page,
                    &self.memo_bytes,
                );
            }
            return parse_singleton_page(&page, &meta.elem_framing, side_tag);
        };
        let cell = owned.unwrap_or_else(|| {
            Arc::new(StateCellKey::new(
                &meta.transform_id,
                &meta.side_input_id,
                window_bytes,
                &[],
            ))
        });
        pages.first = Some(Ok(page));
        pages.rest = Some((cell, token));
        let mut iter = ElementFramingIterator {
            pages,
            framing: &meta.elem_framing,
            buffer: Bytes::new(),
            tag: side_tag,
        };
        let Some(first) = iter.next().transpose()? else {
            return Ok(SingletonBytes::Empty);
        };
        match iter.next().transpose()? {
            Some(_) => Ok(SingletonBytes::Multiple),
            None => Ok(SingletonBytes::One(first)),
        }
    }

    fn get_multimap_for_transform<'a>(
        &'a self,
        transform_id: &str,
        tag: &str,
        window_bytes: &[u8],
        key_bytes: &[u8],
    ) -> Result<SideInputElements<'a>, SideInputError> {
        let (index, meta) = self
            .specs
            .resolve((!transform_id.is_empty()).then_some(transform_id), tag)?;
        let framed_key = match &meta.key_framing {
            Some(framing) => framing.frame(Cow::Borrowed(key_bytes)).map_err(|reason| {
                SideInputError::Framing {
                    tag: tag.to_string(),
                    reason: format!("Failed to frame the multimap key: {reason}"),
                }
            })?,
            None => Cow::Borrowed(key_bytes),
        };
        self.read_cell(
            index,
            meta,
            (
                &meta.transform_id,
                &meta.side_input_id,
                window_bytes,
                &framed_key,
            ),
            CellKind::Multimap,
            &meta.value_framing,
        )
    }

    fn get_multimap_keys_for_transform<'a>(
        &'a self,
        transform_id: &str,
        tag: &str,
        window_bytes: &[u8],
    ) -> Result<SideInputElements<'a>, SideInputError> {
        let (index, meta) = self
            .specs
            .resolve((!transform_id.is_empty()).then_some(transform_id), tag)?;
        let key_framing = meta
            .key_framing
            .as_ref()
            .ok_or_else(|| SideInputError::Framing {
                tag: tag.to_string(),
                reason: "the side input is not a multimap, so it has no keys".to_string(),
            })?;
        self.read_cell(
            index,
            meta,
            (&meta.transform_id, &meta.side_input_id, window_bytes, &[]),
            CellKind::MultimapKeys,
            key_framing,
        )
    }
}
