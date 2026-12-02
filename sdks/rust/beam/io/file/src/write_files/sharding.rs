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

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use beam::coders::{BeamIterable, DefaultCoder};
use beam::destinations::{ResolveCache, RouteKeyFn, RoutingMode, Sharding};
use beam::internals::{PerWindow, element_header};
use beam::transforms::{DoFn, ProcessContext};

use super::bundles::ResolvedDestination;
use super::writer::{OpenFile, WriterConfig};

const MAX_SHARD_COUNTERS: usize = 4_096;

/// Spreads elements round-robin over the fixed shards: the key function of the `WithKeys`
/// step. Public only for tests.
#[doc(hidden)]
pub struct RoundRobinShards {
    num_shards: u32,
    next: AtomicU32,
}

impl RoundRobinShards {
    /// Spreads over `num_shards` shards. Clamps `num_shards` to `1..=i32::MAX`.
    pub fn new(num_shards: u32) -> Self {
        let num_shards = num_shards.clamp(1, i32::MAX.unsigned_abs());
        // Start at a random shard so small bundles on many workers do not all hit shard 0.
        let start = random_u32() % num_shards;
        Self {
            num_shards,
            next: AtomicU32::new(start),
        }
    }

    /// The shard of the next element.
    #[expect(clippy::expect_used, reason = "num_shards is clamped to 1..=i32::MAX")]
    #[expect(
        clippy::missing_panics_doc,
        reason = "infallible: num_shards is at most i32::MAX"
    )]
    pub fn next_shard(&self) -> i32 {
        let shard = self.next.fetch_add(1, Ordering::Relaxed) % self.num_shards;
        i32::try_from(shard).expect("num_shards is at most i32::MAX")
    }
}

fn random_u32() -> u32 {
    (RandomState::new().build_hasher().finish() >> 32) as u32
}

/// Keys each element by its route key and a shard. Each route key has its own round-robin
/// counter, so interleaved keys spread evenly over the shards.
pub(super) struct AssignRoutedShardFn<T, M> {
    route: Option<RouteKeyFn<T>>,
    sharding: Sharding,
    counters: HashMap<Vec<u8>, u32, foldhash::fast::RandomState>,
    key: Vec<u8>,
    _mode: PhantomData<fn(M)>,
}

impl<T, M> AssignRoutedShardFn<T, M> {
    /// Spreads each key over `num_shards` shards. `route` gives the key of a `Direct`
    /// element.
    pub(super) fn new(num_shards: u32, route: Option<RouteKeyFn<T>>) -> Self {
        Self {
            route,
            sharding: Sharding::new(num_shards.clamp(1, i32::MAX.unsigned_abs())),
            counters: HashMap::default(),
            key: Vec::new(),
            _mode: PhantomData,
        }
    }
}

impl<T, M> Clone for AssignRoutedShardFn<T, M> {
    fn clone(&self) -> Self {
        Self::new(self.sharding.shards(), self.route.clone())
    }
}

impl<T: DefaultCoder, M: RoutingMode> DoFn for AssignRoutedShardFn<T, M> {
    type In = PerWindow<M::Input<T>>;
    type Out = ((Vec<u8>, i32), T);

    #[expect(
        clippy::expect_used,
        reason = "the shard count is clamped to 1..=i32::MAX"
    )]
    fn process_element(
        &mut self,
        PerWindow(input): Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let (element, routed) = M::split(
            input,
            self.route.as_ref(),
            element_header(out),
            &mut self.key,
        );
        routed?;
        let shard = match self.counters.get_mut(self.key.as_slice()) {
            Some(next) => self.sharding.shard(next),
            None => {
                if self.counters.len() >= MAX_SHARD_COUNTERS {
                    self.counters.clear();
                }
                let mut next = random_u32();
                let shard = self.sharding.shard(&mut next);
                self.counters.insert(self.key.clone(), next);
                shard
            }
        };
        let shard = i32::try_from(shard).expect("the shard count is at most i32::MAX");
        // The output owns its key, so the key buffer moves into it.
        out.emit(((std::mem::take(&mut self.key), shard), element))
    }
}

/// Writes each fixed shard of each window to its own temporary file(s).
pub(super) struct WriteShardsFn<T> {
    pub(super) writer: Arc<WriterConfig<T>>,
    pub(super) prefix: String,
}

impl<T> Clone for WriteShardsFn<T> {
    fn clone(&self) -> Self {
        Self {
            writer: Arc::clone(&self.writer),
            prefix: self.prefix.clone(),
        }
    }
}

impl<T: DefaultCoder> DoFn for WriteShardsFn<T> {
    type In = (i32, BeamIterable<T>);
    type Out = (String, Vec<Vec<u8>>);

    fn process_element(
        &mut self,
        (shard, elements): (i32, BeamIterable<T>),
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let written = write_shard_elements(&self.writer, &self.writer.temp_dir, shard, elements)?;
        if !written.is_empty() {
            out.emit((self.prefix.clone(), written))?;
        }
        Ok(())
    }
}

/// Writes each `(key bytes, shard)` group to temporary files in the directory of its
/// destination, and keys the files by the output prefix.
pub(super) struct WriteRoutedShardsFn<T> {
    writer: Arc<WriterConfig<T>>,
    names: ResolveCache<ResolvedDestination>,
}

impl<T> WriteRoutedShardsFn<T> {
    pub(super) fn new(
        writer: Arc<WriterConfig<T>>,
        names: ResolveCache<ResolvedDestination>,
    ) -> Self {
        Self { writer, names }
    }
}

impl<T> Clone for WriteRoutedShardsFn<T> {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(&self.writer), self.names.clone())
    }
}

impl<T: DefaultCoder> DoFn for WriteRoutedShardsFn<T> {
    type In = ((Vec<u8>, i32), BeamIterable<T>);
    type Out = (String, Vec<Vec<u8>>);

    fn start_bundle(&mut self) -> beam::Result {
        self.names.start_bundle();
        Ok(())
    }

    fn process_element(
        &mut self,
        ((key_bytes, shard), elements): Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let dest = self.names.get(&key_bytes)?.name;
        let written = write_shard_elements(&self.writer, &dest.temp_dir, shard, elements)?;
        if !written.is_empty() {
            out.emit((dest.prefix.clone(), written))?;
        }
        Ok(())
    }
}

fn write_shard_elements<T: DefaultCoder>(
    writer: &WriterConfig<T>,
    temp_dir: &str,
    shard: i32,
    elements: BeamIterable<T>,
) -> beam::Result<Vec<Vec<u8>>> {
    let mut sequence: u32 = 0;
    let mut file: Option<OpenFile<T>> = None;
    let mut written = Vec::new();
    let shard_idx = u32::try_from(shard).ok();
    for element in elements.try_into_iter() {
        let element = element
            .map_err(|e| beam::Error::from(e).context(format!("Failed to read shard {shard}")))?;
        let current = match file.as_mut() {
            Some(current) => current,
            None => file.insert(writer.open_in(temp_dir, shard_idx, sequence)?),
        };
        current.write(&element)?;
        if writer.is_full(current) {
            if let Some(full) = file.take() {
                written.push(full.finish()?);
            }
            sequence += 1;
        }
    }
    if let Some(last) = file {
        written.push(last.finish()?);
    }
    Ok(written)
}
