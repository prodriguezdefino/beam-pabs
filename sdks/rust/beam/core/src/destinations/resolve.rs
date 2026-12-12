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

//! The names of the route keys that one `DoFn` copy has seen.

use std::sync::Arc;

use crate::internals::FastHashMap;

use super::routing::ResolveBytesFn;

/// The largest number of names that one cache keeps. A full cache starts again empty.
const MAX_RESOLVED_KEYS: usize = 4_096;

struct Entry<N> {
    name: Arc<N>,
    seen_bundle: u64,
}

/// A destination name and whether the current bundle sees it for the first time.
pub struct Resolved<N> {
    /// The name that `resolve` gave for the key.
    pub name: Arc<N>,
    /// True at the first use of the name in the bundle, when the sink reports lineage.
    pub first_in_bundle: bool,
}

/// Calls `resolve` one time for each key, and keeps the name for the life of the `DoFn`
/// copy. A clone starts empty.
pub struct ResolveCache<N> {
    resolve: ResolveBytesFn<N>,
    entries: FastHashMap<Vec<u8>, Entry<N>>,
    bundle: u64,
}

impl<N> Clone for ResolveCache<N> {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(&self.resolve))
    }
}

impl<N> ResolveCache<N> {
    /// Creates an empty cache over `resolve`.
    pub fn new(resolve: ResolveBytesFn<N>) -> Self {
        Self {
            resolve,
            entries: FastHashMap::default(),
            bundle: 0,
        }
    }

    /// Starts a bundle, so each name reports `first_in_bundle` again.
    pub fn start_bundle(&mut self) {
        self.bundle = self.bundle.wrapping_add(1);
    }

    /// The name of `key`. Calls `resolve` only for a key that the cache does not hold.
    pub fn get(&mut self, key: &[u8]) -> crate::Result<Resolved<N>> {
        let bundle = self.bundle;
        if let Some(entry) = self.entries.get_mut(key) {
            let first_in_bundle = entry.seen_bundle != bundle;
            entry.seen_bundle = bundle;
            return Ok(Resolved {
                name: Arc::clone(&entry.name),
                first_in_bundle,
            });
        }
        let name = Arc::new((self.resolve)(key)?);
        if self.entries.len() >= MAX_RESOLVED_KEYS {
            self.entries.clear();
        }
        self.entries.insert(
            key.to_vec(),
            Entry {
                name: Arc::clone(&name),
                seen_bundle: bundle,
            },
        );
        Ok(Resolved {
            name,
            first_in_bundle: true,
        })
    }
}
