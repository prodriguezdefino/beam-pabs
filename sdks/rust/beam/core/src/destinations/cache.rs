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

//! A worker cache of destination metadata, with one shared load and a backoff after a
//! failed load.

use std::hash::Hash;
use std::sync::Arc;
use std::time::Duration;

use moka::Expiry;
use moka::sync::Cache;

use super::errors::{DestinationError, is_destination_error};

/// The size, expiry and backoff settings of a [`MetadataCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetadataCacheConfig {
    max_entries: u64,
    ttl: Duration,
    tti: Duration,
    first_backoff: Duration,
    max_backoff: Duration,
}

impl Default for MetadataCacheConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl MetadataCacheConfig {
    /// 1,024 entries, a time to live of 2 minutes, an idle expiry of 1 hour, and a backoff
    /// of 1 to 30 seconds after a failed load.
    pub const fn new() -> Self {
        Self {
            max_entries: 1_024,
            ttl: Duration::from_secs(2 * 60),
            tti: Duration::from_secs(60 * 60),
            first_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
        }
    }

    /// Sets the largest number of keys.
    pub const fn with_max_entries(mut self, max_entries: u64) -> Self {
        self.max_entries = max_entries;
        self
    }

    /// Sets how long a loaded value stays.
    pub const fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Sets how long a key that nobody reads stays.
    pub const fn with_tti(mut self, tti: Duration) -> Self {
        self.tti = tti;
        self
    }

    /// Sets the first and the largest wait before a failed load runs again.
    pub const fn with_backoff(mut self, first: Duration, max: Duration) -> Self {
        self.first_backoff = first;
        self.max_backoff = max;
        self
    }

    /// The wait after `attempt` failed loads in a row (`attempt` starts at 1).
    fn backoff(self, attempt: u32) -> Duration {
        let factor = 1_u32
            .checked_shl(attempt.saturating_sub(1))
            .unwrap_or(u32::MAX);
        self.first_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }
}

/// A failed load, kept until its backoff ends.
#[derive(Clone)]
struct Failure {
    message: Arc<str>,
    destination: bool,
}

impl Failure {
    fn to_error(&self) -> crate::Error {
        if self.destination {
            crate::Error::from(DestinationError::new(&self.message))
        } else {
            crate::Error::msg(&self.message)
        }
    }
}

#[derive(Clone)]
struct Entry<V> {
    result: Result<V, Failure>,
    expires_after: Duration,
}

/// Expires a value after the time to live, and a failure after its backoff.
struct EntryExpiry;

impl<K, V> Expiry<K, Entry<V>> for EntryExpiry {
    fn expire_after_create(
        &self,
        _key: &K,
        entry: &Entry<V>,
        _created_at: std::time::Instant,
    ) -> Option<Duration> {
        Some(entry.expires_after)
    }
}

/// A bounded worker cache of destination metadata, built on `moka`.
///
/// Concurrent callers of one key share one load. A failed load stays for a backoff that
/// doubles after each failure in a row, so a broken catalog gets one call for each
/// interval, not one for each element.
pub struct MetadataCache<K, V> {
    entries: Cache<K, Entry<V>>,
    failures: Cache<K, u32>,
    config: MetadataCacheConfig,
}

impl<K, V> std::fmt::Debug for MetadataCache<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataCache")
            .field("config", &self.config)
            .finish()
    }
}

impl<K, V> Default for MetadataCache<K, V>
where
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> MetadataCache<K, V>
where
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// Creates a cache with [`MetadataCacheConfig::new`].
    pub fn new() -> Self {
        Self::with_config(MetadataCacheConfig::new())
    }

    /// Creates a cache with `config`.
    pub fn with_config(config: MetadataCacheConfig) -> Self {
        let entries = Cache::builder()
            .max_capacity(config.max_entries)
            .time_to_idle(config.tti)
            .expire_after(EntryExpiry)
            .build();
        // A failure count outlives the backoff of its entry, so the next backoff can grow.
        let failures = Cache::builder()
            .max_capacity(config.max_entries)
            .time_to_live(config.max_backoff.saturating_mul(4))
            .build();
        Self {
            entries,
            failures,
            config,
        }
    }

    /// The metadata of `key`. Concurrent callers of a missing key share one call of `load`.
    pub fn get_or_try_init(
        &self,
        key: &K,
        load: impl FnOnce(&K) -> crate::Result<V>,
    ) -> crate::Result<V> {
        let entry = self.entries.get_with_by_ref(key, || match load(key) {
            Ok(value) => {
                self.failures.invalidate(key);
                Entry {
                    result: Ok(value),
                    expires_after: self.config.ttl,
                }
            }
            Err(err) => {
                let attempt = self.failures.get(key).unwrap_or(0).saturating_add(1);
                self.failures.insert(key.clone(), attempt);
                Entry {
                    result: Err(Failure {
                        message: err.to_string().into(),
                        destination: is_destination_error(&err),
                    }),
                    expires_after: self.config.backoff(attempt),
                }
            }
        });
        entry.result.map_err(|failure| failure.to_error())
    }

    /// Removes the entry of `key`, so the next call loads it again.
    pub fn invalidate(&self, key: &K) {
        self.entries.invalidate(key);
    }
}
