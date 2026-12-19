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

//! The file IO of a table, with the vended credentials of its location.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use beam::runtime::block_on_io;
use foldhash::fast::RandomState;
use iceberg::TableIdent;
use iceberg::io::{FileIO, FileIOBuilder};
use iceberg::table::Table;
use moka::Expiry;
use moka::ops::compute::{CompResult, Op};
use moka::sync::Cache;

use super::Catalog;
use super::rest::{connect, runtime};
use crate::storage::FileSystemStorageFactory;

/// The prop of a vended credential that holds its expiry, in milliseconds since the epoch.
pub const TOKEN_EXPIRES_AT: &str = "gcs.oauth2.token-expires-at";

/// A copy gets new vended credentials when its token expires in less than this.
const REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);

/// Maximum entries retained in the worker-level vended-credential cache.
const MAX_CACHE_ENTRIES: u64 = 256;

/// Upper bound on cached credential TTL to prevent monotonic-clock overflow on far-future expiries.
const MAX_CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

type CacheKey = (Catalog, TableIdent, String);

#[derive(Clone)]
struct CachedIo {
    io: FileIO,
    refresh_after: SystemTime,
    ttl: Duration,
}

struct CredentialExpiry;

impl Expiry<CacheKey, CachedIo> for CredentialExpiry {
    fn expire_after_create(
        &self,
        _key: &CacheKey,
        value: &CachedIo,
        _created_at: Instant,
    ) -> Option<Duration> {
        Some(value.ttl)
    }

    fn expire_after_update(
        &self,
        _key: &CacheKey,
        value: &CachedIo,
        _updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        Some(value.ttl)
    }
}

/// Worker-level cache of vended-credential `FileIO` handles shared across bundle threads.
static CREDENTIALS: LazyLock<Cache<CacheKey, CachedIo, RandomState>> = LazyLock::new(|| {
    Cache::builder()
        .max_capacity(MAX_CACHE_ENTRIES)
        .expire_after(CredentialExpiry)
        .build_with_hasher(RandomState::default())
});

fn is_fresh(refresh_after: Option<SystemTime>, now: SystemTime) -> bool {
    refresh_after.is_none_or(|deadline| now < deadline)
}

/// Parses `TOKEN_EXPIRES_AT` into `(refresh_after, cache_ttl)`.
///
/// Missing expiry stays uncached in the shared worker cache so bundle retries refresh it.
/// Invalid or already-expired timestamps stay uncached and refresh on the next call.
fn parse_expiry(
    config: &HashMap<String, String>,
    fetched_at: SystemTime,
) -> (Option<SystemTime>, Option<Duration>) {
    let Some(raw) = config.get(TOKEN_EXPIRES_AT) else {
        return (None, None);
    };
    let Some(deadline) = raw
        .parse::<u64>()
        .ok()
        .and_then(|millis| refresh_at(fetched_at, millis))
    else {
        return (Some(UNIX_EPOCH), None);
    };
    let ttl = deadline
        .duration_since(fetched_at)
        .ok()
        .filter(|duration| !duration.is_zero())
        .map(|duration| duration.min(MAX_CACHE_TTL));
    (Some(deadline), ttl)
}

/// The file IO of one table for one DoFn copy. With vended credentials, it shares a
/// worker-level cache and asks the catalog for new credentials before the token expires.
#[derive(Clone, Debug)]
pub struct TableFileIo {
    catalog: Catalog,
    ident: TableIdent,
    current: Option<(String, FileIO, Option<SystemTime>)>,
}

impl TableFileIo {
    pub fn new(catalog: Catalog, ident: TableIdent) -> Self {
        Self {
            catalog,
            ident,
            current: None,
        }
    }

    /// The file IO for the files under `location`, with fresh vended credentials when enabled.
    ///
    /// # Errors
    ///
    /// Fails if the catalog does not give credentials.
    pub fn get(&mut self, location: &str) -> beam::Result<FileIO> {
        let now = SystemTime::now();
        if let Some((cached_loc, io, refresh_after)) = &self.current
            && (!self.catalog.vended_credentials
                || (cached_loc == location && is_fresh(*refresh_after, now)))
        {
            return Ok(io.clone());
        }
        if !self.catalog.vended_credentials {
            let io = file_io([]);
            self.current = Some((String::new(), io.clone(), None));
            return Ok(io);
        }
        let key = (
            self.catalog.clone(),
            self.ident.clone(),
            location.to_string(),
        );
        if let Some(cached) = CREDENTIALS
            .get(&key)
            .filter(|entry| now < entry.refresh_after)
        {
            self.current = Some((
                location.to_string(),
                cached.io.clone(),
                Some(cached.refresh_after),
            ));
            return Ok(cached.io);
        }
        let (catalog, ident) = (&self.catalog, &self.ident);
        let mut uncached: Option<(FileIO, Option<SystemTime>)> = None;
        let outcome = CREDENTIALS.entry(key).and_try_compute_with(|existing| {
            if let Some(entry) = existing.as_ref()
                && SystemTime::now() < entry.value().refresh_after
            {
                return Ok::<_, beam::Error>(Op::Nop);
            }
            let config =
                block_on_io(async { connect(catalog).await?.credentials(ident, location).await })??;
            let fetched_at = SystemTime::now();
            let (refresh_after, cache_ttl) = parse_expiry(&config, fetched_at);
            let io = file_io(config);
            match (refresh_after, cache_ttl) {
                (Some(deadline), Some(ttl)) => Ok(Op::Put(CachedIo {
                    io,
                    refresh_after: deadline,
                    ttl,
                })),
                _ => {
                    uncached = Some((io, refresh_after));
                    Ok(if existing.is_some() {
                        Op::Remove
                    } else {
                        Op::Nop
                    })
                }
            }
        })?;
        let (io, refresh_after) = match outcome {
            CompResult::Inserted(entry)
            | CompResult::ReplacedWith(entry)
            | CompResult::Unchanged(entry) => {
                let cached = entry.into_value();
                (cached.io, Some(cached.refresh_after))
            }
            CompResult::Removed(_) | CompResult::StillNone(_) =>
            {
                #[expect(
                    clippy::expect_used,
                    reason = "Op::Remove or Op::Nop on a miss always populates uncached"
                )]
                uncached.expect("uncached credentials populated when skipping shared cache")
            }
        };
        self.current = Some((location.to_string(), io.clone(), refresh_after));
        Ok(io)
    }
}

/// Computes when to refresh a token that expires at `millis` since the Unix epoch. Keeps at
/// least half of the remaining lifetime so short-lived tokens stay cached.
fn refresh_at(now: SystemTime, millis: u64) -> Option<SystemTime> {
    let expires_at = UNIX_EPOCH.checked_add(Duration::from_millis(millis))?;
    let remaining = expires_at.duration_since(now).unwrap_or_default();
    let margin = REFRESH_MARGIN.min(remaining / 2);
    Some(expires_at.checked_sub(margin).unwrap_or(UNIX_EPOCH))
}

/// A file IO on the SDK file systems with the storage `config`.
pub fn file_io(config: impl IntoIterator<Item = (String, String)>) -> FileIO {
    FileIOBuilder::new(Arc::new(FileSystemStorageFactory))
        .with_props(config)
        .build()
}

/// `table` with a file IO that has its props and `config`.
pub(super) fn with_storage_config(
    table: &Table,
    config: HashMap<String, String>,
) -> beam::Result<Table> {
    let props = table
        .file_io()
        .config()
        .props()
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .chain(config);
    let file_io = file_io(props);
    let builder = Table::builder()
        .identifier(table.identifier().clone())
        .file_io(file_io)
        .metadata(table.metadata_ref())
        .runtime(runtime()?);
    let builder = match table.metadata_location() {
        Some(location) => builder.metadata_location(location),
        None => builder,
    };
    Ok(builder.build()?)
}
