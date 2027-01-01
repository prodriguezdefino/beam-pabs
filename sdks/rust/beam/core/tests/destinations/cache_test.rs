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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use beam_core::destinations::{
    DestinationError, MetadataCache, MetadataCacheConfig, is_destination_error,
};

#[test]
fn concurrent_callers_share_one_metadata_load() {
    let cache = Arc::new(MetadataCache::<String, usize>::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(8));

    let handles: Vec<_> = (0..8)
        .map(|_| {
            let cache = Arc::clone(&cache);
            let calls = Arc::clone(&calls);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                cache
                    .get_or_try_init(&"orders".to_string(), |_| {
                        thread::sleep(Duration::from_millis(15));
                        Ok(calls.fetch_add(1, Ordering::SeqCst) + 1)
                    })
                    .unwrap()
            })
        })
        .collect();

    for handle in handles {
        assert_eq!(handle.join().unwrap(), 1);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_loads_stay_cached_during_backoff_and_retry_after_expiry() {
    let config = MetadataCacheConfig::new()
        .with_backoff(Duration::from_millis(40), Duration::from_millis(200));
    let cache = MetadataCache::<String, String>::with_config(config);
    let calls = AtomicUsize::new(0);

    let err1 = cache
        .get_or_try_init(&"broken".to_string(), |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(beam_core::Error::msg("catalog unavailable"))
        })
        .unwrap_err();
    assert!(err1.to_string().contains("catalog unavailable"));

    // Within backoff, the cached error returns without calling the loader again.
    let err2 = cache
        .get_or_try_init(&"broken".to_string(), |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok("recovered".to_string())
        })
        .unwrap_err();
    assert!(err2.to_string().contains("catalog unavailable"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    thread::sleep(Duration::from_millis(55));
    let val = cache
        .get_or_try_init(&"broken".to_string(), |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok("recovered".to_string())
        })
        .unwrap();
    assert_eq!(val, "recovered");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn a_cached_failure_keeps_its_destination_kind() {
    let cache = MetadataCache::<String, String>::new();
    let load = |_: &String| Err(DestinationError::new("table t does not exist").into());
    let first = cache.get_or_try_init(&"t".to_string(), load).unwrap_err();
    let cached = cache
        .get_or_try_init(&"t".to_string(), |_| Ok("unused".to_string()))
        .unwrap_err();
    assert!(is_destination_error(&first));
    assert!(is_destination_error(&cached));
    assert!(cached.to_string().contains("does not exist"));
}

#[test]
fn the_backoff_doubles_after_each_failure_in_a_row() {
    let config =
        MetadataCacheConfig::new().with_backoff(Duration::from_millis(30), Duration::from_secs(5));
    let cache = MetadataCache::<String, String>::with_config(config);
    let calls = AtomicUsize::new(0);
    let fail = |_: &String| {
        calls.fetch_add(1, Ordering::SeqCst);
        Err(beam_core::Error::msg("down"))
    };
    let key = "k".to_string();
    cache.get_or_try_init(&key, fail).unwrap_err();
    thread::sleep(Duration::from_millis(45));
    cache.get_or_try_init(&key, fail).unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    // The second backoff is 60 ms, so a call after 45 ms still gets the cached failure.
    thread::sleep(Duration::from_millis(45));
    cache.get_or_try_init(&key, fail).unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
