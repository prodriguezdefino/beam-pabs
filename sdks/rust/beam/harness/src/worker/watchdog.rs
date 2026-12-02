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

//! Watchdog thread that reports async runtime stalls to stderr.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::thread;
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use tracing::warn;

use crate::bundle_processor::BundleProcessor;
use crate::status::{WorkerMetrics, format_status_info};

/// How often the watchdog checks that the async runtime still runs tasks.
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(30);

/// Starts a thread that writes the status report to stderr when the async runtime has not run
/// a heartbeat task for [`WATCHDOG_INTERVAL`]. Stderr reaches the container log also when the
/// runtime, and with it the logging stream, is stuck. The thread and the heartbeat task end
/// with the processor.
#[doc(hidden)]
pub fn spawn_watchdog(metrics: WorkerMetrics, bundles: Weak<BundleProcessor>) {
    let started = Instant::now();
    let beat = Arc::new(AtomicU64::new(0));
    let task_beat = Arc::clone(&beat);
    let task_bundles = Weak::clone(&bundles);
    tokio::spawn(async move {
        while task_bundles.strong_count() > 0 {
            task_beat.store(started.elapsed().as_secs(), Ordering::Relaxed);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    let runtime = Handle::current();
    let watch = move || {
        // The status report reads the metrics of the runtime that this thread enters.
        let _runtime = runtime.enter();
        loop {
            thread::sleep(WATCHDOG_INTERVAL);
            let Some(processor) = bundles.upgrade() else {
                return;
            };
            let stale = started
                .elapsed()
                .as_secs()
                .saturating_sub(beat.load(Ordering::Relaxed));
            if stale >= WATCHDOG_INTERVAL.as_secs() {
                eprintln!(
                    "The async runtime has not run a task for {stale}s\n{}",
                    format_status_info(started, &metrics, Some(&processor))
                );
            }
        }
    };
    if let Err(e) = thread::Builder::new()
        .name("beam-watchdog".to_string())
        .spawn(watch)
    {
        warn!("Failed to start the runtime watchdog: {e}");
    }
}
