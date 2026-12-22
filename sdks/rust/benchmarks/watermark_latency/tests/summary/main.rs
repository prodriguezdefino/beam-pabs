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

//! Tests for the percentile calculation of `WatermarkLatency`.

use std::str::FromStr;

use watermark_latency::{LatencySummary, compute_summary};

#[test]
fn compute_summary_calculates_sorted_percentiles() {
    let samples: Vec<i64> = (1..=100).rev().collect();
    let summary = compute_summary("Smoke", "GBK0-GBK1", samples).expect("non-empty summary");
    assert_eq!(summary.config_name, "Smoke");
    assert_eq!(summary.stage, "GBK0-GBK1");
    assert_eq!(summary.count, 100);
    assert_eq!(summary.p50_ms, 51);
    assert_eq!(summary.p75_ms, 76);
    assert_eq!(summary.p95_ms, 96);
    assert_eq!(summary.p99_ms, 100);

    let formatted = summary.to_string();
    let parsed = LatencySummary::from_str(&formatted).expect("round-trip summary line");
    assert_eq!(parsed, summary);
    assert!(compute_summary("Smoke", "GBK0-GBK1", Vec::new()).is_none());
}
