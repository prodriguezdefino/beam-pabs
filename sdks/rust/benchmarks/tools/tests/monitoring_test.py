# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import json
import os
import unittest
import urllib.error
from gcp import monitoring, monitoring_stats

# Recorded replies of a wordcount job on one n2-standard-4 worker (100 shards).
FIXTURE = os.path.join(os.path.dirname(__file__), "testdata", "wordcount_job.json")

def load_fixture():
  with open(FIXTURE) as f:
    return json.load(f)

def series(points, **labels):
  return {"metric": {"labels": labels}, "points": [
    {"interval": {"endTime": t}, "value": {"doubleValue": v}} for t, v in points]}

START = "2026-10-28T00:00:00Z"

def at(minute):
  return f"2026-10-28T{minute // 60:02d}:{minute % 60:02d}:30Z"

def memory(worker, container, mib):
  """A memory series with one point for each minute, from minute 0."""
  one = series([(at(m), v * 2**20) for m, v in enumerate(mib)], container=container)
  return {**one, "resource": {"labels": {"worker_id": worker}}}

def cpu(worker, utilization):
  return series([(at(m), u) for m, u in enumerate(utilization)], instance_name=worker)

def cumulative(values):
  return [series([(at(m), v) for m, v in enumerate(values)], metric_name="rows")]

class TestMonitoring(unittest.TestCase):
  def setUp(self):
    self.recorded = load_fixture()

  def test_machine_vcpus(self):
    self.assertEqual(monitoring_stats.machine_vcpus("n2-standard-4"), 4)
    self.assertEqual(monitoring_stats.machine_vcpus("zones/x/machineTypes/n2-custom-8-32768"), 8)
    self.assertEqual(monitoring_stats.machine_vcpus("e2-medium"), 2)
    self.assertIsNone(monitoring_stats.machine_vcpus("odd"))
    self.assertIsNone(monitoring_stats.machine_vcpus(None))

  def test_used_vcpu_seconds_of_recorded_job(self):
    cpu = self.recorded["cpu"]
    utilization = sum(p["value"]["doubleValue"] for p in cpu[0]["points"])
    used = monitoring_stats.used_vcpu_seconds(cpu, [], 4)
    self.assertAlmostEqual(used, utilization * 4 * 60)
    # Without the machine type, a VM gets the vCPUs of the job: one VM with 4 vCPUs.
    vcpus = monitoring.total_points(self.recorded["vcpus"])
    self.assertAlmostEqual(monitoring_stats.used_vcpu_seconds(cpu, vcpus, None), used)

  def test_used_vcpu_seconds_without_data(self):
    self.assertIsNone(monitoring_stats.used_vcpu_seconds([], [], 4))
    cpu = [series([("2026-10-28T00:31:00Z", 0.5)])]
    self.assertIsNone(monitoring_stats.used_vcpu_seconds(cpu, [], None))

  def test_container_peaks_of_recorded_job(self):
    peaks = monitoring_stats.container_peaks(self.recorded["memory"])
    self.assertEqual(set(peaks), {"sdk-0-0", "harness"})
    self.assertGreater(peaks["sdk-0-0"], 100)

  def test_container_peaks_take_the_largest_worker(self):
    memory = [series([("2026-10-28T00:31:00Z", 2**20)], container="sdk-0-0"),
              series([("2026-10-28T00:31:00Z", 3 * 2**20)], container="sdk-0-0")]
    self.assertEqual(monitoring_stats.container_peaks(memory), {"sdk-0-0": 3.0})

  def test_counter_rate_of_recorded_job(self):
    rate = monitoring.counter_rate(self.recorded["counter"])
    self.assertEqual(rate["counter_total"], 62762451)
    # 10% is first reached at 00:33 (20,021,914) and 90% at 00:36 (60,434,121).
    self.assertAlmostEqual(rate["counter_per_s"], (60434121 - 20021914) / 180)

  def test_counter_rate_needs_the_expected_total(self):
    counter = self.recorded["counter"]
    self.assertEqual(monitoring.counter_rate(counter, 62762451)["counter_total"], 62762451)
    # Monitoring got only the first minutes of the counter: no rate yet.
    partial = [{**counter[0], "points": counter[0]["points"][-2:]}]
    self.assertEqual(monitoring.counter_rate(partial, 62762451), {})
    self.assertFalse(monitoring.complete({"counter": partial}, "2026-10-28T00:33:00Z", 62762451))
    self.assertTrue(monitoring.complete({"counter": counter}, "2026-10-28T00:37:08Z", 62762451))
    # 60,434,121 at 00:36 is above 90% of the total, so the last minute is not needed.
    most = [{**counter[0], "points": counter[0]["points"][1:]}]
    self.assertAlmostEqual(monitoring.counter_rate(most, 62762451)["counter_per_s"],
                           (60434121 - 20021914) / 180)

  def test_summarize_marks_an_incomplete_counter(self):
    counter = self.recorded["counter"]
    raw = {k: self.recorded[k] for k in ("cpu", "memory", "vcpus")}
    raw["counter"] = [{**counter[0], "points": counter[0]["points"][-2:]}]
    summary = monitoring_stats.summarize(raw, "n2-standard-4", 1510, 62762451)
    self.assertEqual(summary["monitoring_missing"], ["counter"])
    self.assertEqual(summary["metrics"]["counter_total"], 62762451)
    self.assertNotIn("counter_per_s", summary["metrics"])

  def test_counter_rate_adds_the_series_of_each_step(self):
    counter = [series([("2026-10-28T00:31:00Z", 10), ("2026-10-28T00:32:00Z", 100)], s="a"),
               series([("2026-10-28T00:32:00Z", 100)], s="b")]
    self.assertEqual(monitoring.counter_rate(counter)["counter_total"], 200)
    self.assertEqual(monitoring.counter_rate([]), {})

  def test_complete(self):
    end = self.recorded["job"]["currentStateTime"]
    self.assertTrue(monitoring.complete({"cpu": self.recorded["cpu"]}, end))
    self.assertFalse(monitoring.complete({"cpu": self.recorded["cpu"], "memory": []}, end))
    self.assertFalse(monitoring.complete({"cpu": self.recorded["cpu"]}, "2026-10-28T01:00:00Z"))

  def test_collect_retries_until_complete_and_then_stops(self):
    job = self.recorded["job"]
    replies = {"cpu": [[], self.recorded["cpu"]], "memory": [[], self.recorded["memory"]],
               "vcpus": [[], self.recorded["vcpus"]]}
    calls, sleeps = [], []

    def fetch(query):
      kinds = {"cpu/utilization": "cpu", "memory/bytes_used": "memory",
               "current_num_vcpus": "vcpus"}
      name = next(v for k, v in kinds.items() if k in query["filter"])
      calls.append(name)
      return replies[name][min(calls.count(name), 2) - 1]

    raw = monitoring.collect(fetch, job["id"], job["createTime"], job["currentStateTime"], None,
                             wait_seconds=600, sleep=sleeps.append)
    self.assertEqual(len(sleeps), 1)
    self.assertEqual(raw["cpu"], self.recorded["cpu"])

  def test_collect_gives_up_after_the_wait(self):
    job = self.recorded["job"]
    sleeps = []

    def fail(query):
      raise urllib.error.URLError("down")

    raw = monitoring.collect(fail, job["id"], job["createTime"], job["currentStateTime"],
                             "line_count", wait_seconds=60, sleep=sleeps.append)
    self.assertEqual(len(sleeps), 2)
    self.assertEqual(raw, {"cpu": [], "memory": [], "vcpus": [], "counter": []})
    self.assertEqual(monitoring_stats.summarize(raw, "n2-standard-4", 1500)["monitoring_missing"],
                     ["cpu", "memory", "vcpus", "counter"])

  def test_summarize_recorded_job(self):
    raw = {k: self.recorded[k] for k in ("cpu", "memory", "vcpus", "counter")}
    summary = monitoring_stats.summarize(raw, "n2-standard-4", 1510)
    values = summary["metrics"]
    self.assertLess(values["used_vcpu_ratio"], 1.2)
    self.assertEqual(values["peak_vcpus"], 4)
    self.assertEqual(values["peak_sdk_memory_mib"], summary["memory"]["sdk-0-0"])
    self.assertAlmostEqual(values["counter_per_used_vcpu_s"], 62762451 / values["used_vcpu_s"])
    self.assertEqual(summary["monitoring_missing"], [])

  def test_queries_filter_by_job(self):
    queries = monitoring.queries("j1", "rows")
    self.assertEqual(set(queries), {"cpu", "memory", "vcpus", "counter"})
    self.assertIn('metadata.user_labels."dataflow_job_id"="j1"', queries["cpu"]["filter"])
    self.assertIn('metric.labels.metric_name="rows"', queries["counter"]["filter"])
    self.assertNotIn("counter", monitoring.queries("j1", None))

  def test_percentile_interpolates(self):
    self.assertEqual(monitoring_stats.percentile([1, 2, 3, 4], 0.5), 2.5)
    self.assertAlmostEqual(monitoring_stats.percentile(range(11), 0.9), 9.0)
    self.assertEqual(monitoring_stats.percentile([7], 0.9), 7)

  def test_a_spike_on_one_worker_changes_only_the_peak(self):
    spike = [100.0] * 20
    spike[5] = 400.0
    raw = [memory(f"job-harness-w{i:03d}", "sdk-0-0", [100.0] * 20) for i in range(3)]
    raw.append(memory("job-harness-abcd", "sdk-0-0", spike))
    tracks = monitoring_stats.memory_tracks(raw, monitoring.parse_time(START))
    stats = monitoring_stats.spread(tracks["sdk-0-0"])
    self.assertEqual((stats["typical"], stats["sustained"]), (100.0, 100.0))
    self.assertEqual((stats["peak"], stats["peak_worker"], stats["peak_minute"]),
                     (400.0, "abcd", 5))
    self.assertEqual(stats["spike_minutes"], 1)

  def test_sustained_high_memory_on_all_workers(self):
    raw = [memory(f"job-harness-w{i:03d}", "sdk-0-0", [300.0] * 20) for i in range(4)]
    stats = monitoring_stats.spread(monitoring_stats.memory_tracks(raw, monitoring.parse_time(START))["sdk-0-0"])
    self.assertEqual((stats["typical"], stats["sustained"], stats["peak"]), (300.0, 300.0, 300.0))
    self.assertEqual(stats["spike_minutes"], 0)
    self.assertIsNone(monitoring_stats.spread({}))

  def test_pipeline_peak_is_below_the_sum_of_the_container_peaks(self):
    host = [100.0] * 10
    host[2] = 500.0
    io = [200.0] * 10
    io[7] = 600.0
    raw = [memory("w-1", "sdk-0-0", host), memory("w-1", "sdk-1-0", io),
           memory("w-1", "harness", [900.0] * 10)]
    summary = monitoring_stats.summarize({"memory": raw}, "n2-standard-4", None, start=START)
    peaks = summary["memory"]
    self.assertEqual(peaks["sdk-0-0"] + peaks["sdk-1-0"], 1100.0)
    self.assertEqual(summary["metrics"]["peak_pipeline_memory_mib"], 700.0)
    self.assertEqual(summary["metrics"]["typical_pipeline_memory_mib"], 300.0)
    # The pipeline is at 700 MiB at minutes 2 and 7: the earliest minute counts.
    self.assertEqual(summary["pipeline_memory"]["peak_minute"], 2)
    self.assertEqual(summary["metrics"]["peak_sdk_memory_mib"], 600.0)
    self.assertEqual(summary["memory_stats"]["sdk-1-0"]["peak_minute"], 7)
    self.assertEqual(summary["series"]["memory"]["sdk-0-0"]["w-1"][2], [2, 500.0])

  def test_pipeline_track_keeps_the_last_value_of_a_container(self):
    tracks = {"sdk-0-0": {"w": [(0, 10.0), (1, 10.0), (2, 10.0)]},
              "sdk-1-0": {"w": [(1, 5.0)]}, "harness": {"w": [(0, 99.0)]}}
    self.assertEqual(monitoring_stats.pipeline_track(tracks), {"w": [(0, 10.0), (1, 15.0), (2, 15.0)]})

  def test_workers_over_time_of_an_autoscaled_job(self):
    vcpus = [series([(at(m), 0 if m == 0 else 16 if m <= 6 else 8) for m in range(41)])]
    summary = monitoring_stats.summarize({"vcpus": vcpus}, "n2-standard-4", None, start=START)
    self.assertEqual(summary["workers"]["summary"], "4w 6m → 2w 34m")
    self.assertEqual(summary["metrics"]["steady_workers"], 2)
    self.assertEqual(summary["series"]["workers"][0], [1, 4.0])

  def test_workers_without_the_machine_type_count_the_vms(self):
    raw = [cpu("vm-a", [0.5] * 5), cpu("vm-b", [0.5] * 3)]
    counts = monitoring_stats.worker_counts([], raw, None, monitoring.parse_time(START))
    self.assertEqual(monitoring_stats.runs_text(monitoring_stats.worker_runs(counts)), "2w 3m → 1w 2m")

  def test_cpu_imbalance_of_the_workers(self):
    raw = {"cpu": [cpu("job-harness-aaaa", [0.8, 0.8]), cpu("job-harness-bbbb", [0.2, 0.6])]}
    summary = monitoring_stats.summarize(raw, "n2-standard-4", None, start=START)
    self.assertEqual(summary["cpu_per_worker"], {"job-harness-aaaa": 0.8, "job-harness-bbbb": 0.4})
    self.assertAlmostEqual(summary["metrics"]["cpu_imbalance"], 2.0)
    self.assertEqual(summary["series"]["cpu"]["job-harness-bbbb"], [[0, 0.2], [1, 0.6]])

  def test_rate_percentiles_leave_out_the_idle_ends(self):
    counter = cumulative([0, 0, 600, 1200, 1200, 2400, 2400, 2400])
    rates = monitoring_stats.rate_track(counter, monitoring.parse_time(START))
    self.assertEqual(rates, [(2, 10.0), (3, 10.0), (4, 0.0), (5, 20.0)])
    values = monitoring_stats.summarize({"counter": counter}, None, None, start=START)["metrics"]
    self.assertEqual(values["rate_p50_per_s"], 10.0)
    self.assertAlmostEqual(values["rate_p10_per_s"], 3.0)
    self.assertAlmostEqual(values["rate_p90_per_s"], 17.0)

  def test_summarize_recorded_job_series_start_at_the_first_point(self):
    raw = {k: self.recorded[k] for k in ("cpu", "memory", "vcpus", "counter")}
    summary = monitoring_stats.summarize(raw, "n2-standard-4", 1510)
    self.assertEqual(summary["workers"]["steady"], 1)
    self.assertEqual(summary["metrics"]["cpu_imbalance"], 1.0)
    self.assertLessEqual(summary["metrics"]["typical_pipeline_memory_mib"],
                         summary["metrics"]["peak_sdk_memory_mib"])
    self.assertIn("rate_p50_per_s", summary["metrics"])
    self.assertEqual(set(summary["series"]), {"memory", "cpu", "workers", "rate"})
    self.assertLessEqual(set(summary["metrics"]), set(monitoring_stats.METRIC_KEYS))

  def test_summarize_without_data(self):
    summary = monitoring_stats.summarize({}, None, None)
    self.assertEqual(summary["pipeline_memory"], {})
    self.assertEqual(summary["workers"]["summary"], "")
    self.assertEqual(summary["series"], {"memory": {}, "cpu": {}, "workers": [], "rate": []})

if __name__ == "__main__":
  unittest.main()
