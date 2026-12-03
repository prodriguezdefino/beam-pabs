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

import contextlib
import io
import json
import os
import tempfile
import unittest
import urllib.error
from unittest import mock

from gcp import dataflow_api
from reporting import io as io_report, summary
import rereport

TESTDATA = os.path.join(os.path.dirname(__file__), "testdata")
# A synthetic I/O job: a Python host container (sdk-0-0) and a Rust I/O container (sdk-1-0)
# on 4 workers for 6 minutes, then on 2 workers for 6 minutes.
AUTOSCALING = os.path.join(TESTDATA, "autoscaling_job.json")
# A results.json without the memory stats and the series.
OLD_RESULTS = os.path.join(TESTDATA, "old_results.json")
JOB_IDS = os.path.join(TESTDATA, "job_ids.tsv")
# The load of a Managed Kafka cluster in the first 5 minutes of the job above.
KAFKA = os.path.join(TESTDATA, "kafka_cluster.json")


def load_json(path):
  with open(path) as f:
    return json.load(f)


class RereportTest(unittest.TestCase):
  """Re-reports of a report directory and of a job list."""

  def details(self):
    fixture = load_json(AUTOSCALING)
    return {k: fixture[k] for k in ("job", "metrics", "messages")}, fixture

  def test_rereport_run_keeps_the_api_values_and_the_sdk_names(self):
    old = load_json(OLD_RESULTS)["runs"][0]
    details, fixture = self.details()
    new = rereport.rereport_run(old, details, fixture["monitoring"])
    self.assertEqual(new["metrics"]["processing_s"], 600)
    self.assertGreater(new["metrics"]["used_vcpu_s"], 1)
    self.assertEqual(new["metrics"]["peak_pipeline_memory_mib"], 865.0)
    self.assertIn("sdk-1-0 (rust)", new["memory_stats"])
    self.assertEqual(new["monitoring_missing"], [])
    self.assertEqual(new["platforms"], ["Intel Ice Lake"])
    self.assertEqual(new["rightsized_machine"], "n2-highcpu-4")

  def test_rereport_writes_a_subdirectory(self):
    details, fixture = self.details()
    with tempfile.TemporaryDirectory() as out:
      with open(os.path.join(out, "results.json"), "w") as f:
        json.dump(load_json(OLD_RESULTS), f)
      with mock.patch.object(dataflow_api, "fetch", return_value=details) as fetch, \
          mock.patch.object(summary, "collect_monitoring",
                            return_value=fixture["monitoring"]) as collect, \
          contextlib.redirect_stdout(io.StringIO()):
        rereport.main(["--report-dir", out, "--project", "p"])
      self.assertEqual(fetch.call_args[0], ("p", "us-central1", "2026-11-20_02_00_00-123"))
      self.assertEqual(collect.call_args[0][2:], ("rows", 0, "e2e"))
      results = load_json(os.path.join(out, "rereport", "results.json"))
      with open(os.path.join(out, "rereport", "report.md")) as f:
        text = f.read()
    self.assertEqual(results["flags"], ["Round 1 rust: autoscaled to 4 workers"])
    self.assertEqual(results["runs"][1]["error"], "no job named io-bench-rust-r1-x")
    self.assertEqual(results["medians"]["rust"]["metrics"]["steady_workers"], 2)
    self.assertIn("## Workers over time", text)

  def test_rereport_keeps_a_run_whose_job_cannot_be_read(self):
    with tempfile.TemporaryDirectory() as out:
      with open(os.path.join(out, "results.json"), "w") as f:
        json.dump(load_json(OLD_RESULTS), f)
      with mock.patch.object(dataflow_api, "fetch", side_effect=urllib.error.URLError("gone")), \
          contextlib.redirect_stdout(io.StringIO()):
        rereport.main(["--report-dir", out, "--project", "p"])
      results = load_json(os.path.join(out, "rereport", "results.json"))
    self.assertEqual(results["runs"], load_json(OLD_RESULTS)["runs"])

  def test_read_job_ids(self):
    with open(JOB_IDS) as f:
      jobs = rereport.read_job_ids(f.read())
    self.assertEqual(jobs, [
        {"label": "rust-kafka", "job_id": "2026-11-20_02_00_00-123", "host": "python",
         "io": "rust", "workload": "kafka copy", "kafka_cluster": "bench-kafka"},
        {"label": "java-bq", "job_id": "2026-11-20_02_00_00-456", "host": "", "io": "",
         "workload": "", "kafka_cluster": ""},
    ])
    with self.assertRaises(ValueError):
      rereport.read_job_ids("only-a-label\n")

  def test_rereport_jobs_writes_the_index(self):
    details, fixture = self.details()

    def fetch(project, region, job_id):
      if job_id.endswith("456"):
        raise urllib.error.URLError("not found")
      return details

    with tempfile.TemporaryDirectory() as out:
      with mock.patch.object(dataflow_api, "fetch", side_effect=fetch), \
          mock.patch.object(dataflow_api, "access_token", return_value="tok"), \
          mock.patch.object(summary, "collect_monitoring",
                            return_value=fixture["monitoring"]), \
          mock.patch.object(io_report, "collect",
                            return_value={**fixture["io"], **load_json(KAFKA)}) as collect, \
          contextlib.redirect_stdout(io.StringIO()):
        rereport.main(["--job-ids", JOB_IDS, "--project", "p", "--out-dir", out])
      index = load_json(os.path.join(out, "index.json"))
      with open(os.path.join(out, "index.md")) as f:
        text = f.read()
    self.assertEqual(collect.call_args[0][3]["kafka_cluster"], "bench-kafka")
    first, second = index
    self.assertEqual((first["label"], first["workload"], first["host"], first["io"]),
                     ("rust-kafka", "kafka copy", "python", "rust"))
    self.assertEqual(first["metrics"]["kafka_cluster_cpu_max_pct"], 70.0)
    self.assertEqual(first["series"]["kafka"]["cpu_pct"][2], [2, 70.0])
    self.assertEqual(set(first["memory_stats"]),
                     {"sdk-0-0 (python)", "sdk-1-0 (rust)", "harness"})
    self.assertEqual(first["metrics"]["rate_p50_per_s"], 1000.0)
    self.assertEqual(first["cpu_per_worker"]["io-bench-rust-r1-11201000-x1y2-harness-a1b2"], 0.9)
    self.assertIn("sdk-1-0 (rust)", first["series"]["memory"])
    self.assertEqual(first["rightsized_machine"], "n2-highcpu-4")
    self.assertNotIn("steps", first)
    self.assertIn("not found", second["error"])
    self.assertIn("| rust-kafka | kafka copy | python | rust | DONE | 4w 6m → 2w 6m |", text)
    self.assertIn("| 1,000 | 70 | n2-standard-4 → n2-highcpu-4 |", text)
    self.assertIn("n2-standard-4 → n2-highcpu-4", text)

  def test_rereport_jobs_needs_a_project_and_an_output(self):
    with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
      rereport.main(["--job-ids", JOB_IDS])


if __name__ == "__main__":
  unittest.main()
