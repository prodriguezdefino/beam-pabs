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

import dataflow_job
from gcp import runner
from reporting import summary
from reporting import memory as memory_report

# A synthetic I/O job: a Python host container (sdk-0-0) and a Rust I/O container (sdk-1-0)
# on 4 workers for 6 minutes, then on 2 workers for 6 minutes.
AUTOSCALING = os.path.join(os.path.dirname(__file__), "testdata", "autoscaling_job.json")
IO_CFG = {"pipeline": "python", "namespace": "e2e", "rows": "rows"}


def autoscaling_run(round_number=1, variant="rust"):
  with open(AUTOSCALING) as f:
    details = json.load(f)
  return {"round": round_number, "variant": variant,
          **summary.summarize(details, "", "rows", IO_CFG)}


class TestMemoryReport(unittest.TestCase):
  def setUp(self):
    self.text = "\n".join(memory_report.sections([autoscaling_run()], [autoscaling_run()]))

  def test_memory_of_each_container(self):
    # Worker e5f6 runs 6 minutes with one spike minute: the spike sets only the peak.
    self.assertIn("| sdk-0-0 (python) | 305 / 310 / 700 (e5f6 @ 3m) / 1 |", self.text)
    self.assertIn("| sdk-1-0 (rust) | 175 / 205 / 450 (a1b2 @ 10m) / 1 |", self.text)
    self.assertIn("| harness | 800 / 800 / 800 (a1b2 @ 1m) / 0 |", self.text)
    self.assertIn(memory_report.MEMORY_NOTE, self.text)

  def test_pipeline_memory_workers_and_cpu(self):
    self.assertIn("| 1 | rust | 480 | 512 | 865 (e5f6 @ 3m) | 2 |", self.text)
    self.assertIn("- Round 1 rust: 4w 6m → 2w 6m, steady 2 workers", self.text)
    self.assertIn("| 1 | rust | a1b2 90%, c3d4 45%, e5f6 45%, g7h8 45% | 2.00 |", self.text)

  def test_memory_over_time(self):
    self.assertIn("| 1 rust | sdk-1-0 (rust) | 155 | ▁▁▁▁▁▂▂▂▂█▂▂ | 450 |", self.text)
    self.assertIn("| 1 rust | pipeline e5f6 | 460 | ▁▁█▁▁▁ | 865 |", self.text)

  def test_more_runs_give_the_medians_and_the_largest_peak(self):
    first, second = autoscaling_run(1), autoscaling_run(2)
    second["memory_stats"]["harness"] = {**second["memory_stats"]["harness"], "peak": 900.0,
                                         "typical": 820.0}
    lines = memory_report.memory_table([first, second])
    self.assertIn("| harness | 810 / 800 / 900 (r2 a1b2 @ 1m) / 0 |", lines)

  def test_a_record_without_stats_has_only_the_peak(self):
    lines = memory_report.memory_table([{"round": 1, "variant": "rust",
                                         "memory": {"sdk-0-0": 900.0}}])
    self.assertEqual(lines[2], "| sdk-0-0 | - / - / 900 / - |")
    self.assertEqual(memory_report.sections([], [{"round": 1, "variant": "rust"}]), [])

  def test_sparkline(self):
    self.assertEqual(memory_report.sparkline([0, 1, 2, 3, 4, 5, 6, 7]), "▁▂▃▄▅▆▇█")
    self.assertEqual(memory_report.sparkline([5, 5, 5]), "▁▁▁")
    self.assertEqual(memory_report.sparkline([]), "")
    # A long job shows the largest value of each group of minutes.
    long = memory_report.sparkline([0.0] * 119 + [9.0])
    self.assertEqual(len(long), memory_report.SPARK_WIDTH)
    self.assertTrue(long.endswith("█"))

  def test_largest_each_minute_keeps_the_value_before_a_gap(self):
    by_worker = {"a": [[1, 10.0], [2, 30.0]], "b": [[1, 20.0], [4, 5.0]]}
    self.assertEqual(memory_report.largest_each_minute(by_worker), [20.0, 30.0, 30.0, 5.0])
    self.assertEqual(memory_report.largest_each_minute({}), [])


if __name__ == "__main__":
  unittest.main()
