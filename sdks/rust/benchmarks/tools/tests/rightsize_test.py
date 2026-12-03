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

import unittest
from reporting import rightsize

STATS = {"harness": {"sustained": 800.0}, "sdk-0-0 (rust)": {"sustained": 5000.0}}


class TestRightsize(unittest.TestCase):
  def test_the_smallest_shape_with_headroom(self):
    estimate = rightsize.estimate({"sustained_pipeline_memory_mib": 2000.0}, STATS, "n2-standard-4")
    # 2,000 MiB of SDK containers and 800 MiB of harness need 3,360 MiB with 20% headroom.
    # The n2-standard-4 machine has 16 GiB, 5.85 times the 2,800 MiB that a worker holds.
    self.assertEqual(estimate, {"rightsized_machine": "n2-highcpu-4", "rightsized_memory_gib": 4.0,
                                "machine_to_sustained_memory_ratio": 16 * 1024 / 2800})

  def test_the_headroom_moves_to_the_next_shape(self):
    estimate = rightsize.estimate({"sustained_pipeline_memory_mib": 2700.0}, STATS,
                                  "zones/us-central1-a/machineTypes/n2-highmem-4")
    self.assertEqual(estimate["rightsized_machine"], "n2-custom-4-8192")
    self.assertEqual(estimate["rightsized_memory_gib"], 8.0)

  def test_no_estimate(self):
    pipeline = {"sustained_pipeline_memory_mib": 2000.0}
    self.assertEqual(rightsize.estimate(pipeline, STATS, "e2-standard-4"), {})
    self.assertEqual(rightsize.estimate(pipeline, STATS, None), {})
    self.assertEqual(rightsize.estimate({}, STATS, "n2-standard-4"), {})
    # No shape fits, but the ratio of the actual machine stays.
    self.assertEqual(rightsize.estimate({"sustained_pipeline_memory_mib": 31968.0}, STATS,
                                        "n2-highmem-8"), {"machine_to_sustained_memory_ratio": 2.0})

  def test_machine_memory(self):
    self.assertEqual(rightsize.machine_memory_gib("n2-standard-4"), 16.0)
    self.assertEqual(rightsize.machine_memory_gib("n2-highcpu-8"), 8.0)
    self.assertEqual(rightsize.machine_memory_gib("n2-custom-4-12288"), 12.0)
    self.assertIsNone(rightsize.machine_memory_gib("n1-standard-4"))

  def test_worker_memory_adds_the_containers_that_are_not_sdk_containers(self):
    self.assertEqual(rightsize.worker_mib({"sustained_pipeline_memory_mib": 100.0}, STATS), 900.0)
    self.assertIsNone(rightsize.worker_mib({}, STATS))


if __name__ == "__main__":
  unittest.main()
