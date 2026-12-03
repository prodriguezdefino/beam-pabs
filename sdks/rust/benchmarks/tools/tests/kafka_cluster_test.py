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
from unittest import mock

import dataflow_job
from gcp import runner
from reporting import summary
from reporting import io as io_report
from gcp import kafka_cluster
from gcp import monitoring, monitoring_stats

# Two brokers that use 1 to 3.5 of 5 cores, 10 MiB/s in and 20 MiB/s out, for 5 minutes.
FIXTURE = os.path.join(os.path.dirname(__file__), "testdata", "kafka_cluster.json")
START = monitoring.parse_time("2026-11-20T10:00:00Z")


def load_fixture():
  with open(FIXTURE) as f:
    return json.load(f)


class TestKafkaCluster(unittest.TestCase):
  def test_queries_filter_by_cluster(self):
    queries = kafka_cluster.queries("bench-kafka")
    self.assertEqual(set(queries), {"kafka_cpu", "kafka_cpu_limit", "kafka_in", "kafka_out"})
    self.assertIn('cpu/core_usage_time" AND resource.labels.cluster_id="bench-kafka"',
                  queries["kafka_cpu"]["filter"])
    self.assertEqual(queries["kafka_in"]["aggregation.perSeriesAligner"], "ALIGN_RATE")
    self.assertEqual(queries["kafka_cpu"]["aggregation.crossSeriesReducer"], "REDUCE_SUM")

  def test_summarize_the_cluster_load(self):
    out = kafka_cluster.summarize(load_fixture(), START)
    self.assertEqual(out["metrics"], {"kafka_cluster_cpu_mean_pct": 40.0,
                                      "kafka_cluster_cpu_max_pct": 70.0,
                                      "kafka_cluster_in_mib_s": 10.0,
                                      "kafka_cluster_out_mib_s": 20.0})
    self.assertEqual(out["series"]["cpu_pct"], [[0, 20.0], [1, 40.0], [2, 70.0], [3, 40.0],
                                                [4, 30.0]])
    self.assertEqual(out["series"]["out_mib_s"][0], [0, 20.0])

  def test_summarize_without_series(self):
    self.assertEqual(kafka_cluster.summarize({}, START), {"metrics": {}, "series": {}})
    self.assertEqual(kafka_cluster.summarize(load_fixture(), None), {"metrics": {}, "series": {}})

  def test_io_report_reads_the_cluster_only_with_a_cluster_id(self):
    queries = []
    details = {"job": {"id": "j", "createTime": "a", "currentStateTime": "b"}}
    with mock.patch.object(io_report, "logs", return_value=[]):
      io_report.collect("p", "t", details, {"rows": "rows"}, queries.append)
      self.assertEqual(queries, [])
      out = io_report.collect("p", "t", details, {"kafka_cluster": "bench-kafka"},
                              lambda q: queries.append(q) or [])
    self.assertEqual(sorted(out), ["kafka_cpu", "kafka_cpu_limit", "kafka_in", "kafka_out", "logs"])
    keys = [key for key, _, _ in io_report.columns({"kafka_cluster": "bench-kafka"})]
    self.assertIn("kafka_cluster_cpu_max_pct", keys)

  def test_a_hot_cluster_flags_the_run_and_keeps_its_series(self):
    details = {"job": {"id": "j", "currentState": "JOB_STATE_DONE",
                       "createTime": "2026-11-20T10:00:00Z",
                       "currentStateTime": "2026-11-20T10:05:00Z"},
               "metrics": [], "messages": [], "io": load_fixture()}
    record = summary.summarize(details, "", None, {"kafka_cluster": "bench-kafka"})
    self.assertEqual(record["metrics"]["kafka_cluster_cpu_max_pct"], 70.0)
    self.assertEqual(record["series"]["kafka"]["in_mib_s"][0], [0, 10.0])
    run = {**record, "round": 1, "variant": "rust", "platforms": ["A"]}
    self.assertIn("Round 1 rust: Kafka cluster CPU above 60%: throughput may be cluster-limited",
                  summary.flags([run]))
    run["metrics"]["kafka_cluster_cpu_max_pct"] = 55.0
    self.assertFalse(any("Kafka" in f for f in summary.flags([run])))


if __name__ == "__main__":
  unittest.main()
