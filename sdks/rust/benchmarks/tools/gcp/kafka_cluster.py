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

"""
Load of the Managed Kafka cluster of an I/O benchmark over the job window, from Cloud
Monitoring. io_report.py reads it when its configuration has "kafka_cluster" (the cluster id).

The CPU is the core usage of all brokers over the CPU limit of the cluster, for each minute.
The bytes in and out are the rates of the cluster byte counters. A cluster that runs hot can
limit the throughput of the job, so the report flags a run above CPU_FLAG_PCT.
"""

import datetime
from typing import Any, Dict, Optional

from gcp import monitoring

CPU_FLAG_PCT = 60.0
FLAG = f"Kafka cluster CPU above {CPU_FLAG_PCT:.0f}%: throughput may be cluster-limited"
METRIC = "managedkafka.googleapis.com/"


def queries(cluster: str) -> Dict[str, Dict[str, str]]:
  """The Monitoring requests of the cluster load, without the interval."""
  def one(name: str, aligner: str) -> Dict[str, str]:
    return {"filter": f'metric.type="{METRIC}{name}" AND resource.labels.cluster_id="{cluster}"',
            "aggregation.alignmentPeriod": "60s", "aggregation.perSeriesAligner": aligner,
            "aggregation.crossSeriesReducer": "REDUCE_SUM"}
  return {"kafka_cpu": one("cpu/core_usage_time", "ALIGN_RATE"),
          "kafka_cpu_limit": one("cpu/limit", "ALIGN_MEAN"),
          "kafka_in": one("cluster_byte_in_count", "ALIGN_RATE"),
          "kafka_out": one("cluster_byte_out_count", "ALIGN_RATE")}


def summarize(io: Dict[str, Any], start: Optional[datetime.datetime]) -> Dict[str, Any]:
  """The metrics and the per-minute series of the cluster load, from the series of `queries`.

  The minutes count from `start`. Without the series, both are empty.
  """
  minutes = lambda name: monitoring.by_minute(monitoring.total_points(io.get(name, [])), start) \
      if start else []
  limit = minutes("kafka_cpu_limit")
  cpu = [(m, 100 * used / monitoring.value_at(limit, m)) for m, used in minutes("kafka_cpu")
         if monitoring.value_at(limit, m) > 0]
  rates = {key: [(m, v / 2**20) for m, v in minutes(name)]
           for key, name in (("in_mib_s", "kafka_in"), ("out_mib_s", "kafka_out"))}
  mean = lambda points: sum(v for _, v in points) / len(points) if points else None
  values = {
      "kafka_cluster_cpu_mean_pct": mean(cpu),
      "kafka_cluster_cpu_max_pct": max((v for _, v in cpu), default=None),
      "kafka_cluster_in_mib_s": mean(rates["in_mib_s"]),
      "kafka_cluster_out_mib_s": mean(rates["out_mib_s"]),
  }
  series = {"cpu_pct": monitoring.compact(cpu, 1),
            **{k: monitoring.compact(v, 3) for k, v in rates.items()}}
  return {"metrics": {k: v for k, v in values.items() if v is not None},
          "series": series if any(series.values()) else {}}
