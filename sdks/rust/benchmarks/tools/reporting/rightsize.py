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
Right-sizing estimate of a Dataflow job from the values that dataflow_job.py captured.

The estimate is the smallest N2 shape of SHAPES whose memory holds the memory of one worker
with 20% headroom. The memory of a worker is the sustained pipeline memory (all SDK
containers) plus the sustained memory of each other container, such as `harness`. The
estimate needs a job on an N2 machine type. All shapes have 4 vCPUs, so the CPU of the
workers does not change the shape. The report shows the mean CPU of each worker next to it.

`machine_to_sustained_memory_ratio` is the memory of the actual machine over the memory of
one worker: how many times larger the machine is than what the pipeline holds.
"""

import re
from typing import Any, Dict, Mapping, Optional

HEADROOM = 1.2
# (machine type, memory GiB) of each candidate shape, smallest first.
SHAPES = (("n2-highcpu-4", 4), ("n2-custom-4-8192", 8), ("n2-custom-4-12288", 12),
          ("n2-standard-4", 16), ("n2-highmem-4", 32))
GIB_PER_VCPU = {"highcpu": 1, "standard": 4, "highmem": 8}
N2 = re.compile(r"^n2-(?:(highcpu|standard|highmem)-(\d+)|custom-\d+-(\d+))$")


def machine_memory_gib(machine_type: Optional[str]) -> Optional[float]:
  """The memory of an N2 machine type, such as `n2-standard-4` or `n2-custom-4-8192`, or None."""
  match = N2.match((machine_type or "").rsplit("/", 1)[-1])
  if not match:
    return None
  kind, vcpus, custom_mib = match.groups()
  return float(int(vcpus) * GIB_PER_VCPU[kind]) if kind else int(custom_mib) / 1024


def worker_mib(metrics: Mapping[str, Any], memory_stats: Mapping[str, Any]) -> Optional[float]:
  """The sustained pipeline memory plus the sustained memory of the other containers."""
  pipeline = metrics.get("sustained_pipeline_memory_mib")
  if pipeline is None:
    return None
  return pipeline + sum(stats.get("sustained") or 0.0 for container, stats in memory_stats.items()
                        if not container.startswith("sdk"))


def estimate(metrics: Mapping[str, Any], memory_stats: Mapping[str, Any],
             machine_type: Optional[str]) -> Dict[str, Any]:
  """`rightsized_machine`, `rightsized_memory_gib` and `machine_to_sustained_memory_ratio`, for
  the known values."""
  need, actual = worker_mib(metrics, memory_stats), machine_memory_gib(machine_type)
  if not need or actual is None:
    return {}
  out: Dict[str, Any] = {"machine_to_sustained_memory_ratio": actual * 1024 / need}
  fit = next((shape for shape in SHAPES if shape[1] * 1024 >= need * HEADROOM), None)
  if fit:
    out.update(rightsized_machine=fit[0], rightsized_memory_gib=float(fit[1]))
  return out
