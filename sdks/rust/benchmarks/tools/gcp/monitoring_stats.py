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
Summaries of Cloud Monitoring series for a Dataflow job: CPU used, pipeline memory spread,
worker timelines and minute counter rates.
"""

import datetime
import itertools
import re
import statistics
from typing import Any, Dict, List, Optional, Sequence, Tuple

from gcp import monitoring
from gcp.monitoring import Minutes, Points, Series, Track

# vCPUs of the shared-core machine types, whose names hold no vCPU count.
SHARED_CORE_VCPUS = {"e2-micro": 2, "e2-small": 2, "e2-medium": 2, "f1-micro": 1, "g1-small": 1}
MACHINE_VCPUS = re.compile(r"-(?:custom-)?(\d+)(?:-\d+)?$")

# A point above this factor times the p50 of its worker is a spike minute.
SPIKE_FACTOR = 1.5
# The metrics that `summarize` gives.
METRIC_KEYS = ("used_vcpu_s", "used_vcpu_ratio", "peak_vcpus", "peak_sdk_memory_mib",
               "typical_pipeline_memory_mib", "sustained_pipeline_memory_mib",
               "peak_pipeline_memory_mib", "steady_workers", "cpu_imbalance", "counter_total",
               "counter_per_s", "counter_per_used_vcpu_s", "rate_p10_per_s", "rate_p50_per_s",
               "rate_p90_per_s")


def machine_vcpus(machine_type: Optional[str]) -> Optional[int]:
  """vCPUs of a machine type such as `n2-standard-4` or `n2-custom-8-32768`, or None."""
  if not machine_type:
    return None
  name = machine_type.rsplit("/", 1)[-1]
  match = MACHINE_VCPUS.search(name)
  return SHARED_CORE_VCPUS.get(name) or (int(match.group(1)) if match else None)


def used_vcpu_seconds(cpu: Series, vcpus: Points, vcpus_per_vm: Optional[int]) -> Optional[float]:
  """CPU seconds that the worker VMs used, or None without data.

  Without `vcpus_per_vm`, a VM gets the vCPUs of the job in that minute divided by its VMs.
  """
  by_minute: Dict[datetime.datetime, List[float]] = {}
  for one in cpu:
    for t, utilization in monitoring.points_of(one):
      by_minute.setdefault(t, []).append(utilization)
  if not by_minute:
    return None
  total = 0.0
  for minute, utilizations in by_minute.items():
    # The CPU and the vCPU series align their points to different seconds of the minute.
    nearest = min(vcpus, key=lambda p: abs((p[0] - minute).total_seconds()), default=None)
    per_vm = vcpus_per_vm or (nearest[1] / len(utilizations) if nearest else None)
    if not per_vm:
      return None
    total += sum(utilizations) * per_vm * 60
  return total


def container_peaks(memory: Series) -> Dict[str, float]:
  """The peak memory of each container on any worker, in MiB."""
  peaks: Dict[str, float] = {}
  for one in memory:
    container = one["metric"]["labels"].get("container", "?")
    peak = max((v for _, v in monitoring.points_of(one)), default=0.0) / 2**20
    peaks[container] = max(peaks.get(container, 0.0), peak)
  return peaks



def percentile(values: Sequence[float], q: float) -> float:
  """The `q` quantile (0 to 1), with linear interpolation between the two nearest values."""
  ordered = sorted(values)
  position = q * (len(ordered) - 1)
  low = int(position)
  high = min(low + 1, len(ordered) - 1)
  return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


def memory_tracks(memory: Series, start: datetime.datetime) -> Dict[str, Track]:
  """The MiB of each container on each worker at each minute."""
  tracks: Dict[str, Track] = {}
  for one in memory:
    container = one["metric"]["labels"].get("container", "?")
    minutes = [(m, v / 2**20) for m, v in monitoring.by_minute(monitoring.points_of(one), start)]
    tracks.setdefault(container, {}).setdefault(monitoring.worker_of(one), []).extend(minutes)
  return {c: {w: sorted(m) for w, m in track.items()} for c, track in tracks.items()}


def pipeline_track(tracks: Dict[str, Track]) -> Track:
  """The sum of the SDK containers (`sdk-*`) of each worker at each minute.

  A container keeps its last value until its next point, and counts 0 before its first point.
  """
  sdk = [track for container, track in tracks.items() if container.startswith("sdk")]
  out: Track = {}
  for worker in sorted({w for track in sdk for w in track}):
    each = [track[worker] for track in sdk if worker in track]
    minutes = sorted({m for points in each for m, _ in points})
    out[worker] = [(m, sum(monitoring.value_at(points, m) for points in each)) for m in minutes]
  return out


def spread(track: Track) -> Optional[Dict[str, Any]]:
  """The typical, sustained and peak value of a track across its workers and minutes, or None.

  `typical` and `sustained` are the p50 and p90 of the (worker, minute) points of all workers.
  A worker weighs only its minutes. `peak_worker` is the last 4 characters of the worker of
  the peak, and `peak_minute` its minute from the job start. Of equal peaks, the earliest
  counts. A spike minute is above SPIKE_FACTOR times the p50 of its own worker.
  """
  workers = {w: [v for _, v in minutes] for w, minutes in track.items() if minutes}
  if not workers:
    return None
  p50 = {w: percentile(values, 0.5) for w, values in workers.items()}
  points = [(v, m, w) for w, minutes in sorted(track.items()) for m, v in minutes]
  peak, minute, worker = max(points, key=lambda point: (point[0], -point[1]))
  pooled = [v for v, _, _ in points]
  return {
      "typical": percentile(pooled, 0.5),
      "sustained": percentile(pooled, 0.9),
      "peak": peak,
      "peak_worker": worker[-4:],
      "peak_minute": minute,
      "spike_minutes": sum(v > SPIKE_FACTOR * p50[w] for w, values in workers.items()
                           for v in values),
  }


def worker_counts(vcpus: Points, cpu: Series, vcpus_per_vm: Optional[int],
                  start: datetime.datetime) -> Minutes:
  """The workers of the job at each minute, without the minutes with no worker at the ends.

  The count is the vCPUs of the job over the vCPUs of a VM. Without the machine type, it is
  the number of VMs with a CPU point in that minute.
  """
  if vcpus_per_vm and vcpus:
    known = monitoring.by_minute(vcpus, start)
    counts = [(m, float(round(monitoring.value_at(known, m) / vcpus_per_vm)))
              for m in range(known[0][0], known[-1][0] + 1)]
  else:
    minutes = [m for one in cpu for m, _ in monitoring.by_minute(monitoring.points_of(one), start)]
    counts = sorted((m, float(minutes.count(m))) for m in set(minutes))
  busy = [i for i, (_, n) in enumerate(counts) if n > 0]
  return counts[busy[0]:busy[-1] + 1] if busy else []


def worker_runs(counts: Minutes) -> List[Tuple[int, int]]:
  """The (workers, minutes) of each run of minutes with the same worker count."""
  return [(int(n), len(list(group))) for n, group in itertools.groupby(v for _, v in counts)]


def runs_text(runs: Sequence[Sequence[int]]) -> str:
  """A summary such as `4w 6m → 2w 34m`."""
  return " → ".join(f"{workers}w {minutes}m" for workers, minutes in runs)


def cpu_means(cpu: Series) -> Dict[str, float]:
  """The mean CPU utilization (0 to 1) of each worker VM over the job."""
  values = {monitoring.worker_of(one): [v for _, v in monitoring.points_of(one)] for one in cpu}
  return {w: statistics.fmean(v) for w, v in values.items() if v}


def rate_track(counter: Series, start: datetime.datetime) -> Minutes:
  """The counter rate (1/s) of each minute.

  The idle minutes before the first and after the last increase are not in the track, so
  worker startup and the tail of the job do not lower the low percentiles.
  """
  points = monitoring.by_minute(monitoring.total_points(counter), start)
  rates = [(m, (v - before) / ((m - early) * 60))
           for (early, before), (m, v) in zip(points, points[1:])]
  busy = [i for i, (_, r) in enumerate(rates) if r > 0]
  return rates[busy[0]:busy[-1] + 1] if busy else []



def summarize(raw: Dict[str, Series], machine_type: Optional[str], total_vcpu_s: Optional[float],
              expected_counter: Optional[float] = None,
              start: Optional[str] = None) -> Dict[str, Any]:
  """The metrics, the memory, the workers and the compact series of a job from `collect`.

  `expected_counter` is the final counter value from the Dataflow API. A counter series that
  has not reached it counts as missing. `start` is the job start, the minute 0 of the series.
  Without it, minute 0 is the first point of any series.
  """
  vcpus = monitoring.total_points(raw.get("vcpus", []))
  per_vm = machine_vcpus(machine_type)
  used = used_vcpu_seconds(raw.get("cpu", []), vcpus, per_vm)
  memory = container_peaks(raw.get("memory", []))
  sdk = [mib for container, mib in memory.items() if container.startswith("sdk")]
  rate = monitoring.counter_rate(raw.get("counter", []), expected_counter)
  total = expected_counter or rate.get("counter_total")
  zero = monitoring.parse_time(start) if start else monitoring.first_time(raw)
  tracks = memory_tracks(raw.get("memory", []), zero) if zero else {}
  pipeline = spread(pipeline_track(tracks)) or {}
  counts = worker_counts(vcpus, raw.get("cpu", []), per_vm, zero) if zero else []
  runs = worker_runs(counts)
  cpu = cpu_means(raw.get("cpu", []))
  rates = [r for _, r in rate_track(raw.get("counter", []), zero)] if zero else []
  values = {
      "used_vcpu_s": used,
      "used_vcpu_ratio": used / total_vcpu_s if used and total_vcpu_s else None,
      "peak_vcpus": max((v for _, v in vcpus), default=None),
      "peak_sdk_memory_mib": max(sdk, default=None),
      "typical_pipeline_memory_mib": pipeline.get("typical"),
      "sustained_pipeline_memory_mib": pipeline.get("sustained"),
      "peak_pipeline_memory_mib": pipeline.get("peak"),
      "steady_workers": statistics.median_low(n for _, n in counts) if counts else None,
      "cpu_imbalance": max(cpu.values()) / min(cpu.values())
                       if cpu and min(cpu.values()) > 0 else None,
      "counter_total": total,
      "counter_per_s": rate.get("counter_per_s"),
      "counter_per_used_vcpu_s": total / used if used and total else None,
      **({f"rate_p{q}_per_s": percentile(rates, q / 100) for q in (10, 50, 90)} if rates else {}),
  }
  missing = [name for name in ("cpu", "memory", "vcpus", "counter")
             if name in raw and (not raw[name] or (name == "counter" and not rate))]
  series = {
      "memory": {c: {w: monitoring.compact(m, 1) for w, m in track.items()} for c, track in tracks.items()},
      "cpu": {monitoring.worker_of(one): monitoring.compact(monitoring.by_minute(monitoring.points_of(one), zero), 3)
              for one in raw.get("cpu", [])} if zero else {},
      "workers": monitoring.compact(counts, 0),
      "rate": monitoring.compact(rate_track(raw.get("counter", []), zero), 1) if zero else [],
  }
  return {"metrics": {k: v for k, v in values.items() if v is not None},
          "memory": memory, "monitoring_missing": missing,
          "memory_stats": {c: s for c, track in tracks.items() if (s := spread(track))},
          "pipeline_memory": pipeline,
          "workers": {"steady": values["steady_workers"], "runs": runs, "summary": runs_text(runs)},
          "cpu_per_worker": cpu,
          "series": series}
