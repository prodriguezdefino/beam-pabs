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
Report sections of the memory, the workers and the CPU of each run, for dataflow_job.py.

The values come from monitoring.summarize. A memory cell is typical / sustained / peak
(worker @ minute from the job start) / spike minutes. With more runs of one variant, a cell
gives the medians of the typical, sustained and spike values, and the largest peak with its
round. A sparkline shows the largest worker at each minute of a container, and the pipeline
memory of each worker.
"""

from typing import Any, Dict, List, Mapping, Optional, Sequence

from gcp import monitoring_stats
from reporting import tables as report

SPARK = "▁▂▃▄▅▆▇█"
# A sparkline has at most this many blocks. A longer job shows the largest value of each
# group of minutes.
SPARK_WIDTH = 60
MEMORY_NOTE = ("Each cell is typical / sustained / peak (worker @ minute from the job start) / "
               "spike minutes. Typical and sustained are the p50 and p90 of the minutes of all "
               "workers. With more runs, a cell gives the medians and the largest peak.")


def sparkline(values: Sequence[float]) -> str:
  """One block for each value, from the lowest value (▁) to the highest (█)."""
  size = max(1, -(-len(values) // SPARK_WIDTH))
  shown = [max(values[i:i + size]) for i in range(0, len(values), size)]
  low, high = min(shown, default=0.0), max(shown, default=0.0)
  step = (high - low) / (len(SPARK) - 1) or 1.0
  return "".join(SPARK[round((v - low) / step)] for v in shown)


def largest_each_minute(by_worker: Mapping[str, Sequence[Sequence[float]]]) -> List[float]:
  """The largest value of any worker at each minute, from the first to the last minute.

  A minute with no point keeps the value of the minute before it.
  """
  largest: Dict[int, float] = {}
  for points in by_worker.values():
    for minute, value in points:
      largest[int(minute)] = max(largest.get(int(minute), value), value)
  out: List[float] = []
  for minute in range(min(largest, default=0), max(largest, default=-1) + 1):
    out.append(largest.get(minute, out[-1] if out else 0.0))
  return out


def stats_cell(stats: Optional[Mapping[str, Any]], tag: str = "") -> str:
  """`typical / sustained / peak (worker @ minute) / spike minutes` in MiB."""
  if not stats:
    return "-"
  where = f" ({tag}{stats['peak_worker']} @ {stats['peak_minute']}m)" \
      if stats.get("peak_worker") is not None else ""
  return " / ".join([report.fmt(stats.get("typical"), ",.0f"),
                     report.fmt(stats.get("sustained"), ",.0f"),
                     report.fmt(stats.get("peak"), ",.0f") + where,
                     report.fmt(stats.get("spike_minutes"), ".0f")])


def container_stats(run: Dict[str, Any], container: str) -> Optional[Dict[str, Any]]:
  """The memory stats of a container in a run. A record without them has only the peak."""
  stats = run.get("memory_stats", {}).get(container)
  peak = run.get("memory", {}).get(container)
  return stats or ({"peak": peak} if peak is not None else None)


def variant_cell(runs: Sequence[Dict[str, Any]], container: str) -> str:
  """The stats of a container over the runs of one variant: the medians of the typical,
  sustained and spike values, and the largest peak with its round."""
  each = [(run, stats) for run in runs if (stats := container_stats(run, container))]
  if not each:
    return "-"
  top_run, top = max(each, key=lambda pair: pair[1]["peak"])
  combined = {**top, **{k: report.median(s.get(k) for _, s in each)
                        for k in ("typical", "sustained", "spike_minutes")}}
  return stats_cell(combined, f"r{top_run['round']} " if len(each) > 1 else "")


def memory_table(runs: Sequence[Dict[str, Any]]) -> List[str]:
  """One row for each container, one column for each variant, largest peak first."""
  variants = list(dict.fromkeys(run["variant"] for run in runs))
  peaks: Dict[str, float] = {}
  for run in runs:
    for container in {*run.get("memory", {}), *run.get("memory_stats", {})}:
      peak = (container_stats(run, container) or {}).get("peak") or 0.0
      peaks[container] = max(peaks.get(container, 0.0), peak)
  rows = ([container, *(variant_cell([r for r in runs if r["variant"] == v], container)
                        for v in variants)]
          for container in sorted(peaks, key=peaks.get, reverse=True))
  return report.table(["Container", *variants], rows)


def pipeline_table(runs: Sequence[Dict[str, Any]]) -> List[str]:
  rows = ([str(run["round"]), run["variant"], *stats_cell(run["pipeline_memory"]).split(" / ")]
          for run in runs if run.get("pipeline_memory"))
  return report.table(["Round", "Variant", "Typical", "Sustained", "Peak (worker @ minute)",
                       "Spike minutes"], rows)


def worker_lines(runs: Sequence[Dict[str, Any]]) -> List[str]:
  return [f"- Round {run['round']} {run['variant']}: {run['workers']['summary']}, "
          f"steady {report.fmt(run['workers'].get('steady'), '.0f')} workers"
          for run in runs if (run.get("workers") or {}).get("summary")]


def cpu_table(runs: Sequence[Dict[str, Any]]) -> List[str]:
  rows = ([str(run["round"]), run["variant"],
           ", ".join(f"{w[-4:]} {u:.0%}" for w, u in sorted(run["cpu_per_worker"].items())),
           report.fmt(run.get("metrics", {}).get("cpu_imbalance"), ".2f")]
          for run in runs if run.get("cpu_per_worker"))
  return report.table(["Round", "Variant", "Mean CPU of each worker", "Imbalance (max / min)"],
                      rows)


def spark_rows(runs: Sequence[Dict[str, Any]]) -> List[str]:
  """One sparkline for each container (largest worker at each minute) and for the pipeline
  memory of each worker, with the lowest and highest MiB at the ends."""
  rows = []
  for run in runs:
    memory = run.get("series", {}).get("memory", {})
    lines = [*((container, largest_each_minute(by_worker))
               for container, by_worker in sorted(memory.items())),
             *((f"pipeline {worker[-4:]}", largest_each_minute({worker: points}))
               for worker, points in monitoring_stats.pipeline_track(memory).items())]
    rows += [[f"{run['round']} {run['variant']}", name, report.fmt(min(values), ",.0f"),
              sparkline(values), report.fmt(max(values), ",.0f")]
             for name, values in lines if values]
  return report.table(["Run", "Memory", "Min (MiB)", "Minute by minute", "Max (MiB)"],
                      rows) if rows else []


def section(title: str, lines: List[str], note: str = "") -> List[str]:
  """A report section, or nothing when it has no rows."""
  body = lines[2:] if lines and lines[0].startswith("|") else lines
  return [title, "", *([note, ""] if note else []), *lines, ""] if body else []


def sections(measured: Sequence[Dict[str, Any]], runs: Sequence[Dict[str, Any]]) -> List[str]:
  """The memory, worker and CPU sections. The container table uses only the `measured` runs."""
  return [
      *section("## Memory of each container (MiB)", memory_table(measured), MEMORY_NOTE),
      *section("## Pipeline memory per worker (MiB, all SDK containers)", pipeline_table(runs)),
      *section("## Workers over time", worker_lines(runs)),
      *section("## CPU per worker", cpu_table(runs)),
      *section("## Memory over time", spark_rows(runs)),
  ]
