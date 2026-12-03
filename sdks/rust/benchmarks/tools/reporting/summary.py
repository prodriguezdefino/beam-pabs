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
Metric summaries, fairness flags and Markdown report rendering for Dataflow benchmarks.
"""

import argparse
from typing import Any, Dict, List, Mapping, Optional, Sequence

from gcp import dataflow_api, kafka_cluster, monitoring, monitoring_stats
from reporting import io as io_report, memory as memory_report, rightsize, tables as report

SECTIONS = ["metrics", "steps", "memory"]
# The jobs of a round share the conditions of the region only if they start together.
MAX_START_SPREAD_SECONDS = 60
# The longest job name, label value and VM label value.
# Settings that must match across all variants in one round.
FAIRNESS_KEYS = ("shape", "format", "output", "flatten", "scaling", "workers", "max_workers",
                 "machine")

def columns(count_name: str, counter: Optional[str]) -> List[report.Column]:
  """The metrics of the tables. `count_name` names the counted elements, for example words."""
  per_counter = [
      ("counter_total", f"{counter} total", ",.0f"),
      ("counter_per_s", f"{counter}/s (10-90%)", ",.0f"),
      ("rate_p10_per_s", f"{counter}/s p10 of minutes", ",.0f"),
      ("rate_p50_per_s", f"{counter}/s p50 of minutes", ",.0f"),
      ("rate_p90_per_s", f"{counter}/s p90 of minutes", ",.0f"),
      ("counter_per_used_vcpu_s", f"{counter} per used vCPU·s", ",.0f"),
  ] if counter else []
  return [
      ("total_vcpu_s", "Total vCPU·s", ",.0f"),
      ("used_vcpu_s", "Used vCPU·s", ",.0f"),
      ("used_vcpu_ratio", "Used / total vCPU", ".2f"),
      ("cpu_imbalance", "CPU imbalance (max / min worker)", ".2f"),
      ("elements", count_name.capitalize(), ",.0f"),
      ("elements_per_vcpu_s", f"{count_name.capitalize()} per vCPU·s", ",.0f"),
      *per_counter,
      ("memory_gb_s", "Memory (GB·s)", ",.0f"),
      ("typical_pipeline_memory_mib", "Typical pipeline memory per worker (MiB)", ",.0f"),
      ("sustained_pipeline_memory_mib", "Sustained pipeline memory per worker (MiB)", ",.0f"),
      ("peak_pipeline_memory_mib", "Peak pipeline memory per worker (MiB)", ",.0f"),
      ("peak_sdk_memory_mib", "Peak SDK container (MiB)", ",.0f"),
      ("rightsized_memory_gib", "Right-sized shape memory (GiB)", ".0f"),
      ("machine_to_sustained_memory_ratio", "Machine memory / sustained worker memory", ".2f"),
      ("pd_gb_s", "PD (GB·s)", ",.0f"),
      ("shuffle_gb", "Shuffle (GB)", ",.2f"),
      ("step_wall_s", "Step wall time (s)", ",.1f"),
      ("step_wall_s_per_1m_elements", f"Step wall s / 1M {count_name}", ",.3f"),
      ("peak_workers", "Peak workers", ".0f"),
      ("steady_workers", "Steady workers", ".0f"),
      ("peak_vcpus", "Peak vCPUs", ".0f"),
      ("wall_s", "Wall time (s)", ",.0f"),
  ]


def io_namespace(io: Optional[io_report.Config]) -> Optional[str]:
  """The namespace of the user metrics of an I/O benchmark, or None."""
  return io.get("namespace") if io else None


def collect_monitoring(project: str, details: Dict[str, Any], counter: Optional[str],
                       wait_seconds: float, namespace: Optional[str] = None
                       ) -> Dict[str, monitoring.Series]:
  """The Monitoring series of a job from `dataflow_api.fetch`. The counter total from the Dataflow
  API tells when the counter series is complete."""
  job, token = details["job"], dataflow_api.access_token()
  expected = dataflow_api.parse_metrics(details["metrics"], "", counter,
                                        namespace)["metrics"].get("counter_total")
  return monitoring.collect(lambda query: monitoring.time_series(project, token, query),
                            job["id"], job["createTime"], job["currentStateTime"], counter,
                            wait_seconds, expected)


def collect_io(args: argparse.Namespace, details: Dict[str, Any]) -> Dict[str, Any]:
  """The logs and Monitoring series of io_report.py for a job from `dataflow_api.fetch`."""
  token = dataflow_api.access_token()
  return io_report.collect(args.project, token, details, args.io,
                           lambda query: monitoring.time_series(args.project, token, query))


def monitoring_fields(watched: Dict[str, Any], sdks: Dict[str, str]) -> Dict[str, Any]:
  """The record fields of `monitoring.summarize`, with the SDK in each SDK container name."""
  series = watched.get("series", {})
  return {
      "memory": io_report.name_containers(watched["memory"], sdks),
      "memory_stats": io_report.name_containers(watched.get("memory_stats", {}), sdks),
      "pipeline_memory": watched.get("pipeline_memory", {}),
      "workers": watched.get("workers", {}),
      "cpu_per_worker": watched.get("cpu_per_worker", {}),
      "series": {**series, "memory": io_report.name_containers(series.get("memory", {}), sdks)},
      "monitoring_missing": watched["monitoring_missing"],
  }


def sized(metrics: Dict[str, Any], memory_stats: Mapping[str, Any],
          machine: Optional[str]) -> Dict[str, Any]:
  """The record fields of the machine: the metrics with the right-sizing values, the machine
  type and the right-sized machine (see rightsize.py)."""
  estimate = rightsize.estimate(metrics, memory_stats, machine)
  fit = estimate.pop("rightsized_machine", None)
  return {"machine_type": machine, "rightsized_machine": fit,
          "metrics": {k: v for k, v in {**metrics, **estimate}.items() if v is not None}}


def summarize(details: Dict[str, Any], count_output: str, counter: Optional[str] = None,
              io: Optional[io_report.Config] = None) -> Dict[str, Any]:
  """The record of one job from `dataflow_api.fetch` and its "monitoring" series, if any.
  With `io`, the record also has the metrics of io_report.py."""
  job = details["job"]
  parsed = dataflow_api.parse_metrics(details["metrics"], count_output, counter, io_namespace(io))
  events = dataflow_api.parse_messages(details["messages"])
  start, end = job.get("startTime") or job.get("createTime"), job.get("currentStateTime")
  machine = dataflow_api.machine_type(job)
  watched = monitoring_stats.summarize(details.get("monitoring", {}), machine,
                                 parsed["metrics"].get("total_vcpu_s"),
                                 parsed["metrics"].get("counter_total"), start)
  extra = io_report.summarize(details, io, parsed["metrics"].get("total_vcpu_s")) if io \
      else {"metrics": {}, "environments": {}, "kafka_series": {}}
  wall = (monitoring.parse_time(end) - monitoring.parse_time(start)).total_seconds() \
      if start and end else None
  fields = monitoring_fields(watched, extra["environments"])
  if extra["kafka_series"]:
    fields["series"]["kafka"] = extra["kafka_series"]
  metrics = {**parsed["metrics"], **watched["metrics"], **extra["metrics"],
             "peak_workers": events["peak_workers"], "wall_s": wall}
  return {
      "job_id": job.get("id"),
      "job_name": job.get("name"),
      "labels": job.get("labels", {}),
      "state": job.get("currentState", "").replace("JOB_STATE_", ""),
      "start": start,
      "end": end,
      **sized(metrics, fields["memory_stats"], machine),
      "steps": parsed["steps"],
      **fields,
      **{k: events[k] for k in ("warnings", "stockout", "quota")},
  }


def setting_str(value: Any) -> str:
  if isinstance(value, bool):
    return "true" if value else "false"
  return str(value)


def flags(runs: Sequence[Dict[str, Any]], workers: int = 1) -> List[str]:
  """Conditions that make a run or a round a poor comparison. A job runs on `workers`."""
  out = []
  for run in runs:
    tag = f"Round {run['round']} {run['variant']}"
    peak = run.get("metrics", {}).get("peak_workers")
    platforms = run.get("platforms", [])
    missing = run.get("monitoring_missing", [])
    out += [f"{tag}: {run['error']}"] if run.get("error") else []
    # A drained streaming job ended as the benchmark asked.
    out += [f"{tag}: state {run['state']}"] if run.get("state") not in (None, "DONE", "DRAINED") \
        else []
    out += [f"{tag}: stockout warning"] if run.get("stockout") else []
    out += [f"{tag}: quota warning"] if run.get("quota") else []
    out += [f"{tag}: autoscaled to {peak:.0f} workers"] if peak and peak > workers else []
    out += [f"{tag}: mixed CPU platforms {platforms}"] if len(platforms) > 1 else []
    out += [f"{tag}: CPU platform not captured"] if not platforms else []
    out += [f"{tag}: no Monitoring data for {', '.join(missing)}"] if missing else []
    kafka_cpu = run.get("metrics", {}).get("kafka_cluster_cpu_max_pct")
    out += [f"{tag}: {kafka_cluster.FLAG}"] \
        if kafka_cpu is not None and kafka_cpu > kafka_cluster.CPU_FLAG_PCT else []
  for round_number in sorted({run["round"] for run in runs}):
    round_runs = [run for run in runs if run["round"] == round_number]
    pair = {run["variant"]: tuple(run.get("platforms", [])) for run in round_runs}
    if len(set(pair.values())) > 1:
      out.append(f"Round {round_number}: CPU platforms differ: " +
                 ", ".join(f"{v}={', '.join(p) or '?'}" for v, p in pair.items()))
    starts = [monitoring.parse_time(run["start"]) for run in round_runs if run.get("start")]
    apart = (max(starts) - min(starts)).total_seconds() if starts else 0.0
    if apart > MAX_START_SPREAD_SECONDS:
      out.append(f"Round {round_number}: jobs started {apart:.0f} s apart")
    if len(round_runs) >= 2:
      effective = [
          (run["variant"], {**(run.get("labels") or {}), **(run.get("settings") or {})})
          for run in round_runs
      ]
      for key in FAIRNESS_KEYS:
        pairs = [
            (variant, setting_str(values[key]))
            for variant, values in effective
            if values.get(key) not in (None, "")
        ]
        if len(pairs) >= 2 and len({val for _, val in pairs}) > 1:
          out.append(f"Round {round_number}: {key} differs: " +
                     ", ".join(f"{v}={val}" for v, val in pairs))
    if any(run.get("round_failed") for run in round_runs):
      out.append(f"Round {round_number}: failed, not in the medians")
  return out


def render_settings(variant_settings: Mapping[str, Mapping[str, Any]]) -> List[str]:
  """Markdown table comparing the settings of each variant side by side."""
  if not variant_settings:
    return []
  variants = list(variant_settings)
  keys = list(dict.fromkeys(k for settings in variant_settings.values() for k in settings))
  if not keys:
    return []
  cell = lambda v, k: (
      setting_str(variant_settings[v][k])
      if variant_settings[v].get(k) not in (None, "") else "-"
  )
  rows = ([key, *(cell(v, key) for v in variants)] for key in keys)
  return report.table(["Setting", *variants], rows)


def measured(runs: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
  """The runs that the medians use: a round with no valid load is left out."""
  return [run for run in runs if not run.get("round_failed")]


def ranked_columns(all_medians: report.Medians, section: str, minimum: float,
                   spec: str) -> List[report.Column]:
  """The keys of a section with at least `minimum` in any variant, largest first."""
  largest: Dict[str, float] = {}
  for sections in all_medians.values():
    for key, value in sections.get(section, {}).items():
      largest[key] = max(largest.get(key, 0.0), value)
  ranked = sorted((k for k in largest if largest[k] >= minimum), key=largest.get, reverse=True)
  return [(key, key, spec) for key in ranked]


def render(results: Dict[str, Any], saved: Optional[Dict[str, Any]]) -> List[str]:
  all_medians = report.with_saved(results["medians"], saved)
  runs, config = results["runs"], results["config"]
  metrics = columns(config.get("count_name", "elements"), config.get("counter")) + \
      (io_report.columns(config["io"]) if config.get("io") else [])
  current = config.get("current", report.CURRENT)
  compare = lambda section, cols: report.compare_table(all_medians, section, cols, current=current)
  extra = [("CPU platform", lambda r: ", ".join(r.get("platforms", [])) or "?"),
           ("State", lambda r: r.get("state", "?")),
           ("Machine", lambda r: r.get("machine_type") or "?"),
           ("Right-sized machine", lambda r: r.get("rightsized_machine") or "-"),
           ("Start", lambda r: (r.get("start") or "?")[:19]),
           ("End", lambda r: (r.get("end") or "?")[:19]),
           ("Job", lambda r: r.get("job_id") or "?")]
  warnings = [f"- Round {r['round']} {r['variant']}: {w}" for r in runs for w in r.get("warnings", [])]
  companions = [companion_line(c) for c in results.get("companions", [])]
  settings_table = render_settings(config.get("variant_settings") or {})
  return [
      f"# {results['task']} ({results['created']})", "",
      config["description"], "",
      "Variants: " + ", ".join(f"{k}={v}" for k, v in config["variants"].items()) + ".", "",
      *(["## Variant settings", "", *settings_table, ""] if settings_table else []),
      "## Flags", "", *([f"- {f}" for f in results["flags"]] or ["None."]), "",
      "## Medians", "", *compare("metrics", metrics), "",
      "## Runs", "", *report.runs_table(runs, "metrics", metrics, extra), "",
      *(["## Companion producer", "", *companions, ""] if companions else []),
      "## ProcessElement time of each step (s, all workers)", "",
      *compare("steps", ranked_columns(all_medians, "steps", 1.0, ",.1f")), "",
      *memory_report.sections(measured(runs), runs),
      "## Warnings and errors", "", *(warnings or ["None."]),
  ]


def companion_line(companion: Dict[str, Any]) -> str:
  rows = companion.get("rows")
  return (f"- Round {companion['round']}: job {companion.get('job_id') or '?'}, "
          f"state {companion.get('state') or '?'}, "
          f"{report.fmt(rows, ',.0f')} rows, {(companion.get('start') or '?')[:19]} to "
          f"{(companion.get('end') or '?')[:19]}" +
          (f", error: {companion['error']}" if companion.get("error") else ""))

