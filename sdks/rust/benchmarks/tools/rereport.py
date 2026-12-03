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
Computes the Monitoring values of earlier Dataflow jobs again, while Cloud Monitoring keeps
their series (6 weeks).

`--report-dir` reads the results.json of a report of dataflow_job.py. It reads the job and the
Monitoring series of each run again and writes results.json and report.md to
`<dir>/rereport/`. The values from the Dataflow API stay, and the SDK of each container comes
from the container names of the earlier record.

`--job-ids` reads a job list with one
`<label>\\t<job_id>[\\t<host>\\t<io>\\t<workload>\\t<kafka_cluster>]` per line. For each job, it
reads the job, its metrics, its worker logs, its Monitoring series and the load of its Kafka
cluster. It writes index.json (one record for each job) and index.md to `--out-dir`.
"""

import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import urllib.error
from typing import Any, Dict, List, Mapping, Sequence

from gcp import dataflow_api, monitoring, monitoring_stats
from reporting import io as io_report, summary, tables as report

NAMED_CONTAINER = re.compile(r"^(sdk-\d+-\d+) \((.+)\)$")
MISSING_FLAG = "no Monitoring data for"
# The I/O benchmarks give all their user metrics these names (see io_report.py).
BATCH_IO = {"namespace": "e2e", "rows": "rows", "latency": "latency_ms",
            "buckets": "latency_le_"}
FETCH_ERRORS = (urllib.error.URLError, OSError, subprocess.CalledProcessError)


def sdks_of(memory: Mapping[str, Any]) -> Dict[str, str]:
  """The SDK of each SDK container, from record names such as `sdk-0-0 (rust)`."""
  return {m.group(1): m.group(2) for name in memory if (m := NAMED_CONTAINER.match(name))}


def rereport_run(run: Dict[str, Any], details: Dict[str, Any],
                 raw: Dict[str, monitoring.Series]) -> Dict[str, Any]:
  """A run of an earlier results.json with the Monitoring values of new series.

  The values from the Dataflow API stay. The SDK of each container comes from the names in
  the earlier record.
  """
  job, old = details["job"], run.get("metrics", {})
  machine = dataflow_api.machine_type(job)
  watched = monitoring_stats.summarize(raw, machine, old.get("total_vcpu_s"), old.get("counter_total"),
                                 run.get("start") or job.get("startTime") or job.get("createTime"))
  fields = summary.monitoring_fields(watched, sdks_of(run.get("memory", {})))
  stale = {*monitoring_stats.METRIC_KEYS, "rightsized_memory_gib", "machine_to_sustained_memory_ratio"}
  metrics = {**{k: v for k, v in old.items() if k not in stale}, **watched["metrics"]}
  return {**run, **fields, **summary.sized(metrics, fields["memory_stats"], machine)}


def rereport_flags(old: Sequence[str], runs: Sequence[Dict[str, Any]]) -> List[str]:
  """The flags of an earlier report, with the missing Monitoring data of the new series."""
  missing = [f"Round {run['round']} {run['variant']}: {MISSING_FLAG} "
             f"{', '.join(run['monitoring_missing'])}"
             for run in runs if run.get("monitoring_missing")]
  return [f for f in old if MISSING_FLAG not in f] + missing


def rereport(args: argparse.Namespace) -> None:
  """Writes `<report dir>/rereport/` from the results.json of the directory and new series."""
  results = report.load(os.path.join(args.report_dir, "results.json"))
  config = results["config"]
  project = config.get("project") or args.project
  region = config.get("region") or args.region
  counter, namespace = config.get("counter"), summary.io_namespace(config.get("io"))
  runs = []
  for run in results["runs"]:
    if not run.get("job_id") or not run.get("start"):
      runs.append(run)
      continue
    try:
      details = dataflow_api.fetch(project, region, run["job_id"])
      raw = summary.collect_monitoring(project, details, counter, 0, namespace)
    except FETCH_ERRORS as error:
      print(f"Keep the earlier values of {run['job_id']}: {error}", flush=True)
      runs.append(run)
      continue
    runs.append(rereport_run(run, details, raw))
  medians = report.medians(summary.measured(runs), summary.SECTIONS)
  out = {**results, "runs": runs, "medians": medians,
         "flags": rereport_flags(results.get("flags", []), runs),
         "rereport": datetime.datetime.now().isoformat(timespec="seconds")}
  report.write(os.path.join(args.report_dir, "rereport"), out,
               summary.render(out, report.load(args.compare_to)))


def read_job_ids(text: str) -> List[Dict[str, str]]:
  """The jobs of a job list, one per line:
  `<label>\\t<job_id>[\\t<host>\\t<io>\\t<workload>\\t<kafka_cluster>]`.

  `#` starts a comment.
  """
  jobs = []
  for number, line in enumerate(text.splitlines(), 1):
    fields = [f.strip() for f in re.split(r"^#|\s#(?:\s|$)", line, maxsplit=1)[0].split("\t")]
    if not any(fields):
      continue
    if len(fields) < 2 or not fields[0] or not fields[1]:
      raise ValueError(f"Line {number} needs a label and a job id, separated by a tab: {line!r}")
    label, job_id, host, io, workload, cluster = (fields + [""] * 6)[:6]
    jobs.append({"label": label, "job_id": job_id, "host": host, "io": io, "workload": workload,
                 "kafka_cluster": cluster})
  return jobs


def batch_config(line: Mapping[str, str], job: Mapping[str, Any]) -> io_report.Config:
  """The io_report.py configuration of a job of a job list."""
  return {**BATCH_IO, "pipeline": line["host"],
          "streaming": job.get("type") == "JOB_TYPE_STREAMING",
          **({"kafka_cluster": line["kafka_cluster"]} if line.get("kafka_cluster") else {})}


def index_record(line: Mapping[str, str], record: Mapping[str, Any]) -> Dict[str, Any]:
  """The record of a job of a job list in index.json, without the step times and messages."""
  dropped = ("steps", "warnings", "labels")
  return {**line, **{k: v for k, v in record.items() if k not in dropped}}


def index_markdown(records: Sequence[Dict[str, Any]]) -> List[str]:
  """A table with one row for each job of index.json."""
  def row(r: Dict[str, Any]) -> List[str]:
    m = r.get("metrics", {})
    memory = " / ".join(report.fmt(m.get(f"{k}_pipeline_memory_mib"), ",.0f")
                        for k in ("typical", "sustained", "peak"))
    return [r["label"], r.get("workload") or "-", r.get("host") or "-", r.get("io") or "-",
            r.get("error") or r.get("state") or "?", (r.get("workers") or {}).get("summary") or "-",
            memory, report.fmt(m.get("cpu_imbalance"), ".2f"),
            report.fmt(m.get("rate_p50_per_s"), ",.0f"),
            report.fmt(m.get("kafka_cluster_cpu_max_pct"), ".0f"),
            f"{r.get('machine_type') or '?'} → {r.get('rightsized_machine') or '-'}", r["job_id"]]
  header = ["Label", "Workload", "Host", "I/O", "State", "Workers over time",
            "Pipeline memory per worker (MiB, typical / sustained / peak)", "CPU imbalance",
            "Rows/s p50 of minutes", "Kafka cluster CPU max (%)", "Machine → right-sized", "Job"]
  return ["# Re-report of Dataflow jobs", "", *report.table(header, (row(r) for r in records))]


def rereport_jobs(args: argparse.Namespace) -> None:
  """Writes index.json and index.md for the jobs of a job list, from new API and Monitoring
  data."""
  with open(args.job_ids) as f:
    jobs = read_job_ids(f.read())
  records = []
  for line in jobs:
    try:
      details = dataflow_api.fetch(args.project, args.region, line["job_id"])
      cfg = batch_config(line, details["job"])
      details["monitoring"] = summary.collect_monitoring(args.project, details, cfg["rows"],
                                                              0, cfg["namespace"])
      token = dataflow_api.access_token()
      details["io"] = io_report.collect(
          args.project, token, details, cfg,
          lambda query: monitoring.time_series(args.project, token, query))
    except FETCH_ERRORS as error:
      records.append({**line, "error": f"no data: {error}"})
      continue
    records.append(index_record(line, summary.summarize(details, "", cfg["rows"], cfg)))
  os.makedirs(args.out_dir, exist_ok=True)
  with open(os.path.join(args.out_dir, "index.json"), "w") as f:
    json.dump(records, f, indent=2, sort_keys=True)
  markdown = index_markdown(records)
  with open(os.path.join(args.out_dir, "index.md"), "w") as f:
    f.write("\n".join(markdown) + "\n")
  print("\n".join(markdown))
  print(f"\nResults written to: {args.out_dir}")


def main(argv: Sequence[str]) -> None:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--project", help="The project of the jobs, when results.json has none.")
  parser.add_argument("--region", default="us-central1",
                      help="The region of the jobs, when results.json has none.")
  source = parser.add_mutually_exclusive_group(required=True)
  source.add_argument("--report-dir", help="A report directory with a results.json.")
  source.add_argument("--job-ids", help="A job list, see above.")
  parser.add_argument("--out-dir", help="The directory of index.json and index.md, for --job-ids.")
  parser.add_argument("--compare-to", help="An earlier results.json, for --report-dir.")
  args = parser.parse_args(argv)
  if args.job_ids and not (args.project and args.out_dir):
    parser.error("--job-ids needs --project and --out-dir")
  (rereport_jobs if args.job_ids else rereport)(args)


if __name__ == "__main__":
  main(sys.argv[1:])
