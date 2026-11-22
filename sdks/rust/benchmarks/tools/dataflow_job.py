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
Runs Dataflow benchmark jobs and reports their metrics.

`run` starts the launch command of each variant (see report.py) for some rounds. The rounds
run one after the other. The jobs of one round start together, so they share the conditions
of the region. The script gives each job its name and labels through the placeholders
{job_name}, {labels} (`k=v,k=v`), {labels_json} and {labels_args} of the launch command (see
run_values). It finds the job by its name through the Dataflow API, so the launcher of any
SDK works. While the job runs, the script records the CPU platform of its worker VMs. After
the job, it reads the job, its metrics, its messages and its Cloud Monitoring series, and
writes results.json and report.md.

A variant can also have "before" (a command that runs before each job, with the same
placeholders), "labels" (more job labels), "settings" (variant settings for the report and
fairness checks), "wait" (what to do after a launcher that does not wait for its job, see
job_wait.py) and "after" (a command that runs after each job, with the same placeholders, for
example a check of the output). With --io, the report also has the metrics of the I/O
benchmarks (see io_report.py).

With --producer, each round starts a companion load job when the measured jobs run. With
--shared-producer, the runs of several tasks on this host share one companion. results.json
holds the record of each companion. When the companion fails, the round fails and the medians
leave it out.

`fetch` prints the same record of jobs that ran before, without the CPU platform.

The total vCPU time includes worker startup and idle autoscaled workers. Used vCPU time leaves
them out. Step wall time (`ExecutionTime_ProcessElement`) counts waiting in `poll()`, so use
`profilePrism` to compare two builds.

The memory of a container and of the pipeline has typical, sustained and peak values (see
monitoring.py and memory_report.py). Each run record keeps the compact Monitoring series in
"series", so a later analysis needs no Monitoring query. rereport.py computes the Monitoring
values of earlier jobs again.
"""


import argparse
import datetime
import json
import os
import sys
import time
from typing import Any, Dict, Sequence

from gcp import dataflow_api, runner
from reporting import summary, tables as report

def run(args: argparse.Namespace) -> None:
  variants = report.load_variants(args.variants)
  producer = runner.load_producer(getattr(args, "producer", None))
  runner.prepare(args, list(variants) + ([producer] if producer else []))
  if args.prepare_only:
    return
  runs, companions = [], []
  for round_number in range(1, args.runs + 1):
    run_id = int(time.time())
    for variant in variants:
      values = runner.values_of(args, variant, round_number, run_id)
      command = report.expand(variant, values)
      before_command = report.expand({"argv": variant["before"]}, values) \
          if variant.get("before") else None
      after_command = report.expand({"argv": variant["after"]}, values) \
          if variant.get("after") else None
      print(f"Round {round_number}, {variant['label']}: "
            f"{report.show(command, variant['cwd'], variant.get('env'))}\n"
            + (f"  before: {report.show(before_command, variant['cwd'])}\n"
               if before_command else "")
            + f"  while it runs: {' '.join(dataflow_api.platform_command(args.project, values['job_name']))}" +
            (f"\n  wait: {json.dumps(variant['wait'])}" if variant.get("wait") is not None else "") +
            (f"\n  after: {report.show(after_command, variant['cwd'])}" if after_command else ""),
            flush=True)
    if producer:
      p_values = runner.values_of(args, producer, round_number, run_id)
      p_cmd = report.expand(producer, p_values)
      print(f"Round {round_number}, companion {producer['label']}: "
            f"{report.show(p_cmd, producer['cwd'], producer.get('env'))}" +
            (f"\n  wait: {json.dumps(producer['wait'])}" if producer.get("wait") is not None else ""),
            flush=True)
    if args.dry_run:
      continue
    os.makedirs(args.out_dir, exist_ok=True)
    records, companion = runner.run_round(args, variants, producer, round_number, run_id)
    runs += records
    companions += [companion] if companion else []
  if args.dry_run:
    return
  variant_settings = {v["label"]: v["settings"] for v in variants if v.get("settings")}
  results = {
      "task": args.task,
      "created": datetime.datetime.now().isoformat(timespec="seconds"),
      "config": {"description": args.describe, "runs": args.runs,
                 "count_name": args.count_name, "counter": args.counter,
                 "current": args.current, "io": args.io,
                 "project": args.project, "region": args.region,
                 "variants": {v["label"]: v.get("describe", v["cwd"]) for v in variants},
                 **({"variant_settings": variant_settings} if variant_settings else {})},
      "runs": runs,
      "companions": companions,
      "medians": report.medians(summary.measured(runs), summary.SECTIONS),
      "flags": summary.flags(runs, args.workers),
  }
  report.write(args.out_dir, results, summary.render(results, report.load(args.compare_to)))


def main(argv: Sequence[str]) -> None:
  parser = argparse.ArgumentParser(description=__doc__)
  commands = parser.add_subparsers(dest="command", required=True)
  for name in ("run", "fetch"):
    sub = commands.add_parser(name)
    sub.add_argument("--project", required=True)
    sub.add_argument("--region", default="us-central1")
    sub.add_argument("--count-output", default="",
                     help="Part of the name of the output whose elements the report counts.")
    sub.add_argument("--counter", help="A user counter whose rate the report gives.")
    sub.add_argument("--monitoring-wait", type=float, default=360,
                     help="Seconds to wait for Cloud Monitoring data after the job.")
    sub.add_argument("--io", type=json.loads, help="JSON configuration of io_report.py.")
  run_parser, fetch_parser = commands.choices["run"], commands.choices["fetch"]
  run_parser.add_argument("--task", required=True, help="The benchmark, for names and labels.")
  run_parser.add_argument("--name-prefix", help="The start of the job names. Default: the task.")
  run_parser.add_argument("--out-dir", required=True)
  run_parser.add_argument("--variants", required=True,
                          help="JSON file of the variants. The jobs of a round start together.")
  run_parser.add_argument("--producer",
                          help="JSON file of an optional companion load job started per round.")
  run_parser.add_argument("--shared-producer",
                          help="Directory of a companion producer that several runs share.")
  run_parser.add_argument("--shared-tasks", type=int, default=2,
                          help="The runs that share --shared-producer.")
  run_parser.add_argument("--runs", type=int, default=3)
  run_parser.add_argument("--current", default=report.CURRENT,
                          help="The variant that the report compares with the others.")
  run_parser.add_argument("--workers", type=int, default=1,
                          help="The workers of a job. The report flags a job with more.")
  run_parser.add_argument("--count-name", default="elements", help="For example: words.")
  run_parser.add_argument("--describe", default="", help="A line for the report.")
  run_parser.add_argument("--compare-to", help="An earlier results.json.")
  run_parser.add_argument("--dry-run", action="store_true", help="Print the commands only.")
  run_parser.add_argument("--prepare-only", action="store_true",
                          help="Run the prepare commands and stop before the rounds.")
  fetch_parser.add_argument("jobs", nargs="+")
  args = parser.parse_args(argv)
  if args.command == "run":
    run(args)
    return
  records = []
  for job_id in args.jobs:
    details = dataflow_api.fetch(args.project, args.region, job_id)
    details["monitoring"] = summary.collect_monitoring(args.project, details, args.counter, 0,
                                               summary.io_namespace(args.io))
    if args.io:
      details["io"] = summary.collect_io(args, details)
    records.append(summary.summarize(details, args.count_output, args.counter, args.io))
  print(json.dumps(records, indent=2))


if __name__ == "__main__":
  main(sys.argv[1:])
