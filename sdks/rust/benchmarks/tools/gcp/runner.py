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
Job submission, companion producer coordination and round execution on Dataflow.
"""

import argparse
import concurrent.futures
import datetime
import json
import os
import re
import shutil
import subprocess
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from gcp import dataflow_api, job_wait
from reporting import summary, tables as report

POLL_SECONDS = 30
MAX_NAME = 63

def label_value(text: str) -> str:
  """A valid Dataflow label value or job name part: lowercase letters, digits and hyphens."""
  return re.sub(r"[^a-z0-9-]", "-", re.sub(r"(?<=[a-z0-9])([A-Z])", r"-\1", text).lower())


def run_values(task: str, label: str, round_number: int, run_id: int,
               more_labels: Optional[Dict[str, Any]] = None,
               prefix: Optional[str] = None) -> Dict[str, Any]:
  """The placeholder values of one job: its name and its labels.

  The job name is `<prefix>-<variant>-r<round>-<run_id>`, at most 63 characters, so it fits
  the VM label of the job. `prefix` defaults to the task. The labels are the standard labels
  and `more_labels` (the "labels" of the variant). They have four forms: {labels} is
  `k=v,k=v`, which the Rust runner reads from one --labels flag; {labels_json} is a JSON
  object; {labels_args} is one `--labels=k=v` argument for each label, for the Python SDK.
  {job_name_underscore} is the job name with underscores, for example for a table name.
  """
  standard = {"benchmark": label_value(task), "variant": label_value(label),
              "round": str(round_number), "run_id": str(run_id)}
  labels = {**{k: label_value(str(v))[:MAX_NAME] for k, v in (more_labels or {}).items()},
            **standard}
  suffix = f"-r{round_number}-{run_id}"
  head = f"{label_value(prefix) if prefix else standard['benchmark']}-{standard['variant']}"
  name = head[:MAX_NAME - len(suffix)].rstrip("-") + suffix
  return {
      "job_name": name,
      "job_name_underscore": name.replace("-", "_"),
      "labels": ",".join(f"{k}={v}" for k, v in labels.items()),
      "labels_json": json.dumps(labels, separators=(",", ":")),
      "labels_args": [f"--labels={k}={v}" for k, v in labels.items()],
  }


def values_of(args: argparse.Namespace, variant: report.Variant, round_number: int,
              run_id: int) -> Dict[str, Any]:
  return {**run_values(args.task, variant["label"], round_number, run_id,
                       variant.get("labels"), args.name_prefix), "out_dir": args.out_dir}


def run_hook(variant: report.Variant, field: str, values: Dict[str, Any],
             base: str) -> Optional[str]:
  """Runs a per-job `"before"` or `"after"` hook command of a variant. An error, or None."""
  if not variant.get(field):
    return None
  log = f"{base}-{field}.log"
  with open(log, "w") as out:
    code = subprocess.run(report.expand({"argv": variant[field]}, values), cwd=variant["cwd"],
                          env=report.environment(variant), stdout=out,
                          stderr=subprocess.STDOUT).returncode
  return f"the {field} command failed, see {log}" if code else None


def poll_running_drain(state: Dict[str, Any], job: Optional[Dict[str, Any]],
                       drain_running: Optional[float], name: str,
                       on_running: Callable[[], None],
                       drain_fn: Callable[[str], None],
                       now: float) -> None:
  """Drains a job whose launcher blocks, once it has been RUNNING for `drain_running` s."""
  if drain_running is None or state["drained"] or not job:
    return
  if job.get("currentState") != "JOB_STATE_RUNNING":
    return
  if state["running_since"] is None:
    state["running_since"] = now
    on_running()
  if now - state["running_since"] >= float(drain_running):
    print(f"Drain {name} after {now - state['running_since']:.0f} s RUNNING", flush=True)
    drain_fn(job["id"])
    state["drained"] = True


def launch(args: argparse.Namespace, variant: report.Variant, round_number: int,
           run_id: int, on_running: Callable[[], None] = lambda: None,
           producer_done_at: Callable[[], Optional[float]] = lambda: None) -> Dict[str, Any]:
  """Runs one job to its end and returns its record. See job_wait.py for the "wait" field."""
  label, spec = variant["label"], variant.get("wait")
  values = values_of(args, variant, round_number, run_id)
  name = values["job_name"]
  base = os.path.join(args.out_dir, f"{label}-r{round_number}")
  before_error = run_hook(variant, "before", values, base)
  if before_error:
    on_running()
    return {"round": round_number, "variant": label, "job_name": name, "launcher_exit": 1,
            "platforms": [], "error": before_error, "metrics": {}}
  platforms: Set[str] = set()
  job = None
  drain_state: Dict[str, Any] = {"running_since": None, "drained": False}
  drain_running = (spec or {}).get("drain_running_after_seconds")
  launched = datetime.datetime.now(datetime.timezone.utc)
  lookup = lambda: dataflow_api.find_job(dataflow_api.list_jobs(args.project, args.region, name),
                                         name, launched)
  with open(f"{base}.log", "w") as out:
    process = subprocess.Popen(report.expand(variant, values), cwd=variant["cwd"],
                               env=report.environment(variant), stdout=out,
                               stderr=subprocess.STDOUT)
    while process.poll() is None:
      platforms |= dataflow_api.cpu_platforms(args.project, name)
      job = (dataflow_api.get_job(args.project, args.region, job["id"]) if job else lookup()) or job
      poll_running_drain(drain_state, job, drain_running, name, on_running,
                         lambda jid: dataflow_api.drain(args.project, args.region, jid),
                         time.time())
      try:
        process.wait(timeout=POLL_SECONDS)
      except subprocess.TimeoutExpired:
        pass
  record = {"round": round_number, "variant": label, "job_name": name,
            "launcher_exit": process.returncode, "platforms": sorted(platforms),
            **({"settings": variant["settings"]} if variant.get("settings") else {})}
  with open(f"{base}.log") as f:
    logged_id = dataflow_api.job_id_from_log(f.read())
  job = (job or (dataflow_api.get_job(args.project, args.region, logged_id) if logged_id else None)
         or lookup())
  waited: Dict[str, Any] = {}
  if (spec is not None and not spec.get("detach") and not drain_state["drained"]
      and process.returncode == 0):
    found = {"job": job}
    def poll() -> Optional[Dict[str, Any]]:
      platforms.update(dataflow_api.cpu_platforms(args.project, name))
      known = found["job"]
      found["job"] = (
          dataflow_api.get_job(args.project, args.region, known["id"]) if known else lookup()
      ) or known
      return found["job"]
    counter = spec.get("counter", "")
    namespace = spec.get("namespace") or summary.io_namespace(args.io)
    waited = job_wait.wait(
        spec, poll,
        lambda j: dataflow_api.counter_value(args.project, args.region, j["id"], counter,
                                             namespace),
        lambda j: dataflow_api.drain(args.project, args.region, j["id"]),
        on_running=on_running if drain_state["running_since"] is None else lambda: None,
        producer_done_at=producer_done_at,
        kill=lambda j: dataflow_api.kill_worker(args.project, j["id"]))
    job = waited["job"] or job
    record["platforms"] = sorted(platforms)
  elif drain_state["running_since"] is None:
    on_running()
  job_id = job["id"] if job else logged_id
  if not job_id:
    return {**record, "error": f"no job named {name}, see {base}.log", "metrics": {}}
  if spec is not None and spec.get("detach"):
    return {**record, "job_id": job_id, "state": "RUNNING", "error": "detached, no metrics",
            "metrics": {}}
  details = dataflow_api.fetch(args.project, args.region, job_id)
  details["monitoring"] = summary.collect_monitoring(args.project, details, args.counter,
                                             args.monitoring_wait, summary.io_namespace(args.io))
  if args.io:
    details["io"] = summary.collect_io(args, details)
  with open(f"{base}-job.json", "w") as f:
    json.dump(details, f, indent=2)
  rust_env_error = (
      dataflow_api.check_rust_environment(details["job"])
      if variant.get("expect_rust_env") else None)
  errors = [e for e in (waited.get("error"), rust_env_error,
                        run_hook(variant, "after", values, base)) if e]
  return {**record, **summary.summarize(details, args.count_output, args.counter, args.io),
          **({"error": "; ".join(errors)} if errors else {})}


def launch_companion(args: argparse.Namespace, producer: report.Variant, round_number: int,
                     run_id: int) -> Dict[str, Any]:
  """Starts the companion load job, waits for it to end and returns its record.

  The record has the job, its state, its start and end, and the `rows` of its counter. It has
  no metrics: the medians do not use it. "ended" is the time.time() of its end.
  """
  label = producer["label"]
  values = values_of(args, producer, round_number, run_id)
  name = values["job_name"]
  record: Dict[str, Any] = {"round": round_number, "variant": label, "job_name": name}
  base = os.path.join(args.out_dir, f"{label}-r{round_number}")
  launched = datetime.datetime.now(datetime.timezone.utc)
  lookup = lambda: dataflow_api.find_job(dataflow_api.list_jobs(args.project, args.region, name),
                                         name, launched)
  with open(f"{base}.log", "w") as out:
    code = subprocess.run(report.expand(producer, values), cwd=producer["cwd"],
                          env=report.environment(producer), stdout=out,
                          stderr=subprocess.STDOUT).returncode
  if code:
    return {**record, "ended": time.time(),
            "error": f"companion {label} failed to launch, see {base}.log"}
  with open(f"{base}.log") as f:
    logged_id = dataflow_api.job_id_from_log(f.read())
  found = {
      "job": (dataflow_api.get_job(args.project, args.region, logged_id) if logged_id else None)
             or lookup()
  }
  spec = producer.get("wait") or {}
  counter, namespace = spec.get("counter", ""), spec.get("namespace")

  def poll() -> Optional[Dict[str, Any]]:
    known = found["job"]
    found["job"] = (
        dataflow_api.get_job(args.project, args.region, known["id"]) if known else lookup()
    ) or known
    return found["job"]

  waited = job_wait.wait(
      spec, poll,
      lambda j: dataflow_api.counter_value(args.project, args.region, j["id"], counter, namespace),
      lambda j: dataflow_api.drain(args.project, args.region, j["id"]))
  job = waited["job"] or found["job"]
  if job:
    record.update(
        job_id=job.get("id"), state=job.get("currentState", "").replace("JOB_STATE_", ""),
        start=job.get("startTime") or job.get("createTime"),
        end=job.get("currentStateTime"),
        rows=dataflow_api.counter_value(args.project, args.region, job["id"], counter, namespace))
  return {**record, "ended": time.time(),
          **({"error": f"companion {label}: {waited['error']}"} if waited.get("error") else {})}


# A task that shares a producer waits this long for the other tasks to join.
SHARED_JOIN_SECONDS = 1800
SHARED_POLL_SECONDS = 5


def shared_companion(args: argparse.Namespace, producer: report.Variant, round_number: int,
                     run_id: int, sleep: Callable[[float], None] = time.sleep,
                     clock: Callable[[], float] = time.time) -> Dict[str, Any]:
  """Joins the companion producer that the tasks of --shared-producer share in this round.

  Each task adds a member file when its jobs run. The first task launches the producer when
  --shared-tasks members are there, and writes done.json with its record when it ends. The
  other tasks read done.json. Each task then drains its jobs after its own idle time.
  """
  root = os.path.join(args.shared_producer, f"r{round_number}")
  members, done = os.path.join(root, "members"), os.path.join(root, "done.json")
  failed = lambda error: {"round": round_number, "variant": producer["label"], "ended": clock(),
                          "error": error}
  os.makedirs(members, exist_ok=True)
  if os.path.exists(done):
    return failed(f"shared producer {root} ran before: use a new -PsharedProducer")
  open(os.path.join(members, str(os.getpid())), "w").close()
  try:
    os.mkdir(os.path.join(root, "owner"))
  except FileExistsError:
    load = float((producer.get("wait") or {}).get("drain_after_seconds") or 0)
    deadline = clock() + 2 * SHARED_JOIN_SECONDS + load
    while not os.path.exists(done) and clock() < deadline:
      sleep(SHARED_POLL_SECONDS)
    if not os.path.exists(done):
      return failed(f"the shared producer did not end, see {root}")
    with open(done) as f:
      return json.load(f)
  record = failed("the shared producer stopped")
  try:
    deadline = clock() + SHARED_JOIN_SECONDS
    while len(os.listdir(members)) < args.shared_tasks and clock() < deadline:
      sleep(SHARED_POLL_SECONDS)
    joined = len(os.listdir(members))
    record = launch_companion(args, producer, round_number, run_id) \
        if joined >= args.shared_tasks else \
        failed(f"{joined} of {args.shared_tasks} tasks joined the shared producer")
  finally:
    with open(f"{done}.tmp", "w") as f:
      json.dump({**record, "ended": record.get("ended", clock())}, f)
    os.replace(f"{done}.tmp", done)
  return record


def leave_shared(shared_dir: str, round_number: int) -> None:
  """Removes the member file of this task. The last task to leave removes the round."""
  root = os.path.join(shared_dir, f"r{round_number}")
  members = os.path.join(root, "members")
  try:
    os.remove(os.path.join(members, str(os.getpid())))
    if not os.listdir(members):
      shutil.rmtree(root, ignore_errors=True)
  except FileNotFoundError:
    pass


def prepare(args: argparse.Namespace, variants: Sequence[report.Variant]) -> None:
  """Runs the "prepare" command of each variant, one after the other, before the rounds.

  The command builds what the launch command needs, so the launches of a round only submit
  their jobs and start together. The {out_dir} placeholder is the output directory.
  """
  for variant in (v for v in variants if v.get("prepare")):
    values = {
        **run_values(getattr(args, "task", "bench"), variant["label"], 0, 0,
                     variant.get("labels"), getattr(args, "name_prefix", None)),
        "out_dir": args.out_dir,
    }
    command = report.expand({"argv": variant["prepare"]}, values)
    print(f"Prepare {variant['label']}: {report.show(command, variant['cwd'], variant.get('env'))}",
          flush=True)
    if args.dry_run:
      continue
    os.makedirs(args.out_dir, exist_ok=True)
    log = os.path.join(args.out_dir, f"{variant['label']}-prepare.log")
    with open(log, "w") as out:
      if subprocess.run(command, cwd=variant["cwd"], env=report.environment(variant),
                        stdout=out, stderr=subprocess.STDOUT).returncode:
        raise RuntimeError(f"The prepare command of {variant['label']} failed. See {log}.")


def load_producer(path: Optional[str]) -> Optional[report.Variant]:
  if not path:
    return None
  with open(path) as f:
    return json.load(f)


def wait_running(ready: Sequence[threading.Event],
                 jobs: Sequence[concurrent.futures.Future]) -> None:
  """Waits until each measured job runs, or its launch ends (for example on an error)."""
  for event, job in zip(ready, jobs):
    while not event.wait(SHARED_POLL_SECONDS) and not job.done():
      pass


def start_companion(args: argparse.Namespace, producer: report.Variant,
                    jobs: Sequence[concurrent.futures.Future], round_number: int,
                    run_id: int) -> Optional[Dict[str, Any]]:
  """The record of the companion of this round, or None when no measured job still runs."""
  try:
    if getattr(args, "shared_producer", None):
      return shared_companion(args, producer, round_number, run_id)
    if any(not job.done() for job in jobs):
      return launch_companion(args, producer, round_number, run_id)
    return None
  except Exception as error:  # pylint: disable=broad-except
    # The measured jobs wait for the end of the companion, so an error must end it too.
    return {"round": round_number, "variant": producer["label"], "ended": time.time(),
            "error": f"companion {producer['label']} failed: {error}"}


def run_round(args: argparse.Namespace, variants: Sequence[report.Variant],
              producer: Optional[report.Variant], round_number: int,
              run_id: int) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]]]:
  """Runs all measured variants of one round, plus the optional companion load job.

  Returns the records of the measured jobs and the record of the companion. When the
  companion fails, the round fails and the medians leave it out.
  """
  ready = [threading.Event() for _ in variants]
  producer_done: Dict[str, Optional[float]] = {"at": None}
  companion = None
  with concurrent.futures.ThreadPoolExecutor(len(variants)) as pool:
    jobs = [
        pool.submit(launch, args, variant, round_number, run_id, ready[index].set,
                    lambda: producer_done["at"])
        for index, variant in enumerate(variants)
    ]
    if producer:
      wait_running(ready, jobs)
      companion = start_companion(args, producer, jobs, round_number, run_id)
      # "ended" can come from another task of a shared producer.
      producer_done["at"] = (companion or {}).get("ended", time.time())
    records = [job.result() for job in jobs]
  if producer and getattr(args, "shared_producer", None):
    leave_shared(args.shared_producer, round_number)
  companion_error = (companion or {}).get("error")
  if companion_error:
    for record in records:
      record["error"] = "; ".join(e for e in (record.get("error"), companion_error) if e)
      record["round_failed"] = True
  return records, companion

