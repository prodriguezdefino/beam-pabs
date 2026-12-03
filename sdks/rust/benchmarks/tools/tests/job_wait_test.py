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

import contextlib
import io
import unittest
from gcp import job_wait


def job(state, name="j"):
  return {"id": "1", "name": name, "currentState": f"JOB_STATE_{state}"}


class Clock:
  """A clock that each sleep moves forward."""

  def __init__(self):
    self.now = 0.0

  def sleep(self, seconds):
    self.now += seconds


def run_wait(spec, states, rows=lambda j: None):
  """Waits through `states` (one for each poll) and returns the result and the drains."""
  clock, drains, polls = Clock(), [], iter(states)
  with contextlib.redirect_stdout(io.StringIO()):
    result = job_wait.wait(spec, lambda: next(polls), rows, drains.append, sleep=clock.sleep,
                           clock=lambda: clock.now)
  return result, drains, clock.now


class TestJobWait(unittest.TestCase):
  def test_drain_due(self):
    self.assertTrue(job_wait.drain_due({"expected_rows": 10}, "JOB_STATE_RUNNING", 10, 0))
    self.assertFalse(job_wait.drain_due({"expected_rows": 10}, "JOB_STATE_RUNNING", 9, 0))
    self.assertFalse(job_wait.drain_due({"expected_rows": 10}, "JOB_STATE_RUNNING", None, 0))
    self.assertTrue(job_wait.drain_due({"drain_after_seconds": 60}, "JOB_STATE_RUNNING", None, 60))
    self.assertFalse(job_wait.drain_due({"drain_after_seconds": 60}, "JOB_STATE_PENDING", 0, 99))
    self.assertFalse(job_wait.drain_due({}, "JOB_STATE_RUNNING", 99, 99))

  def test_batch_job_waits_until_done(self):
    result, drains, waited = run_wait({"async": True},
                                      [None, job("PENDING"), job("RUNNING"), job("DONE")])
    self.assertEqual(result, {"job": job("DONE"), "error": None})
    self.assertEqual(drains, [])
    self.assertEqual(waited, 3 * job_wait.POLL_SECONDS)

  def test_streaming_job_drains_once_at_the_expected_rows(self):
    rows = iter([5, 20, 20, 20])
    result, drains, _ = run_wait({"async": True, "expected_rows": 20},
                                 [job("RUNNING"), job("RUNNING"), job("DRAINING"),
                                  job("DRAINED")], lambda j: next(rows))
    self.assertEqual(len(drains), 1)
    self.assertIsNone(result["error"])

  def test_streaming_job_drains_after_the_time(self):
    states = [job("RUNNING")] * 4 + [job("DRAINED")]
    _, drains, _ = run_wait({"async": True, "drain_after_seconds": 90}, states)
    self.assertEqual(len(drains), 1)

  def test_streaming_job_loses_one_worker_once_after_the_time(self):
    clock, kills, drains = Clock(), [], []
    polls = iter([job("RUNNING")] * 5 + [job("DRAINED")])
    with contextlib.redirect_stdout(io.StringIO()):
      result = job_wait.wait({"async": True, "kill_worker_after_seconds": 60,
                              "drain_after_seconds": 120},
                             lambda: next(polls), lambda j: None, drains.append,
                             kill=kills.append, sleep=clock.sleep, clock=lambda: clock.now)
    self.assertEqual(kills, [job("RUNNING")])
    self.assertEqual(len(drains), 1)
    self.assertIsNone(result["error"])

  def test_errors(self):
    result, _, _ = run_wait({"async": True}, [job("FAILED")])
    self.assertEqual(result["error"], "job ended in JOB_STATE_FAILED")
    result, _, _ = run_wait({"async": True, "expected_rows": 20}, [job("CANCELLED")],
                            lambda j: 3)
    self.assertEqual(result["error"], "job ended with 3 rows, expected 20")
    result, _, waited = run_wait({"async": True}, iter(lambda: None, 1))
    self.assertEqual(result, {"job": None, "error": "the job did not appear"})
    self.assertEqual(waited, job_wait.FIND_SECONDS)

  def test_a_lost_lookup_keeps_the_last_job(self):
    result, _, _ = run_wait({"async": True}, [job("RUNNING"), None, job("DONE")])
    self.assertEqual(result["job"], job("DONE"))

  def test_batch_job_is_checked_but_not_drained(self):
    batch = lambda state: {**job(state), "type": "JOB_TYPE_BATCH"}
    result, drains, _ = run_wait({"expected_rows": 10},
                                 [batch("RUNNING"), batch("DONE")], lambda j: 10)
    self.assertEqual((drains, result["error"]), ([], None))
    over, _, _ = run_wait({"expected_rows": 10}, [batch("DONE")], lambda j: 12)
    self.assertEqual(over["error"], "job ended with 12 rows, expected 10")

  def test_a_failed_counter_read_is_read_again_once(self):
    batch = {**job("DONE"), "type": "JOB_TYPE_BATCH"}
    reads = iter([None, 10])
    result, _, _ = run_wait({"expected_rows": 10}, [batch], lambda j: next(reads))
    self.assertIsNone(result["error"])

  def test_an_unknown_row_count_is_not_zero_rows(self):
    batch = {**job("DONE"), "type": "JOB_TYPE_BATCH"}
    result, _, _ = run_wait({"expected_rows": 10}, [batch], lambda j: None)
    self.assertEqual(result["error"],
                     "job ended, but its row counter could not be read (expected 10)")
    zero, _, _ = run_wait({"expected_rows": 10}, [batch], lambda j: 0.0)
    self.assertEqual(zero["error"], "job ended with 0 rows, expected 10")

  def test_drains_after_producer_finishes(self):
    clock, drains, ready = Clock(), [], []
    polls = iter([job("PENDING"), job("RUNNING"), job("RUNNING"), job("RUNNING"), job("DRAINED")])
    producer_done = {"at": None}

    def on_poll():
      if clock.now == 60.0:
        producer_done["at"] = 60.0

    with contextlib.redirect_stdout(io.StringIO()):
      result = job_wait.wait({"drain_after_producer_seconds": 30},
                             lambda: next(polls), lambda j: None, drains.append,
                             on_poll=on_poll, on_running=lambda: ready.append(clock.now),
                             producer_done_at=lambda: producer_done["at"],
                             sleep=clock.sleep, clock=lambda: clock.now)
    self.assertEqual(ready, [30.0])
    self.assertEqual(len(drains), 1)
    self.assertIsNone(result["error"])

  def test_failed_drain_retries_on_next_poll(self):
    clock, attempts = Clock(), []
    outcomes = iter([False, True])
    polls = iter([job("RUNNING"), job("RUNNING"), job("RUNNING"), job("DRAINING"), job("DRAINED")])

    def drain(j):
      attempts.append(j["id"])
      return next(outcomes)

    with contextlib.redirect_stdout(io.StringIO()):
      result = job_wait.wait({"drain_after_seconds": 30}, lambda: next(polls), lambda j: None,
                             drain, sleep=clock.sleep, clock=lambda: clock.now)
    self.assertEqual(attempts, ["1", "1"])
    self.assertIsNone(result["error"])


if __name__ == "__main__":
  unittest.main()
