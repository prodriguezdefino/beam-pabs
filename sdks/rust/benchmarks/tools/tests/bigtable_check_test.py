#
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
#

import contextlib
import io
import types
import unittest

from checks import bigtable


class FakeRule:
  def __init__(self, max_num_versions):
    self.max_num_versions = max_num_versions


class FakeTable:
  def __init__(self, present=False, families=None):
    self.present = present
    self.families = families or {}
    self.calls = []

  def exists(self):
    return self.present

  def delete(self):
    self.calls.append("delete")
    self.present = False

  def create(self, column_families=None):
    self.calls.append(("create", column_families))
    self.present = True
    self.families = {
        name: types.SimpleNamespace(gc_rule=rule)
        for name, rule in (column_families or {}).items()
    }

  def list_column_families(self):
    return self.families


class CheckBigtableTableTest(unittest.TestCase):
  def run_cli(self, table, argv):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      bigtable.main(argv, open_table=lambda p, i, t: (table, FakeRule))
    return buf.getvalue()

  def test_create_new_table(self):
    table = FakeTable(present=False)
    out = self.run_cli(table, ["create", "--project", "p", "--instance", "i", "--table", "t1"])
    self.assertIn("Created t1 (cf:max_versions=1)", out)
    self.assertEqual(table.calls[0][0], "create")
    self.assertEqual(table.calls[0][1]["cf"].max_num_versions, 1)

  def test_create_rejects_existing_table_without_recreate(self):
    table = FakeTable(present=True)
    with self.assertRaises(SystemExit):
      self.run_cli(table, ["create", "--project", "p", "--instance", "i", "--table", "t1"])
    self.assertEqual(table.calls, [])

  def test_create_recreates_existing_table(self):
    table = FakeTable(present=True)
    self.run_cli(table, ["create", "--project", "p", "--instance", "i", "--table", "t1",
                         "--recreate"])
    self.assertEqual(table.calls[0], "delete")
    self.assertEqual(table.calls[1][0], "create")

  def test_drop_existing_and_missing(self):
    table = FakeTable(present=True)
    out = self.run_cli(table, ["drop", "--project", "p", "--instance", "i", "--table", "t1"])
    self.assertIn("Dropped t1", out)
    self.assertEqual(table.calls, ["delete"])
    out_missing = self.run_cli(table, ["drop", "--project", "p", "--instance", "i",
                                       "--table", "t1"])
    self.assertIn("does not exist", out_missing)

  def test_verify_single_version_accepts_max_versions_1(self):
    table = FakeTable(present=True,
                      families={"cf": types.SimpleNamespace(gc_rule=FakeRule(1))})
    out = self.run_cli(table, ["verify-single-version", "--project", "p", "--instance", "i",
                               "--table", "t1"])
    self.assertIn("verified single-version families (cf)", out)

  def test_verify_single_version_rejects_missing_or_multi_version(self):
    missing = FakeTable(present=False)
    with self.assertRaises(SystemExit):
      self.run_cli(missing, ["verify-single-version", "--project", "p", "--instance", "i",
                             "--table", "t1"])
    multi = FakeTable(present=True,
                      families={"cf": types.SimpleNamespace(gc_rule=FakeRule(2))})
    with self.assertRaises(SystemExit):
      self.run_cli(multi, ["verify-single-version", "--project", "p", "--instance", "i",
                           "--table", "t1"])
    unlimited = FakeTable(present=True, families={"cf": types.SimpleNamespace(gc_rule=None)})
    with self.assertRaises(SystemExit):
      self.run_cli(unlimited, ["verify-single-version", "--project", "p", "--instance", "i",
                               "--table", "t1"])


if __name__ == "__main__":
  unittest.main()
