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
"""Creates, deletes, and checks Bigtable benchmark tables."""

import argparse
import sys
from typing import Any, Callable, Sequence, Tuple


def default_open_table(project: str, instance_id: str, table_id: str) -> Tuple[Any, Any]:
  """Returns `(table, MaxVersionsGCRule)` from `google.cloud.bigtable`."""
  from google.cloud import bigtable
  from google.cloud.bigtable import column_family

  client = bigtable.Client(project=project, admin=True)
  table = client.instance(instance_id).table(table_id)
  return table, column_family.MaxVersionsGCRule


def create_table(table: Any, max_versions_rule: Any, table_id: str, family: str,
                 max_versions: int, recreate: bool) -> None:
  """Creates a fresh Bigtable table with one column family."""
  if table.exists():
    if not recreate:
      sys.exit(f"Bigtable table {table_id} already exists")
    table.delete()
  table.create(column_families={family: max_versions_rule(max_versions)})
  print(f"Created {table_id} ({family}:max_versions={max_versions})")


def drop_table(table: Any, table_id: str) -> None:
  """Deletes a Bigtable table when it exists."""
  if not table.exists():
    print(f"Bigtable table {table_id} does not exist")
    return
  table.delete()
  print(f"Dropped {table_id}")


def verify_single_version(table: Any, max_versions_rule: Any, table_id: str) -> None:
  """Checks that the table exists and caps every column family at one cell version."""
  if not table.exists():
    sys.exit(f"Bigtable table {table_id} does not exist")
  families = table.list_column_families()
  if not families:
    sys.exit(f"Bigtable table {table_id} has no column families")
  for name, family in sorted(families.items()):
    rule = family.gc_rule
    if not isinstance(rule, max_versions_rule) or rule.max_num_versions != 1:
      sys.exit(f"{table_id}: column family {name} must use max_versions=1, got {rule!r}")
  print(f"{table_id}: verified single-version families ({', '.join(sorted(families))})")


def main(argv: Sequence[str],
         open_table: Callable[[str, str, str], Tuple[Any, Any]] = default_open_table) -> None:
  parser = argparse.ArgumentParser(description=__doc__)
  commands = parser.add_subparsers(dest="command", required=True)
  for name in ("create", "drop", "verify-single-version"):
    sub = commands.add_parser(name)
    sub.add_argument("--project", required=True)
    sub.add_argument("--instance", required=True)
    sub.add_argument("--table", required=True)
  create_parser = commands.choices["create"]
  create_parser.add_argument("--family", default="cf")
  create_parser.add_argument("--max_versions", type=int, default=1)
  create_parser.add_argument("--recreate", action="store_true")
  args = parser.parse_args(argv)
  table, max_versions_rule = open_table(args.project, args.instance, args.table)
  if args.command == "create":
    create_table(table, max_versions_rule, args.table, args.family, args.max_versions,
                 args.recreate)
  elif args.command == "drop":
    drop_table(table, args.table)
  else:
    verify_single_version(table, max_versions_rule, args.table)


if __name__ == "__main__":
  main(sys.argv[1:])
