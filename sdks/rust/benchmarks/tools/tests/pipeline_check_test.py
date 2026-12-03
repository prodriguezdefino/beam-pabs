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
import types
import unittest

import pipeline_check


def _fake_pipeline(images):
  envs = {
      f"env_{i}": types.SimpleNamespace(
          urn=pipeline_check.DOCKER_ENV_URN, payload=img.encode("utf-8"))
      for i, img in enumerate(images)
  }
  proto = types.SimpleNamespace(
      components=types.SimpleNamespace(environments=envs))
  return types.SimpleNamespace(to_runner_api=lambda: proto)


class TestPipelineCheck(unittest.TestCase):

  def test_accepts_rust_sdk_image(self):
    p = _fake_pipeline([
        "example.invalid/beam_python_sdk:test",
        "example.invalid/beam_rust_gcp_expansion_service:test",
    ])
    pipeline_check.check_rust_environment(
        p, decode_image=lambda payload: payload.decode("utf-8"))

  def test_rejects_non_rust_image_even_when_registry_contains_rust(self):
    p = _fake_pipeline([
        "example.invalid/rust-project/beam_python_sdk:test",
        "example.invalid/rust-project/beam_java_sdk:test",
    ])
    with self.assertRaisesRegex(RuntimeError, "Expected a Rust SDK image"):
      pipeline_check.check_rust_environment(
          p, decode_image=lambda payload: payload.decode("utf-8"))


if __name__ == "__main__":
  unittest.main()
