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
"""Shared helpers for Python Managed I/O tests against Rust expansion services."""

from contextlib import contextmanager
import os
import tempfile
import uuid

from apache_beam.portability import common_urns
from apache_beam.portability.api import beam_runner_api_pb2
import yaml

RUST_MANAGED_URN = b'beam:transform:managed:rust:v1'


def _image_name(image):
  return image.rsplit('/', 1)[-1].split('@', 1)[0].split(':', 1)[0]


def assert_rust_managed_graph(test_case, pipeline, expected_urns):
  """Checks that the expanded pipeline uses a Rust Docker image and Managed annotations."""
  proto = pipeline.to_runner_api()
  images = [
      beam_runner_api_pb2.DockerPayload.FromString(env.payload).container_image
      for env in proto.components.environments.values()
      if env.urn == common_urns.environments.DOCKER.urn
  ]
  names = [_image_name(img) for img in images]
  test_case.assertTrue(
      any(name.startswith('beam_rust') for name in names),
      f'Expected a Rust SDK image in pipeline proto, found: {images}')
  test_case.assertFalse(
      any(name.startswith('beam_java') for name in names),
      f'Unexpected Java SDK image in pipeline proto: {images}')
  underlying = {
      t.annotations['managed_underlying_transform_urn'].decode('utf-8')
      for t in proto.components.transforms.values()
      if t.annotations.get('schematransform_urn') == RUST_MANAGED_URN
      and 'managed_underlying_transform_urn' in t.annotations
  }
  test_case.assertTrue(
      set(expected_urns).issubset(underlying),
      f'Expected Managed URNs {expected_urns}, found {underlying}')


@contextmanager
def temp_config_file(prefix, config):
  """Writes a temporary YAML config file readable by the expansion service container."""
  config_dir = os.environ.get('MANAGED_CONFIG_DIR') or tempfile.gettempdir()
  path = os.path.join(config_dir, f'{prefix}-{uuid.uuid4().hex[:8]}.yaml')
  try:
    with open(path, 'w', encoding='utf-8') as f:
      yaml.safe_dump(config, f)
    os.chmod(path, 0o644)
    yield path
  finally:
    if os.path.exists(path):
      os.remove(path)
