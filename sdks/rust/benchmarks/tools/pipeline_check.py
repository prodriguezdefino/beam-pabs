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
"""Pre-submit checks on expanded Python benchmark pipelines."""

DOCKER_ENV_URN = "beam:env:docker:v1"


def _decode_docker_image(payload: bytes) -> str:
  from apache_beam.portability.api import beam_runner_api_pb2
  return beam_runner_api_pb2.DockerPayload.FromString(payload).container_image


def image_name(image: str) -> str:
  """Returns the image basename without registry prefix, digest, or tag."""
  return image.rsplit("/", 1)[-1].split("@", 1)[0].split(":", 1)[0]


def check_rust_environment(pipeline, decode_image=_decode_docker_image) -> None:
  """Fails unless the expanded pipeline graph contains a Rust Docker SDK environment."""
  proto = pipeline.to_runner_api()
  images = [
      decode_image(env.payload)
      for env in proto.components.environments.values()
      if env.urn == DOCKER_ENV_URN
  ]
  if not any(image_name(img).startswith("beam_rust") for img in images):
    raise RuntimeError(f"Expected a Rust SDK image in pipeline graph, found: {images}")
