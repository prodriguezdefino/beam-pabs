/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! Artifact staging for portable JobServices.
//!
//! Implements the client half of `ArtifactStagingService.ReverseArtifactRetrievalService`:
//! the runner calls back into the submitting process for the bytes of each environment
//! dependency.

use std::io;
use std::path::PathBuf;

use beam::internals::MAX_MESSAGE_BYTES;
use beam::pipeline::{URN_ARTIFACT_TYPE_DEFERRED, URN_ARTIFACT_TYPE_FILE};
use beam_harness::grpc;
use beam_model::job_management::{
    ArtifactResponseWrapper, GetArtifactResponse, ResolveArtifactsResponse,
    artifact_request_wrapper::Request, artifact_response_wrapper::Response,
    artifact_staging_service_client::ArtifactStagingServiceClient,
};
use beam_model::pipeline::{AnyOfEnvironmentPayload, ArtifactFilePayload, Components, Environment};
use prost::{DecodeError, Message};
use thiserror::Error;
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tracing::{debug, info};

use crate::environment::URN_ENV_ANYOF;

/// Size of each `GetArtifactResponse` body: 1 MiB.
const CHUNK_BYTES: usize = 1 << 20;

/// Bound on queued outbound messages, pacing file reads against the gRPC stream.
const OUTBOUND_QUEUE: usize = 8;

/// Errors returned while resolving or streaming pipeline artifacts to a portable job server.
#[derive(Error, Debug)]
pub enum StagingError {
    /// Failed to dial the artifact staging gRPC endpoint.
    #[error(transparent)]
    Dial(#[from] grpc::ChannelError),
    /// Artifact staging gRPC stream returned a status error.
    #[error("Artifact staging stream failed: {0}")]
    Grpc(Box<Status>),
    /// Failed to open or read a local artifact file.
    #[error("Failed to read artifact '{path}': {source}")]
    Read { path: String, source: io::Error },
    /// Job server requested an artifact type other than local file.
    #[error(
        "Runner requested an artifact of unsupported type '{0}'; only '{URN_ARTIFACT_TYPE_FILE}' can be served from the submitting process"
    )]
    UnsupportedType(String),
    /// Deferred artifact exists with no recorded local expansion artifact.
    #[error(
        "An environment depends on a '{URN_ARTIFACT_TYPE_DEFERRED}' artifact, but the pipeline recorded no local expansion service artifact to redeem it with"
    )]
    UnredeemableDeferred,
    /// Multiple local expansion artifacts exist for a deferred dependency.
    #[error(
        "An environment depends on a '{URN_ARTIFACT_TYPE_DEFERRED}' artifact, but the pipeline recorded {0} local expansion service artifacts and cannot choose one"
    )]
    AmbiguousDeferred(usize),
    /// Runner sent a malformed `ArtifactFilePayload` protobuf.
    #[error("Runner sent a malformed {URN_ARTIFACT_TYPE_FILE} payload: {0}")]
    MalformedPayload(#[from] DecodeError),
    /// Artifact staging stream closed before the runner completed requests.
    #[error("Artifact staging stream closed before the runner finished requesting artifacts")]
    StreamClosed,
}

impl From<Status> for StagingError {
    fn from(status: Status) -> Self {
        Self::Grpc(Box::new(status))
    }
}

fn environment_declares_dependencies(environment: &Environment) -> bool {
    if !environment.dependencies.is_empty() {
        return true;
    }
    if environment.urn == URN_ENV_ANYOF
        && let Ok(any_of) = AnyOfEnvironmentPayload::decode(environment.payload.as_slice())
    {
        return any_of
            .environments
            .iter()
            .any(environment_declares_dependencies);
    }
    false
}

/// Returns `true` when any environment declares a dependency that this process must serve.
pub fn declares_dependencies(components: &Components) -> bool {
    components
        .environments
        .values()
        .any(environment_declares_dependencies)
}

fn localize_environment_dependencies(
    environment: &mut Environment,
    expansion_artifacts: &[PathBuf],
) -> Result<bool, StagingError> {
    let mut changed = false;
    for dependency in &mut environment.dependencies {
        if dependency.type_urn != URN_ARTIFACT_TYPE_DEFERRED {
            continue;
        }
        let path = match expansion_artifacts {
            [path] => path,
            [] => return Err(StagingError::UnredeemableDeferred),
            [_, _, ..] => {
                return Err(StagingError::AmbiguousDeferred(expansion_artifacts.len()));
            }
        };
        debug!("Redeeming deferred artifact against {}", path.display());
        dependency.type_urn = URN_ARTIFACT_TYPE_FILE.to_string();
        dependency.type_payload = ArtifactFilePayload {
            path: path.to_string_lossy().into_owned(),
            sha256: String::new(),
        }
        .encode_to_vec();
        changed = true;
    }
    if environment.urn == URN_ENV_ANYOF
        && let Ok(mut any_of) = AnyOfEnvironmentPayload::decode(environment.payload.as_slice())
    {
        let mut sub_changed = false;
        for sub_env in &mut any_of.environments {
            sub_changed |= localize_environment_dependencies(sub_env, expansion_artifacts)?;
        }
        if sub_changed {
            environment.payload = any_of.encode_to_vec();
            changed = true;
        }
    }
    Ok(changed)
}

/// Rewrites every deferred dependency to the local file it stands for.
pub fn localize_deferred_dependencies(
    components: &mut Components,
    expansion_artifacts: &[PathBuf],
) -> Result<(), StagingError> {
    components
        .environments
        .values_mut()
        .try_for_each(|environment| {
            localize_environment_dependencies(environment, expansion_artifacts).map(drop)
        })
}

/// Serves the runner's artifact requests for `staging_token` until the request stream closes.
pub async fn stage_artifacts(endpoint: &str, staging_token: &str) -> Result<(), StagingError> {
    let mut client = ArtifactStagingServiceClient::new(grpc::channel(endpoint).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);

    let (tx, rx) = mpsc::channel::<ArtifactResponseWrapper>(OUTBOUND_QUEUE);

    // The runner identifies the session from this first message: queue it before the call.
    tx.send(ArtifactResponseWrapper {
        staging_token: staging_token.to_string(),
        ..Default::default()
    })
    .await
    .map_err(|_| StagingError::StreamClosed)?;

    let mut requests = client
        .reverse_artifact_retrieval_service(ReceiverStream::new(rx))
        .await?
        .into_inner();

    while let Some(wrapper) = requests.message().await? {
        let send_result = match wrapper.request {
            Some(Request::ResolveArtifact(request)) => {
                send(
                    &tx,
                    ArtifactResponseWrapper {
                        response: Some(Response::ResolveArtifactResponse(
                            ResolveArtifactsResponse {
                                replacements: request.artifacts,
                            },
                        )),
                        ..Default::default()
                    },
                )
                .await
            }
            Some(Request::GetArtifact(request)) => {
                let artifact = request.artifact.unwrap_or_default();
                if artifact.type_urn != URN_ARTIFACT_TYPE_FILE {
                    return Err(StagingError::UnsupportedType(artifact.type_urn));
                }
                let payload = ArtifactFilePayload::decode(artifact.type_payload.as_slice())?;
                send_file(&tx, &payload.path).await
            }
            None => {
                debug!("Ignoring empty artifact request from the runner");
                Ok(())
            }
        };
        if let Err(err) = send_result {
            if matches!(err, StagingError::StreamClosed) {
                // Drop outbound sender and drain pipelined requests so any trailing gRPC status
                // from the runner surfaces instead of generic StreamClosed.
                drop(tx);
                while requests.message().await?.is_some() {}
            }
            return Err(err);
        }
    }

    Ok(())
}

/// Streams `path` to the runner and ends the response with an empty last message.
async fn send_file(
    tx: &mpsc::Sender<ArtifactResponseWrapper>,
    path: &str,
) -> Result<(), StagingError> {
    let read_error = |source| StagingError::Read {
        path: path.to_string(),
        source,
    };

    let mut file = File::open(path).await.map_err(read_error)?;
    let mut buffer = vec![0u8; CHUNK_BYTES];
    let mut sent = 0usize;

    loop {
        let read = file.read(&mut buffer).await.map_err(read_error)?;
        if read == 0 {
            break;
        }
        sent += read;
        send(
            tx,
            ArtifactResponseWrapper {
                response: Some(Response::GetArtifactResponse(GetArtifactResponse {
                    data: buffer[..read].to_vec(),
                })),
                ..Default::default()
            },
        )
        .await?;
    }

    send(
        tx,
        ArtifactResponseWrapper {
            is_last: true,
            response: Some(Response::GetArtifactResponse(GetArtifactResponse::default())),
            ..Default::default()
        },
    )
    .await?;

    info!("Staged artifact {path} ({sent} bytes) to the runner");
    Ok(())
}

async fn send(
    tx: &mpsc::Sender<ArtifactResponseWrapper>,
    message: ArtifactResponseWrapper,
) -> Result<(), StagingError> {
    tx.send(message)
        .await
        .map_err(|_| StagingError::StreamClosed)
}
