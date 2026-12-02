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

//! Apache Beam Rust worker container boot program.
//!
//! This executable serves as the container entrypoint at `/opt/apache/beam/boot`. The
//! base SDK image is generic. A custom image bakes the pipeline binary at
//! `/opt/apache/beam/worker_binary`. Otherwise, the runner stages the binary for boot
//! to fetch at startup.
//!
//! At startup, boot parses worker flags. With `--worker_pool`, it serves
//! `BeamFnExternalWorkerPool` and spawns a child `boot` process for each `StartWorker` call.
//! In worker mode, it queries `ProvisionService` for provision metadata and job options,
//! resolves the pre-baked binary or fetches the staged binary over
//! `ArtifactRetrievalService`, writes the options snapshot to `--options_file` (falling back
//! to a snapshot of the forwarded portable worker options when another SDK driver omits
//! `rust_options`), and re-executes the binary so it rebuilds and serves the pipeline graph.

use std::env;
use std::fs::Permissions;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use clap::Parser;
use tokio::fs;
use tonic::Request;
use tracing::{debug, info, warn};

use beam::internals::MAX_MESSAGE_BYTES;
use beam::options::{HarnessOptions, OptionsSnapshot, SDK_OPTIONS_OPTION, parse_args};
use beam::pipeline::{PREBAKED_WORKER_BINARY_PATH, URN_ARTIFACT_TYPE_URL};
use beam_harness::grpc;
use beam_harness::logging::init_logging;
use beam_harness::provisioning::{
    BootError, DEFAULT_WORKER_BINARY_DIR, RUNNER_CAPABILITIES_ENV, RunnerCapabilities,
    WorkerBinary, artifact_endpoint, portable_worker_options, resolve_worker_binary,
    sdk_options_from, worker_dir, worker_flags, worker_options, write_artifact,
};
use beam_harness::worker_pool::{DEFAULT_WORKER_POOL_PORT, ProcessWorkerPool};
use beam_model::fn_execution::{
    GetProvisionInfoRequest, ProvisionInfo, provision_service_client::ProvisionServiceClient,
};
use beam_model::job_management::{
    GetArtifactRequest, ResolveArtifactsRequest,
    artifact_retrieval_service_client::ArtifactRetrievalServiceClient,
};
use beam_model::pipeline::ArtifactInformation;

/// File name of the options snapshot inside the worker's staging directory.
const OPTIONS_FILE_NAME: &str = "pipeline_options.json";

/// Flags the boot program consumes. Unknown flags are dropped before parsing
/// ([`parse_args`]) so that a runner adding a new flag cannot stop the container from
/// starting, or hide the flags that follow it.
#[derive(Parser, Debug)]
#[command(name = "boot", about = "Apache Beam Rust SDK worker boot", version)]
#[command(ignore_errors = true)]
struct BootArgs {
    #[command(flatten)]
    harness: HarnessOptions,

    /// Runs as an external worker pool serving `BeamFnExternalWorkerPool`.
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "true",
        default_value_t = false
    )]
    worker_pool: bool,

    /// Port that `--worker_pool` listens on.
    #[arg(long, default_value_t = DEFAULT_WORKER_POOL_PORT)]
    worker_pool_port: u16,
}

type BootResult<T> = Result<T, BootError>;

#[tokio::main]
async fn main() -> BootResult<()> {
    init_logging();

    let args = parse_args::<BootArgs>();
    if args.worker_pool {
        info!(
            "Apache Beam Rust worker boot starting external worker pool on port {}",
            args.worker_pool_port
        );
        if let Err(e) = run_worker_pool(args.worker_pool_port).await {
            eprintln!("Apache Beam Rust external worker pool failed: {e}");
            return Err(e);
        }
        return Ok(());
    }

    let harness = args.harness;
    info!(
        "Apache Beam Rust worker boot starting (id: {:?}, control: {:?}, provision: {:?})",
        harness.id, harness.control_endpoint, harness.provision_endpoint
    );

    if let Err(e) = boot(harness).await {
        // The runner sees only the exit status, so print the reason to stderr for the
        // worker-startup log collector.
        eprintln!("Apache Beam Rust worker boot failed: {e}");
        return Err(e);
    }

    Ok(())
}

async fn run_worker_pool(port: u16) -> BootResult<()> {
    let bind_addr = SocketAddr::from(([0, 0, 0, 0], port));
    let executable = env::current_exe()?;
    let pool = ProcessWorkerPool::start(
        bind_addr,
        executable,
        PathBuf::from(DEFAULT_WORKER_BINARY_DIR),
    )
    .await?;
    pool.serve_until_shutdown().await?;
    Ok(())
}

async fn boot(args: HarnessOptions) -> BootResult<()> {
    let provision_endpoint = args.provision_endpoint.clone().ok_or(
        "No --provision_endpoint supplied. The boot program needs the provision service to \
         discover which pipeline binary to run.",
    )?;

    let info = fetch_provision_info(&provision_endpoint, args.id.as_deref()).await?;
    info!(
        "Provision info received: {} dependencies, retrieval token {}",
        info.dependencies.len(),
        if info.retrieval_token.is_empty() {
            "absent"
        } else {
            "present"
        }
    );

    let artifact_endpoint = artifact_endpoint(&args, &info);

    let work_dir = worker_dir(Path::new(DEFAULT_WORKER_BINARY_DIR), args.id.as_deref());
    let prebaked = Path::new(PREBAKED_WORKER_BINARY_PATH);
    let binary =
        match resolve_worker_binary(prebaked.is_file().then_some(prebaked), &info.dependencies)? {
            WorkerBinary::Prebaked {
                path,
                ignored_staged,
            } => {
                if ignored_staged {
                    warn!(
                        "Ignoring the staged pipeline binary: the image has one pre-baked at {}, \
                     which takes precedence",
                        path.display()
                    );
                }
                info!("Using the pre-baked pipeline binary at {}", path.display());
                path.to_path_buf()
            }
            WorkerBinary::Staged(artifact) => {
                let endpoint = artifact_endpoint
                    .as_deref()
                    .ok_or("No artifact endpoint supplied by flags or provision info")?;
                let staged = materialize(&work_dir, endpoint, artifact).await?;
                info!("Pipeline binary staged at {}", staged.display());
                staged
            }
        };

    // Only a Rust driver sends an options snapshot. For a driver of another SDK, the snapshot
    // holds the worker options that it forwarded.
    let encoded = match sdk_options_from(&info) {
        Some(encoded) => encoded.to_string(),
        None => {
            info!(
                "Provision info has no '{SDK_OPTIONS_OPTION}': a driver of another SDK \
                 submitted the job. The worker gets only the worker options that it forwarded."
            );
            OptionsSnapshot::default()
                .with_group(&portable_worker_options(&info))?
                .encode()
        }
    };
    let options_file = write_options_file(&work_dir, &encoded).await?;

    let final_args = worker_options(args, &info, Some(options_file));

    let capabilities = RunnerCapabilities::from(&info);
    debug!("The runner declares {} capabilities", capabilities.len());
    Err(exec_pipeline(&binary, &final_args, &capabilities))
}

/// Writes the driver's encoded options snapshot for the pipeline binary.
async fn write_options_file(work_dir: &Path, encoded: &str) -> BootResult<PathBuf> {
    fs::create_dir_all(work_dir).await?;
    let path = work_dir.join(OPTIONS_FILE_NAME);
    fs::write(&path, encoded).await?;
    Ok(path)
}

/// Asks the runner which artifacts belong to this environment.
async fn fetch_provision_info(
    endpoint: &str,
    worker_id: Option<&str>,
) -> BootResult<ProvisionInfo> {
    let mut client = ProvisionServiceClient::new(grpc::channel(endpoint).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES);

    let mut request = Request::new(GetProvisionInfoRequest {});
    if let Some(id) = worker_id {
        grpc::attach_worker_id(&mut request, id);
    }

    client
        .get_provision_info(request)
        .await?
        .into_inner()
        .info
        .ok_or_else(|| "Provision service returned an empty ProvisionInfo".into())
}

/// Downloads `artifact` into `work_dir` and returns the path to the executable copy.
async fn materialize(
    work_dir: &Path,
    endpoint: &str,
    artifact: &ArtifactInformation,
) -> BootResult<PathBuf> {
    let mut client = ArtifactRetrievalServiceClient::new(grpc::channel(endpoint).await?)
        .max_decoding_message_size(MAX_MESSAGE_BYTES);

    // The service may swap a URL for something it serves directly, else it echoes it back.
    let resolved = client
        .resolve_artifacts(ResolveArtifactsRequest {
            artifacts: vec![artifact.clone()],
            preferred_urns: vec![URN_ARTIFACT_TYPE_URL.to_string()],
        })
        .await?
        .into_inner()
        .replacements
        .into_iter()
        .next()
        .unwrap_or_else(|| artifact.clone());

    let mut stream = client
        .get_artifact(GetArtifactRequest {
            artifact: Some(resolved),
        })
        .await?
        .into_inner();

    fs::create_dir_all(work_dir).await?;
    let path = work_dir.join("worker");

    let written = write_artifact(&mut stream, &path).await?;

    fs::set_permissions(&path, Permissions::from_mode(0o755)).await?;
    info!("Fetched pipeline binary ({written} bytes)");
    Ok(path)
}

/// Replaces this process with the pipeline binary; returns only on failure.
/// The pipeline keeps this process's PID (PID 1 when boot is the container
/// entrypoint), so the runner's health checks and signals reach it directly.
fn exec_pipeline(
    binary: &Path,
    args: &HarnessOptions,
    capabilities: &RunnerCapabilities,
) -> BootError {
    let worker_flags = worker_flags(args);

    info!(
        "Executing pipeline binary {} with worker flags {:?}",
        binary.display(),
        worker_flags
    );

    Command::new(binary)
        .args(worker_flags)
        .env(RUNNER_CAPABILITIES_ENV, capabilities.to_string())
        .exec()
        .into()
}
