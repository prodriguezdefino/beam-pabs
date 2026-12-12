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

//! Expansion service gRPC server and transform discovery for Apache Beam Rust SDK.
//!
//! Exposes native Rust transforms over gRPC to cross-language pipelines in Python,
//! Java, and Go using the standard Beam Portability Expansion Service protocol.

use std::collections::{BTreeMap, HashMap};

use clap::Parser;
use tonic::transport::Server;
use tracing::info;

use beam::internals::PipelineInternals;
use beam::options::{HarnessOptions, OptionsSnapshot, PipelineOptions, parse_args};
use beam::pipeline::Pipeline;
use beam::schema::{Row, Schema};
use beam::transforms::{DoFn, ProcessContext};
use beam::values::PCollection;
use beam_model::expansion::expansion_service_server::ExpansionServiceServer as GrpcServer;
use beam_model::pipeline as proto;

#[doc(hidden)]
pub use inventory;

#[doc(hidden)]
pub mod config;
mod discovery;
mod expand;
mod generate_sequence;
mod managed;
mod naming;
mod replay;
mod request;
mod yaml;

#[doc(hidden)]
pub use generate_sequence::GenerateSequenceSchemaTransformProvider;

/// Identifier of an expanded PCollection in the pipeline graph.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PCollectionId(String);

impl PCollectionId {
    /// Creates a new PCollectionId from any string-like value.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Returns the string slice representation of the PCollectionId.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for PCollectionId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::borrow::Borrow<str> for PCollectionId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for PCollectionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<String> for PCollectionId {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for PCollectionId {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl From<PCollectionId> for String {
    fn from(id: PCollectionId) -> Self {
        id.0
    }
}

/// Provider interface for cross-language transforms configured with Beam schemas.
pub trait SchemaTransformProvider: Send + Sync + 'static {
    /// Unique URN of this SchemaTransform, for example
    /// `beam:schematransform:org.apache.beam:...:v1`.
    fn identifier(&self) -> &'static str;

    /// Human-readable documentation for this transform.
    fn description(&self) -> &'static str;

    /// Configuration schema describing parameters accepted by this transform.
    fn config_schema(&self) -> Schema;

    /// Expected tags for input PCollections (e.g. `["input"]`, or empty for sources).
    fn input_tags(&self) -> Vec<String> {
        vec!["input".to_string()]
    }

    /// Expected tags for output PCollections (e.g. `["output"]`).
    fn output_tags(&self) -> Vec<String> {
        vec!["output".to_string()]
    }

    /// Other transform identifiers, such as Java SchemaTransform URNs, that this provider
    /// serves for `beam:transform:managed:v1` requests. Other requests do not use them.
    fn managed_identifiers(&self) -> &'static [&'static str] {
        &[]
    }

    /// Key renames for the YAML config of a Managed request, as `(managed key, config key)`.
    fn managed_key_aliases(&self) -> &'static [(&'static str, &'static str)] {
        &[]
    }

    /// Expands the transform into the given pipeline using the validated configuration row.
    /// The service returns an error in the `ExpansionResponse`.
    fn build_transform(
        &self,
        config: Row,
        inputs: TransformInputs,
        pipeline: &mut Pipeline,
    ) -> beam::Result<HashMap<String, PCollectionId>>;
}

/// Registration entry for link-time transform discovery through `inventory`.
///
/// Use [`register_schema_transform!`] to register a provider.
#[doc(hidden)]
pub struct SchemaTransformRegistration {
    pub provider: fn() -> Box<dyn SchemaTransformProvider>,
}

inventory::collect!(SchemaTransformRegistration);

/// Registers a [`SchemaTransformProvider`] for link-time discovery by the expansion service.
///
/// Types registered with this macro are automatically discovered by the expansion
/// service through `inventory` at startup.
#[macro_export]
macro_rules! register_schema_transform {
    ($provider_type:ty) => {
        $crate::inventory::submit! {
            $crate::SchemaTransformRegistration {
                provider: || Box::new(<$provider_type>::default()),
            }
        }
    };
}

/// The input PCollections of a SchemaTransform, by tag.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransformInputs(BTreeMap<String, PCollectionId>);

impl TransformInputs {
    /// Returns the input under `tag` as a `PCollection<T>`.
    ///
    /// The PCollection keeps the coder of the caller, so `T` must decode with that coder.
    pub fn get<T: 'static>(
        &self,
        pipeline: &Pipeline,
        tag: &str,
    ) -> Result<PCollection<T>, TransformInputError> {
        let id = self
            .0
            .get(tag)
            .ok_or_else(|| TransformInputError::MissingTag(tag.to_string()))?;
        let coder_id = pipeline
            .lock()
            .components
            .pcollections
            .get(id.as_str())
            .map(|pcoll| pcoll.coder_id.clone())
            .ok_or_else(|| TransformInputError::UnknownPCollection {
                tag: tag.to_string(),
                id: id.clone(),
            })?;
        Ok(PCollection::new(id.to_string(), coder_id, pipeline.clone()))
    }

    /// The input tags, sorted, so that a worker that replays the expansion sees the same order.
    pub fn tags(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }
}

/// Why [`TransformInputs::get`] found no input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransformInputError {
    /// The request has no input with this tag.
    MissingTag(String),
    /// The input names a PCollection that the request components do not contain.
    UnknownPCollection { tag: String, id: PCollectionId },
}

impl std::fmt::Display for TransformInputError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingTag(tag) => write!(f, "no input tagged '{tag}'"),
            Self::UnknownPCollection { tag, id } => {
                write!(f, "input '{tag}' names unknown PCollection '{id}'")
            }
        }
    }
}

impl std::error::Error for TransformInputError {}

impl FromIterator<(String, PCollectionId)> for TransformInputs {
    fn from_iter<I: IntoIterator<Item = (String, PCollectionId)>>(inputs: I) -> Self {
        Self(inputs.into_iter().collect())
    }
}

/// Apache Beam Expansion Service implementation for Rust.
#[derive(Clone)]
pub struct ExpansionServiceServer {
    environment_urn: String,
    environment_payload: Vec<u8>,
}

impl Default for ExpansionServiceServer {
    fn default() -> Self {
        Self::new()
    }
}

impl ExpansionServiceServer {
    /// Creates a new expansion service server with the default environment.
    pub fn new() -> Self {
        Self {
            environment_urn: beam::pipeline::URN_ENV_DEFAULT.to_string(),
            environment_payload: Vec::new(),
        }
    }

    /// Configures a Docker container environment for expanded transforms.
    pub fn with_docker_environment(mut self, image: impl Into<String>) -> Self {
        use prost::Message;
        self.environment_urn = beam::pipeline::URN_ENV_DOCKER.to_string();
        let payload = proto::DockerPayload {
            container_image: image.into(),
        };
        self.environment_payload = payload.encode_to_vec();
        self
    }

    /// Configures an external service environment for expanded transforms.
    pub fn with_external_environment(mut self, endpoint: impl Into<String>) -> Self {
        use prost::Message;
        self.environment_urn = beam::pipeline::URN_ENV_EXTERNAL.to_string();
        let payload = proto::ExternalPayload {
            endpoint: Some(proto::ApiServiceDescriptor {
                url: endpoint.into(),
                authentication: None,
            }),
            params: HashMap::new(),
        };
        self.environment_payload = payload.encode_to_vec();
        self
    }

    /// Converts this server into a gRPC expansion service.
    pub fn into_grpc_service(self) -> GrpcServer<Self> {
        GrpcServer::new(self)
            .max_decoding_message_size(beam::internals::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(beam::internals::MAX_MESSAGE_BYTES)
    }
}

/// The flags of worker mode. [`parse_args`] drops flags that the runner adds and the
/// binary does not know.
#[derive(Parser, Debug)]
#[command(name = "beam-expansion-service", ignore_errors = true)]
struct WorkerArgs {
    #[command(flatten)]
    harness: HarnessOptions,
}

#[derive(Parser, Debug)]
#[command(
    name = "beam-expansion-service",
    about = "Apache Beam Rust SDK Expansion Service"
)]
struct ServiceArgs {
    #[arg(short, long, default_value = "8097")]
    port: u16,

    /// Address to listen on. The default `0.0.0.0` listens on all interfaces, so a driver
    /// or a runner outside the container can reach the service. The service has no
    /// authentication: on a shared host, pass `--host=127.0.0.1`.
    #[arg(long, default_value = "0.0.0.0")]
    host: String,

    #[arg(long)]
    docker_image: Option<String>,
}

/// Fails the bundle on the first rejected row, so its output has no elements.
///
/// Providers attach this to a write's failure output when the caller did not configure
/// `error_handling`.
#[derive(Clone)]
pub struct FailOnErrorFn {
    prefix: &'static str,
}

impl FailOnErrorFn {
    /// Creates a function whose error message starts with `prefix`.
    pub fn new(prefix: &'static str) -> Self {
        Self { prefix }
    }
}

impl DoFn for FailOnErrorFn {
    type In = Row;
    type Out = i32;

    fn process_element(&mut self, row: Row, _ctx: &mut ProcessContext<'_, i32>) -> beam::Result {
        let reason = row
            .get_string("error_message")
            .ok()
            .flatten()
            .unwrap_or_default();
        Err(beam::Error::msg(format!(
            "{}, and the write has no error_handling output: {reason}",
            self.prefix
        )))
    }
}

/// Runs the expansion service, or the SDK worker when the boot program passes `--worker`.
///
/// A binary calls it from `main` and serves every provider that it links.
pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // The worker has no pipeline of its own: each handler comes from the replay entry of an
    // expanded spec. A driver of another SDK sends no Rust options, so `--options_file` can
    // be absent.
    if std::env::args().any(|arg| arg == "--worker" || arg.starts_with("--worker=")) {
        let WorkerArgs { harness } = parse_args::<WorkerArgs>();
        if harness.is_worker() {
            let snapshot = match &harness.options_file {
                Some(path) => OptionsSnapshot::load(path)?,
                None => OptionsSnapshot::default(),
            };
            let options = PipelineOptions::from_snapshot(snapshot, harness)?;
            beam::runners::run(&Pipeline::new(), &options).await?;
            return Ok(());
        }
    }

    let _ = tracing_subscriber::fmt::try_init();
    let args = ServiceArgs::parse();

    let addr = format!("{}:{}", args.host, args.port).parse()?;
    info!("Starting Apache Beam Rust Expansion Service on {}", addr);

    let mut service = ExpansionServiceServer::new();
    if let Some(img) = args.docker_image {
        service = service.with_docker_environment(img);
    }

    Server::builder()
        .tcp_nodelay(true)
        .add_service(service.into_grpc_service())
        .serve(addr)
        .await?;

    Ok(())
}
