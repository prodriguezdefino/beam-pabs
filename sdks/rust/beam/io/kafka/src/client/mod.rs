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

//! The connection to a cluster, and the producers and consumers that the DoFns of one worker
//! share.

mod pool;

use std::collections::BTreeMap;
use std::fmt;
use std::iter;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use beam::Error;
use beam::internals::memory_limit;
use beam::metrics::Metrics;
use rdkafka::ClientConfig;
use rdkafka::consumer::Consumer;
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Message};
use tracing::warn;

use super::context::KafkaContext;

#[doc(hidden)]
pub use pool::{
    ConsumerSlots, ReadId, auto_consumer_pool_size, consumer_prefetch_limits, consumer_slot, cpus,
    is_polling_events, producer_buffer_kbytes, producer_slots, producer_slots_for_cpus, release,
    shared_consumer, shared_producer,
};
pub use pool::{KafkaConsumer, MAX_CONSUMERS, Producer};

/// Serializer properties of the Java Kafka client. A configuration from another SDK can hold
/// them, and librdkafka rejects them, so the client drops them.
const SERIALIZER_PROPERTIES: [&str; 4] = [
    "key.serializer",
    "value.serializer",
    "key.deserializer",
    "value.deserializer",
];

/// Properties of every producer, unless the connection sets them. Idempotence stops the
/// retries of librdkafka from writing a record twice, and keeps the order in each partition.
/// Statistics fire every 30 seconds so [`KafkaContext`] can report broker throttling time.
const PRODUCER_DEFAULTS: [(&str, &str); 3] = [
    ("enable.idempotence", "true"),
    ("acks", "all"),
    ("statistics.interval.ms", "30000"),
];

/// Default `fetch.wait.max.ms` of librdkafka consumers, in milliseconds.
pub(crate) const DEFAULT_FETCH_WAIT_MS: u64 = 500;

/// Properties of every consumer, unless the connection sets them. The read commits offsets
/// only in a bundle finalizer, so librdkafka must not commit or store them.
///
/// `auto.offset.reset` does not choose where a read starts: the read assigns each partition
/// at an explicit offset. It applies only when that offset, or a later fetch position, is
/// below the first record of the partition or after its last record. With `earliest`, a read
/// whose next records retention or compaction deleted continues at the first record that the
/// partition still has, and reads every record after it. Each offset is claimed at most once,
/// so the read skips only offsets that no longer exist. When the log of the partition was
/// truncated, or the topic was created again, the reset gives offsets before the claimed
/// ones. The read then fails its bundle, and the runner retries it until someone starts the
/// read again from a new start offset.
///
/// The end-of-partition event proves that a fetch response came for an assignment, also for a
/// partition with no record, so the reader can trust the cached high watermark (see
/// `read::call::idle_check`).
const CONSUMER_DEFAULTS: [(&str, &str); 4] = [
    ("enable.auto.commit", "false"),
    ("enable.auto.offset.store", "false"),
    ("auto.offset.reset", "earliest"),
    ("enable.partition.eof", "true"),
];

/// Whether `error` is the end-of-partition event that `enable.partition.eof` turns on (see
/// [`CONSUMER_DEFAULTS`]).
///
/// The reader handles this event on the queue of each partition. librdkafka also sends a copy
/// to the main queue of the consumer, once for each fetch that reaches the end of a partition.
/// A partition that the read keeps up with gives one copy in each fetch wait, so these copies
/// are not errors, and neither [`serve_events`] nor the context logs them as errors.
#[doc(hidden)]
pub fn is_partition_eof(error: &KafkaError) -> bool {
    matches!(error, KafkaError::PartitionEOF(_))
        || matches!(
            error.rdkafka_error_code(),
            Some(RDKafkaErrorCode::PartitionEOF)
        )
}

/// Properties of a client with [`Auth::GoogleAdc`], unless the connection sets them.
const GOOGLE_DEFAULTS: [(&str, &str); 2] = [
    ("security.protocol", "SASL_SSL"),
    ("sasl.mechanism", "OAUTHBEARER"),
];

/// Path of the system CA bundle in Debian and `gcr.io/distroless/cc-debian12`. The vendored
/// OpenSSL build of `rdkafka` looks in `/usr/local/ssl` unless `ssl.ca.location` is set.
const CA_BUNDLE_PATH: &str = "/etc/ssl/certs/ca-certificates.crt";

/// The longest wait for the first token of a consumer with [`Auth::GoogleAdc`].
const FIRST_TOKEN_TIMEOUT: Duration = Duration::from_secs(30);

/// The group of a consumer whose connection sets none. No offset is committed for it.
#[doc(hidden)]
pub const UNCOMMITTED_GROUP: &str = "beam-rust-kafka-read-uncommitted";

/// How the clients of a connection authenticate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Auth {
    /// As the client properties say, for example with no authentication or with SASL/PLAIN.
    #[default]
    Properties,
    /// SASL/OAUTHBEARER with tokens from Google Application Default Credentials, for Google
    /// Cloud Managed Service for Apache Kafka. Sets `security.protocol=SASL_SSL` and
    /// `sasl.mechanism=OAUTHBEARER` unless the properties set them.
    GoogleAdc,
}

/// The bootstrap servers of a cluster, the librdkafka properties of a client, and how it
/// authenticates.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct Connection {
    pub(crate) bootstrap_servers: String,
    pub(crate) properties: BTreeMap<String, String>,
    pub(crate) auth: Auth,
}

impl fmt::Debug for Connection {
    /// Shows property keys, not their values, which can hold SASL passwords or SSL keys.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct RedactedMap<'a>(&'a BTreeMap<String, String>);

        impl fmt::Debug for RedactedMap<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_map()
                    .entries(self.0.keys().map(|key| (key, "..")))
                    .finish()
            }
        }

        f.debug_struct("Connection")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("properties", &RedactedMap(&self.properties))
            .field("auth", &self.auth)
            .finish()
    }
}

impl Connection {
    pub fn new(bootstrap_servers: impl Into<String>) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.into(),
            ..Self::default()
        }
    }

    /// Adds librdkafka client properties to this connection.
    pub fn with_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.properties.extend(properties);
        self
    }

    /// Sets the authentication mode of this connection.
    pub fn with_auth(mut self, auth: Auth) -> Self {
        self.auth = auth;
        self
    }

    /// Returns the bootstrap servers of the cluster.
    pub fn bootstrap_servers(&self) -> &str {
        &self.bootstrap_servers
    }

    /// Returns the librdkafka client properties.
    pub fn properties(&self) -> &BTreeMap<String, String> {
        &self.properties
    }

    /// Returns how the clients of this connection authenticate.
    pub fn auth(&self) -> Auth {
        self.auth
    }

    /// Fails if the bootstrap servers are empty, if a property also sets them, or if a
    /// property sets another SASL mechanism than Google authentication needs.
    pub fn validate(&self) -> beam::Result {
        let mechanism = self
            .properties
            .get("sasl.mechanism")
            .filter(|mechanism| !mechanism.eq_ignore_ascii_case("OAUTHBEARER"));
        match (
            self.bootstrap_servers.trim().is_empty(),
            self.properties.contains_key("bootstrap.servers"),
            (self.auth, mechanism),
        ) {
            (true, _, _) => Err(Error::msg("Set the bootstrap servers")),
            (false, true, _) => Err(Error::msg(
                "Set the bootstrap servers once, not in the client properties too",
            )),
            (false, false, (Auth::GoogleAdc, Some(mechanism))) => Err(Error::msg(format!(
                "Google authentication uses sasl.mechanism=OAUTHBEARER, but the properties set \
                 {mechanism}"
            ))),
            (false, false, _) => Ok(()),
        }
    }

    /// The consumer group of the client properties, if they set a non-empty one.
    pub fn group_id(&self) -> Option<&str> {
        self.properties
            .get("group.id")
            .map(String::as_str)
            .filter(|group| !group.is_empty())
    }

    /// The librdkafka configuration: `defaults`, the Google defaults with
    /// [`Auth::GoogleAdc`], then the properties of this connection without the serializer
    /// properties, then the bootstrap servers.
    #[doc(hidden)]
    pub fn client_config(&self, defaults: &[(&str, &str)]) -> ClientConfig {
        self.client_config_with(defaults, &[])
    }

    fn client_config_with(
        &self,
        defaults: &[(&str, &str)],
        extra_defaults: &[(&str, &str)],
    ) -> ClientConfig {
        let google: &[(&str, &str)] = match self.auth {
            Auth::Properties => &[],
            Auth::GoogleAdc => &GOOGLE_DEFAULTS,
        };
        let ca_bundle = Path::new(CA_BUNDLE_PATH)
            .is_file()
            .then_some(("ssl.ca.location", CA_BUNDLE_PATH));
        let mut config = ClientConfig::new();
        defaults
            .iter()
            .chain(extra_defaults)
            .chain(google)
            .copied()
            .chain(ca_bundle)
            .chain(
                self.properties
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str()))
                    .filter(|(key, _)| !SERIALIZER_PROPERTIES.contains(key)),
            )
            .chain([("bootstrap.servers", self.bootstrap_servers.as_str())])
            .for_each(|(key, value)| {
                config.set(key, value);
            });
        config
    }

    /// The configuration of a producer: [`client_config`](Self::client_config) with the
    /// producer defaults and a pool-sized `queue.buffering.max.kbytes` cap.
    #[doc(hidden)]
    pub fn producer_config(&self) -> ClientConfig {
        let buffer_kbytes = producer_buffer_kbytes(producer_slots()).to_string();
        let limits = [("queue.buffering.max.kbytes", buffer_kbytes.as_str())];
        self.client_config_with(&PRODUCER_DEFAULTS, &limits)
    }

    /// The configuration of a consumer: [`client_config`](Self::client_config) with the
    /// consumer defaults and container-sized prefetch limits. librdkafka assigns partitions
    /// only to a consumer with a group, so a connection with no group gets
    /// [`UNCOMMITTED_GROUP`]. The read commits no offset for it.
    #[doc(hidden)]
    pub fn consumer_config(&self) -> ClientConfig {
        let (max_kbytes, min_messages) = consumer_prefetch_limits(memory_limit(), cpus());
        let max_kbytes = max_kbytes.to_string();
        let min_messages = min_messages.to_string();
        let prefetch = [
            ("queued.max.messages.kbytes", max_kbytes.as_str()),
            ("queued.min.messages", min_messages.as_str()),
        ];
        let mut config = self.client_config_with(&CONSUMER_DEFAULTS, &prefetch);
        if self.group_id().is_none() {
            config.set("group.id", UNCOMMITTED_GROUP);
        }
        config
    }

    fn context(&self) -> KafkaContext {
        KafkaContext::new(self.auth)
    }
}

/// A new producer of `connection`. Its polling thread gives it its tokens.
#[doc(hidden)]
pub fn producer(connection: &Connection) -> beam::Result<Producer> {
    connection
        .producer_config()
        .create_with_context(connection.context())
        .map_err(|e| Error::msg(format!("Cannot create the Kafka producer: {e}")))
}

/// A new consumer of `connection`. A consumer gets a token only when its queue is polled, so
/// with Google authentication this polls until librdkafka has the first token.
#[doc(hidden)]
pub fn consumer(connection: &Connection) -> beam::Result<KafkaConsumer> {
    let consumer: KafkaConsumer = connection
        .consumer_config()
        .create_with_context(connection.context())
        .map_err(|e| Error::msg(format!("Cannot create the Kafka consumer: {e}")))?;
    if consumer.context().is_google() {
        let deadline = Instant::now() + FIRST_TOKEN_TIMEOUT;
        while !consumer.context().has_issued_token() {
            if Instant::now() >= deadline {
                return Err(Error::msg(format!(
                    "The Kafka consumer got no Google token in {} s. Check the Application \
                     Default Credentials and the worker logs",
                    FIRST_TOKEN_TIMEOUT.as_secs()
                )));
            }
            // The consumer has no partition yet, so the poll returns no record.
            let _event = consumer.poll(Duration::from_millis(100));
        }
    }
    Ok(consumer)
}

/// Whether a record reached the main queue of a consumer in this process.
static RECORD_IN_MAIN_QUEUE: AtomicBool = AtomicBool::new(false);

/// Serves all queued events of `consumer`: token refreshes, offset commit callbacks and
/// errors, and returns their number. Records of assigned partitions go to their own queues, so
/// a record here belongs to no reader. The first such record in the process logs a warning.
///
/// A poll that serves a callback or a log line returns no event, the same as an empty queue.
/// So the loop continues while the callback count of the context changes. A log line ends the
/// loop early, and the next call serves the rest.
#[doc(hidden)]
pub fn serve_events(consumer: &KafkaConsumer) -> usize {
    let context = consumer.context();
    iter::from_fn(|| {
        let callbacks = context.callbacks();
        match consumer.poll(Duration::ZERO) {
            Some(event) => {
                log_event(&event);
                Some(())
            }
            None => (context.callbacks() != callbacks).then_some(()),
        }
    })
    .count()
}

/// Logs an error, or the first record in the process that reached the main queue.
fn log_event(event: &KafkaResult<BorrowedMessage<'_>>) {
    match event {
        Ok(record) if !RECORD_IN_MAIN_QUEUE.swap(true, Ordering::Relaxed) => warn!(
            "Dropped the record at offset {} of partition {} of Kafka topic '{}': it reached \
             the main queue of the consumer, and no reader polls that queue. Other such \
             records are dropped with no log",
            record.offset(),
            record.partition(),
            record.topic()
        ),
        Ok(_) => {}
        // A copy of the end-of-partition event, which the reader handles on the queue of the
        // partition. See `is_partition_eof`.
        Err(e) if is_partition_eof(e) => {}
        Err(e) => warn!("Kafka consumer error: {e}"),
    }
}

/// Runs `call`, a request to the brokers of `connection` about `topic`, and records it as a
/// call of `method` in the I/O request metrics.
pub(crate) fn broker_call<T>(
    connection: &Connection,
    topic: &str,
    method: &'static str,
    call: impl FnOnce() -> KafkaResult<T>,
) -> KafkaResult<T> {
    let started = Instant::now();
    let result = call();
    let resource = format!("kafka:{}/{topic}", connection.bootstrap_servers);
    Metrics::api_request("Kafka", method, resource).record(
        result.as_ref().map_or_else(status_name, |_| "ok"),
        started.elapsed(),
    );
    result
}

/// Returns the status name of a failed broker request for the I/O request metrics.
fn status_name(error: &KafkaError) -> &'static str {
    match error.rdkafka_error_code() {
        Some(RDKafkaErrorCode::OperationTimedOut | RDKafkaErrorCode::RequestTimedOut) => {
            "deadline_exceeded"
        }
        Some(
            RDKafkaErrorCode::UnknownTopicOrPartition
            | RDKafkaErrorCode::UnknownTopic
            | RDKafkaErrorCode::UnknownPartition,
        ) => "not_found",
        Some(
            RDKafkaErrorCode::TopicAuthorizationFailed
            | RDKafkaErrorCode::GroupAuthorizationFailed
            | RDKafkaErrorCode::ClusterAuthorizationFailed,
        ) => "permission_denied",
        Some(RDKafkaErrorCode::SaslAuthenticationFailed | RDKafkaErrorCode::Authentication) => {
            "unauthenticated"
        }
        Some(RDKafkaErrorCode::ThrottlingQuotaExceeded) => "resource_exhausted",
        _ => "unavailable",
    }
}
