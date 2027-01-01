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

//! Configuration options for writing to a Kafka topic.

use crate::client::{Auth, Connection};

/// The compression codec of the record batches of the producer (`compression.type`).
///
/// Kafka consumers read every codec from the header of the record batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Compression {
    /// Record batches with no compression (`"none"`).
    #[default]
    None,
    /// Gzip compression (`"gzip"`).
    Gzip,
    /// Snappy compression (`"snappy"`).
    Snappy,
    /// LZ4 frame compression (`"lz4"`).
    Lz4,
    /// Zstandard compression (`"zstd"`).
    Zstd,
}

impl Compression {
    /// The value of the Kafka property `compression.type`.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }
}

/// The cluster and the topic of a write.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteOptions {
    pub(crate) connection: Connection,
    pub(crate) topic: String,
}

impl WriteOptions {
    pub fn new(bootstrap_servers: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            connection: Connection::new(bootstrap_servers),
            topic: topic.into(),
        }
    }

    /// Returns the cluster connection.
    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    /// Returns the topic name.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Sets the librdkafka producer properties. They replace the producer defaults
    /// `enable.idempotence=true` and `acks=all` when they set the same names.
    pub fn with_producer_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.connection.properties.extend(properties);
        self
    }

    /// Sets the producer record batch compression codec (`compression.type`).
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.connection.properties.insert(
            "compression.type".to_string(),
            compression.as_str().to_string(),
        );
        self
    }

    /// Authenticates with Google Application Default Credentials, for Google Cloud Managed
    /// Service for Apache Kafka. See [`Auth::GoogleAdc`].
    pub fn with_google_auth(mut self) -> Self {
        self.connection.auth = Auth::GoogleAdc;
        self
    }

    /// Fails if the connection is not valid or the topic is empty.
    pub fn validate(&self) -> beam::Result {
        self.connection.validate()?;
        if self.topic.trim().is_empty() {
            Err(beam::Error::msg("Set the topic"))
        } else {
            Ok(())
        }
    }
}
