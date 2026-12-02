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

//! Underlying SchemaTransform URNs (`ManagedTransforms.Urns` in `external_transforms.proto`).

/// SchemaTransform URN for Iceberg read.
pub const ICEBERG_READ: &str = "beam:schematransform:org.apache.beam:iceberg_read:v1";
/// SchemaTransform URN for Iceberg write.
pub const ICEBERG_WRITE: &str = "beam:schematransform:org.apache.beam:iceberg_write:v1";
/// SchemaTransform URN for Iceberg CDC read.
pub const ICEBERG_CDC_READ: &str = "beam:schematransform:org.apache.beam:iceberg_cdc_read:v1";
/// SchemaTransform URN for Kafka read.
pub const KAFKA_READ: &str = "beam:schematransform:org.apache.beam:kafka_read:v1";
/// SchemaTransform URN for Kafka write.
pub const KAFKA_WRITE: &str = "beam:schematransform:org.apache.beam:kafka_write:v1";
/// SchemaTransform URN for BigQuery storage read.
pub const BIGQUERY_READ: &str = "beam:schematransform:org.apache.beam:bigquery_storage_read:v1";
/// SchemaTransform URN for BigQuery write.
pub const BIGQUERY_WRITE: &str = "beam:schematransform:org.apache.beam:bigquery_write:v1";
/// SchemaTransform URN for PostgreSQL read.
pub const POSTGRES_READ: &str = "beam:schematransform:org.apache.beam:postgres_read:v1";
/// SchemaTransform URN for PostgreSQL write.
pub const POSTGRES_WRITE: &str = "beam:schematransform:org.apache.beam:postgres_write:v1";
/// SchemaTransform URN for MySQL read.
pub const MYSQL_READ: &str = "beam:schematransform:org.apache.beam:mysql_read:v1";
/// SchemaTransform URN for MySQL write.
pub const MYSQL_WRITE: &str = "beam:schematransform:org.apache.beam:mysql_write:v1";
/// SchemaTransform URN for SQL Server read.
pub const SQL_SERVER_READ: &str = "beam:schematransform:org.apache.beam:sql_server_read:v1";
/// SchemaTransform URN for SQL Server write.
pub const SQL_SERVER_WRITE: &str = "beam:schematransform:org.apache.beam:sql_server_write:v1";
/// SchemaTransform URN for Delta Lake read.
pub const DELTA_LAKE_READ: &str = "beam:schematransform:org.apache.beam:delta_lake_read:v1";
