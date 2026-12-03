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

//! Google Cloud BigQuery connectors on the Storage APIs.
//!
//! [`Read<T>`] and [`ReadRows`] read tables and queries through the Storage Read API. [`schema`] maps types
//! between BigQuery and Beam.

mod clients;
#[doc(hidden)]
pub mod read;
pub mod schema;
pub mod table;
#[doc(hidden)]
pub mod write;

pub use read::{
    ArrowCompression, QueryPriority, Read, ReadOptions, ReadRows, ReadRowsWithFailures,
    ReadWithFailures, read_failure_schema,
};
pub use write::{
    CreateDisposition, Semantics, Write, WriteDisposition, WriteOptions, WriteRows,
    write_failure_schema,
};

/// Metric namespace of the BigQuery connector.
#[doc(hidden)]
pub const METRICS: &str = "bigquery";
