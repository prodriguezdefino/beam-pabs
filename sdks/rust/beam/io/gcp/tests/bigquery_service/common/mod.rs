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

//! The fakes of the BigQuery service tests: a local Write service on the generated Storage
//! Write messages, a table service, state backends, and the harness that starts them.

mod fake_tables;
mod fake_write;
mod harness;
mod state;

use beam::coders::VarIntCoder;
use beam::internals::process_wide_container;
use beam::metrics::{
    LABEL_METHOD, LABEL_RESOURCE, LABEL_SERVICE, LABEL_STATUS, URN_API_REQUEST_COUNT,
};
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::error::rpc::{Code, Status};

pub(crate) use fake_write::SERVICE;
pub(crate) use harness::HarnessEnv;
pub(crate) use state::{KeyedStateBackend, SingleState, SingletonSideInput};

/// Builds a service error with gRPC `code`.
pub(crate) fn rpc_error(code: Code) -> GaxError {
    GaxError::service(Status::default().set_code(code).set_message("fake error"))
}

/// Returns the BigQuery `api_request` count for `(resource, method, status)`.
pub(crate) fn bq_api_request_count(resource: &str, method: &str, status: &str) -> Option<i64> {
    process_wide_container()
        .to_monitoring_infos()
        .into_iter()
        .find(|info| {
            info.urn == URN_API_REQUEST_COUNT
                && info.labels.get(LABEL_SERVICE).map(String::as_str) == Some("BigQuery")
                && info.labels.get(LABEL_METHOD).map(String::as_str) == Some(method)
                && info.labels.get(LABEL_RESOURCE).map(String::as_str) == Some(resource)
                && info.labels.get(LABEL_STATUS).map(String::as_str) == Some(status)
        })
        .map(|info| {
            VarIntCoder::decode_varint(&mut info.payload.as_slice()).expect("valid varint payload")
        })
}
