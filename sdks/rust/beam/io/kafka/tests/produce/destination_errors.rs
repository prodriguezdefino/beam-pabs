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

//! A topic that Kafka rejects for good: its records go to the failures with
//! `DestinationErrors::ToFailures`, and fail the bundle by default.

use std::sync::Arc;

use beam::coders::{DefaultCoder, PaneInfo, WindowedHeader};
use beam::destinations::{DestinationErrors, routed_failure_schema};
use beam::internals::{HandlerContext, PipelineInternals};
use beam::prelude::*;
use beam::schema::{FieldType, Row};
use beam_io_kafka::codec::Utf8;
use beam_io_kafka::{Write, WriteOptions};
use rdkafka::mocking::MockCluster;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

const DENIED: &str = "events.denied";

/// A mock cluster whose next produce request fails with a denied topic.
fn denying_cluster() -> MockCluster<'static, rdkafka::producer::DefaultProducerContext> {
    let cluster = MockCluster::new(1).expect("a mock cluster");
    cluster
        .create_topic(DENIED, 1, 1)
        .expect("a topic in the mock cluster");
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
    );
    cluster
}

/// Writes one element to the denied topic in one bundle. Returns the failure rows, or the
/// error of the bundle.
fn write_one(
    bootstrap_servers: String,
    destination_errors: DestinationErrors,
) -> std::result::Result<Vec<Row>, String> {
    // The test checks the error of one record, so it turns off the producer state of
    // idempotence. The short timeout limits the wait if the mock cluster does not answer.
    let options = WriteOptions::new(bootstrap_servers, "events").with_producer_properties([
        ("enable.idempotence".to_string(), "false".to_string()),
        ("message.timeout.ms".to_string(), "10000".to_string()),
    ]);
    let pipeline = Pipeline::new();
    pipeline
        .apply("Create", Create::new(vec!["v".to_string()]))
        .apply(
            "WriteDenied",
            Write::new(options)
                .with_encoder(Utf8)
                .with_destination(
                    |_: &String| String::new(),
                    |_: &String, _base: &str| Ok(DENIED.to_string()),
                )
                .with_destination_errors(destination_errors),
        );
    pipeline.validate().unwrap();

    let handlers = pipeline.transform_handlers();
    let mut handler = handlers
        .get("WriteDenied/Write")
        .expect("the handler of the write")
        .instantiate();
    handler.setup()?;
    handler.start_bundle()?;
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let mut emitted = Vec::new();
    let element = "v".to_string().encode().unwrap();
    handler.process(
        &element,
        &mut HandlerContext::new(&mut emitted).with_header(&header),
    )?;
    handler.finish_bundle(&mut HandlerContext::new(&mut emitted).with_header(&header))?;
    handler.teardown()?;
    let schema = Arc::new(routed_failure_schema(FieldType::string()));
    Ok(emitted
        .iter()
        .map(|bytes| Row::from_row_bytes(&schema, bytes).unwrap())
        .collect())
}

#[test]
fn a_denied_topic_sends_its_records_to_the_failures() {
    let cluster = denying_cluster();
    let rows = write_one(cluster.bootstrap_servers(), DestinationErrors::ToFailures).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get_string("failed_row").unwrap(), Some("v"));
    assert_eq!(rows[0].get_string("destination").unwrap(), Some(DENIED));
    let message = rows[0].get_string("error_message").unwrap().unwrap();
    assert!(message.contains("uthoriz"), "{message}");
}

#[test]
fn a_denied_topic_fails_the_bundle_by_default() {
    let cluster = denying_cluster();
    let error = write_one(cluster.bootstrap_servers(), DestinationErrors::Fail)
        .expect_err("a denied topic fails the bundle");
    assert!(error.contains(DENIED), "{error}");
}
