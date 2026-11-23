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

//! Cached `rd_kafka_topic_t` handles and strict writer mode against a librdkafka mock cluster.

use std::borrow::Cow;
use std::sync::Arc;

use beam::Instant;
use beam::coders::{DefaultCoder, PaneInfo, WindowedHeader};
use beam::destinations::DestinationErrors;
use beam::internals::{HandlerContext, PipelineInternals};
use beam::prelude::*;
use beam_io_kafka::client::{Connection, producer};
use beam_io_kafka::codec::{Outgoing, Utf8};
use beam_io_kafka::write::delivery::{Deliveries, Delivery, StrictDeliveries};
use beam_io_kafka::write::produce::RecordProducer;
use beam_io_kafka::{Write, WriteOptions};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::mocking::MockCluster;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

fn mock_cluster(
    topics: &[&str],
) -> MockCluster<'static, rdkafka::producer::DefaultProducerContext> {
    let cluster = MockCluster::new(1).expect("a mock cluster");
    for topic in topics {
        cluster
            .create_topic(topic, 1, 1)
            .expect("a topic in the mock cluster");
    }
    cluster
}

fn mock_connection(bootstrap_servers: String) -> Connection {
    Connection::new(bootstrap_servers).with_properties([
        ("enable.idempotence".to_string(), "false".to_string()),
        ("message.timeout.ms".to_string(), "10000".to_string()),
    ])
}

#[test]
fn record_producer_caches_topic_handles_and_delivers_payloads_headers_and_tombstones() {
    let cluster = mock_cluster(&["events.a", "events.b"]);
    let raw_producer = Arc::new(producer(&mock_connection(cluster.bootstrap_servers())).unwrap());
    let mut wrapped = RecordProducer::new(Arc::clone(&raw_producer));
    let deliveries = Deliveries::default();

    // Repeated sends to the same topic reuse one cached topic handle.
    let with_meta = Outgoing {
        key: Some(Cow::Borrowed(&b"k1"[..])),
        value: Some(b"hello".as_slice()),
        headers: vec![
            ("h1", Some(&b"v1"[..])),
            ("empty", Some(&b""[..])),
            ("null", None),
        ],
        timestamp: Some(Instant::from_millis(1_700_000_000_000)),
    };
    wrapped
        .send("events.a", &with_meta, deliveries.send_entry(0))
        .unwrap();
    wrapped
        .send("events.a", &Outgoing::value(b""), deliveries.send_entry(1))
        .unwrap();
    wrapped
        .send("events.a", &Outgoing::default(), deliveries.send_entry(2))
        .unwrap();
    assert_eq!(wrapped.cached_topics(), 1);

    // Sending to a second topic adds one more cached handle.
    wrapped
        .send("events.b", &Outgoing::value(b"b"), deliveries.send_entry(3))
        .unwrap();
    assert_eq!(wrapped.cached_topics(), 2);

    // A topic name containing a NUL byte fails without polluting the cache.
    let err = wrapped
        .send(
            "bad\0topic",
            &Outgoing::value(b"x"),
            deliveries.send_entry(4),
        )
        .unwrap_err();
    assert_eq!(err, RDKafkaErrorCode::InvalidTopic);
    assert_eq!(wrapped.cached_topics(), 2);

    for index in 0..4 {
        assert_eq!(deliveries.wait_for_result(index), Delivery::Delivered);
    }

    // Drop the external `Arc<Producer>` before dropping `RecordProducer` so `TopicHandle`
    // destroys every `rd_kafka_topic_t` before the last `Arc<Producer>` destroys `rd_kafka_t`.
    drop(raw_producer);
    drop(wrapped);
}

#[test]
fn record_producer_works_with_strict_deliveries_and_safe_drop_order() {
    let cluster = mock_cluster(&["events.strict"]);
    let raw_producer = Arc::new(producer(&mock_connection(cluster.bootstrap_servers())).unwrap());
    let mut wrapped = RecordProducer::new(Arc::clone(&raw_producer));
    let strict = StrictDeliveries::default();

    for i in 0..16_u8 {
        let payload = [i; 8];
        wrapped
            .send(
                "events.strict",
                &Outgoing::value(&payload),
                strict.begin_send(),
            )
            .unwrap();
    }
    assert_eq!(wrapped.cached_topics(), 1);
    strict.wait_all();
    assert_eq!(strict.in_flight(), 0);
    assert_eq!(strict.first_error(), None);

    // Dropping `RecordProducer` while the producer is still referenced, then dropping the
    // producer, also destroys handles before `rd_kafka_destroy`.
    drop(wrapped);
    drop(raw_producer);
}

#[test]
fn strict_write_delivers_records_and_fails_bundle_on_broker_rejection() {
    let cluster = mock_cluster(&["events.ok", "events.denied"]);
    let ok_options = WriteOptions::new(cluster.bootstrap_servers(), "events.ok")
        .with_producer_properties([
            ("enable.idempotence".to_string(), "false".to_string()),
            ("message.timeout.ms".to_string(), "10000".to_string()),
        ]);

    let ok_pipeline = Pipeline::new();
    ok_pipeline
        .apply(
            "Create",
            Create::new(vec!["a".to_string(), "b".to_string()]),
        )
        .apply(
            "WriteOk",
            Write::new(ok_options).with_encoder(Utf8).without_failures(),
        );
    ok_pipeline.validate().unwrap();
    let handlers = ok_pipeline.transform_handlers();
    let mut handler = handlers.get("WriteOk/Write").unwrap().instantiate();
    handler.setup().unwrap();
    handler.start_bundle().unwrap();
    let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
    let mut emitted = Vec::new();
    for value in ["a", "b"] {
        let element = value.to_string().encode().unwrap();
        handler
            .process(
                &element,
                &mut HandlerContext::new(&mut emitted).with_header(&header),
            )
            .unwrap();
    }
    handler
        .finish_bundle(&mut HandlerContext::new(&mut emitted).with_header(&header))
        .unwrap();
    handler.teardown().unwrap();
    assert!(emitted.is_empty());

    // Broker rejection fails the bundle in strict mode even with DestinationErrors::ToFailures.
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
    );
    let denied_options = WriteOptions::new(cluster.bootstrap_servers(), "events.denied")
        .with_producer_properties([
            ("enable.idempotence".to_string(), "false".to_string()),
            ("message.timeout.ms".to_string(), "10000".to_string()),
        ]);
    let denied_pipeline = Pipeline::new();
    denied_pipeline
        .apply("Create", Create::new(vec!["v".to_string()]))
        .apply(
            "WriteDenied",
            Write::new(denied_options)
                .with_encoder(Utf8)
                .with_destination_errors(DestinationErrors::ToFailures)
                .without_failures(),
        );
    denied_pipeline.validate().unwrap();
    let handlers = denied_pipeline.transform_handlers();
    let mut handler = handlers.get("WriteDenied/Write").unwrap().instantiate();
    handler.setup().unwrap();
    handler.start_bundle().unwrap();
    let mut emitted = Vec::new();
    let element = "v".to_string().encode().unwrap();
    let result = handler
        .process(
            &element,
            &mut HandlerContext::new(&mut emitted).with_header(&header),
        )
        .and_then(|()| {
            handler.finish_bundle(&mut HandlerContext::new(&mut emitted).with_header(&header))
        });
    handler.teardown().unwrap();
    let err = result.expect_err("strict write fails on broker rejection");
    assert!(err.contains("events.denied"), "{err}");
    assert!(emitted.is_empty());
}
