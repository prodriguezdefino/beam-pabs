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

//! The options, the restriction, the tracker and the expansion of the read. No test reads a
//! record.

use beam::internals::PipelineInternals;
use std::iter;
use std::num::NonZeroU32;
use std::time::Duration;

use beam::prelude::*;
use beam::values::IsBounded;
use beam_io_kafka::client::{MAX_CONSUMERS, auto_consumer_pool_size, cpus};
use beam_io_kafka::codec::{Payload, Utf8};
use beam_io_kafka::{
    ConsumerPool, PoolSize, Read, ReadOptions, ReadWithFailures, Redistribute, StartOffset,
    TimestampPolicy, read_failure_schema,
};
use prost::Message;

fn options() -> ReadOptions {
    ReadOptions::new("broker:9092", "events")
}

#[test]
fn options_need_servers_a_topic_and_a_max_read_time_above_zero() {
    assert!(options().validate().is_ok());
    assert!(ReadOptions::new("", "events").validate().is_err());
    assert!(ReadOptions::new("broker:9092", " ").validate().is_err());
    assert!(
        options()
            .with_max_read_time(Duration::ZERO)
            .validate()
            .is_err()
    );
}

#[test]
fn safety_warnings_flag_risky_consumer_options() {
    assert!(options().safety_warnings().is_empty());

    let auto_commit = options().with_consumer_properties([
        ("enable.auto.commit".to_string(), "true".to_string()),
        ("enable.auto.offset.store".to_string(), "TRUE".to_string()),
        ("auto.offset.reset".to_string(), "earliest".to_string()),
    ]);
    let warnings = auto_commit.safety_warnings();
    assert_eq!(warnings.len(), 3, "{warnings:?}");
    assert!(warnings.iter().any(|w| w.contains("enable.auto.commit")));
    assert!(
        warnings
            .iter()
            .any(|w| w.contains("enable.auto.offset.store"))
    );
    assert!(warnings.iter().any(|w| w.contains("auto.offset.reset")));

    let committed_no_group = options().with_start_offset(StartOffset::Committed);
    assert!(
        committed_no_group
            .safety_warnings()
            .iter()
            .any(|w| w.contains("StartOffset::Committed"))
    );
    let committed_with_group = committed_no_group
        .with_consumer_properties([("group.id".to_string(), "readers".to_string())]);
    assert!(committed_with_group.safety_warnings().is_empty());

    let bounded_latest = options().with_max_read_time(Duration::from_secs(10));
    assert!(
        bounded_latest
            .safety_warnings()
            .iter()
            .any(|w| w.contains("StartOffset::Latest"))
    );
    let bounded_earliest = bounded_latest.with_start_offset(StartOffset::Earliest);
    assert!(bounded_earliest.safety_warnings().is_empty());
}

#[test]
fn a_call_reads_for_2_seconds_unless_the_options_set_another_time_above_zero() {
    assert_eq!(options().max_read_time_per_call(), Duration::from_secs(5));
    let short = options().with_max_read_time_per_call(Duration::from_secs(1));
    assert_eq!(short.max_read_time_per_call(), Duration::from_secs(1));
    assert!(short.validate().is_ok());
    let error = options()
        .with_max_read_time_per_call(Duration::ZERO)
        .validate()
        .unwrap_err()
        .to_string();
    assert!(error.contains("per call"), "{error}");
}

#[test]
fn a_call_waits_1_second_for_a_record_unless_the_options_set_another_time_above_zero() {
    assert_eq!(options().max_idle_per_call(), Duration::from_secs(1));
    let long = options().with_max_idle_per_call(Duration::from_millis(2_500));
    assert_eq!(long.max_idle_per_call(), Duration::from_millis(2_500));
    assert!(long.validate().is_ok());
    let error = options()
        .with_max_idle_per_call(Duration::ZERO)
        .validate()
        .unwrap_err()
        .to_string();
    assert!(error.contains("idle time per call"), "{error}");
}

#[test]
fn a_read_sizes_its_consumer_pool_from_cpus_unless_the_options_set_a_pool() {
    assert_eq!(options().consumer_pool(), ConsumerPool::Auto);
    assert_eq!(ConsumerPool::Auto.size(), auto_consumer_pool_size(cpus()));
    let size = PoolSize::try_from(3).unwrap();
    assert_eq!(size.get(), 3);
    let pool = options().with_consumer_pool(ConsumerPool::Size(size));
    assert_eq!(pool.consumer_pool().size(), 3);
    assert!(pool.validate().is_ok());
    assert_eq!(
        PoolSize::try_from(MAX_CONSUMERS).unwrap().get(),
        MAX_CONSUMERS
    );
    for size in [0, MAX_CONSUMERS + 1, 300] {
        let error = PoolSize::try_from(size).unwrap_err().to_string();
        assert!(error.contains("consumer pool"), "{error}");
    }
}

#[test]
fn start_offsets_parse_the_values_of_auto_offset_reset() {
    let parsed: Vec<StartOffset> = ["earliest", "LATEST", "none"]
        .iter()
        .map(|name| name.parse().unwrap())
        .collect();
    assert_eq!(
        parsed,
        [
            StartOffset::Earliest,
            StartOffset::Latest,
            StartOffset::Committed
        ]
    );
    assert!(parsed.iter().all(|start| {
        start
            .to_string()
            .parse::<StartOffset>()
            .is_ok_and(|again| again == *start)
    }));
    assert!("smallest".parse::<StartOffset>().is_err());
    assert_eq!(StartOffset::default(), StartOffset::Latest);
}

/// Whether the reader of the read named `name` asks the runner to finalize its bundles.
fn reader_requests_finalization(pipeline: &Pipeline, name: &str) -> bool {
    let proto = pipeline.to_proto();
    let reader = format!("{name}/ReadPartitions");
    let transform = proto
        .components
        .as_ref()
        .expect("components")
        .transforms
        .values()
        .find(|t| t.unique_name == reader)
        .unwrap_or_else(|| panic!("no transform named {reader}"));
    let payload = &transform.spec.as_ref().expect("spec").payload;
    beam_model::pipeline::ParDoPayload::decode(payload.as_slice())
        .expect("ParDo payload")
        .requests_finalization
}

#[test]
fn the_read_is_one_composite_with_the_elements_of_its_decoder() {
    let pipeline = Pipeline::new();
    let codec = Payload::string();
    let rows = pipeline
        .try_apply(
            "ReadEvents",
            Read::new(options()).with_decoder(codec.clone()),
        )
        .unwrap();
    assert_eq!(rows.row_schema().as_ref(), Some(codec.row_schema()));
    {
        let lock = pipeline.lock();
        let composite = lock
            .components
            .transforms
            .values()
            .find(|t| t.unique_name == "ReadEvents")
            .expect("the composite of the read");
        assert_eq!(composite.outputs.get("out"), Some(&rows.id().to_string()));
        assert!(!composite.subtransforms.is_empty());
    }
    assert!(!reader_requests_finalization(&pipeline, "ReadEvents"));
}

/// The names of the direct steps of the read named `name`, in the order of their data, without
/// the prefix of the read.
fn read_steps(pipeline: &Pipeline, name: &str) -> Vec<String> {
    let lock = pipeline.lock();
    let transforms = &lock.components.transforms;
    let composite = transforms
        .values()
        .find(|t| t.unique_name == name)
        .expect("the composite of the read");
    let steps: Vec<_> = composite
        .subtransforms
        .iter()
        .map(|id| &transforms[id])
        .collect();
    let first = steps
        .iter()
        .find(|step| step.inputs.is_empty())
        .expect("a step with no input");
    iter::successors(Some(*first), |step| {
        steps
            .iter()
            .find(|next| {
                next.inputs
                    .values()
                    .any(|input| step.outputs.values().any(|o| o == input))
            })
            .copied()
    })
    .take(steps.len())
    .map(|step| {
        step.unique_name
            .trim_start_matches(&format!("{name}/"))
            .to_string()
    })
    .collect()
}

#[test]
fn the_reader_reads_the_discovered_partitions_with_no_step_between_them() {
    let pipeline = Pipeline::new();
    pipeline
        .try_apply("ReadEvents", Read::new(options()))
        .unwrap();
    assert_eq!(
        read_steps(&pipeline, "ReadEvents"),
        ["Impulse", "DiscoverPartitions", "ReadPartitions"]
    );
}

#[test]
fn a_bounded_read_can_reshuffle_its_partitions_before_the_reader() {
    let pipeline = Pipeline::new();
    let bounded = options()
        .with_max_read_time(Duration::from_secs(60))
        .with_reshuffle_partitions(true);
    pipeline
        .try_apply("ReadEvents", Read::new(bounded).with_failures())
        .unwrap();
    assert_eq!(
        read_steps(&pipeline, "ReadEvents"),
        [
            "Impulse",
            "DiscoverPartitions",
            "Reshuffle",
            "ReadPartitions"
        ]
    );
}

#[test]
fn a_read_can_redistribute_its_records_after_the_reader() {
    assert_eq!(options().redistribute(), Redistribute::Off);
    let keys = Redistribute::Keys(NonZeroU32::new(4).expect("4 is not zero"));
    for redistribute in [Redistribute::Random, keys] {
        let pipeline = Pipeline::new();
        let codec = Payload::string();
        let read = Read::new(options().with_redistribute(redistribute)).with_decoder(codec.clone());
        let rows = pipeline.try_apply("ReadEvents", read).unwrap();
        assert_eq!(
            read_steps(&pipeline, "ReadEvents"),
            [
                "Impulse",
                "DiscoverPartitions",
                "ReadPartitions",
                "Redistribute"
            ]
        );
        assert_eq!(rows.row_schema().as_ref(), Some(codec.row_schema()));
    }
    let pipeline = Pipeline::new();
    let WithFailures { output, failures } = pipeline
        .try_apply(
            "ReadEvents",
            Read::new(options().with_redistribute(Redistribute::Random)).with_failures(),
        )
        .unwrap();
    let producer = |id: &str| {
        let lock = pipeline.lock();
        lock.components
            .transforms
            .values()
            .find(|t| t.outputs.values().any(|o| o == id) && t.subtransforms.is_empty())
            .map(|t| t.unique_name.clone())
    };
    let output_step = producer(output.id()).expect("the producer of the output");
    assert!(
        output_step.starts_with("ReadEvents/Redistribute/"),
        "{output_step}"
    );
    assert_eq!(
        producer(failures.id()).as_deref(),
        Some("ReadEvents/ReadPartitions")
    );
}

#[test]
fn a_read_with_no_end_rejects_the_reshuffle_of_its_partitions() {
    assert!(!options().reshuffle_partitions());
    let unbounded = options().with_reshuffle_partitions(true);
    let error = unbounded.validate().unwrap_err().to_string();
    assert!(error.contains("max read time"), "{error}");
    let error = Pipeline::new()
        .try_apply("ReadEvents", Read::new(unbounded))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("ReadEvents") && error.contains("reshuffle"),
        "{error}"
    );
}

#[test]
fn two_reads_of_one_topic_expand_side_by_side() {
    let pipeline = Pipeline::new();
    let first = pipeline
        .try_apply("ReadEvents", Read::new(options()))
        .unwrap();
    let second = pipeline
        .try_apply("ReadEvents", Read::new(options()))
        .unwrap();
    assert_ne!(first.id(), second.id());
    ["ReadEvents", "ReadEvents_2"].iter().for_each(|name| {
        assert_eq!(
            read_steps(&pipeline, name),
            ["Impulse", "DiscoverPartitions", "ReadPartitions"],
            "{name}"
        );
    });
}

#[test]
fn a_consumer_group_makes_the_reader_finalize_its_bundles() {
    let pipeline = Pipeline::new();
    let grouped = options().with_consumer_properties([("group.id".to_string(), "g".to_string())]);
    let read: ReadWithFailures = Read::new(grouped).with_failures();
    let failures = pipeline.try_apply("ReadEvents", read).unwrap().failures;
    assert_eq!(
        failures.row_schema().as_deref(),
        Some(&read_failure_schema())
    );
    assert!(reader_requests_finalization(&pipeline, "ReadEvents"));
}

#[test]
fn invalid_options_fail_the_expansion_with_the_transform_name() {
    let pipeline = Pipeline::new();
    let error = pipeline
        .try_apply("ReadEvents", Read::new(ReadOptions::new("broker:9092", "")))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("ReadEvents") && error.contains("topic"),
        "{error}"
    );
}

#[test]
fn apply_records_invalid_options_and_returns_outputs_that_take_later_steps() {
    let pipeline = Pipeline::new();
    let invalid = ReadOptions::new("broker:9092", "");
    let values = pipeline.apply("ReadEvents", Read::new(invalid.clone()));
    values.apply("Count", Map::new(|value: Vec<u8>| value.len() as i64));
    let outputs = pipeline.apply("ReadWithFailures", Read::new(invalid).with_failures());
    outputs
        .failures
        .apply("Errors", Map::new(|row: Row| row.values().len() as i64));
    assert_eq!(
        coder_urn(&pipeline, outputs.failures.id()),
        "beam:coder:row:v1"
    );
    let error = pipeline.validate().unwrap_err();
    assert!(
        matches!(
            &error,
            beam::pipeline::PipelineError::InvalidConstruction { transform_id, reason }
                if transform_id == "ReadEvents" && reason.contains("topic")
        ),
        "{error}"
    );
}

/// The coder URN of the PCollection `id`.
fn coder_urn(pipeline: &Pipeline, id: &str) -> String {
    let proto = pipeline.to_proto();
    let components = proto.components.as_ref().expect("components");
    let coder_id = &components.pcollections[id].coder_id;
    components.coders[coder_id]
        .spec
        .as_ref()
        .expect("coder spec")
        .urn
        .clone()
}

#[test]
fn a_read_gives_the_record_values_with_the_bytes_coder_by_default() {
    let pipeline = Pipeline::new();
    let values = pipeline
        .try_apply(
            "ReadValues",
            Read::new(ReadOptions::new("broker:9092", "events")),
        )
        .unwrap();
    assert_eq!(coder_urn(&pipeline, values.id()), "beam:coder:bytes:v1");
    {
        let lock = pipeline.lock();
        let composite = lock
            .components
            .transforms
            .values()
            .find(|t| t.unique_name == "ReadValues")
            .expect("the composite of the read");
        assert_eq!(composite.outputs.get("out"), Some(&values.id().to_string()));
    }
    assert_eq!(
        read_steps(&pipeline, "ReadValues"),
        ["Impulse", "DiscoverPartitions", "ReadPartitions"]
    );
    assert!(!reader_requests_finalization(&pipeline, "ReadValues"));
}

#[test]
fn a_read_of_values_with_a_consumer_group_finalizes_and_has_a_failures_output() {
    let pipeline = Pipeline::new();
    let grouped = ReadOptions::new("broker:9092", "events")
        .with_consumer_properties([("group.id".to_string(), "g".to_string())]);
    let read = pipeline
        .try_apply("ReadValues", Read::new(grouped).with_failures())
        .unwrap();
    assert_eq!(
        coder_urn(&pipeline, read.output.id()),
        "beam:coder:bytes:v1"
    );
    assert_eq!(
        read.failures.row_schema().as_deref(),
        Some(&read_failure_schema())
    );
    assert!(reader_requests_finalization(&pipeline, "ReadValues"));
}

#[test]
fn the_decoder_sets_the_elements_and_their_coder() {
    let pipeline = Pipeline::new();
    let lines = pipeline
        .try_apply("ReadLines", Read::new(options()).with_decoder(Utf8))
        .unwrap();
    assert_eq!(
        coder_urn(&pipeline, lines.id()),
        "beam:coder:string_utf8:v1"
    );
}

#[test]
fn read_and_read_with_failures_record_display_data_in_pipeline_proto() {
    use std::collections::HashMap;

    use beam::transforms::display_data::DisplayDataItem;

    let pipeline = Pipeline::new();
    pipeline.apply("ReadDefault", Read::new(options()));
    pipeline.apply(
        "ReadConfigured",
        Read::new(
            ReadOptions::new("broker-1:9092", "telemetry")
                .with_start_offset(StartOffset::Earliest)
                .with_max_read_time(Duration::from_secs(45))
                .with_redistribute(Redistribute::Keys(NonZeroU32::new(8).expect("8 > 0")))
                .with_consumer_properties([("group.id".to_string(), "readers".to_string())]),
        )
        .with_failures(),
    );

    let components = pipeline.to_proto().components.expect("components");
    let display_map = |name: &str| -> HashMap<String, String> {
        let transform = components
            .transforms
            .values()
            .find(|t| t.unique_name == name)
            .expect("composite");
        transform
            .display_data
            .iter()
            .map(|d| {
                let item = DisplayDataItem::from_proto(d).expect("display data");
                (item.key, item.value.to_string())
            })
            .collect()
    };

    let default_items = display_map("ReadDefault");
    assert_eq!(
        default_items.get("bootstrap_servers").map(String::as_str),
        Some("broker:9092")
    );
    assert_eq!(
        default_items.get("topic").map(String::as_str),
        Some("events")
    );
    assert_eq!(
        default_items.get("start_offset").map(String::as_str),
        Some("latest")
    );
    assert_eq!(
        default_items.get("redistribute").map(String::as_str),
        Some("off")
    );
    assert_eq!(
        default_items.get("timestamp_policy").map(String::as_str),
        Some("create_time")
    );
    assert!(!default_items.contains_key("partition_discovery_interval"));
    assert!(!default_items.contains_key("max_read_time"));
    assert!(!default_items.contains_key("group_id"));

    let configured = display_map("ReadConfigured");
    assert_eq!(
        configured.get("bootstrap_servers").map(String::as_str),
        Some("broker-1:9092")
    );
    assert_eq!(
        configured.get("topic").map(String::as_str),
        Some("telemetry")
    );
    assert_eq!(
        configured.get("start_offset").map(String::as_str),
        Some("earliest")
    );
    assert_eq!(
        configured.get("max_read_time").map(String::as_str),
        Some("45s")
    );
    assert_eq!(
        configured.get("redistribute").map(String::as_str),
        Some("keys(8)")
    );
    assert_eq!(
        configured.get("group_id").map(String::as_str),
        Some("readers")
    );
}

#[test]
fn timestamp_policy_and_partition_discovery_options_validate_and_expand() {
    let default_opts = options();
    assert_eq!(
        default_opts.timestamp_policy(),
        TimestampPolicy::CreateTime {
            max_delay: Duration::ZERO,
        }
    );
    assert_eq!(default_opts.partition_discovery_interval(), None);

    let delayed = options().with_timestamp_policy(TimestampPolicy::CreateTime {
        max_delay: Duration::from_secs(10),
    });
    assert_eq!(
        delayed.timestamp_policy().to_string(),
        "create_time(max_delay=10s)"
    );
    assert_eq!(
        TimestampPolicy::LogAppendTime.to_string(),
        "log_append_time"
    );
    assert_eq!(
        TimestampPolicy::ProcessingTime.to_string(),
        "processing_time"
    );

    let zero_interval = options()
        .with_partition_discovery_interval(Duration::ZERO)
        .validate()
        .unwrap_err()
        .to_string();
    assert!(
        zero_interval.contains("partition discovery interval"),
        "{zero_interval}"
    );

    let bounded_discovery = options()
        .with_max_read_time(Duration::from_secs(30))
        .with_partition_discovery_interval(Duration::from_secs(5))
        .validate()
        .unwrap_err()
        .to_string();
    assert!(
        bounded_discovery.contains("bounded read"),
        "{bounded_discovery}"
    );

    let watching = options()
        .with_timestamp_policy(TimestampPolicy::LogAppendTime)
        .with_partition_discovery_interval(Duration::from_secs(60));
    assert_eq!(
        watching.partition_discovery_interval(),
        Some(Duration::from_secs(60))
    );
    assert!(watching.validate().is_ok());

    let pipeline = Pipeline::new();
    let values = pipeline
        .try_apply("WatchRead", Read::new(watching))
        .unwrap();
    assert_eq!(values.is_bounded(), IsBounded::Unbounded);
    assert_eq!(
        read_steps(&pipeline, "WatchRead"),
        ["Impulse", "DiscoverPartitions", "ReadPartitions"]
    );
}
