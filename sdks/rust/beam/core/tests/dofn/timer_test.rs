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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use beam_core::coders::{
    DefaultCoder, TimerAction, TimerCoder, TimerRecord, URN_GLOBAL_WINDOW, URN_STRING_UTF8,
    URN_TIMER,
};
use beam_core::internals::{TimerCollector, TimerFamilySpec};
use beam_core::pipeline::Pipeline;
use beam_core::pipeline::URN_REQUIREMENT_STATEFUL;
use beam_core::prelude::*;
use beam_core::transforms::{Create, ParDo};
use beam_model::pipeline::time_domain::Enum as TimeDomainProto;
use beam_model::pipeline::{Coder as ProtoCoder, FunctionSpec};

#[test]
fn test_timer_coder_roundtrip_set_and_clear() {
    let mut coders = HashMap::new();
    coders.insert(
        "key_coder".to_string(),
        ProtoCoder {
            spec: Some(FunctionSpec {
                urn: URN_STRING_UTF8.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: Vec::new(),
        },
    );
    coders.insert(
        "window_coder".to_string(),
        ProtoCoder {
            spec: Some(FunctionSpec {
                urn: URN_GLOBAL_WINDOW.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: Vec::new(),
        },
    );

    // Timer set record roundtrip.
    let user_key = "user_42".to_string().encode().unwrap();
    let set_record = TimerRecord::new_set(
        user_key.clone(),
        "tag_alpha",
        Instant::from_millis(1_700_000_000),
        Instant::from_millis(1_699_999_990),
    );
    let mut buf = Vec::new();
    TimerCoder::encode(&set_record, &mut buf).unwrap();

    let mut cursor = &buf[..];
    let decoded_set =
        TimerCoder::decode(&mut cursor, "key_coder", "window_coder", &coders).unwrap();
    assert_eq!(decoded_set, set_record);
    assert_eq!(buf.len() - cursor.len(), buf.len());

    // Timer clear record roundtrip: clear bit 1, fields 5-7 omitted.
    let clear_record = TimerRecord::new_clear(user_key, "tag_beta");
    let mut clear_buf = Vec::new();
    TimerCoder::encode(&clear_record, &mut clear_buf).unwrap();

    let mut clear_cursor = &clear_buf[..];
    let decoded_clear =
        TimerCoder::decode(&mut clear_cursor, "key_coder", "window_coder", &coders).unwrap();
    assert_eq!(decoded_clear, clear_record);
    assert_eq!(clear_buf.len() - clear_cursor.len(), clear_buf.len());

    // The clear byte is the last byte of a clear record. Only 0 and 1 are valid (C3-F18).
    let mut bad_buf = clear_buf.clone();
    *bad_buf.last_mut().unwrap() = 0x02;
    let err = TimerCoder::decode(
        &mut &bad_buf.as_slice()[..],
        "key_coder",
        "window_coder",
        &coders,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("Invalid timer clear byte: 2"),
        "{err}"
    );
}

#[test]
fn a_timer_window_count_of_zero_is_valid_and_a_negative_one_is_not() {
    let coder = |urn: &str| ProtoCoder {
        spec: Some(FunctionSpec {
            urn: urn.to_string(),
            payload: Vec::new(),
        }),
        component_coder_ids: Vec::new(),
    };
    let coders = HashMap::from([
        ("key_coder".to_string(), coder(URN_STRING_UTF8)),
        ("window_coder".to_string(), coder(URN_GLOBAL_WINDOW)),
    ]);
    let decode =
        |bytes: &[u8]| TimerCoder::decode(&mut &bytes[..], "key_coder", "window_coder", &coders);

    let mut windowless = TimerRecord::new_clear("k".to_string().encode().unwrap(), "");
    windowless.windows.clear();
    let mut buf = Vec::new();
    TimerCoder::encode(&windowless, &mut buf).unwrap();
    assert_eq!(
        decode(&buf).expect("a timer may carry no windows"),
        windowless
    );

    // The same record claiming -1 windows: the count follows the key and the empty tag.
    let count_at = buf.len() - 5;
    buf[count_at..count_at + 4].copy_from_slice(&(-1i32).to_be_bytes());
    let err = decode(&buf).expect_err("a negative window count is malformed");
    assert_eq!(err.to_string(), "Negative timer window count: -1");
}

#[test]
fn a_timer_pane_with_the_metadata_flag_is_read_past_its_metadata() {
    let coder = |urn: &str| ProtoCoder {
        spec: Some(FunctionSpec {
            urn: urn.to_string(),
            payload: Vec::new(),
        }),
        component_coder_ids: Vec::new(),
    };
    let coders = HashMap::from([
        ("key_coder".to_string(), coder(URN_STRING_UTF8)),
        ("window_coder".to_string(), coder(URN_GLOBAL_WINDOW)),
    ]);
    let record = TimerRecord::new_set(
        "k".to_string().encode().unwrap(),
        "t",
        Instant::from_millis(10),
        Instant::from_millis(5),
    );
    let mut buf = Vec::new();
    TimerCoder::encode(&record, &mut buf).unwrap();
    // The pane is the last byte and has no indices. Flag metadata and append a blob.
    let pane = buf.last_mut().unwrap();
    assert_eq!(*pane & 0xF0, 0, "the test expects a one-byte pane");
    *pane |= 0x80;
    buf.extend_from_slice(&[0x02, 0xAA, 0xBB]);
    let body_len = buf.len();
    buf.push(0xEE); // sentinel

    let mut cursor = &buf[..];
    let decoded = TimerCoder::decode(&mut cursor, "key_coder", "window_coder", &coders).unwrap();
    assert_eq!(decoded, record);
    assert_eq!(buf.len() - cursor.len(), body_len);
}

#[derive(Timers)]
#[beam(crate = "beam_core")]
enum InactivityTimers {
    #[timer(processing_time, id = "inactivity_timer")]
    Inactive,
    #[timer(processing_time, id = "tagged_timer")]
    InactiveTagged(String),
}

/// Sets a relative timer and clears a tagged one for each element. It has no state.
#[derive(Clone)]
struct InactivityFn;

impl StatefulDoFn for InactivityFn {
    type Key = String;
    type Value = ();
    type Out = String;
    type State = ();
    type Timer = InactivityTimers;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(InactivityTimers::Inactive)
            .after(Duration::from_millis(5000))?;
        ctx.timer(InactivityTimers::InactiveTagged("session_tag".to_string()))
            .clear()
    }
}

#[test]
fn timers_are_set_for_the_key_and_transform_of_the_element_without_a_state_backend() {
    use beam_core::internals::{HandlerContext, TimerChange};
    use beam_core::transforms::IntoParDoFn;

    let collector = Arc::new(TimerCollector::new());
    let mut sink = Vec::<Vec<u8>>::new();
    let element = ("key1".to_string(), ()).encode().expect("encode");
    let mut handler = InactivityFn.into_handler().instantiate();
    {
        let mut ctx = HandlerContext::new(&mut sink)
            .with_timer_collector(Some(&collector))
            .with_transform_id("inactivity");
        handler.process(&element, &mut ctx).expect("process");
    }

    let key = "key1".to_string().encode().expect("encode");
    let drained = collector.drain();
    let [set, clear] = drained.as_slice() else {
        panic!("expected one set and one clear, got {}", drained.len());
    };
    assert!(matches!(set.record.action, TimerAction::Set { .. }));
    assert_eq!(set.record.dynamic_tag, "");
    assert_eq!(
        (clear.record.action, clear.record.dynamic_tag.as_str()),
        (TimerAction::Clear, "session_tag")
    );
    assert!(drained.iter().all(
        |TimerChange {
             transform_id,
             record,
             ..
         }| { transform_id.as_ref() == "inactivity" && record.user_key == key }
    ));
    assert!(collector.drain().is_empty(), "drain takes every change");
}

#[test]
fn drained_changes_keep_their_order_and_transform() {
    let collector = TimerCollector::new();
    let at = Instant::from_millis(10);
    collector.push(
        "first",
        "f",
        TimerRecord::new_set(b"k".to_vec(), "a", at, at),
    );
    collector.push("second", "f", TimerRecord::new_clear(b"k".to_vec(), "b"));
    collector.push("first", "g", TimerRecord::new_clear(b"k".to_vec(), "c"));

    let drained = collector
        .drain()
        .into_iter()
        .map(|c| {
            (
                c.transform_id.to_string(),
                c.family.into_owned(),
                c.record.dynamic_tag,
            )
        })
        .collect::<Vec<_>>();
    let expected = [
        ("first", "f", "a"),
        ("second", "f", "b"),
        ("first", "g", "c"),
    ]
    .map(|(t, f, tag)| (t.to_string(), f.to_string(), tag.to_string()));
    assert_eq!(drained, expected);
}

#[test]
fn timer_collector_reuses_transform_id_arc_and_borrows_static_family() {
    use std::borrow::Cow;

    let collector = TimerCollector::new();
    collector.push("t1", "f1", TimerRecord::new_clear(b"k".to_vec(), ""));
    collector.push("t1", "f2", TimerRecord::new_clear(b"k".to_vec(), ""));
    collector.push("t2", "f1", TimerRecord::new_clear(b"k".to_vec(), ""));
    collector.push("t2", "f2", TimerRecord::new_clear(b"k".to_vec(), ""));

    let drained = collector.drain();
    assert_eq!(drained.len(), 4);
    assert!(Arc::ptr_eq(
        &drained[0].transform_id,
        &drained[1].transform_id
    ));
    assert!(!Arc::ptr_eq(
        &drained[1].transform_id,
        &drained[2].transform_id
    ));
    assert!(Arc::ptr_eq(
        &drained[2].transform_id,
        &drained[3].transform_id
    ));
    assert!(
        drained
            .iter()
            .all(|change| matches!(change.family, Cow::Borrowed(_)))
    );
}

#[test]
fn timer_family_specs_carry_their_time_domain_into_the_proto() {
    for (spec, domain) in [
        (TimerFamilySpec::event_time("e"), TimeDomainProto::EventTime),
        (
            TimerFamilySpec::processing_time("p"),
            TimeDomainProto::ProcessingTime,
        ),
    ] {
        let proto = spec.to_proto("coder");
        assert_eq!(proto.time_domain, domain as i32, "{spec:?}");
        assert_eq!(proto.timer_family_coder_id, "coder");
    }
}

#[derive(Timers)]
#[beam(crate = "beam_core")]
enum EventTimers {
    #[timer(event_time, id = "event_timer")]
    Event,
}

#[derive(Clone)]
struct StatefulTimerDoFn;

impl StatefulDoFn for StatefulTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = ();
    type Timer = EventTimers;

    fn process_element(
        &mut self,
        key: &Self::Key,
        val: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(EventTimers::Event)
            .at(Instant::from_millis(val + 1000))?;
        ctx.emit((key.clone(), val))
    }
}

#[test]
fn test_timer_transform_populates_proto_and_pipeline_requirements() {
    let pipeline = Pipeline::new();
    let words = pipeline.apply("Create", Create::new(vec![("key".to_string(), 100i64)]));

    let _ = words.apply("timer_pardo", ParDo::new(StatefulTimerDoFn));

    let proto = pipeline.to_proto();
    assert!(
        proto
            .requirements
            .contains(&URN_REQUIREMENT_STATEFUL.to_string()),
        "Pipeline requirements must contain URN_REQUIREMENT_STATEFUL when timers are declared"
    );

    let components = proto.components.unwrap();
    let has_timer_coder = components
        .coders
        .values()
        .any(|c| c.spec.as_ref().map(|s| s.urn.as_str()) == Some(URN_TIMER));
    assert!(has_timer_coder, "Pipeline coders must contain URN_TIMER");
}

#[test]
fn test_timer_coder_encode_clear_matches_clear_record() {
    let key_bytes = "key-1".to_string().encode().unwrap();
    let set = TimerRecord::new_set(
        key_bytes.clone(),
        "tag-a",
        Instant::from_millis(2_000),
        Instant::from_millis(1_500),
    );
    let clear = TimerRecord::new_clear(key_bytes, "tag-a");

    let mut encoded_clear = Vec::new();
    TimerCoder::encode_clear(&set, &mut encoded_clear).unwrap();
    let mut expected = Vec::new();
    TimerCoder::encode(&clear, &mut expected).unwrap();
    assert_eq!(encoded_clear, expected);
}
