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

//! Integration tests for `BeamFnData` multiplexing, EOF handling, and inbound lifecycle.

use std::iter;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use beam_harness::bundle_processor::BundleProcessor;
use beam_harness::control::ControlClient;
use beam_harness::data::{DataError, DataManager, DataStreamConnector, NamedStream};
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleRequest, RegisterRequest, elements,
    instruction_request::Request,
};

use crate::common::{
    STAGE_ID, identity_handlers, in_memory_data_manager, linear_descriptor, reserve_inbound, within,
};

struct ControlledInboundConnector {
    rx: AsyncMutex<Option<mpsc::Receiver<Result<Elements, String>>>>,
}

#[async_trait]
impl DataStreamConnector for ControlledInboundConnector {
    async fn connect(
        &self,
        _data_stream_id: &str,
        _endpoint: Option<&str>,
    ) -> Result<NamedStream, DataError> {
        let rx = self
            .rx
            .lock()
            .await
            .take()
            .expect("controlled inbound stream used once");
        let (tx, _out_rx) = mpsc::channel(4);
        Ok(NamedStream {
            outbound: tx,
            inbound: Box::pin(ReceiverStream::new(rx)),
        })
    }
}

pub(crate) fn chunk(instruction_id: &str, data: &[u8], is_last: bool) -> Elements {
    Elements {
        data: vec![elements::Data {
            instruction_id: instruction_id.to_string(),
            transform_id: "source_transform".to_string(),
            data: data.to_vec(),
            is_last,
        }],
        timers: Vec::new(),
    }
}

#[tokio::test]
async fn test_concurrent_bundle_multiplexing() {
    let (data_out_tx, mut data_out_rx) = mpsc::channel(64);
    let data_manager = in_memory_data_manager(data_out_tx);
    let bundle_processor = Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        identity_handlers(&[STAGE_ID]),
    ));
    let control_client = ControlClient::new(bundle_processor);

    let desc = linear_descriptor("desc_concurrent");
    control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "reg_concurrent".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![desc],
            })),
        })
        .await;

    // Send interleaved chunks for both instructions while the two bundles run.
    tokio::spawn({
        let dm = data_manager.clone();
        async move {
            // Let the bundles start before the data arrives.
            tokio::time::sleep(Duration::from_millis(15)).await;

            // Each frame carries one chunk for each instruction, in a different order.
            dm.handle_inbound_elements(Elements {
                data: vec![
                    elements::Data {
                        instruction_id: "inst_1".to_string(),
                        transform_id: "source_transform".to_string(),
                        data: b"hello_bundle_1_part1-".to_vec(),
                        is_last: false,
                    },
                    elements::Data {
                        instruction_id: "inst_2".to_string(),
                        transform_id: "source_transform".to_string(),
                        data: b"alpha_bundle_2_part1-".to_vec(),
                        is_last: false,
                    },
                ],
                timers: Vec::new(),
            })
            .await;

            dm.handle_inbound_elements(Elements {
                data: vec![
                    elements::Data {
                        instruction_id: "inst_2".to_string(),
                        transform_id: "source_transform".to_string(),
                        data: b"alpha_bundle_2_part2".to_vec(),
                        is_last: false,
                    },
                    elements::Data {
                        instruction_id: "inst_1".to_string(),
                        transform_id: "source_transform".to_string(),
                        data: b"hello_bundle_1_part2".to_vec(),
                        is_last: false,
                    },
                ],
                timers: Vec::new(),
            })
            .await;

            // The last frame carries only the EOF markers.
            dm.handle_inbound_elements(Elements {
                data: vec![
                    elements::Data {
                        instruction_id: "inst_1".to_string(),
                        transform_id: "source_transform".to_string(),
                        data: Vec::new(),
                        is_last: true,
                    },
                    elements::Data {
                        instruction_id: "inst_2".to_string(),
                        transform_id: "source_transform".to_string(),
                        data: Vec::new(),
                        is_last: true,
                    },
                ],
                timers: Vec::new(),
            })
            .await;
        }
    });

    let client1 = control_client.clone();
    let task1 = tokio::spawn(async move {
        client1
            .handle_instruction(InstructionRequest {
                instruction_id: "inst_1".to_string(),
                request: Some(Request::ProcessBundle(ProcessBundleRequest {
                    process_bundle_descriptor_id: "desc_concurrent".to_string(),
                    cache_tokens: Vec::new(),
                    elements: None,
                    has_no_state: false,
                    only_bundle_for_keys: false,
                    data_stream_id: String::new(),
                })),
            })
            .await
    });

    let client2 = control_client.clone();
    let task2 = tokio::spawn(async move {
        client2
            .handle_instruction(InstructionRequest {
                instruction_id: "inst_2".to_string(),
                request: Some(Request::ProcessBundle(ProcessBundleRequest {
                    process_bundle_descriptor_id: "desc_concurrent".to_string(),
                    cache_tokens: Vec::new(),
                    elements: None,
                    has_no_state: false,
                    only_bundle_for_keys: false,
                    data_stream_id: String::new(),
                })),
            })
            .await
    });

    let (res1, res2) = within("both bundles", async { tokio::join!(task1, task2) }).await;
    let resp1 = res1.unwrap();
    let resp2 = res2.unwrap();

    assert!(resp1.error.is_empty(), "Bundle 1 failed: {}", resp1.error);
    assert!(resp2.error.is_empty(), "Bundle 2 failed: {}", resp2.error);

    // The output of each instruction contains only its own chunks, in order.
    let mut data1 = Vec::new();
    let mut data2 = Vec::new();
    let mut is_last_1 = false;
    let mut is_last_2 = false;

    while let Ok(elems) = data_out_rx.try_recv() {
        for d in elems.data {
            if d.instruction_id == "inst_1" {
                if !d.data.is_empty() {
                    data1.extend_from_slice(&d.data);
                }
                if d.is_last {
                    is_last_1 = true;
                }
            } else if d.instruction_id == "inst_2" {
                if !d.data.is_empty() {
                    data2.extend_from_slice(&d.data);
                }
                if d.is_last {
                    is_last_2 = true;
                }
            }
        }
    }

    assert_eq!(data1, b"hello_bundle_1_part1-hello_bundle_1_part2");
    assert_eq!(data2, b"alpha_bundle_2_part1-alpha_bundle_2_part2");
    assert!(is_last_1, "Bundle 1 must emit EOF");
    assert!(is_last_2, "Bundle 2 must emit EOF");
}

#[tokio::test]
async fn test_empty_vs_non_empty_is_last_eof() {
    let (data_out_tx, mut data_out_rx) = mpsc::channel(64);
    let data_manager = in_memory_data_manager(data_out_tx);
    let bundle_processor = Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        identity_handlers(&[STAGE_ID]),
    ));
    let control_client = ControlClient::new(bundle_processor);

    let desc = linear_descriptor("desc_eof_styles");
    control_client
        .handle_instruction(InstructionRequest {
            instruction_id: "reg_eof".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![desc],
            })),
        })
        .await;

    // A frame with a payload and is_last set ends the input.
    tokio::spawn({
        let dm = data_manager.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            dm.handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: "inst_eof_direct".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: b"direct_eof_payload".to_vec(),
                    is_last: true,
                }],
                timers: Vec::new(),
            })
            .await;
        }
    });

    let resp = within(
        "the bundle",
        control_client.handle_instruction(InstructionRequest {
            instruction_id: "inst_eof_direct".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_eof_styles".to_string(),
                cache_tokens: Vec::new(),
                elements: None,
                has_no_state: false,
                only_bundle_for_keys: false,
                data_stream_id: String::new(),
            })),
        }),
    )
    .await;
    assert!(resp.error.is_empty());

    let mut output = Vec::new();
    let mut saw_eof = false;
    while let Ok(elems) = data_out_rx.try_recv() {
        for d in elems.data {
            if !d.data.is_empty() {
                output.extend_from_slice(&d.data);
            }
            if d.is_last {
                saw_eof = true;
            }
        }
    }
    assert_eq!(output, b"direct_eof_payload");
    assert!(saw_eof, "Direct EOF must emit outbound EOF marker");

    // A payload frame followed by an empty frame with is_last set also ends the input.
    data_manager
        .handle_inbound_elements(Elements {
            data: vec![
                elements::Data {
                    instruction_id: "inst_eof_separate".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: b"separate_eof_payload".to_vec(),
                    is_last: false,
                },
                elements::Data {
                    instruction_id: "inst_eof_separate".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: Vec::new(),
                    is_last: true,
                },
            ],
            timers: Vec::new(),
        })
        .await;
    let resp = within(
        "the bundle",
        control_client.handle_instruction(InstructionRequest {
            instruction_id: "inst_eof_separate".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_eof_styles".to_string(),
                ..Default::default()
            })),
        }),
    )
    .await;
    assert!(resp.error.is_empty(), "{}", resp.error);

    let chunks: Vec<_> = iter::from_fn(|| data_out_rx.try_recv().ok())
        .flat_map(|elems| elems.data)
        .map(|d| (d.data, d.is_last))
        .collect();
    // The empty EOF frame is not an element. Expect one payload chunk, then one EOF.
    assert_eq!(
        chunks,
        [
            (b"separate_eof_payload".to_vec(), false),
            (Vec::new(), true)
        ]
    );
}

#[tokio::test]
async fn a_stall_report_gives_the_messages_since_the_previous_report() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let _inbound = reserve_inbound(&dm, "inst", false);
    for _ in 0..3 {
        dm.handle_inbound_elements(chunk("inst", b"x", false)).await;
    }

    let first = dm.describe_inbound("inst");
    let second = dm.describe_inbound("inst");

    assert!(
        first.starts_with("stream: 3 messages, 3 since the previous report"),
        "{first}"
    );
    assert!(
        second.starts_with("stream: 3 messages, 0 since the previous report"),
        "{second}"
    );
}

#[tokio::test]
async fn data_for_an_ended_instruction_is_dropped() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    drop(reserve_inbound(&dm, "inst_done", false));

    dm.handle_inbound_elements(chunk("inst_done", b"late", true))
        .await;

    // Had the late chunk been buffered, a new registration would replay it.
    let mut inbound = reserve_inbound(&dm, "inst_done", false);
    assert!(
        inbound.data.try_recv().is_err(),
        "late data must not be buffered"
    );
    // An ended instruction gets no more data, so its new receiver is closed.
    assert_eq!(
        inbound.data.try_recv(),
        Err(TryRecvError::Disconnected),
        "an ended instruction registers closed"
    );
}

#[tokio::test]
async fn a_closed_data_stream_fails_waiting_and_later_bundles() {
    let (in_tx, in_rx) = mpsc::channel(4);
    let dm = DataManager::lazy(
        "127.0.0.1:9001",
        Arc::new(ControlledInboundConnector {
            rx: AsyncMutex::new(Some(in_rx)),
        }),
    );
    let (mut waiting, reserved) = dm
        .reserve_bundle_inbound("inst_waiting", "", &[None::<&str>], false)
        .expect("reserve waiting");
    dm.open_reserved_streams(&reserved)
        .await
        .expect("open stream");

    // Closing the inbound stream invokes `fail_stream` for all bound bundles.
    drop(in_tx);

    assert_eq!(
        within("the waiting receiver", waiting.data.recv()).await,
        None,
        "closed before is_last"
    );
    // A late registration for the failed instruction starts out closed.
    let mut late = dm
        .reserve_bundle_inbound("inst_waiting", "", &[None::<&str>], false)
        .expect("reserve failed instruction")
        .0;
    assert_eq!(
        within("the late receiver", late.data.recv()).await,
        None,
        "failed instruction stays closed"
    );

    // After shutdown, new bundle reservations are rejected outright.
    dm.shutdown();
    assert!(
        dm.reserve_bundle_inbound("inst_later", "", &[None::<&str>], false)
            .is_err(),
        "nothing can arrive after shutdown"
    );
}

/// The data plane remembers the last 10,000 ended instructions; older ones buffer data again.
#[tokio::test]
async fn the_last_ten_thousand_ended_instructions_are_remembered() {
    const REMEMBERED: usize = 10_000;
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let id = |i: usize| format!("inst_ended_{i}");
    for i in 0..=REMEMBERED {
        drop(reserve_inbound(&dm, &id(i), false));
    }

    let late = Ok(Some(b"late".to_vec()));
    let dropped = Err(TryRecvError::Disconnected);
    let mut guards = Vec::new();
    for (i, expected) in [(0, late), (1, dropped.clone()), (REMEMBERED, dropped)] {
        dm.handle_inbound_elements(chunk(&id(i), b"late", false))
            .await;
        let mut inbound = reserve_inbound(&dm, &id(i), false);
        assert_eq!(inbound.data.try_recv(), expected, "ended instruction {i}");
        guards.push(inbound);
    }
    drop(guards);
}

#[tokio::test]
async fn unregistering_inbound_closes_the_bundles_receiver() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = in_memory_data_manager(tx);
    let inbound = reserve_inbound(&dm, "inst_unregistered", true);
    let mut data = inbound.data;
    let mut timers = inbound.timers.expect("timer receiver");
    drop(inbound.registration);

    assert_eq!(
        data.try_recv().map(drop),
        Err(TryRecvError::Disconnected),
        "data receiver"
    );
    assert_eq!(
        timers.try_recv().map(drop),
        Err(TryRecvError::Disconnected),
        "timers receiver"
    );
}

#[tokio::test]
async fn a_closed_data_stream_fails_waiting_timer_receivers() {
    let (in_tx, in_rx) = mpsc::channel(4);
    let dm = DataManager::lazy(
        "127.0.0.1:9002",
        Arc::new(ControlledInboundConnector {
            rx: AsyncMutex::new(Some(in_rx)),
        }),
    );
    let (inbound, reserved) = dm
        .reserve_bundle_inbound("inst_timers_only", "", &[None::<&str>], true)
        .expect("reserve timer bundle");
    dm.open_reserved_streams(&reserved)
        .await
        .expect("open stream");
    let mut timers = inbound.timers.expect("timer receiver");

    drop(in_tx);

    assert_eq!(
        within("the timer receiver", timers.recv()).await,
        None,
        "closed before is_last"
    );
}
