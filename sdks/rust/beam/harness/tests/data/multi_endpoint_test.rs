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

//! Integration tests for multi-endpoint `RemoteGrpcPort` routing, failures, and backpressure.

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use prost::Message;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio::time::sleep;

use beam::coders::{Coder, Context, StringUtf8Coder, URN_TIMER, WindowedValue, WindowedValueCoder};
use beam::internals::{BundleHandler, HandlerContext, HandlerInstance, TransformFn};
use beam_harness::bundle_processor::BundleProcessor;
use beam_harness::control::ControlClient;
use beam_harness::data::{
    DataError, DataManager, DataStreamConnector, FlushLimits, InboundStream, NamedStream,
};
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleDescriptor, ProcessBundleRequest, RegisterRequest,
    RemoteGrpcPort, elements, instruction_request::Request,
};
use beam_model::pipeline::{ApiServiceDescriptor, ParDoPayload, TimerFamilySpec};

use crate::common::{DescriptorBuilder, SINK_ID, SOURCE_ID, STAGE_ID, identity_handlers, within};

type EndpointKey = (String, Option<String>);
type EndpointRxs = Arc<AsyncMutex<HashMap<EndpointKey, mpsc::Receiver<Elements>>>>;

struct EndpointMockConnector {
    connects: Arc<StdMutex<Vec<EndpointKey>>>,
    rxs: EndpointRxs,
    tight_endpoint: Option<String>,
}

impl EndpointMockConnector {
    fn new(connects: Arc<StdMutex<Vec<EndpointKey>>>, rxs: EndpointRxs) -> Self {
        Self {
            connects,
            rxs,
            tight_endpoint: None,
        }
    }

    fn with_tight_endpoint(rxs: EndpointRxs, endpoint: String) -> Self {
        Self {
            connects: Arc::new(StdMutex::new(Vec::new())),
            rxs,
            tight_endpoint: Some(endpoint),
        }
    }
}

#[async_trait]
impl DataStreamConnector for EndpointMockConnector {
    async fn connect(
        &self,
        data_stream_id: &str,
        endpoint: Option<&str>,
    ) -> Result<NamedStream, DataError> {
        let key = (data_stream_id.to_string(), endpoint.map(str::to_string));
        let cap = if self.tight_endpoint.as_deref() == endpoint {
            1
        } else {
            64
        };
        let (tx, rx) = mpsc::channel(cap);
        self.connects
            .lock()
            .expect("connects lock")
            .push(key.clone());
        self.rxs.lock().await.insert(key, rx);
        Ok(NamedStream {
            outbound: tx,
            inbound: Box::pin(tokio_stream::pending()),
        })
    }
}

fn set_port_url(desc: &mut ProcessBundleDescriptor, id: &str, url: &str) {
    let spec = desc
        .transforms
        .get_mut(id)
        .expect("transform")
        .spec
        .as_mut()
        .expect("spec");
    let mut port = RemoteGrpcPort::decode(spec.payload.as_slice()).expect("port");
    port.api_service_descriptor = Some(ApiServiceDescriptor {
        url: url.to_string(),
        ..Default::default()
    });
    spec.payload = port.encode_to_vec();
}

fn attach_timer_family(
    desc: &mut ProcessBundleDescriptor,
    stage_id: &str,
    family_id: &str,
    coder_id: &str,
    timer_url: &str,
) {
    desc.timer_api_service_descriptor = Some(ApiServiceDescriptor {
        url: timer_url.to_string(),
        ..Default::default()
    });
    let stage_spec = desc
        .transforms
        .get_mut(stage_id)
        .expect("stage")
        .spec
        .as_mut()
        .expect("stage spec");
    let mut pardo = ParDoPayload::decode(stage_spec.payload.as_slice()).expect("pardo");
    pardo.timer_family_specs = HashMap::from([(
        family_id.to_string(),
        TimerFamilySpec {
            timer_family_coder_id: coder_id.to_string(),
            ..Default::default()
        },
    )]);
    stage_spec.payload = pardo.encode_to_vec();
}

async fn register_descriptor(ctrl: &ControlClient, desc: ProcessBundleDescriptor) {
    let reg = ctrl
        .handle_instruction(InstructionRequest {
            instruction_id: "reg".to_string(),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![desc],
            })),
        })
        .await;
    assert!(reg.error.is_empty(), "{}", reg.error);
}

async fn take_endpoint_rx(rxs: &EndpointRxs, ep: &str) -> mpsc::Receiver<Elements> {
    let key = (String::new(), Some(format!("http://{ep}")));
    within("endpoint outbound channel to open", async {
        loop {
            if let Some(rx) = rxs.lock().await.remove(&key) {
                return rx;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

#[tokio::test]
async fn empty_data_stream_id_dials_remote_grpc_port_and_normalizes_scheme() {
    let connects = Arc::new(StdMutex::new(Vec::new()));
    let rxs = Arc::new(AsyncMutex::new(HashMap::new()));
    let connector = Arc::new(EndpointMockConnector::new(Arc::clone(&connects), rxs));
    let dm = DataManager::lazy("127.0.0.1:8000", connector);

    // Distinct spellings of the same RemoteGrpcPort URL share one stream.
    dm.ensure_stream_endpoint("", Some("127.0.0.1:9001"))
        .await
        .expect("bare host:port connects");
    dm.ensure_stream_endpoint("", Some("http://127.0.0.1:9001"))
        .await
        .expect("scheme-prefixed URL reuses stream");
    // Empty endpoint resolves to the lazy manager's default endpoint once.
    dm.ensure_stream_endpoint("", None)
        .await
        .expect("default endpoint connects");
    dm.ensure_stream_endpoint("", Some("http://127.0.0.1:8000"))
        .await
        .expect("explicit default endpoint reuses stream");

    assert_eq!(
        *connects.lock().unwrap(),
        [
            (String::new(), Some("http://127.0.0.1:9001".to_string())),
            (String::new(), Some("http://127.0.0.1:8000".to_string())),
        ]
    );
    assert!(
        dm.open_named_streams().is_empty(),
        "unnamed endpoint streams are not listed as named streams"
    );
}

#[tokio::test]
async fn multiple_endpoints_per_descriptor_route_sinks_and_timers_independently() {
    const SINK_A: &str = "sink_a";
    const SINK_B: &str = "sink_b";
    const TIMER_CODER: &str = "coder_timer";
    const EP_SOURCE: &str = "127.0.0.1:9100";
    const EP_SINK_A: &str = "127.0.0.1:9101";
    const EP_SINK_B: &str = "127.0.0.1:9102";
    const EP_TIMER: &str = "127.0.0.1:9103";

    let mut desc = DescriptorBuilder::new("desc_multi_ep")
        .with_coder(
            TIMER_CODER,
            URN_TIMER,
            &["coder_string", "coder_global_window"],
        )
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_A, "pcoll_output")
        .sink(SINK_B, "pcoll_output")
        .build();
    set_port_url(&mut desc, SOURCE_ID, EP_SOURCE);
    set_port_url(&mut desc, SINK_A, EP_SINK_A);
    set_port_url(&mut desc, SINK_B, EP_SINK_B);
    attach_timer_family(&mut desc, STAGE_ID, "t1", TIMER_CODER, EP_TIMER);

    let rxs = Arc::new(AsyncMutex::new(HashMap::new()));
    let connector = Arc::new(EndpointMockConnector::new(
        Arc::new(StdMutex::new(Vec::new())),
        Arc::clone(&rxs),
    ));
    let dm = DataManager::lazy("127.0.0.1:9000", connector);
    let bp = Arc::new(BundleProcessor::with_handlers(
        dm.clone(),
        identity_handlers(&[STAGE_ID]),
    ));
    let ctrl = ControlClient::new(bp);
    register_descriptor(&ctrl, desc).await;

    let coder = WindowedValueCoder::new(StringUtf8Coder);
    let mut encoded = Vec::new();
    coder
        .encode(
            &WindowedValue::global("hello".to_string(), 100),
            &mut encoded,
            Context::Nested,
        )
        .unwrap();

    dm.handle_inbound_elements(Elements {
        data: vec![elements::Data {
            instruction_id: "inst_multi_ep".to_string(),
            transform_id: SOURCE_ID.to_string(),
            data: encoded,
            is_last: true,
        }],
        timers: vec![elements::Timers {
            instruction_id: "inst_multi_ep".to_string(),
            transform_id: STAGE_ID.to_string(),
            timer_family_id: "t1".to_string(),
            timers: Vec::new(),
            is_last: true,
        }],
    })
    .await;

    let resp = within(
        "multi-endpoint bundle",
        ctrl.handle_instruction(InstructionRequest {
            instruction_id: "inst_multi_ep".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_multi_ep".to_string(),
                data_stream_id: String::new(),
                ..Default::default()
            })),
        }),
    )
    .await;
    assert!(resp.error.is_empty(), "{}", resp.error);

    let mut rx_map = rxs.lock().await;
    let mut drain_ep = |ep: &str| -> Elements {
        let key = (String::new(), Some(format!("http://{ep}")));
        let rx = rx_map.get_mut(&key).expect("endpoint stream opened");
        let mut combined = Elements::default();
        while let Ok(el) = rx.try_recv() {
            combined.data.extend(el.data);
            combined.timers.extend(el.timers);
        }
        combined
    };

    let sink_a_out = drain_ep(EP_SINK_A);
    assert!(sink_a_out.timers.is_empty());
    assert!(sink_a_out.data.iter().all(|d| d.transform_id == SINK_A));
    assert!(sink_a_out.data.iter().any(|d| d.is_last));

    let sink_b_out = drain_ep(EP_SINK_B);
    assert!(sink_b_out.timers.is_empty());
    assert!(sink_b_out.data.iter().all(|d| d.transform_id == SINK_B));
    assert!(sink_b_out.data.iter().any(|d| d.is_last));

    let timer_out = drain_ep(EP_TIMER);
    assert!(timer_out.data.is_empty());
    assert_eq!(timer_out.timers.len(), 1);
    assert_eq!(timer_out.timers[0].transform_id, STAGE_ID);
    assert_eq!(timer_out.timers[0].timer_family_id, "t1");
    assert!(timer_out.timers[0].is_last);
}

#[tokio::test]
async fn multi_endpoint_first_inbound_stream_failure_fails_bundle_without_hanging() {
    const TIMER_CODER: &str = "coder_timer";
    const EP_SOURCE: &str = "127.0.0.1:9200";
    const EP_TIMER: &str = "127.0.0.1:9201";

    let mut desc = DescriptorBuilder::new("desc_multi_fail")
        .with_coder(
            TIMER_CODER,
            URN_TIMER,
            &["coder_string", "coder_global_window"],
        )
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_ID, "pcoll_output")
        .build();
    set_port_url(&mut desc, SOURCE_ID, EP_SOURCE);
    attach_timer_family(&mut desc, STAGE_ID, "t1", TIMER_CODER, EP_TIMER);

    // Closing the first inbound stream (EP_SOURCE) immediately must fail the waiting bundle
    // rather than hanging forever.
    struct CloseFirstEndpointConnector {
        close_endpoint: String,
    }

    #[async_trait]
    impl DataStreamConnector for CloseFirstEndpointConnector {
        async fn connect(
            &self,
            _data_stream_id: &str,
            endpoint: Option<&str>,
        ) -> Result<NamedStream, DataError> {
            let (tx, _rx) = mpsc::channel(8);
            let inbound: InboundStream = if endpoint == Some(self.close_endpoint.as_str()) {
                Box::pin(tokio_stream::empty())
            } else {
                Box::pin(tokio_stream::pending())
            };
            Ok(NamedStream {
                outbound: tx,
                inbound,
            })
        }
    }

    let dm = DataManager::lazy(
        "127.0.0.1:9000",
        Arc::new(CloseFirstEndpointConnector {
            close_endpoint: format!("http://{EP_SOURCE}"),
        }),
    );
    let bp = Arc::new(BundleProcessor::with_handlers(
        dm,
        identity_handlers(&[STAGE_ID]),
    ));
    let ctrl = ControlClient::new(bp);
    register_descriptor(&ctrl, desc).await;

    let resp = within(
        "multi-endpoint bundle fails on first inbound stream close",
        ctrl.handle_instruction(InstructionRequest {
            instruction_id: "inst_multi_fail".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_multi_fail".to_string(),
                data_stream_id: String::new(),
                ..Default::default()
            })),
        }),
    )
    .await;
    assert!(
        !resp.error.is_empty(),
        "bundle must fail when its first inbound endpoint closes"
    );
}

#[tokio::test]
async fn multi_endpoint_outbound_flush_many_does_not_head_of_line_block_sibling_endpoints() {
    const SINK_A: &str = "sink_a";
    const SINK_B: &str = "sink_b";
    const EP_SOURCE: &str = "127.0.0.1:9400";
    const EP_A: &str = "127.0.0.1:9401";
    const EP_B: &str = "127.0.0.1:9402";

    let mut desc = DescriptorBuilder::new("desc_flush_many")
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_A, "pcoll_output")
        .sink(SINK_B, "pcoll_output")
        .build();
    set_port_url(&mut desc, SOURCE_ID, EP_SOURCE);
    set_port_url(&mut desc, SINK_A, EP_A);
    set_port_url(&mut desc, SINK_B, EP_B);

    let rxs = Arc::new(AsyncMutex::new(HashMap::new()));
    let dm = DataManager::lazy(
        "127.0.0.1:9000",
        Arc::new(EndpointMockConnector::with_tight_endpoint(
            Arc::clone(&rxs),
            format!("http://{EP_A}"),
        )),
    )
    .with_flush_limits(FlushLimits {
        bytes: 1,
        time: None,
    });
    let bp = Arc::new(BundleProcessor::with_handlers(
        dm.clone(),
        identity_handlers(&[STAGE_ID]),
    ));
    let ctrl = ControlClient::new(bp);
    register_descriptor(&ctrl, desc).await;

    let coder = WindowedValueCoder::new(StringUtf8Coder);
    let mut encoded = Vec::new();
    for item in ["one", "two"] {
        coder
            .encode(
                &WindowedValue::global(item.to_string(), 100),
                &mut encoded,
                Context::Nested,
            )
            .unwrap();
    }

    dm.handle_inbound_elements(Elements {
        data: vec![elements::Data {
            instruction_id: "inst_flush_many".to_string(),
            transform_id: SOURCE_ID.to_string(),
            data: encoded,
            is_last: true,
        }],
        timers: Vec::new(),
    })
    .await;

    // Drain both element messages from B before touching A (verifying per-endpoint pending),
    // free one slot on A so element 2 moves into A's 1-slot channel, then require B's is_last
    // while A is full (verifying concurrent drain_many_queues in finish()).
    let rxs_drain = Arc::clone(&rxs);
    let drain_task = tokio::spawn(async move {
        let mut rx_b = take_endpoint_rx(&rxs_drain, EP_B).await;
        let mut b_chunks = 0usize;
        let mut b_last = false;
        while b_chunks < 2 {
            let msg = rx_b.recv().await.expect("B receives before A drains");
            b_chunks += msg.data.iter().filter(|d| !d.is_last).count();
            b_last |= msg.data.iter().any(|d| d.is_last);
        }
        let mut rx_a = take_endpoint_rx(&rxs_drain, EP_A).await;
        let first_a = rx_a.recv().await.expect("first message on A");
        let mut a_chunks = first_a.data.iter().filter(|d| !d.is_last).count();
        assert_eq!(a_chunks, 1);
        while !b_last {
            let msg = rx_b.recv().await.expect("B finishes while A is full");
            b_chunks += msg.data.iter().filter(|d| !d.is_last).count();
            b_last = msg.data.iter().any(|d| d.is_last);
        }
        let mut a_last = first_a.data.iter().any(|d| d.is_last);
        while !a_last {
            let msg = rx_a.recv().await.expect("A drains after B");
            a_chunks += msg.data.iter().filter(|d| !d.is_last).count();
            a_last = msg.data.iter().any(|d| d.is_last);
        }
        (a_chunks, b_chunks)
    });

    let resp = within(
        "multi-endpoint flush_many without HOL deadlock",
        ctrl.handle_instruction(InstructionRequest {
            instruction_id: "inst_flush_many".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_flush_many".to_string(),
                data_stream_id: String::new(),
                ..Default::default()
            })),
        }),
    )
    .await;
    assert!(resp.error.is_empty(), "{}", resp.error);
    let (a_chunks, b_chunks) = within("drain task", drain_task).await.expect("join");
    assert_eq!(a_chunks, 2, "expected both elements on A");
    assert_eq!(b_chunks, 2, "expected both elements on B");
}

#[tokio::test]
async fn outbound_finish_delivers_sibling_final_marker_while_first_endpoint_has_pending() {
    const SINK_A: &str = "sink_a";
    const SINK_B: &str = "sink_b";
    const EP_SOURCE: &str = "127.0.0.1:9410";
    const EP_A: &str = "127.0.0.1:9411";
    const EP_B: &str = "127.0.0.1:9412";

    struct FinishBundleEmitter;

    impl BundleHandler for FinishBundleEmitter {
        fn process(
            &mut self,
            _element: &[u8],
            _ctx: &mut HandlerContext<'_>,
        ) -> Result<(), String> {
            Ok(())
        }

        fn finish_bundle(&mut self, ctx: &mut HandlerContext<'_>) -> Result<(), String> {
            // Emit twice during finish_bundle (no intermediate drain()) so A's 1-slot channel
            // fills on emit 1 and queues emit 2 in pending[A] before Outbound::finish runs.
            let mut bytes = Vec::new();
            StringUtf8Coder
                .encode(&"hello".to_string(), &mut bytes, Context::Nested)
                .map_err(|e| e.to_string())?;
            ctx.sink.push(bytes.clone())?;
            ctx.sink.push(bytes)?;
            Ok(())
        }

        fn instantiate(&self) -> HandlerInstance {
            Box::new(Self)
        }
    }

    let mut desc = DescriptorBuilder::new("desc_finish_pending")
        .stage(STAGE_ID, "pcoll_input", "pcoll_output")
        .sink(SINK_A, "pcoll_output")
        .sink(SINK_B, "pcoll_output")
        .build();
    set_port_url(&mut desc, SOURCE_ID, EP_SOURCE);
    set_port_url(&mut desc, SINK_A, EP_A);
    set_port_url(&mut desc, SINK_B, EP_B);

    let rxs = Arc::new(AsyncMutex::new(HashMap::new()));
    let dm = DataManager::lazy(
        "127.0.0.1:9000",
        Arc::new(EndpointMockConnector::with_tight_endpoint(
            Arc::clone(&rxs),
            format!("http://{EP_A}"),
        )),
    )
    .with_flush_limits(FlushLimits {
        bytes: 1,
        time: None,
    });
    let handlers: HashMap<String, TransformFn> = HashMap::from([(
        STAGE_ID.to_string(),
        Arc::new(FinishBundleEmitter) as TransformFn,
    )]);
    let bp = Arc::new(BundleProcessor::with_handlers(dm.clone(), handlers));
    let ctrl = ControlClient::new(bp);
    register_descriptor(&ctrl, desc).await;

    dm.handle_inbound_elements(Elements {
        data: vec![elements::Data {
            instruction_id: "inst_finish_pending".to_string(),
            transform_id: SOURCE_ID.to_string(),
            data: Vec::new(),
            is_last: true,
        }],
        timers: Vec::new(),
    })
    .await;

    // Require B to deliver all chunks including is_last before reading anything from A.
    let rxs_drain = Arc::clone(&rxs);
    let drain_task = tokio::spawn(async move {
        let mut rx_b = take_endpoint_rx(&rxs_drain, EP_B).await;
        let mut b_chunks = 0usize;
        let mut b_last = false;
        while !b_last {
            let msg = rx_b
                .recv()
                .await
                .expect("B must deliver final marker while A still has pending messages");
            b_chunks += msg.data.iter().filter(|d| !d.is_last).count();
            b_last = msg.data.iter().any(|d| d.is_last);
        }
        let mut rx_a = take_endpoint_rx(&rxs_drain, EP_A).await;
        let mut a_chunks = 0usize;
        let mut a_last = false;
        while !a_last {
            let msg = rx_a.recv().await.expect("A drains after B finishes");
            a_chunks += msg.data.iter().filter(|d| !d.is_last).count();
            a_last = msg.data.iter().any(|d| d.is_last);
        }
        (a_chunks, b_chunks)
    });

    let resp = within(
        "finish() without deadlock while A has pending messages",
        ctrl.handle_instruction(InstructionRequest {
            instruction_id: "inst_finish_pending".to_string(),
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: "desc_finish_pending".to_string(),
                data_stream_id: String::new(),
                ..Default::default()
            })),
        }),
    )
    .await;
    assert!(resp.error.is_empty(), "{}", resp.error);
    let (a_chunks, b_chunks) = within("drain task", drain_task).await.expect("join");
    assert_eq!(a_chunks, 2, "expected both pending/flushed chunks on A");
    assert_eq!(b_chunks, 2, "expected both flushed chunks on B");
}
