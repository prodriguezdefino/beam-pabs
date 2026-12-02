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

//! Integration tests for named `BeamFnData` streams and their connection lifecycle.

use std::collections::HashMap;
use std::iter;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio::time::sleep;

use beam::coders::{Coder, Context, StringUtf8Coder, WindowedValue, WindowedValueCoder};
use beam_harness::bundle_processor::BundleProcessor;
use beam_harness::control::ControlClient;
use beam_harness::data::{DataError, DataManager, DataStreamConnector, InboundStream, NamedStream};
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleRequest, RegisterRequest, elements,
    instruction_request::Request,
};

use crate::common::{SINK_ID, STAGE_ID, identity_handlers, linear_descriptor, within};

struct MockConnector {
    streams: Arc<StdMutex<HashMap<String, mpsc::Sender<Elements>>>>,
    rxs: Arc<AsyncMutex<HashMap<String, mpsc::Receiver<Elements>>>>,
}

#[async_trait]
impl DataStreamConnector for MockConnector {
    async fn connect(
        &self,
        data_stream_id: &str,
        _endpoint: Option<&str>,
    ) -> Result<NamedStream, DataError> {
        let (tx, rx) = mpsc::channel(64);
        self.streams
            .lock()
            .expect("mutex lock must succeed")
            .insert(data_stream_id.to_string(), tx.clone());
        self.rxs.lock().await.insert(data_stream_id.to_string(), rx);
        Ok(NamedStream {
            outbound: tx,
            inbound: Box::pin(tokio_stream::pending()),
        })
    }
}

/// Records the streams it opens. Their inbound half ends at once if `ends` is set.
pub(super) struct RecordingConnector {
    pub(super) connected: Arc<StdMutex<Vec<String>>>,
    pub(super) ends: bool,
}

#[async_trait]
impl DataStreamConnector for RecordingConnector {
    async fn connect(
        &self,
        data_stream_id: &str,
        _endpoint: Option<&str>,
    ) -> Result<NamedStream, DataError> {
        self.connected
            .lock()
            .expect("connected lock")
            .push(data_stream_id.to_string());
        let inbound: InboundStream = if self.ends {
            Box::pin(tokio_stream::empty())
        } else {
            Box::pin(tokio_stream::pending())
        };
        Ok(NamedStream {
            outbound: mpsc::channel(4).0,
            inbound,
        })
    }
}

/// Counts its connections. Each connection waits a little, so concurrent callers overlap.
struct SlowCountingConnector {
    connects: Arc<AtomicUsize>,
}

#[async_trait]
impl DataStreamConnector for SlowCountingConnector {
    async fn connect(
        &self,
        _data_stream_id: &str,
        _endpoint: Option<&str>,
    ) -> Result<NamedStream, DataError> {
        self.connects.fetch_add(1, Ordering::SeqCst);
        sleep(Duration::from_millis(20)).await;
        Ok(NamedStream {
            outbound: mpsc::channel(4).0,
            inbound: Box::pin(tokio_stream::pending()),
        })
    }
}

#[tokio::test]
async fn test_named_data_stream_routing() {
    let opened_streams = Arc::new(StdMutex::new(HashMap::new()));
    let outbound_rxs = Arc::new(AsyncMutex::new(HashMap::new()));
    let data_manager = DataManager::lazy(
        "127.0.0.1:8000",
        Arc::new(MockConnector {
            streams: Arc::clone(&opened_streams),
            rxs: Arc::clone(&outbound_rxs),
        }),
    );

    data_manager
        .ensure_stream_endpoint("named-stream-1", None)
        .await
        .expect("Stream connection should succeed");
    data_manager
        .ensure_stream_endpoint("", None)
        .await
        .expect("Default stream connection should succeed");
    assert!(
        opened_streams
            .lock()
            .unwrap()
            .contains_key("named-stream-1")
    );

    // Outbound data for a named stream goes only to that stream.
    let mut named_out = data_manager
        .outbound_routed(
            "named-stream-1",
            "inst-1",
            &[None],
            [("transform-1", 0)],
            [],
        )
        .expect("outbound for named stream");
    named_out
        .write(0, |buf| {
            buf.extend_from_slice(&[1, 2, 3]);
            Ok(())
        })
        .expect("write named");
    named_out.finish().await.expect("finish named");

    let mut guard = outbound_rxs.lock().await;
    assert!(
        guard
            .get_mut("")
            .expect("Default receiver should exist")
            .try_recv()
            .is_err(),
        "Default channel should not receive named stream data"
    );

    let rx = guard
        .get_mut("named-stream-1")
        .expect("Stream receiver should exist");
    let elem = within("the named stream element", rx.recv())
        .await
        .expect("Expected element on named stream");
    assert_eq!(elem.data[0].instruction_id, "inst-1");
    assert_eq!(elem.data[0].data, vec![1, 2, 3]);
    assert!(!elem.data[0].is_last);
    drop(guard);

    // Outbound data with an empty stream id goes to the default channel.
    let mut default_out = data_manager
        .outbound_routed("", "inst-2", &[None], [("transform-1", 0)], [])
        .expect("outbound for default stream");
    default_out
        .write(0, |buf| {
            buf.extend_from_slice(&[4, 5, 6]);
            Ok(())
        })
        .expect("write default");
    default_out.finish().await.expect("finish default");

    let mut guard = outbound_rxs.lock().await;
    let default_rx = guard.get_mut("").expect("Default receiver should exist");
    let default_elem = within("the default stream element", default_rx.recv())
        .await
        .expect("Expected element on default stream");
    assert_eq!(default_elem.data[0].instruction_id, "inst-2");
    assert_eq!(default_elem.data[0].data, vec![4, 5, 6]);
}

#[tokio::test]
async fn test_bundle_execution_with_named_data_stream() {
    let descriptor_id = "desc-named-stream";
    let descriptor = linear_descriptor(descriptor_id);

    let opened_streams = Arc::new(StdMutex::new(HashMap::new()));
    let outbound_rxs = Arc::new(AsyncMutex::new(HashMap::new()));
    let data_manager = DataManager::lazy(
        "127.0.0.1:8000",
        Arc::new(MockConnector {
            streams: Arc::clone(&opened_streams),
            rxs: Arc::clone(&outbound_rxs),
        }),
    );

    let bp = Arc::new(BundleProcessor::with_handlers(
        data_manager.clone(),
        identity_handlers(&[STAGE_ID]),
    ));
    let ctrl_client = ControlClient::new(Arc::clone(&bp));

    let reg_req = InstructionRequest {
        instruction_id: "reg-named".to_string(),
        request: Some(Request::Register(RegisterRequest {
            process_bundle_descriptor: vec![descriptor],
        })),
    };
    let reg_resp = ctrl_client.handle_instruction(reg_req).await;
    assert!(reg_resp.error.is_empty());

    let coder = WindowedValueCoder::new(StringUtf8Coder);
    let original_element = WindowedValue::global("named_stream_payload".to_string(), 1700000000);
    let mut encoded_input = Vec::new();
    coder
        .encode(&original_element, &mut encoded_input, Context::Nested)
        .unwrap();

    // Send the element and the EOF from another task while the bundle runs.
    let dm_for_inbound = data_manager.clone();
    tokio::spawn(async move {
        sleep(Duration::from_millis(50)).await;
        dm_for_inbound
            .handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: "proc-named-1".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: encoded_input,
                    is_last: false,
                }],
                timers: Vec::new(),
            })
            .await;
        dm_for_inbound
            .handle_inbound_elements(Elements {
                data: vec![elements::Data {
                    instruction_id: "proc-named-1".to_string(),
                    transform_id: "source_transform".to_string(),
                    data: Vec::new(),
                    is_last: true,
                }],
                timers: Vec::new(),
            })
            .await;
    });

    // The bundle request names its own data stream.
    let proc_req = InstructionRequest {
        instruction_id: "proc-named-1".to_string(),
        request: Some(Request::ProcessBundle(ProcessBundleRequest {
            process_bundle_descriptor_id: descriptor_id.to_string(),
            data_stream_id: "bundle-stream-99".to_string(),
            ..Default::default()
        })),
    };

    let proc_resp = within(
        "the named-stream bundle",
        ctrl_client.handle_instruction(proc_req),
    )
    .await;
    assert!(proc_resp.error.is_empty());

    // The bundle output goes to its named stream; the default stream was never opened.
    let mut guard = outbound_rxs.lock().await;
    assert!(!guard.contains_key(""));
    let named_rx = guard
        .get_mut("bundle-stream-99")
        .expect("Named stream receiver should exist");

    let received_chunks: Vec<_> = iter::from_fn(|| named_rx.try_recv().ok())
        .flat_map(|elem| elem.data)
        .collect();

    // The bytes coder reads the chunk as one element; identity forwards it, then the sink closes.
    let expected_payload = {
        let mut bytes = Vec::new();
        coder
            .encode(&original_element, &mut bytes, Context::Nested)
            .unwrap();
        bytes
    };
    assert_eq!(
        received_chunks,
        [
            elements::Data {
                instruction_id: "proc-named-1".to_string(),
                transform_id: SINK_ID.to_string(),
                data: expected_payload,
                is_last: false,
            },
            elements::Data {
                instruction_id: "proc-named-1".to_string(),
                transform_id: SINK_ID.to_string(),
                data: Vec::new(),
                is_last: true,
            },
        ]
    );
    assert_eq!(
        opened_streams.lock().unwrap().keys().collect::<Vec<_>>(),
        ["bundle-stream-99"],
        "the bundle's stream is opened once, on demand"
    );
}

#[tokio::test]
async fn ensure_stream_connects_each_stream_once() {
    let connected = Arc::new(StdMutex::new(Vec::new()));
    let dm = DataManager::lazy(
        "127.0.0.1:8000",
        Arc::new(RecordingConnector {
            connected: Arc::clone(&connected),
            ends: false,
        }),
    );

    for id in ["", "named", "named", ""] {
        dm.ensure_stream_endpoint(id, None).await.unwrap();
    }

    assert_eq!(*connected.lock().unwrap(), ["", "named"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callers_share_one_named_stream_connection() {
    let connects = Arc::new(AtomicUsize::new(0));
    let dm = DataManager::lazy(
        "127.0.0.1:8000",
        Arc::new(SlowCountingConnector {
            connects: Arc::clone(&connects),
        }),
    );

    let callers: Vec<_> = (0..8)
        .map(|_| {
            let dm = dm.clone();
            tokio::spawn(async move { dm.ensure_stream_endpoint("named", None).await })
        })
        .collect();
    for caller in callers {
        caller.await.unwrap().unwrap();
    }

    assert_eq!(connects.load(Ordering::SeqCst), 1);
    assert_eq!(dm.open_named_streams(), ["named"]);
}

/// A named stream that ends is forgotten, so the next bundle on it opens it again.
#[tokio::test]
async fn a_named_stream_that_ends_is_opened_again() {
    let connected = Arc::new(StdMutex::new(Vec::new()));
    let dm = DataManager::lazy(
        "127.0.0.1:8000",
        Arc::new(RecordingConnector {
            connected: Arc::clone(&connected),
            ends: true,
        }),
    );

    dm.ensure_stream_endpoint("named", None).await.unwrap();
    within("the ended stream to be forgotten", async {
        while !dm.open_named_streams().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    dm.ensure_stream_endpoint("named", None).await.unwrap();

    assert_eq!(*connected.lock().unwrap(), ["named", "named"]);
}
