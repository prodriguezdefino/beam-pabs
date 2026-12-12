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
use tokio_stream::wrappers::ReceiverStream;

use beam::coders::{Coder, Context, StringUtf8Coder, WindowedValue, WindowedValueCoder};
use beam_harness::bundle_processor::BundleProcessor;
use beam_harness::control::ControlClient;
use beam_harness::data::{DataError, DataManager, DataStreamConnector, InboundStream, NamedStream};
use beam_model::fn_execution::{
    Elements, InstructionRequest, ProcessBundleRequest, RegisterRequest, elements,
    instruction_request::Request,
};

use crate::common::{SINK_ID, STAGE_ID, identity_handlers, linear_descriptor, within};
use crate::data_plane_test::chunk;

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
struct RecordingConnector {
    connected: Arc<StdMutex<Vec<String>>>,
    ends: bool,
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
    let (default_tx, mut default_rx) = mpsc::channel::<Elements>(64);
    let data_manager = DataManager::new(default_tx);

    let opened_streams = Arc::new(StdMutex::new(HashMap::new()));
    let outbound_rxs = Arc::new(AsyncMutex::new(HashMap::new()));

    data_manager.set_connector(Arc::new(MockConnector {
        streams: Arc::clone(&opened_streams),
        rxs: Arc::clone(&outbound_rxs),
    }));

    data_manager
        .ensure_stream("named-stream-1")
        .await
        .expect("Stream connection should succeed");
    assert!(
        opened_streams
            .lock()
            .unwrap()
            .contains_key("named-stream-1")
    );

    // Outbound data for a named stream goes only to that stream.
    data_manager
        .send_data("named-stream-1", "inst-1", "transform-1", vec![1, 2, 3])
        .await
        .expect("send_data should succeed");

    assert!(
        default_rx.try_recv().is_err(),
        "Default channel should not receive named stream data"
    );

    let mut guard = outbound_rxs.lock().await;
    let rx = guard
        .get_mut("named-stream-1")
        .expect("Stream receiver should exist");
    let elem = within("the named stream element", rx.recv())
        .await
        .expect("Expected element on named stream");
    assert_eq!(elem.data.len(), 1);
    assert_eq!(elem.data[0].instruction_id, "inst-1");
    assert_eq!(elem.data[0].data, vec![1, 2, 3]);
    assert!(!elem.data[0].is_last);

    // Outbound data with an empty stream id goes to the default channel.
    data_manager
        .send_data("", "inst-2", "transform-1", vec![4, 5, 6])
        .await
        .expect("send_data should succeed");

    let default_elem = within("the default stream element", default_rx.recv())
        .await
        .expect("Expected element on default stream");
    assert_eq!(default_elem.data.len(), 1);
    assert_eq!(default_elem.data[0].instruction_id, "inst-2");
    assert_eq!(default_elem.data[0].data, vec![4, 5, 6]);
}

#[tokio::test]
async fn test_bundle_execution_with_named_data_stream() {
    let descriptor_id = "desc-named-stream";
    let descriptor = linear_descriptor(descriptor_id);

    let (default_tx, mut default_rx) = mpsc::channel::<Elements>(64);
    let data_manager = DataManager::new(default_tx);

    let opened_streams = Arc::new(StdMutex::new(HashMap::new()));
    let outbound_rxs = Arc::new(AsyncMutex::new(HashMap::new()));

    data_manager.set_connector(Arc::new(MockConnector {
        streams: Arc::clone(&opened_streams),
        rxs: Arc::clone(&outbound_rxs),
    }));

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

    // The bundle output goes to its named stream, not to the default channel.
    assert!(default_rx.try_recv().is_err());

    let mut guard = outbound_rxs.lock().await;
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
async fn ensure_stream_connects_each_named_stream_once_and_never_the_default() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = DataManager::new(tx);
    let connected = Arc::new(StdMutex::new(Vec::new()));
    dm.set_connector(Arc::new(RecordingConnector {
        connected: Arc::clone(&connected),
        ends: false,
    }));

    for id in ["", "named", "named", ""] {
        dm.ensure_stream(id).await.unwrap();
    }

    assert_eq!(*connected.lock().unwrap(), ["named"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callers_share_one_named_stream_connection() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = DataManager::new(tx);
    let connects = Arc::new(AtomicUsize::new(0));
    dm.set_connector(Arc::new(SlowCountingConnector {
        connects: Arc::clone(&connects),
    }));

    let callers: Vec<_> = (0..8)
        .map(|_| {
            let dm = dm.clone();
            tokio::spawn(async move { dm.ensure_stream("named").await })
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
    let (tx, _rx) = mpsc::channel(4);
    let dm = DataManager::new(tx);
    let connected = Arc::new(StdMutex::new(Vec::new()));
    dm.set_connector(Arc::new(RecordingConnector {
        connected: Arc::clone(&connected),
        ends: true,
    }));

    dm.ensure_stream("named").await.unwrap();
    within("the ended stream to be forgotten", async {
        while !dm.open_named_streams().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    dm.ensure_stream("named").await.unwrap();

    assert_eq!(*connected.lock().unwrap(), ["named", "named"]);
}

/// When a named stream ends, only the bundles on that stream fail.
#[tokio::test]
async fn the_end_of_a_named_stream_fails_only_its_bundles() {
    let (tx, _rx) = mpsc::channel(4);
    let dm = DataManager::new(tx);
    dm.set_connector(Arc::new(RecordingConnector {
        connected: Arc::new(StdMutex::new(Vec::new())),
        ends: true,
    }));
    let mut on_named = dm.register_bundle_inbound("inst_named", "named", false);
    let mut on_default = dm.register_bundle_inbound("inst_default", "", false);

    dm.ensure_stream("named").await.unwrap();

    assert_eq!(
        within("the named bundle to fail", on_named.data.recv()).await,
        None,
        "the queue closes before is_last"
    );
    dm.handle_inbound_elements(chunk("inst_default", b"x", false))
        .await;
    assert_eq!(
        within("the default bundle's data", on_default.data.recv()).await,
        Some(Some(b"x".to_vec())),
        "a bundle on another stream keeps its queue"
    );
}

/// On a lazy manager, failing one stream isolates its bundles even when the first bundle
/// started on the single-stream fast path before a second stream registered.
#[tokio::test]
async fn lazy_stream_failure_isolates_bundles_after_promotion_to_multiple_streams() {
    let connected = Arc::new(StdMutex::new(Vec::new()));
    let dm = DataManager::lazy(
        "127.0.0.1:8000",
        Arc::new(RecordingConnector {
            connected,
            ends: true,
        }),
    );

    let mut on_a = dm.register_bundle_inbound("inst_a", "stream_a", false);
    let mut on_b = dm.register_bundle_inbound("inst_b", "stream_b", false);

    dm.ensure_stream("stream_a").await.unwrap();

    assert_eq!(
        within("stream_a bundle to fail", on_a.data.recv()).await,
        None,
        "stream_a queue closes before is_last"
    );
    dm.handle_inbound_elements(chunk("inst_b", b"ok", false))
        .await;
    assert_eq!(
        within("stream_b bundle data", on_b.data.recv()).await,
        Some(Some(b"ok".to_vec())),
        "stream_b keeps its queue after stream_a ends"
    );
}

#[tokio::test]
async fn data_manager_shutdown_closes_managed_outbound_channels_and_clears_failed_connects() {
    type EndpointKey = (String, Option<String>);
    type EndpointRxs = Arc<AsyncMutex<HashMap<EndpointKey, mpsc::Receiver<Elements>>>>;

    struct FlakyConnector {
        attempts: AtomicUsize,
        rxs: EndpointRxs,
    }

    #[async_trait]
    impl DataStreamConnector for FlakyConnector {
        async fn connect(
            &self,
            data_stream_id: &str,
            endpoint: Option<&str>,
        ) -> Result<NamedStream, DataError> {
            if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(DataError::Connection(tonic::Status::unavailable(
                    "transient",
                )));
            }
            let (tx, rx) = mpsc::channel(4);
            self.rxs.lock().await.insert(
                (data_stream_id.to_string(), endpoint.map(str::to_string)),
                rx,
            );
            Ok(NamedStream {
                outbound: tx,
                inbound: Box::pin(tokio_stream::pending()),
            })
        }
    }

    let rxs = Arc::new(AsyncMutex::new(HashMap::new()));
    let dm = DataManager::lazy(
        "127.0.0.1:9300",
        Arc::new(FlakyConnector {
            attempts: AtomicUsize::new(0),
            rxs: Arc::clone(&rxs),
        }),
    );

    assert!(dm.ensure_stream("s_flaky").await.is_err());
    assert!(dm.open_named_streams().is_empty());

    dm.ensure_stream("s_flaky")
        .await
        .expect("retry after failed connect succeeds");
    assert_eq!(dm.open_named_streams(), vec!["s_flaky"]);

    let mut rx = rxs
        .lock()
        .await
        .remove(&(
            "s_flaky".to_string(),
            Some("http://127.0.0.1:9300".to_string()),
        ))
        .expect("outbound rx");
    dm.shutdown();
    assert_eq!(
        within("outbound channel closes on shutdown", rx.recv()).await,
        None
    );
    assert!(dm.open_named_streams().is_empty());
}

#[tokio::test]
async fn failed_connect_and_shutdown_fail_reserved_bundles_without_hanging() {
    struct AlwaysFailConnector;

    #[async_trait]
    impl DataStreamConnector for AlwaysFailConnector {
        async fn connect(
            &self,
            _data_stream_id: &str,
            _endpoint: Option<&str>,
        ) -> Result<NamedStream, DataError> {
            Err(DataError::Connection(tonic::Status::unavailable("down")))
        }
    }

    let dm = DataManager::lazy("127.0.0.1:9510", Arc::new(AlwaysFailConnector));
    let mut b_fail = dm.register_bundle_inbound("inst_connect_fail", "s_fail", false);
    assert!(dm.ensure_stream("s_fail").await.is_err());
    assert_eq!(
        within(
            "reserved bundle fails after connect error",
            b_fail.data.recv()
        )
        .await,
        None
    );

    // An uninitialized reservation must also fail promptly on shutdown().
    let mut b_uninit = dm.register_bundle_inbound("inst_uninit", "s_uninit", false);
    dm.shutdown();
    assert_eq!(
        within(
            "uninitialized reserved bundle fails on shutdown",
            b_uninit.data.recv()
        )
        .await,
        None
    );
}

#[tokio::test]
async fn early_unbound_data_on_single_stream_manager_survives_managed_stream_close() {
    let dm = DataManager::lazy(
        "127.0.0.1:9520",
        Arc::new(RecordingConnector {
            connected: Arc::new(StdMutex::new(Vec::new())),
            ends: true,
        }),
    );

    let mut managed = dm.register_bundle_inbound("inst_managed", "s_only", false);
    // Early unbound data arrives via handle_inbound_elements (stream_id = None) while
    // StreamBindings is in Single(s_only).
    dm.handle_inbound_elements(chunk("inst_unbound", b"keep", false))
        .await;

    dm.ensure_stream("s_only").await.expect("open s_only");
    assert_eq!(
        within("managed bundle fails on stream close", managed.data.recv()).await,
        None
    );

    let mut unbound = dm.register_inbound("inst_unbound");
    assert_eq!(
        within("early unbound chunk survives", unbound.recv()).await,
        Some(Some(b"keep".to_vec()))
    );
}

#[tokio::test]
async fn early_managed_chunk_keeps_first_stream_binding_when_promoting_to_per_instruction() {
    struct KeyedInboundConnector {
        rxs: StdMutex<HashMap<String, mpsc::Receiver<Result<Elements, String>>>>,
    }

    #[async_trait]
    impl DataStreamConnector for KeyedInboundConnector {
        async fn connect(
            &self,
            data_stream_id: &str,
            _endpoint: Option<&str>,
        ) -> Result<NamedStream, DataError> {
            let rx = self
                .rxs
                .lock()
                .expect("connector lock")
                .remove(data_stream_id)
                .expect("scripted stream");
            let (tx, _out_rx) = mpsc::channel(4);
            Ok(NamedStream {
                outbound: tx,
                inbound: Box::pin(ReceiverStream::new(rx)),
            })
        }
    }

    let (tx1, rx1) = mpsc::channel(4);
    let (tx2, rx2) = mpsc::channel(4);
    let dm = DataManager::lazy(
        "127.0.0.1:9530",
        Arc::new(KeyedInboundConnector {
            rxs: StdMutex::new(HashMap::from([
                ("s1".to_string(), rx1),
                ("s2".to_string(), rx2),
            ])),
        }),
    );
    dm.ensure_stream("s1").await.expect("open s1");
    dm.ensure_stream("s2").await.expect("open s2");

    // Early chunk on s1 must be dispatched first so StreamBindings enters Single(s1).
    tx1.send(Ok(chunk("inst_multi", b"part1", false)))
        .await
        .expect("send part1");
    within("s1 chunk routed into Single(s1)", async {
        while !dm
            .describe_inbound("inst_multi")
            .contains("*inst_multi=1(unregistered)")
        {
            tokio::task::yield_now().await;
        }
    })
    .await;

    // A second chunk for the same instruction on s2 promotes Single(s1) -> PerInstruction;
    // inst_multi must keep its s1 binding as well as s2.
    tx2.send(Ok(chunk("inst_multi", b"part2", false)))
        .await
        .expect("send part2");
    within("s2 chunk routed and promoted to PerInstruction", async {
        while !dm
            .describe_inbound("inst_multi")
            .contains("*inst_multi=2(unregistered)")
        {
            tokio::task::yield_now().await;
        }
    })
    .await;

    let mut rx = dm.register_inbound("inst_multi");
    assert_eq!(
        within("first chunk", rx.recv()).await,
        Some(Some(b"part1".to_vec()))
    );
    assert_eq!(
        within("second chunk", rx.recv()).await,
        Some(Some(b"part2".to_vec()))
    );

    // Closing s1 before is_last must still fail inst_multi.
    drop(tx1);
    assert_eq!(
        within("inst_multi fails when s1 closes", rx.recv()).await,
        None
    );
    drop(tx2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_stream_teardown_does_not_fail_bundle_on_reconnected_stream() {
    struct MultiGenConnector {
        inbound_rxs: StdMutex<Vec<mpsc::Receiver<Result<Elements, String>>>>,
    }

    #[async_trait]
    impl DataStreamConnector for MultiGenConnector {
        async fn connect(
            &self,
            _data_stream_id: &str,
            _endpoint: Option<&str>,
        ) -> Result<NamedStream, DataError> {
            let rx = self.inbound_rxs.lock().expect("connector lock").remove(0);
            let (tx, _out_rx) = mpsc::channel(4);
            Ok(NamedStream {
                outbound: tx,
                inbound: Box::pin(ReceiverStream::new(rx)),
            })
        }
    }

    const ROUNDS: usize = 20;
    let mut txs = Vec::with_capacity(ROUNDS * 2);
    let mut rxs = Vec::with_capacity(ROUNDS * 2);
    for _ in 0..(ROUNDS * 2) {
        let (tx, rx) = mpsc::channel(4);
        txs.push(tx);
        rxs.push(rx);
    }

    let dm = DataManager::lazy(
        "127.0.0.1:9500",
        Arc::new(MultiGenConnector {
            inbound_rxs: StdMutex::new(rxs),
        }),
    );

    let mut tx_iter = txs.into_iter();
    for round in 0..ROUNDS {
        let in_tx1 = tx_iter.next().expect("gen1 tx");
        let in_tx2 = tx_iter.next().expect("gen2 tx");
        let inst1 = format!("inst_gen1_{round}");
        let inst2 = format!("inst_gen2_{round}");

        let mut b1 = dm.register_bundle_inbound(&inst1, "s_aba", false);
        dm.ensure_stream("s_aba").await.expect("open gen 1");
        // Drop gen 1 and immediately race to open gen 2 without waiting for fail_stream(gen1).
        drop(in_tx1);
        within("gen 1 removed from registry", async {
            while !dm.open_named_streams().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let mut b2 = dm.register_bundle_inbound(&inst2, "s_aba", false);
        dm.ensure_stream("s_aba").await.expect("open gen 2");
        assert_eq!(
            within("gen 1 bundle fails", b1.data.recv()).await,
            None,
            "closing stream gen 1 fails gen 1 bundle"
        );
        in_tx2
            .send(Ok(chunk(&inst2, b"alive", false)))
            .await
            .expect("send on gen 2");
        assert_eq!(
            within("gen 2 bundle receives data", b2.data.recv()).await,
            Some(Some(b"alive".to_vec()))
        );
        drop(b2);
        drop(in_tx2);
        within("gen 2 removed from registry", async {
            while !dm.open_named_streams().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}
