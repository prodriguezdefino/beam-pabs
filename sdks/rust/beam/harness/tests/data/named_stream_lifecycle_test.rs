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

//! Isolation, shutdown, stream-binding promotion, and ABA generation tests for named data streams.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use beam_harness::data::{DataError, DataManager, DataStreamConnector, NamedStream};
use beam_model::fn_execution::Elements;

use crate::common::{reserve_inbound, within};
use crate::data_plane_test::chunk;
use crate::named_stream_test::RecordingConnector;

/// When a named stream ends, only the bundles on that stream fail.
#[tokio::test]
async fn the_end_of_a_named_stream_fails_only_its_bundles() {
    let dm = DataManager::lazy(
        "127.0.0.1:8000",
        Arc::new(RecordingConnector {
            connected: Arc::new(StdMutex::new(Vec::new())),
            ends: true,
        }),
    );
    let (mut on_named, reserved) = dm
        .reserve_bundle_inbound("inst_named", "named", &[None::<&str>], false)
        .expect("reserve named");
    let mut on_default = dm
        .reserve_bundle_inbound("inst_default", "", &[None::<&str>], false)
        .expect("reserve default")
        .0;

    dm.open_reserved_streams(&reserved).await.unwrap();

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

    let (mut on_a, reserved_a) = dm
        .reserve_bundle_inbound("inst_a", "stream_a", &[None::<&str>], false)
        .expect("reserve stream_a");
    let mut on_b = dm
        .reserve_bundle_inbound("inst_b", "stream_b", &[None::<&str>], false)
        .expect("reserve stream_b")
        .0;

    dm.open_reserved_streams(&reserved_a).await.unwrap();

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

    assert!(dm.ensure_stream_endpoint("s_flaky", None).await.is_err());
    assert!(dm.open_named_streams().is_empty());

    dm.ensure_stream_endpoint("s_flaky", None)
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
    let (mut b_fail, reserved_fail) = dm
        .reserve_bundle_inbound("inst_connect_fail", "s_fail", &[None::<&str>], false)
        .expect("reserve s_fail");
    assert!(dm.open_reserved_streams(&reserved_fail).await.is_err());
    assert_eq!(
        within(
            "reserved bundle fails after connect error",
            b_fail.data.recv()
        )
        .await,
        None
    );

    // An uninitialized reservation must also fail promptly on shutdown().
    let mut b_uninit = dm
        .reserve_bundle_inbound("inst_uninit", "s_uninit", &[None::<&str>], false)
        .expect("reserve s_uninit")
        .0;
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

    let (mut managed, reserved) = dm
        .reserve_bundle_inbound("inst_managed", "s_only", &[None::<&str>], false)
        .expect("reserve s_only");
    // Early unbound data arrives via handle_inbound_elements (stream_id = None) while
    // StreamBindings is in Single(s_only).
    dm.handle_inbound_elements(chunk("inst_unbound", b"keep", false))
        .await;

    dm.open_reserved_streams(&reserved)
        .await
        .expect("open s_only");
    assert_eq!(
        within("managed bundle fails on stream close", managed.data.recv()).await,
        None
    );

    let mut unbound = reserve_inbound(&dm, "inst_unbound", false);
    assert_eq!(
        within("early unbound chunk survives", unbound.data.recv()).await,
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
    dm.ensure_stream_endpoint("s1", None)
        .await
        .expect("open s1");
    dm.ensure_stream_endpoint("s2", None)
        .await
        .expect("open s2");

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

    let mut inbound = reserve_inbound(&dm, "inst_multi", false);
    let rx = &mut inbound.data;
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

        let (mut b1, reserved1) = dm
            .reserve_bundle_inbound(&inst1, "s_aba", &[None::<&str>], false)
            .expect("reserve gen 1");
        dm.open_reserved_streams(&reserved1)
            .await
            .expect("open gen 1");
        // Drop gen 1 and immediately race to open gen 2 without waiting for fail_stream(gen1).
        drop(in_tx1);
        within("gen 1 removed from registry", async {
            while !dm.open_named_streams().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let (mut b2, reserved2) = dm
            .reserve_bundle_inbound(&inst2, "s_aba", &[None::<&str>], false)
            .expect("reserve gen 2");
        dm.open_reserved_streams(&reserved2)
            .await
            .expect("open gen 2");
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
