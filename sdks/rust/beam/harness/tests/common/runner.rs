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

//! Shared bundle runner, observer, and monitoring-info test helpers.

#![allow(
    dead_code,
    reason = "shared by several test binaries, each using a different subset"
)]

use std::collections::HashMap;
use std::iter;
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use beam::coders::{PaneInfo, VarIntCoder, WindowedHeader};
use beam::internals::{BundleHandler, ElementSink, HandlerContext, HandlerInstance, TransformFn};
use beam::metrics::{LABEL_PCOLLECTION, URN_ELEMENT_COUNT, URN_SAMPLED_BYTE_SIZE};
use beam_harness::bundle_processor::{BundleProcessor, DataSampler};
use beam_harness::control::ControlClient;
use beam_harness::data::DataManager;
use beam_harness::provisioning::RunnerCapabilities;
use beam_model::fn_execution::{
    Elements, InstructionRequest, InstructionResponse, ProcessBundleDescriptor,
    ProcessBundleRequest, ProcessBundleResponse, RegisterRequest, elements,
    instruction_request::Request, instruction_response::Response,
};
use beam_model::pipeline::MonitoringInfo;

use super::base::{SOURCE_ID, in_memory_data_manager, within};

/// A test harness wiring bundle: sets up a DataManager with an in-memory mpsc channel,
/// a BundleProcessor with handlers and optional data sampler, and a ControlClient.
pub(crate) struct TestBundle {
    pub processor: Arc<BundleProcessor>,
    pub data_out_rx: mpsc::Receiver<Elements>,
    pub data_manager: DataManager,
    pub control_client: ControlClient,
}

pub(crate) struct TestBundleBuilder {
    handlers: HashMap<String, TransformFn>,
    capacity: usize,
    data_sampler: Option<Arc<DataSampler>>,
    capabilities: RunnerCapabilities,
}

impl TestBundleBuilder {
    pub(crate) fn new() -> Self {
        Self {
            handlers: HashMap::new(),
            capacity: 64,
            data_sampler: None,
            capabilities: Default::default(),
        }
    }

    /// The runner declares the comma-separated protocols of `urns`.
    pub(crate) fn capabilities(mut self, urns: &str) -> Self {
        let Ok(capabilities) = urns.parse();
        self.capabilities = capabilities;
        self
    }

    pub(crate) fn handlers(mut self, handlers: HashMap<String, TransformFn>) -> Self {
        self.handlers = handlers;
        self
    }

    pub(crate) fn handler(mut self, id: impl Into<String>, handler: TransformFn) -> Self {
        self.handlers.insert(id.into(), handler);
        self
    }

    pub(crate) fn capacity(mut self, cap: usize) -> Self {
        self.capacity = cap;
        self
    }

    pub(crate) fn data_sampler(mut self, sampler: Arc<DataSampler>) -> Self {
        self.data_sampler = Some(sampler);
        self
    }

    pub(crate) fn build(self) -> TestBundle {
        let (data_out_tx, data_out_rx) = mpsc::channel::<Elements>(self.capacity);
        let data_manager = in_memory_data_manager(data_out_tx);
        let mut processor = BundleProcessor::with_handlers(data_manager.clone(), self.handlers)
            .with_runner_capabilities(self.capabilities);
        if let Some(sampler) = self.data_sampler {
            processor = processor.with_data_sampler(Some(sampler));
        }
        let processor = Arc::new(processor);
        let control_client = ControlClient::new(Arc::clone(&processor));
        TestBundle {
            processor,
            data_out_rx,
            data_manager,
            control_client,
        }
    }
}

impl Default for TestBundleBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl TestBundle {
    pub(crate) fn builder() -> TestBundleBuilder {
        TestBundleBuilder::new()
    }

    pub(crate) fn new(handlers: HashMap<String, TransformFn>) -> Self {
        Self::builder().handlers(handlers).build()
    }

    pub(crate) fn empty() -> Self {
        Self::builder().build()
    }
}

/// Handlers that forward each element unchanged, one per named transform.
pub(crate) fn identity_handlers(ids: &[&str]) -> HashMap<String, TransformFn> {
    ids.iter()
        .map(|id| {
            let handler: TransformFn =
                Arc::new(|element: &[u8], sink: &mut dyn ElementSink| sink.push(element.to_vec()));
            (id.to_string(), handler)
        })
        .collect()
}

/// One call into an [`Observer`]: what the harness handed the operator.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Observed {
    /// The element bytes, after any inbound reframing.
    pub element: Vec<u8>,
    /// The windowed-value header the element was delivered under.
    pub header: WindowedHeader,
    /// The encoded key the harness sliced out of the element, if any.
    pub key_bytes: Option<Vec<u8>>,
}

impl Observed {
    pub(crate) fn pane(&self) -> PaneInfo {
        self.header.pane()
    }
}

/// A terminal handler that records every element and emits nothing. Unlike a closure
/// handler, it sees the whole `HandlerContext`, including header and key.
#[derive(Clone, Default)]
pub(crate) struct Observer {
    seen: Arc<Mutex<Vec<Observed>>>,
}

impl Observer {
    /// Everything recorded so far, in delivery order.
    pub(crate) fn seen(&self) -> Vec<Observed> {
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// This observer as a registrable handler; copies share one record.
    pub(crate) fn handler(&self) -> TransformFn {
        Arc::new(self.clone())
    }
}

impl BundleHandler for Observer {
    fn process(&mut self, element: &[u8], ctx: &mut HandlerContext<'_>) -> Result<(), String> {
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Observed {
                element: element.to_vec(),
                header: ctx.header().clone(),
                key_bytes: ctx.key_bytes().map(<[u8]>::to_vec),
            });
        Ok(())
    }

    fn instantiate(&self) -> HandlerInstance {
        Box::new(self.clone())
    }
}

/// The outcome of [`run_bundle`].
pub(crate) struct BundleRun {
    /// The ProcessBundle instruction's response.
    pub response: InstructionResponse,
    /// Every byte each sink wrote, keyed by sink transform id.
    pub sink_bytes: HashMap<String, Vec<u8>>,
    /// The control client that executed the bundle.
    pub control: ControlClient,
}

impl BundleRun {
    /// The successful bundle response; panics if the bundle failed.
    pub(crate) fn bundle_response(&self) -> &ProcessBundleResponse {
        assert!(
            self.response.error.is_empty(),
            "bundle failed: {}",
            self.response.error
        );
        match &self.response.response {
            Some(Response::ProcessBundle(resp)) => resp,
            other => panic!("expected a ProcessBundle response, got {other:?}"),
        }
    }
}

/// Registers `descriptor`, then runs one bundle whose source receives `chunks` and end of
/// stream. Every wait is bounded by [`super::WAIT`].
pub(crate) async fn run_bundle(
    handlers: HashMap<String, TransformFn>,
    descriptor: ProcessBundleDescriptor,
    chunks: Vec<Vec<u8>>,
) -> BundleRun {
    run_bundle_from(SOURCE_ID, handlers, descriptor, chunks).await
}

/// As [`run_bundle`], for a descriptor whose source transform is `source_id`.
pub(crate) async fn run_bundle_from(
    source_id: &str,
    handlers: HashMap<String, TransformFn>,
    descriptor: ProcessBundleDescriptor,
    chunks: Vec<Vec<u8>>,
) -> BundleRun {
    let TestBundle {
        mut data_out_rx,
        data_manager,
        control_client: control,
        ..
    } = TestBundle::builder()
        .capacity(256)
        .handlers(handlers)
        .build();

    let descriptor_id = descriptor.id.clone();
    let instruction_id = format!("bundle_{descriptor_id}");
    let registered = within(
        "registration",
        control.handle_instruction(InstructionRequest {
            instruction_id: format!("register_{descriptor_id}"),
            request: Some(Request::Register(RegisterRequest {
                process_bundle_descriptor: vec![descriptor],
            })),
        }),
    )
    .await;
    assert!(
        registered.error.is_empty(),
        "registration failed: {}",
        registered.error
    );

    tokio::spawn({
        let data_manager = data_manager.clone();
        let instruction_id = instruction_id.clone();
        let source_id = source_id.to_string();
        async move {
            let data = |data: Vec<u8>, is_last: bool| elements::Data {
                instruction_id: instruction_id.clone(),
                transform_id: source_id.clone(),
                data,
                is_last,
            };
            let mut data_chunks: Vec<elements::Data> =
                chunks.into_iter().map(|chunk| data(chunk, false)).collect();
            data_chunks.push(data(Vec::new(), true));
            for chunk in data_chunks {
                data_manager
                    .handle_inbound_elements(Elements {
                        data: vec![chunk],
                        timers: Vec::new(),
                    })
                    .await;
            }
        }
    });

    let response = within(
        "the bundle response",
        control.handle_instruction(InstructionRequest {
            instruction_id,
            request: Some(Request::ProcessBundle(ProcessBundleRequest {
                process_bundle_descriptor_id: descriptor_id,
                ..Default::default()
            })),
        }),
    )
    .await;

    let mut sink_bytes: HashMap<String, Vec<u8>> = HashMap::new();
    while let Ok(elements) = data_out_rx.try_recv() {
        elements.data.into_iter().for_each(|d| {
            sink_bytes.entry(d.transform_id).or_default().extend(d.data);
        });
    }
    BundleRun {
        response,
        sink_bytes,
        control,
    }
}

/// Decodes the VarInts of a monitoring info payload.
fn payload_varints(payload: &[u8]) -> Vec<i64> {
    let mut cursor = payload;
    iter::from_fn(|| {
        (!cursor.is_empty()).then(|| {
            VarIntCoder::decode_varint(&mut cursor).expect("monitoring info payload holds VarInts")
        })
    })
    .collect()
}

/// The `element_count` of every PCollection the infos report, keyed by PCollection id.
pub(crate) fn element_counts(infos: &[MonitoringInfo]) -> HashMap<String, i64> {
    infos
        .iter()
        .filter(|info| info.urn == URN_ELEMENT_COUNT)
        .filter_map(|info| {
            let pcoll = info.labels.get(LABEL_PCOLLECTION)?;
            Some((pcoll.clone(), *payload_varints(&info.payload).first()?))
        })
        .collect()
}

/// A `sampled_byte_size` distribution, as reported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SampledSizes {
    pub count: i64,
    pub sum: i64,
    pub min: i64,
    pub max: i64,
}

/// The `sampled_byte_size` of every PCollection the infos report, keyed by PCollection id.
pub(crate) fn sampled_byte_sizes(infos: &[MonitoringInfo]) -> HashMap<String, SampledSizes> {
    infos
        .iter()
        .filter(|info| info.urn == URN_SAMPLED_BYTE_SIZE)
        .filter_map(|info| {
            let pcoll = info.labels.get(LABEL_PCOLLECTION)?;
            let [count, sum, min, max] = payload_varints(&info.payload)[..] else {
                panic!("sampled_byte_size payload for '{pcoll}' is not four VarInts");
            };
            Some((
                pcoll.clone(),
                SampledSizes {
                    count,
                    sum,
                    min,
                    max,
                },
            ))
        })
        .collect()
}
