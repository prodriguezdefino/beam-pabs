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

use std::io;
use std::sync::Arc;

use beam::coders::{
    URN_INTERVAL_WINDOW, VarIntCoder, WindowedHeader, add_nested_row_length_prefixes_into,
    write_length_prefixed,
};
use beam::internals::{
    BundleHandler, ElementSink, EncodedElementWriter, MetricsContainer, MetricsScope,
    TransformMetrics, TypedElement,
};
use beam_model::fn_execution::ProcessBundleDescriptor;

use super::super::BundleError;
use crate::data::Outbound;

use crate::bundle_processor::chain::build::OperatorGraph;
use crate::bundle_processor::chain::framing::{
    SinkFraming, SinkTarget, sink_wire_header_bytes, write_sink_wire_header,
};
use crate::bundle_processor::chain::instances::{Downstream, Instances};
use crate::bundle_processor::chain::routing::{OutputRouting, PCollIdx, PCollectionRoute};
use crate::bundle_processor::chain::stats::PCollectionStats;
use crate::bundle_processor::{DataSampler, ExecutionSampler, PCollectionSampler};

/// Mutable state that one push through the chain carries.
pub(in crate::bundle_processor) struct ChainCtx<'a> {
    pub(in crate::bundle_processor) descriptor: &'a ProcessBundleDescriptor,
    pub(in crate::bundle_processor) graph: &'a OperatorGraph,
    /// The data sink buffers of the bundle.
    pub(in crate::bundle_processor) outbound: &'a mut Outbound,
    pub(in crate::bundle_processor) side_input_reader:
        Option<&'a Arc<dyn beam::internals::SideInputReader>>,
    /// The view of each operator on the bundle user state, indexed by operator. Empty when
    /// the bundle has no user state.
    pub(in crate::bundle_processor) state_backends:
        &'a [Arc<dyn beam::internals::UserStateBackend>],
    pub(in crate::bundle_processor) timer_collector:
        Option<&'a Arc<beam::internals::TimerCollector>>,
    pub(in crate::bundle_processor) residual_collector:
        Option<&'a Arc<beam::internals::ResidualCollector>>,
    pub(in crate::bundle_processor) metrics_container: Option<&'a Arc<MetricsContainer>>,
    /// The running transform of the bundle metrics. Each operator call selects itself in it.
    pub(in crate::bundle_processor) transform_metrics: Option<&'a Arc<TransformMetrics>>,
    pub(in crate::bundle_processor) bundle_finalizer:
        Option<&'a Arc<beam::internals::BundleFinalizerCollector>>,
    pub(in crate::bundle_processor) dynamic_split_registrar:
        Option<&'a Arc<beam::internals::DynamicSplitRegistrar>>,
    pub(in crate::bundle_processor) state_stream_reader:
        Option<&'a Arc<dyn beam::coders::StateStreamReader>>,
    pub(in crate::bundle_processor) stats: &'a mut PCollectionStats,
    /// Charges execution time to the running operator. See `sampler.rs`.
    pub(in crate::bundle_processor) sampler: &'a ExecutionSampler,
    /// Records failed elements when data sampling is on.
    pub(in crate::bundle_processor) data_sampler: Option<&'a DataSampler>,
    /// The sampler of each PCollection, by [`PCollIdx`]. Empty when sampling is off.
    pub(in crate::bundle_processor) pcollection_samplers: &'a [Arc<PCollectionSampler>],
    pub(in crate::bundle_processor) instruction_id: &'a str,
    /// Reusable byte buffers for encoding and reframing on the element path.
    pub(in crate::bundle_processor) scratch: Vec<Vec<u8>>,
}

impl ChainCtx<'_> {
    /// The sampler of `pcoll`, when data sampling is on.
    #[inline]
    pub(in crate::bundle_processor) fn pcollection_sampler(
        &self,
        pcoll: PCollIdx,
    ) -> Option<&PCollectionSampler> {
        self.pcollection_samplers.get(pcoll).map(Arc::as_ref)
    }

    /// Enters the thread-local metrics scope for one synchronous run through the chain. Each
    /// operator call selects its transform in it. Do not hold it across an `.await`.
    pub(in crate::bundle_processor) fn enter_metrics_scope(&self) -> Option<MetricsScope> {
        self.transform_metrics.map(MetricsScope::enter_transforms)
    }
}

/// Routes the outputs of a transform to every PCollection that it produces.
struct ChainSink<'ctx, 'a> {
    ctx: &'ctx mut ChainCtx<'a>,
    /// The handlers of the operators after this one. Its outputs go to these handlers.
    downstream: Downstream<'ctx>,
    routing: &'ctx OutputRouting,
    header: &'ctx WindowedHeader,
}

impl ChainSink<'_, '_> {
    fn missing_tag_error(&self, tag: &str) -> String {
        format!(
            "Worker harness: output tag '{tag}' not found in transform outputs: {:?}",
            self.routing.by_tag.keys().collect::<Vec<_>>()
        )
    }

    /// Returns the PCollection that an output tag names.
    fn tagged(&self, tag: &str) -> Result<PCollIdx, String> {
        self.routing
            .resolve(tag)
            .ok_or_else(|| self.missing_tag_error(tag))
    }

    /// Delivers the encoded `element` to the untagged output: the main output if the transform
    /// has one, otherwise every output.
    fn push_untagged(&mut self, header: &WindowedHeader, element: &[u8]) -> Result<(), String> {
        match self.routing.default_pcoll {
            Some(pcoll) => push_to_pcoll(self.ctx, &mut self.downstream, pcoll, header, element),
            None => self.routing.by_tag.values().try_for_each(|&pcoll| {
                push_to_pcoll(self.ctx, &mut self.downstream, pcoll, header, element)
            }),
        }
        .map_err(|e| e.to_string())
    }
}

impl ElementSink for ChainSink<'_, '_> {
    fn push(&mut self, element: Vec<u8>) -> Result<(), String> {
        self.push_untagged(self.header, &element)
    }

    fn push_bytes(&mut self, element: &[u8]) -> Result<(), String> {
        self.push_untagged(self.header, element)
    }

    fn push_tagged(&mut self, tag: &str, element: Vec<u8>) -> Result<(), String> {
        let pcoll = self.tagged(tag)?;
        push_to_pcoll(self.ctx, &mut self.downstream, pcoll, self.header, &element)
            .map_err(|e| e.to_string())
    }

    fn push_windowed(&mut self, header: &WindowedHeader, element: Vec<u8>) -> Result<(), String> {
        self.push_untagged(header, &element)
    }

    fn push_windowed_bytes(
        &mut self,
        header: &WindowedHeader,
        element: &[u8],
    ) -> Result<(), String> {
        self.push_untagged(header, element)
    }

    fn push_tagged_windowed(
        &mut self,
        tag: &str,
        header: &WindowedHeader,
        element: Vec<u8>,
    ) -> Result<(), String> {
        let pcoll = self.tagged(tag)?;
        push_to_pcoll(self.ctx, &mut self.downstream, pcoll, header, &element)
            .map_err(|e| e.to_string())
    }

    fn push_value(
        &mut self,
        tag: Option<&str>,
        header: Option<&WindowedHeader>,
        element: TypedElement<'_>,
    ) -> Result<(), String> {
        let header = header.unwrap_or(self.header);
        let pcoll = match tag {
            Some(tag) => Some(self.tagged(tag)?),
            None => self.routing.default_pcoll,
        };
        match pcoll {
            Some(pcoll) => {
                push_value_to_pcoll(self.ctx, &mut self.downstream, pcoll, header, element)
                    .map_err(|e| e.to_string())
            }
            // An untagged element of a multi-output transform goes to every output. It is
            // shared, so it must travel as bytes.
            None => {
                let mut buf = self.ctx.scratch.pop().unwrap_or_default();
                let res = element
                    .encode_into(&mut buf)
                    .and_then(|()| self.push_untagged(header, &buf));
                self.ctx.scratch.push(buf);
                res
            }
        }
    }

    fn push_indexed_value(
        &mut self,
        index: usize,
        tag: &str,
        header: Option<&WindowedHeader>,
        element: TypedElement<'_>,
    ) -> Result<(), String> {
        let header = header.unwrap_or(self.header);
        let pcoll = self
            .routing
            .resolve_indexed(index, tag)
            .ok_or_else(|| self.missing_tag_error(tag))?;
        push_value_to_pcoll(self.ctx, &mut self.downstream, pcoll, header, element)
            .map_err(|e| e.to_string())
    }

    fn push_encoded_batch(
        &mut self,
        header: Option<&WindowedHeader>,
        count: usize,
        write_element: EncodedElementWriter<'_>,
    ) -> Result<(), String> {
        if count == 0 {
            return Ok(());
        }
        let header = header.unwrap_or(self.header);
        if let Some(pcoll) = self.routing.default_pcoll {
            let route = &self.ctx.graph.pcollections[pcoll];
            if single_direct_sink(self.ctx, pcoll, route).is_some() {
                return push_encoded_batch_direct(self.ctx, pcoll, header, count, write_element)
                    .map_err(|e| e.to_string());
            }
        }
        let mut buf = self.ctx.scratch.pop().unwrap_or_default();
        let res = (0..count).try_for_each(|index| {
            buf.clear();
            write_element(index, &mut buf)?;
            self.push_untagged(header, &buf)
        });
        self.ctx.scratch.push(buf);
        res
    }

    fn flush(&mut self) -> Result<(), String> {
        self.ctx.outbound.flush().map_err(|e| e.to_string())
    }
}

/// Rejects an element that reached an interval-windowed collection without its window.
fn check_window(route: &PCollectionRoute, header: &WindowedHeader) -> Result<(), BundleError> {
    // An interval window never encodes to zero bytes. An element without window bytes
    // has lost its window upstream. Do not pass it on: the interval window coder does
    // not fail on an empty encoding. It reads the element bytes as a window instead.
    if route.needs_window_bytes && header.window_bytes().is_empty() {
        return Err(BundleError::Coder(format!(
            "Element written to PCollection '{}' carries no encoded window, but that \
             collection is windowed by '{URN_INTERVAL_WINDOW}', whose encoding is never empty. \
             The window was dropped by whichever transform produced this element. A DoFn \
             that buffers elements and emits them later has to record the window each one \
             arrived in: take Windowed<T> as its input, store the value with its window, and \
             emit it in finish_bundle through \
             FinishBundleContext::emit(value, window, timestamp).",
            route.id
        )));
    }
    Ok(())
}

/// Returns true when the SDK measures the encoded size of the `count`-th element.
///
/// An encode only to measure the size removes much of the gain of passing by value, so sizes
/// are sampled: the first 16 elements of every bundle, then about one in 32. A pseudo-random
/// spread prevents bias from a periodic pattern in the data.
fn sample_byte_size(count: i64) -> bool {
    const ALWAYS_SAMPLED: i64 = 16;
    count <= ALWAYS_SAMPLED || (count as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 59 == 0
}

/// Returns the sole sink when `pcoll` has no downstream consumers, no sampler, and a single
/// raw or length-prefixed sink that can be written directly.
fn single_direct_sink<'a>(
    ctx: &ChainCtx<'a>,
    pcoll: PCollIdx,
    route: &'a PCollectionRoute,
) -> Option<&'a SinkTarget> {
    match route.sinks.as_slice() {
        [sink]
            if route.consumers.is_empty()
                && ctx.pcollection_sampler(pcoll).is_none()
                && matches!(sink.framing, SinkFraming::Raw | SinkFraming::LengthPrefixed) =>
        {
            Some(sink)
        }
        _ => None,
    }
}

/// Delivers one element passed by value to the consumers of a PCollection. Without a
/// [`typed_consumer`](PCollectionRoute::typed_consumer), writes directly to a single raw or
/// length-prefixed sink when possible, or encodes into a scratch buffer for the byte path.
fn push_value_to_pcoll(
    ctx: &mut ChainCtx<'_>,
    downstream: &mut Downstream<'_>,
    pcoll: PCollIdx,
    header: &WindowedHeader,
    element: TypedElement<'_>,
) -> Result<(), BundleError> {
    let graph: &OperatorGraph = ctx.graph;
    let route = &graph.pcollections[pcoll];
    let Some(consumer) = route.typed_consumer else {
        if let Some(sink) = single_direct_sink(ctx, pcoll, route) {
            check_window(route, header)?;
            let mut encode_err = None;
            let mut elem_len = 0;
            let length_prefixed = matches!(sink.framing, SinkFraming::LengthPrefixed);
            let write_res = ctx.outbound.write(sink.index, |buf| {
                let start = buf.len();
                write_sink_wire_header(sink.expects_windowed_value, header, buf);
                let res = if length_prefixed {
                    let mut reserve = 1;
                    write_length_prefixed(buf, &mut reserve, |buf| {
                        element.encode_append(buf).map_err(io::Error::other)
                    })
                    .map_err(|e| e.to_string())
                } else {
                    let elem_start = buf.len();
                    element.encode_append(buf).map(|()| buf.len() - elem_start)
                };
                match res {
                    Ok(len) => {
                        elem_len = len;
                        Ok(())
                    }
                    Err(err) => {
                        buf.truncate(start);
                        encode_err = Some(err);
                        Err(io::Error::other("element encode failed"))
                    }
                }
            });
            if let Some(err) = encode_err {
                return Err(BundleError::Coder(err));
            }
            write_res?;
            ctx.stats.count(pcoll);
            ctx.stats.record_size(pcoll, elem_len);
            return Ok(());
        }
        let mut buf = ctx.scratch.pop().unwrap_or_default();
        let res = match element.encode_into(&mut buf) {
            Ok(()) => push_to_pcoll(ctx, downstream, pcoll, header, &buf),
            Err(err) => Err(BundleError::Coder(err)),
        };
        ctx.scratch.push(buf);
        return res;
    };

    check_window(route, header)?;
    if sample_byte_size(ctx.stats.count(pcoll)) {
        let mut buf = ctx.scratch.pop().unwrap_or_default();
        let encoded = element.encode_into(&mut buf).map_err(BundleError::Coder);
        if encoded.is_ok() {
            ctx.stats.record_size(pcoll, buf.len());
            if let Some(pcoll_sampler) = ctx.pcollection_sampler(pcoll) {
                pcoll_sampler.sample(&buf);
            }
        }
        ctx.scratch.push(buf);
        encoded?;
    } else if let Some(pcoll_sampler) = ctx.pcollection_sampler(pcoll) {
        pcoll_sampler.sample_lazy(|| element.encode().map_err(BundleError::Coder))?;
    }

    let res = invoke_operator(
        ctx,
        downstream.reborrow(),
        consumer,
        header,
        None,
        route.schema.as_ref(),
        |handler, h_ctx| handler.process_value(element, h_ctx),
    );
    if let (Err(BundleError::Coder(err) | BundleError::Handler(err)), Some(sampler)) =
        (&res, ctx.data_sampler)
    {
        let operator = &ctx.graph.operators[consumer];
        sampler.record_exception(&route.id, ctx.instruction_id, &operator.id, err, None);
    }
    res
}

/// Writes `count` encoded elements directly into the single outbound sink of `pcoll`,
/// checking the window once and updating PCollection stats once for the batch.
fn push_encoded_batch_direct(
    ctx: &mut ChainCtx<'_>,
    pcoll: PCollIdx,
    header: &WindowedHeader,
    count: usize,
    write_element: EncodedElementWriter<'_>,
) -> Result<(), BundleError> {
    let route = &ctx.graph.pcollections[pcoll];
    check_window(route, header)?;
    let sink = &route.sinks[0];
    let header_bytes = sink_wire_header_bytes(sink.expects_windowed_value, header);
    let length_prefixed = matches!(sink.framing, SinkFraming::LengthPrefixed);
    let mut reserve = 1;
    let mut emitted_count = 0i64;
    let mut size_sum = 0i64;
    let mut size_min = i64::MAX;
    let mut size_max = i64::MIN;

    let write_res = ctx.outbound.write_batch(sink.index, count, |index, buf| {
        buf.extend_from_slice(header_bytes);
        let elem_len = if length_prefixed {
            write_length_prefixed(buf, &mut reserve, |buf| {
                write_element(index, buf).map_err(io::Error::other)
            })
            .map_err(|e| e.to_string())?
        } else {
            let elem_start = buf.len();
            write_element(index, buf)?;
            buf.len() - elem_start
        };
        let len = elem_len as i64;
        emitted_count += 1;
        size_sum += len;
        size_min = size_min.min(len);
        size_max = size_max.max(len);
        Ok(())
    });

    let encode_res = write_res?;
    ctx.stats
        .record_batch(pcoll, emitted_count, size_sum, size_min, size_max);
    encode_res.map_err(BundleError::Coder)
}

/// Delivers a source element to every PCollection that the bundle data source feeds.
pub(in crate::bundle_processor) fn push_source(
    ctx: &mut ChainCtx<'_>,
    instances: &mut Instances,
    header: &WindowedHeader,
    payload: &[u8],
) -> Result<(), BundleError> {
    let mut downstream = instances.all();
    let graph: &OperatorGraph = ctx.graph;
    graph
        .sources
        .iter()
        .try_for_each(|&pcoll| push_to_pcoll(ctx, &mut downstream, pcoll, header, payload))
}

/// Delivers one element to every consumer of a PCollection, recursing downstream
/// synchronously. The depth is the depth of the operator chain, usually fewer than ten.
fn push_to_pcoll(
    ctx: &mut ChainCtx<'_>,
    downstream: &mut Downstream<'_>,
    pcoll: PCollIdx,
    header: &WindowedHeader,
    element: &[u8],
) -> Result<(), BundleError> {
    // The graph outlives this traversal and does not change, so borrow its routes.
    let graph: &OperatorGraph = ctx.graph;
    let route = &graph.pcollections[pcoll];
    check_window(route, header)?;
    ctx.stats.count(pcoll);
    ctx.stats.record_size(pcoll, element.len());
    if let Some(pcoll_sampler) = ctx.pcollection_sampler(pcoll) {
        pcoll_sampler.sample(element);
    }

    {
        let ChainCtx {
            descriptor,
            outbound,
            scratch,
            ..
        } = ctx;
        route.sinks.iter().try_for_each(|sink| {
            outbound.write(sink.index, |buf| {
                write_sink_wire_header(sink.expects_windowed_value, header, buf);

                let map_err = |e: io::Error| {
                    io::Error::new(
                        e.kind(),
                        format!(
                            "failed to length-prefix nested Rows for sink '{}': {e}",
                            sink.id
                        ),
                    )
                };

                match &sink.framing {
                    SinkFraming::Raw => {
                        buf.extend_from_slice(element);
                    }
                    SinkFraming::LengthPrefixed => {
                        VarIntCoder::encode_varint_to_vec(element.len() as i64, buf);
                        buf.extend_from_slice(element);
                    }
                    SinkFraming::NestedRows(coder_id) => {
                        add_nested_row_length_prefixes_into(
                            element,
                            coder_id,
                            &descriptor.coders,
                            buf,
                        )
                        .map_err(map_err)?;
                    }
                    SinkFraming::LengthPrefixedNestedRows(coder_id) => {
                        let mut reframed = scratch.pop().unwrap_or_default();
                        reframed.clear();
                        let res = add_nested_row_length_prefixes_into(
                            element,
                            coder_id,
                            &descriptor.coders,
                            &mut reframed,
                        )
                        .map_err(map_err)
                        .map(|()| {
                            VarIntCoder::encode_varint_to_vec(reframed.len() as i64, buf);
                            buf.extend_from_slice(&reframed);
                        });
                        scratch.push(reframed);
                        res?;
                    }
                }
                Ok(())
            })
        })?;
    }

    if route.consumers.is_empty() {
        return Ok(());
    }
    let key_bytes = route
        .key_skip
        .as_ref()
        .and_then(|key_skip| key_skip.key_slice(element));

    route.consumers.iter().try_for_each(|&consumer| {
        let res = invoke_operator(
            ctx,
            downstream.reborrow(),
            consumer,
            header,
            key_bytes,
            route.schema.as_ref(),
            |handler, h_ctx| handler.process(element, h_ctx),
        );
        if let (Err(BundleError::Coder(err) | BundleError::Handler(err)), Some(sampler)) =
            (&res, ctx.data_sampler)
        {
            let operator = &ctx.graph.operators[consumer];
            sampler.record_exception(
                &route.id,
                ctx.instruction_id,
                &operator.id,
                err,
                Some(element),
            );
        }
        res
    })
}

/// Calls `finish_bundle` on every operator in topological order. Flushed elements go
/// through the rest of the chain, so a downstream operator, not finished yet, still accepts
/// the flush of an upstream one.
pub(in crate::bundle_processor) fn finish_chain(
    ctx: &mut ChainCtx<'_>,
    instances: &mut Instances,
    header: &WindowedHeader,
) -> Result<(), BundleError> {
    // Elements flushed at the end of a bundle need a wire header. Use a global-window,
    // no-firing header when no header is present.
    let effective_header = if header.is_empty() {
        WindowedHeader::DEFAULT_GLOBAL
    } else {
        header
    };
    (0..ctx.graph.operators.len()).try_for_each(|operator| {
        let res = invoke_operator(
            ctx,
            instances.all(),
            operator,
            effective_header,
            None,
            None,
            |handler, h_ctx| handler.finish_bundle(h_ctx),
        );
        if let (Err(BundleError::Coder(err) | BundleError::Handler(err)), Some(sampler)) =
            (&res, ctx.data_sampler)
        {
            let op = &ctx.graph.operators[operator];
            if let Some(pcoll_id) = ctx.graph.default_output_pcoll(&op.id) {
                sampler.record_exception(pcoll_id, ctx.instruction_id, &op.id, err, None);
            }
        }
        res
    })
}

/// Runs one operator with a `HandlerContext` of explicit references to the bundle state, not
/// thread-local state. Elements, timers and `finish_bundle` all enter operators here.
///
/// `handlers` holds the handler of the operator and the handlers after it. The operator gets
/// its handler mutably and lends the rest to its outputs, so every operator it reaches also
/// runs on an exclusive borrow. Returns [`BundleError::InvalidGraph`] for an unreachable
/// operator.
pub(in crate::bundle_processor) fn invoke_operator(
    ctx: &mut ChainCtx<'_>,
    mut handlers: Downstream<'_>,
    operator: usize,
    header: &WindowedHeader,
    key_bytes: Option<&[u8]>,
    input_schema: Option<&Arc<beam::schema::Schema>>,
    invoke: impl FnOnce(
        &mut dyn BundleHandler,
        &mut beam::internals::HandlerContext<'_>,
    ) -> Result<(), String>,
) -> Result<(), BundleError> {
    // Borrow the output routing from the graph, which outlives the bundle.
    let graph: &OperatorGraph = ctx.graph;
    let operator = &graph.operators[operator];
    let t_id: &str = &operator.id;
    let (handler, downstream) = handlers.split(operator.index)?;

    let scoped_side_inputs = ctx
        .side_input_reader
        .map(|reader| beam::internals::ScopedSideInputReader::new(reader.as_ref(), t_id));
    let side_inputs: Option<&dyn beam::internals::SideInputReader> = scoped_side_inputs
        .as_ref()
        .map(|s| s as &dyn beam::internals::SideInputReader);
    // Lend the bundle-scoped services to the call. These are copies of references that
    // outlive the bundle, not clones of the services.
    let ChainCtx {
        state_backends,
        timer_collector,
        residual_collector,
        metrics_container,
        transform_metrics,
        bundle_finalizer,
        dynamic_split_registrar,
        state_stream_reader,
        sampler,
        ..
    } = *ctx;
    // Select this operator in the scope from `ChainCtx::enter_metrics_scope`, so metrics
    // calls below record against it. Downstream operators select themselves inside this
    // call, and this operator is selected again when they return.
    let _metrics_selection = transform_metrics.map(|metrics| metrics.select(operator.index));

    let mut sink = ChainSink {
        ctx,
        downstream,
        routing: &operator.routing,
        header,
    };
    let mut h_ctx = beam::internals::HandlerContext::new(&mut sink)
        .with_side_inputs(side_inputs)
        .with_state_backend(state_backends.get(operator.index))
        .with_timer_collector(timer_collector)
        .with_residual_collector(residual_collector)
        .with_metrics_container(metrics_container)
        .with_bundle_finalizer(bundle_finalizer.filter(|_| operator.requests_finalization))
        .with_dynamic_split_registrar(dynamic_split_registrar)
        .with_state_stream_reader(state_stream_reader)
        .with_transform_id(t_id)
        .with_header(header)
        .with_key_bytes(key_bytes)
        .with_input_schema(input_schema)
        .with_allowed_lateness(operator.allowed_lateness);

    let previous = sampler.enter(operator.index);
    let result = invoke(handler, &mut h_ctx);
    sampler.exit(previous);
    result.map_err(BundleError::Handler)
}
