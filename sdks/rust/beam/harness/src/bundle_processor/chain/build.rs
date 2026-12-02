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

//! Builds an `OperatorGraph` and its handler instances from a bundle descriptor.

use std::collections::HashMap;
use std::iter;
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use beam::coders::{SkipPlan, extract_row_schema, kv_key_coder_id};
use beam::internals::{HandlerInstance, TransformFn, extract_side_input_tags};
use beam::pipeline::{
    URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS, URN_SDF_TRUNCATE_SIZED_RESTRICTIONS,
};
use beam::schema::Schema;
use beam_model::fn_execution::{ProcessBundleDescriptor, RemoteGrpcPort};
use beam_model::pipeline::PTransform;

use super::super::BundleError;
use super::super::handlers::resolve_handler;
use super::framing::{
    SinkFraming, SinkTarget, check_sink_framing, requires_window_bytes, sink_expects_length_prefix,
    sink_expects_windowed_value, sink_nested_row_prefix_coder,
};
use super::instances::Instances;
use super::pardo_payload;
use super::routing::{Operator, OutputRouting, PCollIdx, PCollectionIds, PCollectionRoute};

/// The origin of the bundle elements: the PCollections that the data source feeds and the
/// port coder of the elements.
#[derive(Clone, Copy)]
pub(in crate::bundle_processor) struct Source<'a> {
    pub(in crate::bundle_processor) pcollections: &'a [String],
    pub(in crate::bundle_processor) coder_id: &'a str,
}

/// The operators of one bundle processor and the routing between them.
///
/// Built once per processor and reused for every bundle. Each PCollection and operator has
/// an index, so the per-element path does no lookup by id.
pub(in crate::bundle_processor) struct OperatorGraph {
    /// Operators in topological order, indexed by [`Operator::index`].
    pub(super) operators: Vec<Operator>,
    /// Transform ids in topological order, indexed by [`Operator::index`].
    pub(in crate::bundle_processor) operator_ids: Arc<[String]>,
    /// Maps a transform id to an operator index, for callers that start from an id (timers).
    operator_index: HashMap<String, usize>,
    /// Transform ids by operator index, in the form that the metrics scope selects them.
    pub(in crate::bundle_processor) transform_ids: Arc<[Arc<str>]>,
    /// Every PCollection of the bundle, indexed by [`PCollIdx`].
    pub(super) pcollections: Vec<PCollectionRoute>,
    /// The PCollections that the data source feeds.
    pub(super) sources: Vec<PCollIdx>,
}

impl OperatorGraph {
    /// The Row schema of the main input of `operator`, if it has one.
    pub(in crate::bundle_processor) fn main_input_schema(
        &self,
        operator: usize,
    ) -> Option<&Arc<Schema>> {
        let input = self.operators.get(operator)?.main_input?;
        self.pcollections.get(input)?.schema.as_ref()
    }

    /// Resolves the routing tables and gives each transform its own handler instance.
    ///
    /// Rejects a bad graph before the first element: [`BundleError::MissingHandler`] for a
    /// transform without a handler, [`BundleError::InvalidGraph`] when an operator feeds an
    /// earlier one, and [`BundleError::UnsupportedSinkCoder`] for a sink coder it cannot frame.
    pub(in crate::bundle_processor) fn build(
        descriptor: &ProcessBundleDescriptor,
        source: Source<'_>,
        ordered_transform_ids: &[String],
        sinks: &[(String, RemoteGrpcPort)],
        registry: &HashMap<String, TransformFn>,
    ) -> Result<(Self, Instances), BundleError> {
        // Each transform resolves to a handler or goes into the error report.
        let (resolved, unresolved): (Vec<_>, Vec<String>) = ordered_transform_ids
            .iter()
            .filter_map(|t_id| descriptor.transforms.get(t_id).map(|t| (t_id, t)))
            .fold(
                (Vec::new(), Vec::new()),
                |(mut resolved, mut unresolved), (t_id, transform)| {
                    match resolve_handler(registry, transform, descriptor) {
                        // The registry holds prototypes. This processor runs its own copy.
                        Some(prototype) => resolved.push((t_id, transform, prototype)),
                        None => unresolved.push(describe_unresolved(t_id, transform)),
                    }
                    (resolved, unresolved)
                },
            );

        if !unresolved.is_empty() {
            return Err(BundleError::MissingHandler(format!(
                "{count} of {total} transforms in descriptor '{descriptor_id}' have no registered \
                 handler: {unresolved}. Registered handler keys: {keys:?}. The worker rebuilt a \
                 different graph than the one submitted; check that the pipeline options the \
                 driver ran with were all forwarded to the worker.",
                count = unresolved.len(),
                total = ordered_transform_ids.len(),
                descriptor_id = descriptor.id,
                unresolved = unresolved.join(", "),
                keys = registry.keys().collect::<Vec<_>>(),
            )));
        }

        // Every PCollection of the bundle gets an index. The source PCollections come first,
        // then the descriptor PCollections, then undeclared PCollections that transforms name.
        let pcoll_ids = source
            .pcollections
            .iter()
            .map(String::as_str)
            .chain(descriptor.pcollections.keys().map(String::as_str))
            .chain(
                descriptor
                    .transforms
                    .values()
                    .flat_map(|t| t.inputs.values().chain(t.outputs.values()))
                    .map(String::as_str),
            )
            .fold(PCollectionIds::default(), PCollectionIds::insert);

        let operators: Vec<Operator> = resolved
            .iter()
            .enumerate()
            .map(|(index, (t_id, transform, _))| {
                let pardo = pardo_payload(transform)?;
                let side_tags = extract_side_input_tags(transform);
                let main_input_id = transform
                    .inputs
                    .iter()
                    .find(|(tag, _)| !side_tags.contains(*tag))
                    .map(|(_, in_pcol)| in_pcol.as_str());
                let allowed_lateness = main_input_id
                    .and_then(|id| descriptor.pcollections.get(id))
                    .and_then(|p| {
                        descriptor
                            .windowing_strategies
                            .get(&p.windowing_strategy_id)
                    })
                    .map_or(Duration::ZERO, |ws| {
                        Duration::from_millis(ws.allowed_lateness.max(0) as u64)
                    });
                Ok(Operator {
                    id: t_id.as_str().into(),
                    routing: OutputRouting::from_transform(transform, &pcoll_ids),
                    index,
                    needs_key_bytes: pardo.as_ref().is_some_and(|p| {
                        !p.state_specs.is_empty() || !p.timer_family_specs.is_empty()
                    }),
                    requests_finalization: pardo.is_some_and(|p| p.requests_finalization),
                    main_input: main_input_id.and_then(|id| pcoll_ids.get(id)),
                    allowed_lateness,
                })
            })
            .collect::<Result<Vec<_>, BundleError>>()?;

        // Side inputs come on demand through the state channel. Do not make their transform
        // a consumer of the element stream.
        let mut consumers = group_by_pcoll(
            &pcoll_ids,
            resolved
                .iter()
                .enumerate()
                .flat_map(|(index, (_, transform, _))| {
                    let side_tags = extract_side_input_tags(transform);
                    transform
                        .inputs
                        .iter()
                        .filter(move |(tag, _)| !side_tags.contains(*tag))
                        .map(move |(_, in_pcol)| (in_pcol.as_str(), index))
                }),
        );

        // Resolve framing here so that an unsupported sink coder fails the graph, as a
        // missing handler does. It must not corrupt the first element written.
        let framed_sinks = sinks
            .iter()
            .enumerate()
            .filter_map(|(index, (sink_id, port))| {
                let sink_t = descriptor.transforms.get(sink_id)?;
                Some((index, sink_id, sink_t, &port.coder_id))
            })
            .map(|(index, sink_id, sink_t, coder_id)| {
                check_sink_framing(coder_id, &descriptor.coders)?;
                let expects_length_prefix =
                    sink_expects_length_prefix(coder_id, &descriptor.coders);
                let expects_windowed_value =
                    sink_expects_windowed_value(coder_id, &descriptor.coders);
                let framing = match (
                    expects_length_prefix,
                    sink_nested_row_prefix_coder(coder_id, &descriptor.coders),
                ) {
                    (false, None) => SinkFraming::Raw,
                    (false, Some(row_coder)) => SinkFraming::NestedRows(row_coder),
                    (true, None) => SinkFraming::LengthPrefixed,
                    (true, Some(row_coder)) => SinkFraming::LengthPrefixedNestedRows(row_coder),
                };
                let target = SinkTarget {
                    id: sink_id.clone(),
                    index,
                    expects_windowed_value,
                    framing,
                };
                Ok((sink_t, target))
            })
            .collect::<Result<Vec<_>, BundleError>>()?;
        let mut sink_targets = group_by_pcoll(
            &pcoll_ids,
            framed_sinks.iter().flat_map(|(sink_t, target)| {
                sink_t
                    .inputs
                    .values()
                    .map(move |in_pcol| (in_pcol.as_str(), target.clone()))
            }),
        );

        let pcollections: Vec<_> = pcoll_ids
            .ids
            .iter()
            .enumerate()
            .map(|(idx, id)| {
                let declared = descriptor.pcollections.get(id);
                // In the Fn API, the coder of a PCollection is its element coder. An
                // undeclared PCollection uses the coder of the source port.
                let coder_id = declared.map_or(source.coder_id, |p| p.coder_id.as_str());
                let consumers = mem::take(&mut consumers[idx]);
                let sinks = mem::take(&mut sink_targets[idx]);
                let typed_consumer = match consumers.as_slice() {
                    [only] if sinks.is_empty() && !operators[*only].needs_key_bytes => Some(*only),
                    _ => None,
                };
                PCollectionRoute {
                    id: id.clone(),
                    consumers,
                    sinks,
                    typed_consumer,
                    schema: declared
                        .and_then(|p| extract_row_schema(&p.coder_id, &descriptor.coders)),
                    needs_window_bytes: declared.is_some_and(|p| {
                        requires_window_bytes(
                            p,
                            &descriptor.windowing_strategies,
                            &descriptor.coders,
                        )
                    }),
                    key_skip: kv_key_coder_id(coder_id, &descriptor.coders)
                        .map(|key_coder| SkipPlan::new(key_coder, &descriptor.coders)),
                }
            })
            .collect();

        let handlers: Vec<HandlerInstance> = resolved
            .iter()
            .map(|(_, _, prototype)| prototype.instantiate())
            .collect();

        let transform_ids: Arc<[Arc<str>]> = resolved
            .iter()
            .enumerate()
            .map(|(idx, (_, transform, _))| {
                // Runners inject TRUNCATE_SIZED_RESTRICTIONS on drain with a synthetic ID that
                // they do not register for user metrics; attribute its metrics to the fused SDF.
                let is_truncate = transform
                    .spec
                    .as_ref()
                    .is_some_and(|s| s.urn == URN_SDF_TRUNCATE_SIZED_RESTRICTIONS);
                if is_truncate
                    && let Some(pcoll) = operators[idx].routing.default_pcoll
                    && let Some(&consumer) = pcollections[pcoll].consumers.iter().find(|&&c| {
                        resolved[c].1.spec.as_ref().is_some_and(|s| {
                            s.urn == URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS
                        })
                    })
                {
                    Arc::clone(&operators[consumer].id)
                } else {
                    Arc::clone(&operators[idx].id)
                }
            })
            .collect();

        let graph = Self {
            transform_ids,
            operator_ids: resolved
                .iter()
                .map(|(t_id, _, _)| (*t_id).clone())
                .collect(),
            operator_index: resolved
                .iter()
                .enumerate()
                .map(|(index, (t_id, _, _))| ((*t_id).clone(), index))
                .collect(),
            operators,
            pcollections,
            sources: source
                .pcollections
                .iter()
                .filter_map(|id| pcoll_ids.get(id))
                .collect(),
        };
        graph.check_feeds_forward()?;
        Ok((graph, Instances::new(handlers)))
    }

    /// Returns the operator index of transform `t_id`, if it is part of this graph.
    pub(in crate::bundle_processor) fn operator_index(&self, t_id: &str) -> Option<usize> {
        self.operator_index.get(t_id).copied()
    }

    /// The ids of all PCollections, in [`PCollIdx`] order.
    pub(in crate::bundle_processor) fn pcollection_ids(&self) -> impl Iterator<Item = &str> {
        self.pcollections
            .iter()
            .map(|pcollection| pcollection.id.as_str())
    }

    /// Returns an output PCollection id for a transform, if one exists.
    pub(in crate::bundle_processor) fn default_output_pcoll(&self, t_id: &str) -> Option<&str> {
        let idx = self.operator_index(t_id)?;
        let routing = &self.operators[idx].routing;
        let pcoll_idx = routing
            .default_pcoll
            .or_else(|| routing.by_tag.values().copied().min())?;
        Some(self.pcollections[pcoll_idx].id.as_str())
    }

    /// Checks that every operator feeds only later operators: a call lends its outputs only
    /// the handlers after it (see [`Instances`]), so the chain cannot follow a backward edge.
    fn check_feeds_forward(&self) -> Result<(), BundleError> {
        let backwards = self.operators.iter().find_map(|operator| {
            operator
                .routing
                .by_tag
                .values()
                .flat_map(|&pcoll| &self.pcollections[pcoll].consumers)
                .find(|&&consumer| consumer <= operator.index)
                .map(|&consumer| (&operator.id, &self.operators[consumer].id))
        });
        match backwards {
            None => Ok(()),
            Some((producer, consumer)) => Err(BundleError::InvalidGraph(format!(
                "transform '{producer}' feeds '{consumer}', which is not after it in \
                 topological order; the bundle's transforms contain a cycle"
            ))),
        }
    }
}

/// Formats a transform without a handler for the error message.
fn describe_unresolved(t_id: &str, transform: &PTransform) -> String {
    let urn = transform.spec.as_ref().map_or("none", |s| s.urn.as_str());
    format!("'{}' (id='{t_id}', urn='{urn}')", transform.unique_name)
}

/// Groups `(pcollection id, value)` pairs into lists indexed by [`PCollIdx`], in input order.
/// Pairs that name an unknown PCollection are dropped.
fn group_by_pcoll<'p, V>(
    pcolls: &PCollectionIds,
    pairs: impl IntoIterator<Item = (&'p str, V)>,
) -> Vec<Vec<V>> {
    pairs.into_iter().fold(
        iter::repeat_with(Vec::new).take(pcolls.ids.len()).collect(),
        |mut acc: Vec<Vec<V>>, (pcoll, val)| {
            if let Some(idx) = pcolls.get(pcoll) {
                acc[idx].push(val);
            }
            acc
        },
    )
}
