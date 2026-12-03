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

//! Topic routing and the DoFn that writes each element to a resolved Kafka topic.

use std::marker::PhantomData;
use std::sync::Arc;

use beam::coders::DefaultCoder;
use beam::destinations::{
    DestinationErrors, ResolveBytesFn, ResolveCache, Resolved, RouteKeyFn, RoutingMode,
};
use beam::internals::{PerWindow, element_header};
use beam::schema::Row;
use beam::transforms::{DoFn, FinishBundleContext, ProcessContext};

use super::pending::reject;
use super::writer::{Target, WriteCore, WriteMode};
use crate::codec::Encoder;

/// The longest topic name that Kafka accepts.
const MAX_TOPIC_NAME_LEN: usize = 249;

/// A resolved topic. The writer checks its name one time for each route key.
struct Topic {
    name: String,
    /// Why Kafka does not accept `name`, if it does not.
    invalid: Option<&'static str>,
}

impl Topic {
    fn new(name: String) -> Self {
        let legal = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-');
        let invalid = if name.is_empty() {
            Some("is empty")
        } else if name == "." || name == ".." {
            Some("is '.' or '..'")
        } else if name.len() > MAX_TOPIC_NAME_LEN {
            Some("has more than 249 characters")
        } else if !name.bytes().all(legal) {
            Some("has a character that is not in [a-zA-Z0-9._-]")
        } else {
            None
        };
        Self { name, invalid }
    }
}

/// The topic of a record in flight. A static write keeps `()`, so its records stay small.
pub(super) trait RecordTopic: Send + 'static {
    const IS_ROUTED: bool;

    /// The topic of a routed record, or `None` for the topic of a static write.
    fn routed(&self) -> Option<&str>;
}

impl RecordTopic for () {
    const IS_ROUTED: bool = false;

    fn routed(&self) -> Option<&str> {
        None
    }
}

impl RecordTopic for Arc<Topic> {
    const IS_ROUTED: bool = true;

    fn routed(&self) -> Option<&str> {
        Some(&self.name)
    }
}

/// Sends each element to the topic of its route key. `M` is the input mode, and the route
/// function reads `T`: the input of the encoder, or its element for a template.
pub(super) struct RoutedWriteFn<E: Encoder, M, T> {
    core: WriteCore<E, Arc<Topic>>,
    route: Option<RouteKeyFn<T>>,
    topics: ResolveCache<Topic>,
    /// The topics of the bundle, for lineage.
    lineage: Vec<Arc<Topic>>,
    key: Vec<u8>,
    _mode: PhantomData<fn(M)>,
}

impl<E: Encoder, M, T> RoutedWriteFn<E, M, T> {
    /// A write that takes the key of each element from `route` (or from the pairs of a keyed
    /// input) and the topic of each key from `resolve`.
    pub(super) fn new(
        target: Arc<Target>,
        encoder: Arc<E>,
        route: Option<RouteKeyFn<T>>,
        resolve: ResolveBytesFn<String>,
    ) -> Self {
        Self {
            core: WriteCore::new(target, encoder),
            route,
            topics: ResolveCache::new(Arc::new(move |key: &[u8]| resolve(key).map(Topic::new))),
            lineage: Vec::new(),
            key: Vec::new(),
            _mode: PhantomData,
        }
    }

    /// Handles a record whose topic name Kafka does not accept, as a permanent topic error.
    fn reject_name(
        &self,
        topic: &Topic,
        reason: &str,
        element: E::Element,
        rejected: &mut Vec<Row>,
    ) -> beam::Result {
        let message = format!("The Kafka topic name '{}' {reason}", topic.name);
        let WriteCore {
            target, encoder, ..
        } = &self.core;
        match (target.mode, target.destination_errors) {
            (WriteMode::Failures, DestinationErrors::ToFailures) => reject(
                target,
                encoder.as_ref(),
                element,
                message,
                Some(&topic.name),
                rejected,
            ),
            (WriteMode::Strict, _) | (WriteMode::Failures, DestinationErrors::Fail) => {
                Err(beam::Error::msg(message))
            }
        }
    }
}

impl<E: Encoder, M, T> Clone for RoutedWriteFn<E, M, T> {
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
            route: self.route.clone(),
            topics: self.topics.clone(),
            lineage: Vec::new(),
            key: Vec::new(),
            _mode: PhantomData,
        }
    }
}

impl<E, M, T> DoFn for RoutedWriteFn<E, M, T>
where
    E: Encoder,
    E::Element: From<T>,
    M: RoutingMode,
    T: DefaultCoder,
{
    type In = PerWindow<M::Input<T>>;
    type Out = Row;

    fn setup(&mut self) -> beam::Result {
        self.core.setup()
    }

    fn start_bundle(&mut self) -> beam::Result {
        self.core.start_bundle();
        self.topics.start_bundle();
        self.lineage.clear();
        Ok(())
    }

    fn process_element(
        &mut self,
        PerWindow(input): Self::In,
        ctx: &mut ProcessContext<'_, Row>,
    ) -> beam::Result {
        self.core.observe(ctx.timestamp());
        let (record, routed) = M::split(
            input,
            self.route.as_ref(),
            element_header(ctx),
            &mut self.key,
        );
        let element = <E::Element as From<T>>::from(record);
        let mut rejected = Vec::new();
        let sent = match routed.and_then(|()| self.topics.get(&self.key)) {
            Ok(Resolved {
                name: topic,
                first_in_bundle,
            }) => {
                let invalid = topic.invalid;
                match invalid {
                    None => {
                        if first_in_bundle {
                            self.lineage.push(Arc::clone(&topic));
                        }
                        self.core.send(topic, element, &mut rejected)
                    }
                    Some(reason) => self.reject_name(&topic, reason, element, &mut rejected),
                }
            }
            // An error of the route key or of `resolve` is about the element: it has no topic.
            Err(err) => {
                let WriteCore {
                    target, encoder, ..
                } = &self.core;
                match target.mode {
                    WriteMode::Failures => reject(
                        target,
                        encoder.as_ref(),
                        element,
                        err.to_string(),
                        Some(""),
                        &mut rejected,
                    ),
                    WriteMode::Strict => Err(err),
                }
            }
        };
        ctx.emit_all(rejected)?;
        sent
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, Row>) -> beam::Result {
        let topics = self.lineage.iter().map(|topic| topic.name.as_str());
        self.core.finish_bundle(ctx, topics)
    }
}
