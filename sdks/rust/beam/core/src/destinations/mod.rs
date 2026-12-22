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

//! Dynamic destinations: the routing settings, the writer state of one bundle, row
//! templates and the metadata cache that every routed sink shares.
//!
//! A write transform keeps its routing in the [`RoutingMode::Routing`] of its input mode:
//! [`Direct`] for plain elements, or [`Keyed`] for the `(K, T)` pairs of `with_routed_input`.
//! [`DirectRouting::replace`] and [`DirectRouting::into_keyed`] give a [`RoutingError`] for a
//! second routing setting, so the builders stay infallible.
//!
//! A sink implements [`DestinationSink`] to open a writer for each destination and window,
//! and [`DestinationWriter`] to write the records of that writer. [`WriteRouted`] is the
//! shared step. It encodes the route key into a kept buffer and resolves each new key one
//! time for each bundle. It keeps the writers inside [`WriterLimits`], and closes the least
//! recently used writer above a limit. It adds the destination to each failure row and
//! closes all writers at the end of the bundle. A static write is the empty key, so it takes
//! the fast path of the last writer.
//!
//! The step is generic over the sink, not over the key type or the closures of the user, so
//! each sink compiles it one time. A sink with its own graph uses only the parts that fit:
//! [`ResolveCache`] for the names, [`Sharding`] for the shard keys of a shuffle, and
//! `MetadataCache` (feature `destination-cache`) for table metadata on each worker.
//! [`DestinationErrors`] sets what a permanent error of one destination does.

#[cfg(feature = "destination-cache")]
mod cache;
mod errors;
mod failure;
mod resolve;
mod routed;
mod routing;
mod sink;
mod template;

#[cfg(feature = "destination-cache")]
pub use cache::{MetadataCache, MetadataCacheConfig};
pub use errors::{DestinationError, DestinationErrors, is_destination_error};
pub use failure::{
    failed_row_schema, failure_schema, routed_failure_row, routed_failure_schema, with_destination,
};
pub use resolve::{ResolveCache, Resolved};
pub use routed::{
    FailedValueFn, FailureMode, Failures, HeldOutput, NoFailures, RoutedState, WriteRouted,
    resolve_static,
};
pub use routing::{
    Direct, DirectRouting, EncodedKey, Keyed, ResolveBytesFn, RouteKeyFn, RoutingError,
    RoutingMode, Sharding, TemplateInput, decode_key_bytes, encode_key_bytes, encode_key_fn,
    kv_value_row_schema, resolve_decoded, row_route, template_key_fn, template_name,
    template_resolve,
};
pub use sink::{DEFAULT_MAX_OPEN_WRITERS, DestinationSink, DestinationWriter, WriterLimits};
pub use template::RowTemplate;
