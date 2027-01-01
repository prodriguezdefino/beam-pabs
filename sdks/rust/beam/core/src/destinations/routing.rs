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

//! Routing settings of a write: the input modes, the key functions and the shard choice.

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::coders::{
    Coder, CoderError, Context, DefaultCoder, RowCoder, WindowedHeader, extract_row_schema,
    peel_length_prefixes,
};
use crate::pipeline::Pipeline;
use crate::schema::{Row, RowElement, Schema};
use crate::values::PCollection;

use super::template::RowTemplate;

/// Input mode of a write that takes plain elements (`T` or `Row`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Direct;

/// Input mode of a write that takes `(K, T)` pairs, set by `with_routed_input`.
pub struct Keyed<K>(PhantomData<fn(K)>);

impl<K> Clone for Keyed<K> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K> Copy for Keyed<K> {}

impl<K> Default for Keyed<K> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<K> fmt::Debug for Keyed<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Keyed")
    }
}

/// Input mode of a step whose elements carry their encoded route key, such as a step after
/// a shuffle on the key bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EncodedKey;

/// Resolves the encoded bytes of a key into a destination name.
pub type ResolveBytesFn<N> = Arc<dyn Fn(&[u8]) -> crate::Result<N> + Send + Sync>;

/// Writes the route key of an element into a buffer that the caller keeps.
pub type RouteKeyFn<T> =
    Arc<dyn Fn(&T, &WindowedHeader, &mut Vec<u8>) -> crate::Result + Send + Sync>;

/// The routing of a write in input mode `Self`, as kept by the write transform.
///
/// The routing data lives in the mode, so a `Direct` write cannot hold keyed routing and a
/// `Keyed` write cannot hold a route function.
pub trait RoutingMode: 'static {
    /// The routing setting of a write of `T` with resolve function `R`.
    type Routing<T: 'static, R: 'static>;
    /// The element of the routed write step.
    type Input<T: DefaultCoder>: DefaultCoder;

    /// Splits `input` into its record and writes its key bytes into `key`. `route` is the
    /// key function of a `Direct` write, or `None` for the empty key.
    fn split<T: DefaultCoder>(
        input: Self::Input<T>,
        route: Option<&RouteKeyFn<T>>,
        header: &WindowedHeader,
        key: &mut Vec<u8>,
    ) -> (T, crate::Result);

    /// Returns the coder ID of the record inside an input element with coder `coder_id`.
    fn record_coder_id(pipeline: &Pipeline, coder_id: &str) -> Option<String>;
}

impl RoutingMode for Direct {
    type Routing<T: 'static, R: 'static> = Result<DirectRouting<T, R>, RoutingError>;
    type Input<T: DefaultCoder> = T;

    fn split<T: DefaultCoder>(
        input: T,
        route: Option<&RouteKeyFn<T>>,
        header: &WindowedHeader,
        key: &mut Vec<u8>,
    ) -> (T, crate::Result) {
        key.clear();
        let routed = route.map_or(Ok(()), |route| route(&input, header, key));
        (input, routed)
    }

    fn record_coder_id(_pipeline: &Pipeline, coder_id: &str) -> Option<String> {
        Some(coder_id.to_owned())
    }
}

impl<K: DefaultCoder> RoutingMode for Keyed<K> {
    type Routing<T: 'static, R: 'static> = Result<R, RoutingError>;
    type Input<T: DefaultCoder> = (K, T);

    fn split<T: DefaultCoder>(
        (k, input): (K, T),
        _route: Option<&RouteKeyFn<T>>,
        _header: &WindowedHeader,
        key: &mut Vec<u8>,
    ) -> (T, crate::Result) {
        (input, encode_key_bytes(&k, key).map_err(crate::Error::from))
    }

    fn record_coder_id(pipeline: &Pipeline, coder_id: &str) -> Option<String> {
        pipeline.kv_coder_parts(coder_id).map(|(_, record)| record)
    }
}

impl RoutingMode for EncodedKey {
    type Routing<T: 'static, R: 'static> = Result<R, RoutingError>;
    type Input<T: DefaultCoder> = (Vec<u8>, T);

    fn split<T: DefaultCoder>(
        (bytes, input): (Vec<u8>, T),
        _route: Option<&RouteKeyFn<T>>,
        _header: &WindowedHeader,
        key: &mut Vec<u8>,
    ) -> (T, crate::Result) {
        // The element owns its key bytes already, so a move replaces a copy.
        *key = bytes;
        (input, Ok(()))
    }

    fn record_coder_id(pipeline: &Pipeline, coder_id: &str) -> Option<String> {
        pipeline.kv_coder_parts(coder_id).map(|(_, record)| record)
    }
}

/// The destination of a write in [`Direct`] mode.
pub enum DirectRouting<T, R> {
    /// The target of the write options.
    Static,
    /// A key from each element, and a resolve function from the key to the name.
    Route { route: RouteKeyFn<T>, resolve: R },
    /// A template over the fields of each row.
    Template(String),
}

impl<T, R: Clone> Clone for DirectRouting<T, R> {
    fn clone(&self) -> Self {
        match self {
            Self::Static => Self::Static,
            Self::Route { route, resolve } => Self::Route {
                route: Arc::clone(route),
                resolve: resolve.clone(),
            },
            Self::Template(template) => Self::Template(template.clone()),
        }
    }
}

impl<T, R> DirectRouting<T, R> {
    /// Sets `next` on a static write. Any other routing gives [`RoutingError::AlreadySet`].
    #[expect(
        clippy::needless_pass_by_value,
        reason = "the call takes the old routing, so a builder cannot keep using it"
    )]
    pub fn replace(current: Result<Self, RoutingError>, next: Self) -> Result<Self, RoutingError> {
        match current {
            Ok(Self::Static) => Ok(next),
            Ok(Self::Route { .. } | Self::Template(_)) => Err(RoutingError::AlreadySet),
            Err(error) => Err(error),
        }
    }

    /// Moves a static write to keyed input with `resolve`.
    pub fn into_keyed<R2>(
        current: Result<Self, RoutingError>,
        resolve: R2,
    ) -> Result<R2, RoutingError> {
        Self::replace(current, Self::Static).map(|_| resolve)
    }

    /// Keeps a static write for the new element type `T2`. A route or a template of the old
    /// element type gives [`RoutingError::InputChanged`].
    #[expect(
        clippy::needless_pass_by_value,
        reason = "the call takes the old routing, so a builder cannot keep using it"
    )]
    pub fn retype<T2>(
        current: Result<Self, RoutingError>,
    ) -> Result<DirectRouting<T2, R>, RoutingError> {
        match current {
            Ok(Self::Static) => Ok(DirectRouting::Static),
            Ok(Self::Route { .. } | Self::Template(_)) => Err(RoutingError::InputChanged),
            Err(error) => Err(error),
        }
    }
}

/// A routing setting that the write cannot take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutingError {
    /// The write got more than one routing setting.
    AlreadySet,
    /// A setting that changes the element type came after the routing setting.
    InputChanged,
}

impl fmt::Display for RoutingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AlreadySet => {
                "the write has a routing setting already: call only one of with_destination, \
                 with_destination_template and with_routed_input"
            }
            Self::InputChanged => {
                "a setting changed the element type after the routing setting: set the routing \
                 last"
            }
        })
    }
}

impl std::error::Error for RoutingError {}

/// Encodes `key` into `buf` with the nested encoding of its [`DefaultCoder`].
pub fn encode_key_bytes<K: DefaultCoder>(key: &K, buf: &mut Vec<u8>) -> Result<(), CoderError> {
    buf.clear();
    key.encode_element(buf)
}

/// Decodes `K` from nested [`DefaultCoder`] bytes.
pub fn decode_key_bytes<K: DefaultCoder>(mut bytes: &[u8]) -> Result<K, CoderError> {
    K::decode_element(&mut bytes)
}

/// Builds a [`RouteKeyFn`] that takes `K` from an element with `route` and encodes it.
pub fn encode_key_fn<T: 'static, K: DefaultCoder>(
    route: impl Fn(&T) -> K + Send + Sync + 'static,
) -> RouteKeyFn<T> {
    Arc::new(move |element, _header, buf| Ok(encode_key_bytes(&route(element), buf)?))
}

/// Builds a [`ResolveBytesFn`] that decodes `K` and calls `resolve(&key, &base)`.
pub fn resolve_decoded<K, B, N>(
    base: B,
    resolve: impl Fn(&K, &B) -> crate::Result<N> + Send + Sync + 'static,
) -> ResolveBytesFn<N>
where
    K: DefaultCoder,
    B: Send + Sync + 'static,
    N: 'static,
{
    Arc::new(move |bytes| resolve(&decode_key_bytes::<K>(bytes)?, &base))
}

/// A row type that a [`RowTemplate`] reads.
pub trait TemplateInput: 'static {
    /// Writes the value of `template` for `self` into `out`.
    fn render(
        &self,
        template: &RowTemplate,
        header: &WindowedHeader,
        out: &mut Vec<u8>,
    ) -> crate::Result;
}

impl TemplateInput for Row {
    fn render(
        &self,
        template: &RowTemplate,
        header: &WindowedHeader,
        out: &mut Vec<u8>,
    ) -> crate::Result {
        template.write_row(self, header, out)
    }
}

impl TemplateInput for RowElement {
    fn render(
        &self,
        template: &RowTemplate,
        header: &WindowedHeader,
        out: &mut Vec<u8>,
    ) -> crate::Result {
        template.write_element(self, header, out)
    }
}

/// Builds a [`RouteKeyFn`] whose key is the UTF-8 name that `template` gives for a row.
pub fn template_key_fn<T: TemplateInput>(template: RowTemplate) -> RouteKeyFn<T> {
    Arc::new(move |row, header, buf| {
        buf.clear();
        row.render(&template, header, buf)
    })
}

/// Decodes the name that [`template_key_fn`] wrote.
pub fn template_name(key: &[u8]) -> crate::Result<&str> {
    std::str::from_utf8(key).map_err(crate::Error::from)
}

/// Builds a [`ResolveBytesFn`] that decodes the UTF-8 destination name written by
/// [`template_key_fn`].
pub fn template_resolve() -> ResolveBytesFn<String> {
    Arc::new(|key| Ok(template_name(key)?.to_owned()))
}

/// Adapts a [`RouteKeyFn`]`<`[`Row`]`>` to [`RowElement`]. A row that arrives as bytes decodes
/// with a compiled [`RowCoder`] for `schema`.
pub fn row_route(route: RouteKeyFn<Row>, schema: Arc<Schema>) -> RouteKeyFn<RowElement> {
    let coder = RowCoder::new(schema);
    Arc::new(move |element, header, key| match element {
        RowElement::Row(row) => route(row, header, key),
        RowElement::Encoded(bytes) => {
            let row = coder.decode(&mut bytes.as_slice(), Context::Nested)?;
            route(&row, header, key)
        }
    })
}

/// Finds the [`Schema`] of `V` in the coder of a `(K, V)` collection.
pub fn kv_value_row_schema<K: 'static, V: 'static>(
    input: &PCollection<(K, V)>,
) -> Option<Arc<Schema>> {
    let coder_id = input.coder_id();
    let lock = input.pipeline().lock();
    let coders = &lock.components.coders;
    let kv_coder = peel_length_prefixes(coders.get(&coder_id)?, coders);
    let value_coder_id = kv_coder.component_coder_ids.get(1)?;
    extract_row_schema(value_coder_id, coders)
}

/// How a routed write spreads the batches of one destination over shards.
///
/// The choice is made for each batch, so each shard of a destination gets an equal share
/// of its batches, whatever the spread of the input over the `DoFn` copies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sharding {
    shards: u32,
}

impl Sharding {
    /// Spreads each destination over `shards` shards (at least one).
    pub const fn new(shards: u32) -> Self {
        Self {
            shards: if shards == 0 { 1 } else { shards },
        }
    }

    /// The number of shards of each destination.
    pub const fn shards(self) -> u32 {
        self.shards
    }

    /// The shard of the next batch of a `DoFn` copy, from its batch counter `next`.
    ///
    /// `next` starts at a random value for each copy, so copies do not all start at shard 0.
    pub fn shard(self, next: &mut u32) -> u32 {
        let shard = *next % self.shards;
        *next = next.wrapping_add(1);
        shard
    }

    /// Eight-byte shard ID for the next batch of a `DoFn` copy, spaced evenly across
    /// `[0x00..=0xFF]` so lexicographic range splits spread shards evenly over workers.
    pub fn shard_id(self, next: &mut u32) -> [u8; 8] {
        let shard = u128::from(self.shard(next));
        let count = u128::from(self.shards);
        let point = ((shard * 2 + 1) << 63) / count;
        u64::try_from(point).unwrap_or(u64::MAX).to_be_bytes()
    }
}
