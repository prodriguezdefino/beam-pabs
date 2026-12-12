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

//! The routing of a file write, shared by `WriteFiles` and the format writes.

use std::sync::Arc;

use beam::coders::{DefaultCoder, RowCoder};
use beam::destinations::{
    Direct, DirectRouting, Keyed, ResolveBytesFn, RouteKeyFn, RoutingMode, RowTemplate,
    encode_key_fn, kv_value_row_schema, resolve_decoded, template_key_fn, template_name,
};
use beam::schema::{Row, RowElement, Schema};
use beam::transforms::expand_as;
use beam::values::PCollection;

use super::{WriteFiles, WriteFilesOptions};
use crate::sink::FileSink;

/// The destination of the elements of a file write: the prefix of the write, a prefix for
/// each route key, or a template over the fields of each row.
///
/// The resolve function gives the output prefix for the encoded bytes of a key.
#[doc(hidden)]
pub struct FileRouting<T: 'static, M: RoutingMode = Direct> {
    pub(super) routing: M::Routing<T, ResolveBytesFn<String>>,
}

impl<T: 'static, M: RoutingMode> Clone for FileRouting<T, M>
where
    M::Routing<T, ResolveBytesFn<String>>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            routing: self.routing.clone(),
        }
    }
}

impl<T: 'static> Default for FileRouting<T, Direct> {
    fn default() -> Self {
        Self {
            routing: Ok(DirectRouting::Static),
        }
    }
}

impl<T: 'static> FileRouting<T, Direct> {
    /// Takes the key of each element from `route`. `resolve` gives the output prefix for a
    /// key and the prefix `base` of the write.
    pub fn with_destination<K, F, R>(self, base: &str, route: F, resolve: R) -> Self
    where
        K: DefaultCoder,
        F: Fn(&T) -> K + Send + Sync + 'static,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        self.replace(DirectRouting::Route {
            route: encode_key_fn(route),
            resolve: resolve_with_base(base, resolve),
        })
    }

    /// Takes `(K, T)` pairs. `resolve` gives the output prefix for a key and `base`.
    pub fn with_routed_input<K, R>(self, base: &str, resolve: R) -> FileRouting<T, Keyed<K>>
    where
        K: DefaultCoder,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        let resolve = resolve_with_base(base, resolve);
        FileRouting {
            routing: DirectRouting::into_keyed(self.routing, resolve),
        }
    }

    fn replace(self, next: DirectRouting<T, ResolveBytesFn<String>>) -> Self {
        Self {
            routing: DirectRouting::replace(self.routing, next),
        }
    }
}

impl FileRouting<Row, Direct> {
    /// Takes the output prefix of each row from `template`. The template reads the fields
    /// from the encoded row, and each field value must be a valid part of a path.
    pub fn with_destination_template(self, template: impl Into<String>) -> Self {
        self.replace(DirectRouting::Template(template.into()))
    }

    /// Returns the destination template when template routing is configured.
    pub fn destination_template(&self) -> Option<&str> {
        match &self.routing {
            Ok(DirectRouting::Template(template)) => Some(template.as_str()),
            Ok(DirectRouting::Static | DirectRouting::Route { .. }) | Err(_) => None,
        }
    }

    /// Writes `input` through the sink that `sink` makes for the row schema of the input.
    /// An input without a row schema is a construction error.
    pub fn expand<S: FileSink<RowElement>>(
        self,
        prefix: String,
        options: WriteFilesOptions,
        input: &PCollection<Row>,
        sink: impl FnOnce(Arc<Schema>) -> S,
    ) -> PCollection<String> {
        let pipeline = input.pipeline();
        let schema = input.row_schema().unwrap_or_else(|| {
            pipeline.record_invalid_construction("the input has no row schema");
            Arc::new(Schema::builder().build())
        });
        let routing: Result<DirectRouting<RowElement, ResolveBytesFn<String>>, _> =
            match self.routing {
                Ok(DirectRouting::Static) => Ok(DirectRouting::Static),
                Ok(DirectRouting::Route { route, resolve }) => Ok(DirectRouting::Route {
                    route: element_route(route, Arc::clone(&schema)),
                    resolve,
                }),
                Ok(DirectRouting::Template(text)) => match RowTemplate::new(text, &schema) {
                    Ok(template) => Ok(DirectRouting::Route {
                        route: template_key_fn::<RowElement>(template.with_path_values()),
                        resolve: Arc::new(|key: &[u8]| Ok(template_name(key)?.to_owned())),
                    }),
                    Err(err) => {
                        pipeline.record_invalid_construction(err);
                        Ok(DirectRouting::Static)
                    }
                },
                Err(err) => Err(err),
            };
        let routing = FileRouting::<RowElement, Direct> { routing };
        expand_as(
            &input.as_row_elements(),
            WriteFiles::routed(prefix, sink(schema), routing).with_options(options),
        )
    }
}

impl<K: DefaultCoder> FileRouting<Row, Keyed<K>> {
    /// Writes the `(K, Row)` pairs of `input` through the sink that `sink` makes for the
    /// row schema of the values. An input without a row schema is a construction error.
    pub fn expand<S: FileSink<RowElement>>(
        self,
        prefix: String,
        options: WriteFilesOptions,
        input: &PCollection<(K, Row)>,
        sink: impl FnOnce(Arc<Schema>) -> S,
    ) -> PCollection<String> {
        let schema = kv_value_row_schema(input).unwrap_or_else(|| {
            input
                .pipeline()
                .record_invalid_construction("the input has no row schema");
            Arc::new(Schema::builder().build())
        });
        // The row ends the element of a pair, so it decodes as its encoded bytes.
        let elements = PCollection::<(K, RowElement)>::new(
            input.id().to_owned(),
            input.coder_id(),
            input.pipeline().clone(),
        );
        let routing = FileRouting::<RowElement, Keyed<K>> {
            routing: self.routing,
        };
        expand_as(
            &elements,
            WriteFiles::routed(prefix, sink(schema), routing).with_options(options),
        )
    }
}

/// Erases `resolve` into a function of the key bytes, with `base` as the write prefix.
fn resolve_with_base<K, R>(base: &str, resolve: R) -> ResolveBytesFn<String>
where
    K: DefaultCoder,
    R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
{
    resolve_decoded(base.to_owned(), move |key: &K, base: &String| {
        resolve(key, base)
    })
}

/// Calls the route function of a [`Row`] on a row element. An encoded row decodes first.
fn element_route(route: RouteKeyFn<Row>, schema: Arc<Schema>) -> RouteKeyFn<RowElement> {
    Arc::new(move |element, header, key| match element {
        RowElement::Row(row) => route(row, header, key),
        RowElement::Encoded(bytes) => {
            let row = RowCoder::decode_row(&schema, &mut bytes.as_slice())?;
            route(&row, header, key)
        }
    })
}
