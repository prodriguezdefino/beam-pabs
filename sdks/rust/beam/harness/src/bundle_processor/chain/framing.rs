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

//! Wire framing checks and sink target framing for the operator chain.

use std::collections::HashMap;

use beam::coders::{
    URN_INTERVAL_WINDOW, URN_ITERABLE, URN_KV, URN_LENGTH_PREFIX, URN_NULLABLE,
    URN_PARAM_WINDOWED_VALUE, URN_SHARDED_KEY, URN_STATE_BACKED_ITERABLE, URN_WINDOWED_VALUE,
    WindowedHeader, coder_urn, has_nested_row_length_prefix, length_prefix_component,
    peel_length_prefixes, skips_exactly,
};
use beam_model::pipeline::{Coder, PCollection, WindowingStrategy};

use super::super::BundleError;

/// The wire format for elements written to a sink.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SinkFraming {
    /// Write the element bytes directly.
    Raw,
    /// Rewrite nested `Row` values with length prefixes directly into the outbound buffer.
    NestedRows(String),
    /// Write a varint length prefix, then the element bytes.
    LengthPrefixed,
    /// Rewrite nested `Row` values with length prefixes, then write a root varint length
    /// prefix and the rewritten bytes.
    LengthPrefixedNestedRows(String),
}

#[derive(Clone, Debug)]
pub(super) struct SinkTarget {
    pub(super) id: String,
    /// The position of the sink in the bundle sinks. It is also the outbound buffer index.
    pub(super) index: usize,
    pub(super) expects_windowed_value: bool,
    pub(super) framing: SinkFraming,
}

/// Returns the wire header bytes to write before an element on a sink.
pub(super) fn sink_wire_header_bytes(
    expects_windowed_value: bool,
    header: &WindowedHeader,
) -> &[u8] {
    if !expects_windowed_value {
        &[]
    } else if header.is_empty() {
        WindowedHeader::DEFAULT_GLOBAL.as_bytes()
    } else {
        header.as_bytes()
    }
}

/// Writes the wire header bytes before an element on a sink.
pub(super) fn write_sink_wire_header(
    expects_windowed_value: bool,
    header: &WindowedHeader,
    buf: &mut Vec<u8>,
) {
    if expects_windowed_value {
        buf.extend_from_slice(sink_wire_header_bytes(true, header));
    }
}

/// Returns true when the runner expects a `beam:coder:windowed_value:v1` header (timestamp,
/// windows, pane and metadata) on the elements of this sink.
pub(super) fn sink_expects_windowed_value(
    sink_coder_id: &str,
    coders: &HashMap<String, Coder>,
) -> bool {
    coders
        .get(sink_coder_id)
        .map(|coder| peel_length_prefixes(coder, coders))
        .is_some_and(|coder| coder_urn(coder) == URN_WINDOWED_VALUE)
}

/// Returns true when the window coder of a PCollection never writes zero bytes.
///
/// Only the interval window applies: its coder writes an 8-byte end timestamp and a VarInt
/// span. The global window coder writes zero bytes. Other window coders are left out, so the
/// check catches only provable mistakes. Find the window coder through the windowing
/// strategy: in the Fn API the PCollection `coder_id` names the *element* coder, and the
/// windowed value wrapper is only on the port coders at the edges of the bundle.
pub(super) fn requires_window_bytes(
    pcoll: &PCollection,
    windowing_strategies: &HashMap<String, WindowingStrategy>,
    coders: &HashMap<String, Coder>,
) -> bool {
    windowing_strategies
        .get(&pcoll.windowing_strategy_id)
        .and_then(|strategy| coders.get(&strategy.window_coder_id))
        // A runner can wrap a window coder that it cannot interpret in one length prefix.
        .map(|window_coder| length_prefix_component(window_coder, coders).unwrap_or(window_coder))
        .is_some_and(|window_coder| coder_urn(window_coder) == URN_INTERVAL_WINDOW)
}

/// Returns true when the runner expects a VarInt length prefix on the elements of this sink.
///
/// Runners wrap element coders that they cannot interpret (for example `RowCoder`) in
/// `beam:coder:length_prefix:v1`. Without the prefix, the runner reads the first element
/// bytes as a length and fails far from the cause. Only the windowed-value wrappers are
/// removed: the sink writes those headers itself.
pub(super) fn sink_expects_length_prefix(
    sink_coder_id: &str,
    coders: &HashMap<String, Coder>,
) -> bool {
    sink_element_coder(sink_coder_id, coders)
        .and_then(|element_id| coders.get(element_id))
        .is_some_and(|element| coder_urn(element) == URN_LENGTH_PREFIX)
}

/// The element coder id of a sink coder, below its windowed-value wrapper.
fn sink_element_coder<'a>(
    sink_coder_id: &'a str,
    coders: &'a HashMap<String, Coder>,
) -> Option<&'a str> {
    let coder = coders.get(sink_coder_id)?;
    match coder_urn(coder) {
        URN_WINDOWED_VALUE | URN_PARAM_WINDOWED_VALUE => {
            coder.component_coder_ids.first().map(String::as_str)
        }
        _ => Some(sink_coder_id),
    }
}

/// Returns the element coder id of the sink when the runner length-prefixes nested Rows.
///
/// The SDK row encoding has no such prefixes. A runner that cannot interpret
/// `beam:coder:row:v1` prefixes it at every position, so it expects a `KV<varint, row>`
/// output as `KV<varint, length_prefix<row>>`. A `nullable` element counts too: the runner
/// expects `nullable<length_prefix<row>>` as the presence byte, the length, then the Row.
pub(super) fn sink_nested_row_prefix_coder(
    sink_coder_id: &str,
    coders: &HashMap<String, Coder>,
) -> Option<String> {
    let element_id = sink_element_coder(sink_coder_id, coders)?;
    // The sink writes a root length prefix itself, so look below it.
    let element_id = match coders.get(element_id) {
        Some(element) if coder_urn(element) == URN_LENGTH_PREFIX => {
            element.component_coder_ids.first()?.as_str()
        }
        _ => element_id,
    };
    has_nested_row_length_prefix(element_id, coders).then(|| element_id.to_string())
}

/// Rejects a runner length prefix around a value before the end of the element that
/// [`skips_exactly`] cannot measure, for example a Rust-only KV key.
pub(super) fn check_sink_framing(
    sink_coder_id: &str,
    coders: &HashMap<String, Coder>,
) -> Result<(), BundleError> {
    let Some(element_id) = sink_element_coder(sink_coder_id, coders) else {
        return Ok(());
    };
    match unmeasured_prefixed_value(element_id, false, coders, 0) {
        None => Ok(()),
        Some(inner_id) => Err(BundleError::UnsupportedSinkCoder(format!(
            "sink coder '{sink_coder_id}' wraps coder '{inner_id}' in '{URN_LENGTH_PREFIX}' \
             before the end of the element. The SDK cannot find the end of a '{inner_id}' \
             value to write that length."
        ))),
    }
}

/// The first coder below `coder_id` that the runner length-prefixes in a nested position
/// and that [`skips_exactly`] cannot measure. `nested` is `false` for the last value of the
/// element. Past the depth limit, it returns `coder_id`, so the check fails.
fn unmeasured_prefixed_value<'a>(
    coder_id: &'a str,
    nested: bool,
    coders: &'a HashMap<String, Coder>,
    depth: usize,
) -> Option<&'a str> {
    const MAX_DEPTH: usize = 64;
    if depth > MAX_DEPTH {
        return Some(coder_id);
    }
    let coder = coders.get(coder_id)?;
    let component = |index: usize| coder.component_coder_ids.get(index).map(String::as_str);
    let walk = |id: Option<&'a str>, nested: bool| {
        id.and_then(|id| unmeasured_prefixed_value(id, nested, coders, depth + 1))
    };
    match coder_urn(coder) {
        URN_LENGTH_PREFIX => {
            let inner_id = component(0)?;
            if nested && !skips_exactly(inner_id, coders) {
                Some(inner_id)
            } else {
                // The runner gives the length, so the inner value is the whole payload.
                walk(Some(inner_id), false)
            }
        }
        URN_KV => walk(component(0), true).or_else(|| walk(component(1), nested)),
        URN_ITERABLE | URN_STATE_BACKED_ITERABLE | URN_SHARDED_KEY => walk(component(0), true),
        URN_NULLABLE => walk(component(0), nested),
        _ => None,
    }
}
