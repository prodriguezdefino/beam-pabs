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

//! Wire encoding and decoding for `beam:coder:timer:v1`.

use std::collections::HashMap;
use std::io::{Error, ErrorKind, Write};

use beam_model::pipeline::Coder as ProtoCoder;

use super::iterable::{MAX_EMPTY_ELEMENTS, decode_inline_iterable_io};
use super::pane::PaneInfo;
use super::standard::{VarIntCoder, consumed, encode_timestamp, read_bool_byte, read_timestamp};
use super::traversal::{
    EmptyStepCounter, SkipPlan, read_length_prefixed_slice, skip_length_prefixed,
};
use crate::Instant;

/// One timer event on the Fn API data plane, inbound or outbound.
///
/// `user_key` and each entry in `windows` hold bytes already encoded in the nested context.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimerRecord {
    /// Encoded user key bytes in the nested context.
    pub user_key: Vec<u8>,
    /// Dynamic timer tag, or an empty string for a static timer.
    pub dynamic_tag: String,
    /// Encoded window bytes in the nested context.
    pub windows: Vec<Vec<u8>>,
    /// Whether this record sets/fires or clears the timer.
    pub action: TimerAction,
}

/// Action carried by a [`TimerRecord`].
///
/// A clear event omits timestamps and pane info on the wire, so only [`Set`](Self::Set) holds
/// them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerAction {
    /// Clears the timer.
    Clear,
    /// Sets the timer (outbound) or fires it (inbound).
    Set {
        /// Fire timestamp in the timer's time domain (event or processing time).
        fire_timestamp: Instant,
        /// Output watermark hold timestamp in event time.
        hold_timestamp: Instant,
        /// Pane info for the firing.
        pane: PaneInfo,
    },
}

impl TimerRecord {
    /// Creates a timer set record in the global window with [`PaneInfo::NO_FIRING`].
    #[must_use]
    pub fn new_set(
        user_key: Vec<u8>,
        dynamic_tag: impl Into<String>,
        fire_timestamp: Instant,
        hold_timestamp: Instant,
    ) -> Self {
        Self {
            user_key,
            dynamic_tag: dynamic_tag.into(),
            windows: vec![Vec::new()], // One global window encodes as empty bytes.
            action: TimerAction::Set {
                fire_timestamp,
                hold_timestamp,
                pane: PaneInfo::NO_FIRING,
            },
        }
    }

    /// Creates a timer clear record in the global window.
    #[must_use]
    pub fn new_clear(user_key: Vec<u8>, dynamic_tag: impl Into<String>) -> Self {
        Self {
            user_key,
            dynamic_tag: dynamic_tag.into(),
            windows: vec![Vec::new()],
            action: TimerAction::Clear,
        }
    }
}

/// Wire encoder and decoder for `beam:coder:timer:v1`.
#[derive(Clone, Copy, Debug, Default)]
pub struct TimerCoder;

impl TimerCoder {
    /// Writes `record` to `output` in `beam:coder:timer:v1` wire format.
    ///
    /// `record.user_key` and each window in `record.windows` must already be encoded in the
    /// nested context. Validates tag length, window count, and the empty-window cap before
    /// writing any bytes to `output`.
    pub fn encode(record: &TimerRecord, output: &mut impl Write) -> Result<(), Error> {
        Self::encode_with_action(record, record.action, output)
    }

    /// Writes `record` to `output` with [`TimerAction::Clear`].
    ///
    /// `record.user_key` and each window in `record.windows` must already be encoded in the
    /// nested context.
    pub fn encode_clear(record: &TimerRecord, output: &mut impl Write) -> Result<(), Error> {
        Self::encode_with_action(record, TimerAction::Clear, output)
    }

    fn encode_with_action(
        record: &TimerRecord,
        action: TimerAction,
        output: &mut impl Write,
    ) -> Result<(), Error> {
        let tag_bytes = record.dynamic_tag.as_bytes();
        let tag_len = i64::try_from(tag_bytes.len())
            .map_err(|_| Error::new(ErrorKind::InvalidData, "timer tag length exceeds i64"))?;
        let count = i32::try_from(record.windows.len())
            .map_err(|_| Error::new(ErrorKind::InvalidData, "timer window count exceeds i32"))?;
        let empty_windows = record.windows.iter().filter(|win| win.is_empty()).count();
        if empty_windows > MAX_EMPTY_ELEMENTS {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("empty-encoded timer window count exceeds limit {MAX_EMPTY_ELEMENTS}"),
            ));
        }

        output.write_all(&record.user_key)?;
        VarIntCoder::encode_varint(tag_len, output)?;
        output.write_all(tag_bytes)?;

        output.write_all(&count.to_be_bytes())?;
        record
            .windows
            .iter()
            .try_for_each(|win| output.write_all(win))?;

        match action {
            TimerAction::Clear => output.write_all(&[0x01]),
            TimerAction::Set {
                fire_timestamp,
                hold_timestamp,
                pane,
            } => {
                output.write_all(&[0x00])?;
                output.write_all(&encode_timestamp(fire_timestamp.as_millis()))?;
                output.write_all(&encode_timestamp(hold_timestamp.as_millis()))?;
                pane.encode(false, output)
            }
        }
    }

    /// Reads one [`TimerRecord`] from `input` using `key_coder_id` and `window_coder_id`.
    ///
    /// To decode many timers, compile the coders once and call [`decode_with`](Self::decode_with).
    pub fn decode(
        input: &mut &[u8],
        key_coder_id: &str,
        window_coder_id: &str,
        coders: &HashMap<String, ProtoCoder>,
    ) -> Result<TimerRecord, Error> {
        Self::decode_with(
            input,
            &SkipPlan::new(key_coder_id, coders),
            &SkipPlan::new(window_coder_id, coders),
        )
    }

    /// Reads one [`TimerRecord`] from `input` using compiled `key` and `window` skip plans.
    ///
    /// Accepts both fixed-count and chunked (`-1`) inline window iterables, caps empty-encoded
    /// windows at 1,024, and rejects non-boolean clear flag bytes.
    pub fn decode_with(
        input: &mut &[u8],
        key: &SkipPlan,
        window: &SkipPlan,
    ) -> Result<TimerRecord, Error> {
        let mut counter = EmptyStepCounter::new(input.len());
        let key_start = *input;
        key.skip_with_counter(input, true, &mut counter)?;
        let user_key = consumed(key_start, input).to_vec();

        let tag_bytes = read_length_prefixed_slice(input)?;
        let dynamic_tag = std::str::from_utf8(tag_bytes)
            .map_err(|e| Error::new(ErrorKind::InvalidData, e))?
            .to_owned();

        let windows = decode_inline_iterable_io(input, |cursor| {
            let win_start = *cursor;
            window.skip_with_counter(cursor, true, &mut counter)?;
            Ok(consumed(win_start, cursor).to_vec())
        })?;

        let clear = read_bool_byte(input)?;
        let action = if clear {
            TimerAction::Clear
        } else {
            let fire_timestamp = Instant::from_millis(read_timestamp(input)?);
            let hold_timestamp = Instant::from_millis(read_timestamp(input)?);
            let (pane, element_metadata) = PaneInfo::decode(input)?;
            // Skip any flagged element metadata blob after the pane.
            if element_metadata {
                skip_length_prefixed(input)?;
            }
            TimerAction::Set {
                fire_timestamp,
                hold_timestamp,
                pane,
            }
        };

        Ok(TimerRecord {
            user_key,
            dynamic_tag,
            windows,
            action,
        })
    }
}
