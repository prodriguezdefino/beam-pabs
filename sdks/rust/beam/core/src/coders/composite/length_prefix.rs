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

//! Coders that write a varint byte length before the value.

use std::cmp::Ordering;
use std::fmt;
use std::io::ErrorKind;

use crate::coders::URN_LENGTH_PREFIX;
use crate::coders::standard::{VarIntCoder, read_nested_bytes};
use crate::coders::traits::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, FieldMap, FieldMapState,
};

/// Coder that writes a varint byte length before the encoded value.
pub struct LengthPrefixCoder<T, C> {
    inner: C,
    _marker: std::marker::PhantomData<T>,
}

impl<T, C: Clone> Clone for LengthPrefixCoder<T, C> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<T, C: fmt::Debug> fmt::Debug for LengthPrefixCoder<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LengthPrefixCoder")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<T, C: Coder<T>> LengthPrefixCoder<T, C> {
    /// Creates a length-prefix coder that wraps `inner`.
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            _marker: std::marker::PhantomData,
        }
    }
}

/// Maximum byte width of an encoded 64-bit Beam varint.
const MAX_VARINT_LEN: usize = 10;

/// Appends a varint-length-prefixed payload to `output` and returns the payload byte length.
///
/// Reserves up to `*reserve` bytes (capped at 10) before calling `write`, updates `*reserve` to
/// the final varint width, and rolls `output` back to its starting length on error.
#[doc(hidden)]
pub fn write_length_prefixed<E: From<std::io::Error>>(
    output: &mut Vec<u8>,
    reserve: &mut usize,
    write: impl FnOnce(&mut Vec<u8>) -> Result<(), E>,
) -> Result<usize, E> {
    let start = output.len();
    let reserved = (*reserve).min(MAX_VARINT_LEN);
    let Some(payload_start) = start.checked_add(reserved) else {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "length-prefixed buffer offset overflow",
        )
        .into());
    };
    output.resize(payload_start, 0);
    if let Err(err) = write(output) {
        output.truncate(start);
        return Err(err);
    }
    let Some(payload_len) = output.len().checked_sub(payload_start) else {
        output.truncate(start);
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "length-prefixed writer truncated output buffer",
        )
        .into());
    };
    let Ok(wire_len) = i64::try_from(payload_len) else {
        output.truncate(start);
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            format!("length {payload_len} exceeds the i64 wire limit"),
        )
        .into());
    };
    let mut len_bytes = [0u8; MAX_VARINT_LEN];
    let len_size = VarIntCoder::encode_varint_bytes(wire_len, &mut len_bytes);
    match len_size.cmp(&reserved) {
        Ordering::Equal => {}
        Ordering::Greater => {
            let Some(new_len) = output.len().checked_add(len_size - reserved) else {
                output.truncate(start);
                return Err(std::io::Error::new(
                    ErrorKind::InvalidData,
                    "length-prefixed buffer size overflow",
                )
                .into());
            };
            output.resize(new_len, 0);
            output.copy_within(payload_start..payload_start + payload_len, start + len_size);
        }
        Ordering::Less => {
            output.copy_within(payload_start..payload_start + payload_len, start + len_size);
            output.truncate(start + len_size + payload_len);
        }
    }
    output[start..start + len_size].copy_from_slice(&len_bytes[..len_size]);
    *reserve = len_size;
    Ok(payload_len)
}

impl<T: Send + Sync + 'static, C: Coder<T>> Coder<T> for LengthPrefixCoder<T, C> {
    fn urn(&self) -> &'static str {
        URN_LENGTH_PREFIX
    }

    fn encode(&self, value: &T, output: &mut Vec<u8>, _context: Context) -> Result<(), CoderError> {
        let mut reserve = 1;
        write_length_prefixed(output, &mut reserve, |buf| {
            let before = buf.len();
            self.inner.encode(value, buf, Context::WholeStream)?;
            if buf.len() < before {
                return Err(CoderError::Format(
                    "length-prefixed inner encoder truncated output buffer".to_string(),
                ));
            }
            Ok(())
        })?;
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<T, CoderError> {
        let mut frame = read_nested_bytes(input)?;
        self.inner
            .decode(&mut frame, Context::WholeStream)
            .map_err(map_inner_eof)
    }
}

/// Wrapper that marks the inner value for encoding with a length prefix.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct LengthPrefixed<T>(pub T);

impl<T> LengthPrefixed<T> {
    /// Wraps `inner` so it encodes with a varint length prefix.
    pub fn new(inner: T) -> Self {
        Self(inner)
    }

    /// Unwraps and returns the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> std::ops::Deref for LengthPrefixed<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> std::ops::DerefMut for LengthPrefixed<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T> From<T> for LengthPrefixed<T> {
    fn from(val: T) -> Self {
        Self(val)
    }
}

/// Coder for [`LengthPrefixed<T>`].
pub struct LengthPrefixedCoder<T, C>(LengthPrefixCoder<T, C>);

impl<T, C: Clone> Clone for LengthPrefixedCoder<T, C> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T, C: fmt::Debug> fmt::Debug for LengthPrefixedCoder<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("LengthPrefixedCoder").field(&self.0).finish()
    }
}

impl<T, C: Coder<T>> LengthPrefixedCoder<T, C> {
    /// Creates a coder for [`LengthPrefixed<T>`] from the inner value coder.
    pub fn new(inner: C) -> Self {
        Self(LengthPrefixCoder::new(inner))
    }
}

impl<T: Send + Sync + 'static, C: Coder<T>> Coder<LengthPrefixed<T>> for LengthPrefixedCoder<T, C> {
    fn urn(&self) -> &'static str {
        URN_LENGTH_PREFIX
    }

    fn encode(
        &self,
        value: &LengthPrefixed<T>,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        self.0.encode(&value.0, output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<LengthPrefixed<T>, CoderError> {
        let val = self.0.decode(input, context)?;
        Ok(LengthPrefixed(val))
    }
}

/// Converts EOF inside a complete frame to a format error so page streams do not buffer more
/// pages expecting a split element.
fn map_inner_eof(err: CoderError) -> CoderError {
    match err {
        CoderError::Io(e) if e.kind() == ErrorKind::UnexpectedEof => {
            CoderError::Format(format!("truncated length-prefixed payload: {e}"))
        }
        other => other,
    }
}

impl<T: DefaultCoder> DefaultCoder for LengthPrefixed<T> {
    type Coder = LengthPrefixedCoder<T, T::Coder>;
    const CANONICAL_BYTES: bool = T::CANONICAL_BYTES;

    fn coder() -> Self::Coder {
        LengthPrefixedCoder::new(T::coder())
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        Self::coder().encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        Self::decode_in_context(input, Context::Nested, &DecodeContext::default())
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        read_nested_bytes(input).map(|_| ())
    }

    fn decode_in_context(
        input: &mut &[u8],
        _context: Context,
        decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        // The frame has the same bytes in each context.
        let mut frame = read_nested_bytes(input)?;
        T::decode_in_context(&mut frame, Context::WholeStream, decode_cx)
            .map(LengthPrefixed)
            .map_err(map_inner_eof)
    }

    fn resolve_field_map(
        schema: &crate::schema::Schema,
    ) -> Result<Option<FieldMap>, crate::schema::SchemaError> {
        T::resolve_field_map(schema)
    }

    fn resolve_field_map_state(
        schema: &crate::schema::Schema,
    ) -> Result<FieldMapState, crate::schema::SchemaError> {
        T::resolve_field_map_state(schema)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        let inner_id = T::register_coder(registry);
        registry.register_coder(URN_LENGTH_PREFIX, vec![inner_id])
    }

    fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
        let inner_id = self.0.register_value_coder(registry);
        registry.register_coder(URN_LENGTH_PREFIX, vec![inner_id])
    }
}
