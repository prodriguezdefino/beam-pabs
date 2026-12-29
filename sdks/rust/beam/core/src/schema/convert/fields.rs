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

//! [`BeamField`] implementations for scalar and container Rust types.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

use bytes::Bytes;

use super::{
    AtomicType, BeamField, CoderError, Context, FieldType, FieldValue, NotNullable, SchemaError,
    TypeInfo, from_field_value_arms,
};
use crate::coders::standard::{
    cautious_reserve_count, read_bool, read_bytes, read_count, read_f32, read_f64, read_i8,
    read_i16, read_i32_varint, read_presence, write_bool, write_bytes, write_count, write_f32,
    write_f64, write_i8, write_i16, write_i32_varint,
};
use crate::coders::{VarIntCoder, decode_strict_inline_iterable};
use crate::schema::MapEntry;

/// Implements [`BeamField`] for a leaf type that maps to a `FieldValue` variant with no
/// conversion.
macro_rules! beam_field_copy {
    ($rust:ty, $kind:ident, $ctor:ident, $name:literal, $enc:path, $dec:expr) => {
        impl NotNullable for $rust {}

        impl BeamField for $rust {
            fn beam_field_type() -> FieldType {
                FieldType::$ctor()
            }

            fn to_field_value(&self) -> Result<Option<FieldValue>, SchemaError> {
                Ok(Some(FieldValue::$kind(*self)))
            }

            fn from_field_value(value: Option<&FieldValue>) -> Result<Self, SchemaError> {
                from_field_value_arms!(value, $kind, $name, |v: &$rust| Ok(*v))
            }

            fn encode_field(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
                $enc(*self, output);
                Ok(())
            }

            fn decode_field(input: &mut &[u8]) -> Result<Self, CoderError> {
                ($dec)(input).map_err(Into::into)
            }

            fn matches_type_info(type_info: &TypeInfo) -> bool {
                matches!(type_info, TypeInfo::Atomic(AtomicType::$kind))
            }
        }
    };
}

/// Implements [`BeamField`] for an unsigned type that widens losslessly into a larger signed
/// Beam type. Decoding narrows with a check: a value from another SDK that does not fit returns
/// [`SchemaError::ValueOutOfRange`] and does not wrap.
macro_rules! beam_field_widening {
    ($rust:ty, $kind:ident, $wide:ty, $ctor:ident, $name:literal) => {
        impl NotNullable for $rust {}

        impl BeamField for $rust {
            fn beam_field_type() -> FieldType {
                FieldType::$ctor()
            }

            fn to_field_value(&self) -> Result<Option<FieldValue>, SchemaError> {
                Ok(Some(FieldValue::$kind(<$wide>::from(*self))))
            }

            fn from_field_value(value: Option<&FieldValue>) -> Result<Self, SchemaError> {
                from_field_value_arms!(value, $kind, $name, |v: &$wide| {
                    <$rust>::try_from(*v).map_err(|_| SchemaError::ValueOutOfRange {
                        value: v.to_string(),
                        target: stringify!($rust).to_string(),
                    })
                })
            }

            fn encode_field(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
                <$wide as BeamField>::encode_field(&<$wide>::from(*self), output)
            }

            fn decode_field(input: &mut &[u8]) -> Result<Self, CoderError> {
                let wide = <$wide as BeamField>::decode_field(input)?;
                <$rust>::try_from(wide).map_err(|_| {
                    CoderError::Schema(SchemaError::ValueOutOfRange {
                        value: wide.to_string(),
                        target: stringify!($rust).to_string(),
                    })
                })
            }

            fn matches_type_info(type_info: &TypeInfo) -> bool {
                matches!(type_info, TypeInfo::Atomic(AtomicType::$kind))
            }
        }
    };
}

beam_field_copy!(bool, Boolean, boolean, "BOOLEAN", write_bool, read_bool);
beam_field_copy!(i8, Byte, byte, "BYTE", write_i8, read_i8);
beam_field_copy!(i16, Int16, int16, "INT16", write_i16, read_i16);
beam_field_copy!(
    i32,
    Int32,
    int32,
    "INT32",
    write_i32_varint,
    read_i32_varint
);
beam_field_copy!(
    i64,
    Int64,
    int64,
    "INT64",
    VarIntCoder::encode_varint_to_vec,
    VarIntCoder::decode_varint
);
beam_field_copy!(f32, Float, float, "FLOAT", write_f32, read_f32);
beam_field_copy!(f64, Double, double, "DOUBLE", write_f64, read_f64);

beam_field_widening!(u16, Int32, i32, int32, "INT32");
beam_field_widening!(u32, Int64, i64, int64, "INT64");

macro_rules! beam_field_bytes_like {
    ($rust:ty, $kind:ident, $ctor:ident, $name:literal, $to_fv:expr, $from_fv:expr, $from_bytes:expr) => {
        impl NotNullable for $rust {}
        impl BeamField for $rust {
            fn beam_field_type() -> FieldType {
                FieldType::$ctor()
            }
            fn to_field_value(&self) -> Result<Option<FieldValue>, SchemaError> {
                Ok(Some(FieldValue::$kind(($to_fv)(self))))
            }
            fn from_field_value(value: Option<&FieldValue>) -> Result<Self, SchemaError> {
                from_field_value_arms!(value, $kind, $name, $from_fv)
            }
            fn encode_field(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
                write_bytes(self.as_ref(), output, Context::Nested)
            }
            fn decode_field(input: &mut &[u8]) -> Result<Self, CoderError> {
                ($from_bytes)(read_bytes(input, Context::Nested)?)
            }
            fn matches_type_info(type_info: &TypeInfo) -> bool {
                matches!(type_info, TypeInfo::Atomic(AtomicType::$kind))
            }
        }
    };
}

beam_field_bytes_like!(
    String,
    String,
    string,
    "STRING",
    Self::clone,
    |v: &Self| Ok(v.clone()),
    |b| Ok(Self::from_utf8(b)?)
);
beam_field_bytes_like!(
    Bytes,
    Bytes,
    bytes,
    "BYTES",
    |b: &Self| b.to_vec(),
    |v: &Vec<u8>| Ok(Self::copy_from_slice(v)),
    |b| Ok(Self::from(b))
);

/// `Option<T>` sets the nullable flag on `T`'s field type. [`NotNullable`] rejects
/// `Option<Option<T>>`.
impl<T: BeamField + NotNullable> BeamField for Option<T> {
    const NULLABLE: bool = true;

    fn beam_field_type() -> FieldType {
        T::beam_field_type().with_nullable(true)
    }

    fn to_field_value(&self) -> Result<Option<FieldValue>, SchemaError> {
        self.as_ref().map_or(Ok(None), T::to_field_value)
    }

    fn from_field_value(value: Option<&FieldValue>) -> Result<Self, SchemaError> {
        value.map(|v| T::from_field_value(Some(v))).transpose()
    }

    fn is_null(&self) -> bool {
        self.is_none()
    }

    fn decode_null() -> Result<Self, CoderError> {
        Ok(None)
    }

    fn encode_field(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        match self {
            Some(value) => value.encode_field(output),
            None => Err(CoderError::Schema(SchemaError::UnexpectedNull {
                expected: T::beam_field_type().to_string(),
            })),
        }
    }

    fn decode_field(input: &mut &[u8]) -> Result<Self, CoderError> {
        T::decode_field(input).map(Some)
    }

    fn decode_field_with_type(
        field_type: &FieldType,
        input: &mut &[u8],
    ) -> Result<Self, CoderError> {
        T::decode_field_with_type(field_type, input).map(Some)
    }

    fn matches_type_info(type_info: &TypeInfo) -> bool {
        T::matches_type_info(type_info)
    }
}

fn encode_container_item<T: BeamField>(item: &T, output: &mut Vec<u8>) -> Result<(), CoderError> {
    if T::NULLABLE {
        if item.is_null() {
            output.push(0);
            Ok(())
        } else {
            output.push(1);
            item.encode_field(output)
        }
    } else {
        item.encode_field(output)
    }
}

fn decode_container_item<T: BeamField>(input: &mut &[u8]) -> Result<T, CoderError> {
    if !T::NULLABLE || read_presence(input)? {
        T::decode_field(input)
    } else {
        T::decode_null()
    }
}

impl<T: BeamField> NotNullable for Vec<T> {}

impl<T: BeamField> BeamField for Vec<T> {
    fn beam_field_type() -> FieldType {
        FieldType::array(T::beam_field_type())
    }

    fn to_field_value(&self) -> Result<Option<FieldValue>, SchemaError> {
        let mut items = Vec::with_capacity(self.len());
        for item in self {
            items.push(item.to_field_value()?);
        }
        Ok(Some(FieldValue::Array(items)))
    }

    fn from_field_value(value: Option<&FieldValue>) -> Result<Self, SchemaError> {
        from_field_value_arms!(value, Array, "ARRAY", |items: &Vec<Option<FieldValue>>| {
            let mut out = Self::with_capacity(items.len());
            for item in items {
                out.push(T::from_field_value(item.as_ref())?);
            }
            Ok(out)
        })
    }

    fn encode_field(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        write_count(self.len(), output)?;
        self.iter()
            .try_for_each(|item| encode_container_item(item, output))
    }

    fn decode_field(input: &mut &[u8]) -> Result<Self, CoderError> {
        decode_strict_inline_iterable(input, decode_container_item::<T>)
    }

    fn matches_type_info(type_info: &TypeInfo) -> bool {
        matches!(
            type_info,
            TypeInfo::Array(elem) | TypeInfo::Iterable(elem) if T::matches_field_type(elem)
        )
    }
}

/// Implements [`BeamField`] for `HashMap` and `BTreeMap`, which differ in key bounds and capacity
/// reservation.
macro_rules! beam_field_map {
    ($map:ident, $init:expr, $($key_bound:tt)+) => {
        impl<K: BeamField + $($key_bound)+, V: BeamField> NotNullable for $map<K, V> {}

        impl<K: BeamField + NotNullable + $($key_bound)+, V: BeamField> BeamField for $map<K, V> {
            fn beam_field_type() -> FieldType {
                FieldType::map(K::beam_field_type(), V::beam_field_type())
            }

            fn to_field_value(&self) -> Result<Option<FieldValue>, SchemaError> {
                let mut entries = Vec::with_capacity(self.len());
                for (key, value) in self {
                    let key = key.to_field_value()?.ok_or(SchemaError::NullMapKey)?;
                    entries.push((key, value.to_field_value()?));
                }
                Ok(Some(FieldValue::Map(entries)))
            }

            fn from_field_value(value: Option<&FieldValue>) -> Result<Self, SchemaError> {
                from_field_value_arms!(value, Map, "MAP", |entries: &Vec<MapEntry>| {
                    let mut out = ($init)(entries.len());
                    for (k, v) in entries {
                        out.insert(
                            K::from_field_value(Some(k))?,
                            V::from_field_value(v.as_ref())?,
                        );
                    }
                    Ok(out)
                })
            }

            fn encode_field(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
                write_count(self.len(), output)?;
                self.iter().try_for_each(|(key, value)| {
                    if key.is_null() {
                        return Err(CoderError::Schema(SchemaError::NullMapKey));
                    }
                    key.encode_field(output)?;
                    encode_container_item(value, output)
                })
            }

            fn decode_field(input: &mut &[u8]) -> Result<Self, CoderError> {
                let count = read_count(input)?;
                let mut map = ($init)(cautious_reserve_count::<(K, V)>(count, input.len() / 2));
                for _ in 0..count {
                    let key = K::decode_field(input)?;
                    let value = decode_container_item::<V>(input)?;
                    map.insert(key, value);
                }
                Ok(map)
            }

            fn matches_type_info(type_info: &TypeInfo) -> bool {
                matches!(
                    type_info,
                    TypeInfo::Map(k, v) if K::matches_field_type(k) && V::matches_field_type(v)
                )
            }
        }
    };
}

beam_field_map!(HashMap, HashMap::with_capacity, Eq + Hash);
beam_field_map!(BTreeMap, |_| BTreeMap::new(), Ord);
