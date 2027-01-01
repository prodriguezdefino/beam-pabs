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

//! Readers of the values of Arrow arrays as the types of a Beam schema.
//!
//! A [`Reader`] holds one Arrow array and the Beam type of its values. It accepts the Arrow
//! types that convert with no loss: any integer width (range checked), `Float32` for
//! `DOUBLE`, large and view strings, binaries and lists, dictionary columns, any timestamp
//! unit and `Date64`. Columns and struct children match **by name**. The conversion to Beam
//! rows and the conversion to row coder bytes read the same readers, so the two give the same
//! values.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, BooleanArray, Float32Array, RecordBatch, StructArray};
use arrow_schema::DataType;
use beam::schema::{
    AtomicType, FieldType, Schema, TypeInfo, URN_DATE, URN_DECIMAL, URN_MICROS_INSTANT,
    URN_MILLIS_INSTANT,
};

use super::adapters::{
    Binaries, Dates, Decimals, Doubles, Integers, Ranges, Texts, Timestamps, arrow_mismatch,
};
use super::columns::ROOT_ROW;
use super::{checked_order, out_of_range};
use crate::error::{ArrowBridgeError, Result};
use crate::schema::{URN_DATETIME, URN_TIMESTAMP, logical_precision};

/// The readers of the fields of one schema, over the columns of a batch or a struct array.
pub(super) struct RowReaders<'a> {
    pub(super) schema: Arc<Schema>,
    pub(super) fields: Vec<Reader<'a>>,
    /// The field index at each position of the row coder encoding, if the two are not the
    /// same.
    pub(super) order: Option<Vec<usize>>,
    /// True when at least one column in this batch may contain a null value.
    pub(super) has_nulls: bool,
}

impl<'a> RowReaders<'a> {
    /// The readers of the columns of `batch`, by the names of the fields of `schema`.
    pub(super) fn for_batch(batch: &'a RecordBatch, schema: &Arc<Schema>) -> Result<Self> {
        Self::new(None, schema, |name| {
            batch.column_by_name(name).map(AsRef::as_ref)
        })
    }

    fn for_struct(name: &str, schema: &Arc<Schema>, array: &'a StructArray) -> Result<Self> {
        Self::new(Some(name), schema, |child| {
            array.column_by_name(child).map(AsRef::as_ref)
        })
    }

    fn new(
        parent: Option<&str>,
        schema: &Arc<Schema>,
        column: impl Fn(&str) -> Option<&'a dyn Array>,
    ) -> Result<Self> {
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                let name = parent.map_or_else(
                    || field.name.clone(),
                    |parent| format!("{parent}.{}", field.name),
                );
                match column(&field.name) {
                    Some(array) => Reader::new(name, &field.field_type, array),
                    None if field.field_type.nullable => Ok(Reader::missing(name)),
                    None => Err(ArrowBridgeError::MissingField(name)),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let has_nulls = fields.iter().any(|field| field.has_nulls);
        let row_name = parent.unwrap_or(ROOT_ROW);
        Ok(Self {
            schema: Arc::clone(schema),
            fields,
            order: checked_order(row_name, schema)?,
            has_nulls,
        })
    }
}

/// How the row coder writes a value of a reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Wire {
    /// As the Beam type of the reader.
    Plain,
    /// `millis_instant`: a shifted fixed-width big-endian `INT64`.
    FixedInt64,
    /// `decimal`: the payload, with no length prefix.
    Payload,
}

/// One Arrow array and the Beam type of its values.
pub(super) struct Reader<'a> {
    pub(super) name: String,
    pub(super) nullable: bool,
    pub(super) wire: Wire,
    pub(super) kind: ReadKind<'a>,
    pub(super) has_nulls: bool,
    array: Option<&'a dyn Array>,
}

/// Integer width of the subsecond field in a two-field timestamp representation row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SubsecondWidth {
    Int32,
    Int64,
}

/// Allowed type of the second field in a two-field logical-type representation row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SecondFieldKind {
    Int64Only,
    Int32OrInt64,
}

pub(super) enum ReadKind<'a> {
    /// A nullable field with no column: every value is null.
    Missing,
    Dictionary {
        keys: Vec<usize>,
        values: Box<Reader<'a>>,
    },
    Byte(Integers<'a>),
    Int16(Integers<'a>),
    Int32(Integers<'a>),
    Int64(Integers<'a>),
    Float(&'a Float32Array),
    Double(Doubles<'a>),
    Boolean(&'a BooleanArray),
    String(Texts<'a>),
    Bytes(Binaries<'a>),
    /// A timestamp as a `micros_instant` row of seconds and micros. `order` is the encoding
    /// order of that row.
    MicrosInstant {
        values: Timestamps<'a>,
        representation: Arc<Schema>,
        order: Option<Vec<usize>>,
        subsecond_width: SubsecondWidth,
    },
    MillisInstant(Timestamps<'a>),
    /// A nanosecond UTC timestamp (`timestamp` precision 9) as seconds and subseconds.
    NanosTimestamp {
        values: Timestamps<'a>,
        representation: Arc<Schema>,
        order: Option<Vec<usize>>,
        subsecond_width: SubsecondWidth,
    },
    /// A timezone-naive timestamp (`datetime`) as days since the epoch and nanoseconds since
    /// midnight.
    DateTime {
        values: Timestamps<'a>,
        representation: Arc<Schema>,
        order: Option<Vec<usize>>,
    },
    Date(Dates<'a>),
    Decimal(Decimals<'a>),
    List {
        ranges: Ranges<'a>,
        items: Box<Reader<'a>>,
    },
    Map {
        offsets: &'a [i32],
        keys: Box<Reader<'a>>,
        values: Box<Reader<'a>>,
    },
    Struct(RowReaders<'a>),
}

impl<'a> Reader<'a> {
    fn missing(name: String) -> Self {
        Self {
            name,
            nullable: true,
            wire: Wire::Plain,
            kind: ReadKind::Missing,
            has_nulls: true,
            array: None,
        }
    }

    /// A reader of `array` as values of `field_type`. Fails if the Arrow type does not
    /// convert.
    pub(super) fn new(name: String, field_type: &FieldType, array: &'a dyn Array) -> Result<Self> {
        let (kind, wire, has_nulls) = match array.as_any_dictionary_opt() {
            Some(dictionary) => {
                let values = Reader::new(name.clone(), field_type, dictionary.values().as_ref())?;
                let wire = values.wire;
                let has_nulls = array.null_count() > 0 || values.has_nulls;
                let kind = ReadKind::Dictionary {
                    keys: dictionary.normalized_keys(),
                    values: Box::new(values),
                };
                (kind, wire, has_nulls)
            }
            None => {
                let (kind, wire) = read_kind(&name, &field_type.type_info, array)?;
                (kind, wire, array.null_count() > 0)
            }
        };
        Ok(Self {
            name,
            nullable: field_type.nullable,
            wire,
            kind,
            has_nulls,
            array: Some(array),
        })
    }

    /// Whether the value at `index` is null.
    pub(super) fn is_null(&self, index: usize) -> Result<bool> {
        if !self.has_nulls {
            return Ok(false);
        }
        match (&self.kind, self.array) {
            (ReadKind::Missing, _) | (_, None) => Ok(true),
            (_, Some(array)) if array.is_null(index) => Ok(true),
            (ReadKind::Dictionary { keys, values }, _) => {
                values.is_null(dictionary_key(keys, index, &self.name)?)
            }
            _ => Ok(false),
        }
    }
}

/// The key of a dictionary value at `index`.
pub(super) fn dictionary_key(keys: &[usize], index: usize, name: &str) -> Result<usize> {
    keys.get(index)
        .copied()
        .ok_or_else(|| out_of_range(name, &index, "dictionary index"))
}

fn read_kind<'a>(
    name: &str,
    type_info: &TypeInfo,
    array: &'a dyn Array,
) -> Result<(ReadKind<'a>, Wire)> {
    let mismatch = |expected: &str| arrow_mismatch(name, expected, array.data_type());
    let kind = match type_info {
        TypeInfo::Atomic(atomic) => match atomic {
            AtomicType::Byte => {
                ReadKind::Byte(Integers::new(array).ok_or_else(|| mismatch("BYTE"))?)
            }
            AtomicType::Int16 => {
                ReadKind::Int16(Integers::new(array).ok_or_else(|| mismatch("INT16"))?)
            }
            AtomicType::Int32 => {
                ReadKind::Int32(Integers::new(array).ok_or_else(|| mismatch("INT32"))?)
            }
            AtomicType::Int64 => {
                ReadKind::Int64(Integers::new(array).ok_or_else(|| mismatch("INT64"))?)
            }
            AtomicType::Float => {
                ReadKind::Float(array.as_primitive_opt().ok_or_else(|| mismatch("FLOAT"))?)
            }
            AtomicType::Double => {
                ReadKind::Double(Doubles::new(array).ok_or_else(|| mismatch("DOUBLE"))?)
            }
            AtomicType::Boolean => {
                ReadKind::Boolean(array.as_boolean_opt().ok_or_else(|| mismatch("BOOLEAN"))?)
            }
            AtomicType::String => {
                ReadKind::String(Texts::new(array).ok_or_else(|| mismatch("STRING"))?)
            }
            AtomicType::Bytes => {
                ReadKind::Bytes(Binaries::new(array).ok_or_else(|| mismatch("BYTES"))?)
            }
        },
        TypeInfo::Array(item) | TypeInfo::Iterable(item) => {
            let (ranges, values) = Ranges::new(array).ok_or_else(|| mismatch("ARRAY"))?;
            ReadKind::List {
                ranges,
                items: Box::new(Reader::new(format!("{name}[]"), item, values)?),
            }
        }
        TypeInfo::Map(key, value) => {
            let map = array.as_map_opt().ok_or_else(|| mismatch("MAP"))?;
            ReadKind::Map {
                offsets: map.value_offsets(),
                keys: Box::new(Reader::new(
                    format!("{name}.key"),
                    key,
                    map.keys().as_ref(),
                )?),
                values: Box::new(Reader::new(
                    format!("{name}.value"),
                    value,
                    map.values().as_ref(),
                )?),
            }
        }
        TypeInfo::Row(schema) => {
            let structs = array.as_struct_opt().ok_or_else(|| mismatch("ROW"))?;
            ReadKind::Struct(RowReaders::for_struct(name, schema, structs)?)
        }
        TypeInfo::Logical {
            urn,
            representation,
            argument,
            ..
        } => {
            let timestamp = matches!(array.data_type(), DataType::Timestamp(..));
            let decimal = matches!(
                array.data_type(),
                DataType::Decimal128(..) | DataType::Decimal256(..)
            );
            match urn.as_str() {
                URN_MICROS_INSTANT if timestamp => {
                    let (rep_schema, subsecond_width) = pair_representation(
                        name,
                        "micros_instant",
                        representation,
                        SecondFieldKind::Int32OrInt64,
                    )?;
                    ReadKind::MicrosInstant {
                        values: Timestamps::new_instant(name, array)?,
                        order: checked_order(name, rep_schema)?,
                        representation: Arc::clone(rep_schema),
                        subsecond_width,
                    }
                }
                URN_MILLIS_INSTANT if timestamp => {
                    atomic_representation(
                        name,
                        "millis_instant",
                        representation,
                        AtomicType::Int64,
                    )?;
                    ReadKind::MillisInstant(Timestamps::new_instant(name, array)?)
                }
                URN_TIMESTAMP if timestamp && logical_precision(argument.as_deref()) == Some(9) => {
                    let (rep_schema, subsecond_width) = pair_representation(
                        name,
                        "timestamp",
                        representation,
                        SecondFieldKind::Int32OrInt64,
                    )?;
                    ReadKind::NanosTimestamp {
                        values: Timestamps::new_instant(name, array)?,
                        order: checked_order(name, rep_schema)?,
                        representation: Arc::clone(rep_schema),
                        subsecond_width,
                    }
                }
                URN_DATETIME if timestamp => {
                    let (rep_schema, _) = pair_representation(
                        name,
                        "datetime",
                        representation,
                        SecondFieldKind::Int64Only,
                    )?;
                    ReadKind::DateTime {
                        values: Timestamps::new_datetime(name, array)?,
                        order: checked_order(name, rep_schema)?,
                        representation: Arc::clone(rep_schema),
                    }
                }
                URN_DATE => {
                    atomic_representation(name, "date", representation, AtomicType::Int64)?;
                    ReadKind::Date(Dates::new(array).ok_or_else(|| mismatch("DATE"))?)
                }
                URN_DECIMAL if decimal => {
                    atomic_representation(name, "decimal", representation, AtomicType::Bytes)?;
                    ReadKind::Decimal(Decimals::new(name, array)?)
                }
                _ => {
                    let (kind, _) = read_kind(name, &representation.type_info, array)?;
                    let wire = match urn.as_str() {
                        URN_MILLIS_INSTANT => Wire::FixedInt64,
                        URN_DECIMAL => Wire::Payload,
                        _ => Wire::Plain,
                    };
                    return Ok((kind, wire));
                }
            }
        }
    };
    let wire = match &kind {
        ReadKind::MillisInstant(_) => Wire::FixedInt64,
        ReadKind::Decimal(_) => Wire::Payload,
        _ => Wire::Plain,
    };
    Ok((kind, wire))
}

fn atomic_representation(
    name: &str,
    label: &str,
    representation: &FieldType,
    expected: AtomicType,
) -> Result<()> {
    if representation.type_info == TypeInfo::Atomic(expected) {
        Ok(())
    } else {
        Err(ArrowBridgeError::UnsupportedType {
            field: name.to_string(),
            detail: format!("{label} representation must be {expected}"),
        })
    }
}

fn pair_representation<'a>(
    name: &str,
    label: &str,
    representation: &'a FieldType,
    second_kind: SecondFieldKind,
) -> Result<(&'a Arc<Schema>, SubsecondWidth)> {
    let TypeInfo::Row(schema) = &representation.type_info else {
        return Err(ArrowBridgeError::UnsupportedType {
            field: name.to_string(),
            detail: format!("{label} must be represented as a ROW"),
        });
    };
    let [first, second] = schema.fields() else {
        return Err(ArrowBridgeError::UnsupportedType {
            field: name.to_string(),
            detail: format!("{label} representation must have 2 fields"),
        });
    };
    if !matches!(
        first.field_type.type_info,
        TypeInfo::Atomic(AtomicType::Int64)
    ) {
        return Err(ArrowBridgeError::UnsupportedType {
            field: name.to_string(),
            detail: format!("{label} representation fields have unsupported types"),
        });
    }
    let width = match (&second.field_type.type_info, second_kind) {
        (TypeInfo::Atomic(AtomicType::Int64), _) => SubsecondWidth::Int64,
        (TypeInfo::Atomic(AtomicType::Int32), SecondFieldKind::Int32OrInt64) => {
            SubsecondWidth::Int32
        }
        _ => {
            return Err(ArrowBridgeError::UnsupportedType {
                field: name.to_string(),
                detail: format!("{label} representation fields have unsupported types"),
            });
        }
    };
    Ok((schema, width))
}
