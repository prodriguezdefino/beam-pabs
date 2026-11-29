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

//! Destination names from the fields of a row and the window of an element.
//!
//! [`RowTemplate`] reads `{field}`, `{nested.field}`, `{$WINDOW}`, `{$PANE_INDEX}`, `{$YYYY}`,
//! `{$MM}` and `{$DD}`. `{{` and `}}` give a literal brace. A null field gives an empty
//! string, and month and day have no zero padding.

use std::cell::RefCell;
use std::fmt::Write as _;
use std::io::Write as _;
use std::ops::Range;
use std::sync::Arc;

use chrono::{DateTime, Datelike};

use crate::Instant;
use crate::coders::row::walk::{RowOps, RowVisitor, RowWalk, WireValue};
use crate::coders::standard::VarIntCoder;
use crate::coders::{CoderError, WindowedHeader};
use crate::schema::{
    FieldType, FieldValue, Row, RowElement, Schema, TypeInfo, URN_DECIMAL, URN_MILLIS_INSTANT,
};
use crate::windowing::BoundedWindow;

const TOKEN_WINDOW: &str = "$WINDOW";
const TOKEN_PANE_INDEX: &str = "$PANE_INDEX";
const TOKEN_YYYY: &str = "$YYYY";
const TOKEN_MM: &str = "$MM";
const TOKEN_DD: &str = "$DD";

thread_local! {
    /// The field values of the current element and their ranges, kept between calls so that
    /// a render does not allocate.
    static SCRATCH: RefCell<(String, Vec<Option<Range<usize>>>)> =
        const { RefCell::new((String::new(), Vec::new())) };
}

#[derive(Clone, Debug)]
enum Part {
    Literal(String),
    Window,
    PaneIndex,
    Year,
    Month,
    Day,
    Field(usize),
}

#[derive(Clone, Copy, Debug)]
enum LeafKind {
    Scalar,
    MillisInstant,
    Decimal,
}

#[derive(Clone, Debug)]
struct FieldPath {
    indices: Vec<usize>,
    kind: LeafKind,
    raw: String,
}

#[derive(Clone, Copy, Debug)]
enum WalkSlot {
    Ignore,
    Capture { slot: usize, kind: LeafKind },
}

struct OpsTree {
    op: WalkSlot,
    children: Vec<OpsTree>,
}

impl RowOps for OpsTree {
    type Op = WalkSlot;

    fn op(&self) -> Self::Op {
        self.op
    }

    fn child(&self, index: usize) -> Option<&Self> {
        self.children.get(index)
    }
}

/// Writes each captured value into one string and keeps its range.
struct SlotVisitor<'a> {
    values: &'a mut String,
    slots: &'a mut [Option<Range<usize>>],
}

impl RowVisitor for SlotVisitor<'_> {
    type Op = WalkSlot;
    type Mark = ();
    type Error = CoderError;

    fn null(&mut self, op: &Self::Op) -> Result<(), Self::Error> {
        if let WalkSlot::Capture { slot, .. } = *op {
            self.slots[slot] = None;
        }
        Ok(())
    }

    fn present(&mut self, _op: &Self::Op) {}

    fn value(&mut self, op: &Self::Op, value: WireValue<'_>) -> Result<(), Self::Error> {
        if let WalkSlot::Capture { slot, kind } = *op {
            let start = self.values.len();
            write_wire_value(self.values, value, kind)?;
            self.slots[slot] = Some(start..self.values.len());
        }
        Ok(())
    }

    fn begin_container(
        &mut self,
        _op: &Self::Op,
        _count: Option<usize>,
    ) -> Result<Self::Mark, Self::Error> {
        Ok(())
    }

    fn end_container(
        &mut self,
        _op: &Self::Op,
        _mark: Self::Mark,
        _count: usize,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// A destination template, compiled against a row [`Schema`].
#[derive(Clone)]
pub struct RowTemplate {
    raw: String,
    parts: Vec<Part>,
    paths: Vec<FieldPath>,
    walk: Option<Arc<RowWalk<WalkSlot>>>,
    path_values: bool,
}

impl std::fmt::Debug for RowTemplate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowTemplate")
            .field("template", &self.raw)
            .finish()
    }
}

impl RowTemplate {
    /// Whether `template` has a `{` that is not part of a `{{` escape, so it is a template
    /// and not a fixed name.
    pub fn has_placeholders(template: &str) -> bool {
        template.replace("{{", "").contains('{')
    }

    /// Compiles `template` against `schema` and checks each `{field}` path.
    pub fn new(template: impl Into<String>, schema: &Schema) -> crate::Result<Self> {
        let raw = template.into();
        let mut parts = Vec::new();
        let mut paths: Vec<FieldPath> = Vec::new();
        let mut literal = String::new();
        let mut rest = raw.as_str();
        while let Some(pos) = rest.find(['{', '}']) {
            literal.push_str(&rest[..pos]);
            let tail = &rest[pos..];
            if let Some(after) = tail.strip_prefix("{{").or_else(|| tail.strip_prefix("}}")) {
                literal.push_str(&tail[..1]);
                rest = after;
                continue;
            }
            let Some(close) = tail.strip_prefix('{').and_then(|inner| inner.find('}')) else {
                return Err(crate::Error::msg(format!(
                    "Destination template '{raw}' has an unmatched brace: write '{{{{' or \
                     '}}}}' for a literal brace"
                )));
            };
            let token = &tail[1..=close];
            if token.is_empty() || token.contains('{') {
                return Err(crate::Error::msg(format!(
                    "Destination template '{raw}' has an empty or nested placeholder"
                )));
            }
            if !literal.is_empty() {
                parts.push(Part::Literal(std::mem::take(&mut literal)));
            }
            parts.push(match token {
                TOKEN_WINDOW => Part::Window,
                TOKEN_PANE_INDEX => Part::PaneIndex,
                TOKEN_YYYY => Part::Year,
                TOKEN_MM => Part::Month,
                TOKEN_DD => Part::Day,
                field_path => Part::Field(match paths.iter().position(|p| p.raw == field_path) {
                    Some(slot) => slot,
                    None => {
                        paths.push(resolve_field_path(schema, field_path)?);
                        paths.len() - 1
                    }
                }),
            });
            rest = &tail[close + 2..];
        }
        literal.push_str(rest);
        if !literal.is_empty() {
            parts.push(Part::Literal(literal));
        }
        let walk = if paths.is_empty() {
            None
        } else {
            let ops = build_ops_row(schema, &paths, &[]);
            Some(Arc::new(RowWalk::compile(schema, &ops)?))
        };
        Ok(Self {
            raw,
            parts,
            paths,
            walk,
            path_values: false,
        })
    }

    /// Checks that each field value is a valid part of a file path: no control character,
    /// and no empty, `.` or `..` segment between `/` separators.
    pub fn with_path_values(mut self) -> Self {
        self.path_values = true;
        self
    }

    /// The template text.
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// The value of the template for `element` under `header`.
    pub fn interpolate_element(
        &self,
        element: &RowElement,
        header: &WindowedHeader,
    ) -> crate::Result<String> {
        let mut out = Vec::new();
        self.write_element(element, header, &mut out)?;
        Ok(String::from_utf8(out)?)
    }

    /// Writes the value of the template for `element` into `out`. An encoded row stays
    /// encoded: the template reads its fields from the bytes.
    pub fn write_element(
        &self,
        element: &RowElement,
        header: &WindowedHeader,
        out: &mut Vec<u8>,
    ) -> crate::Result {
        match element {
            RowElement::Encoded(bytes) => self.write_bytes(bytes, header, out),
            RowElement::Row(row) => self.write_row(row, header, out),
        }
    }

    /// Writes the value of the template for the encoded row `bytes` into `out`.
    pub fn write_bytes(
        &self,
        bytes: &[u8],
        header: &WindowedHeader,
        out: &mut Vec<u8>,
    ) -> crate::Result {
        self.with_slots(out, header, |values, slots| {
            if let Some(walk) = &self.walk {
                let mut reader = bytes;
                walk.walk(&mut reader, &mut SlotVisitor { values, slots })?;
            }
            Ok(())
        })
    }

    /// Writes the value of the template for `row` into `out`.
    pub fn write_row(
        &self,
        row: &Row,
        header: &WindowedHeader,
        out: &mut Vec<u8>,
    ) -> crate::Result {
        self.with_slots(out, header, |values, slots| {
            self.paths
                .iter()
                .zip(slots.iter_mut())
                .try_for_each(|(path, slot)| {
                    let start = values.len();
                    *slot = match row_field(row, &path.indices)? {
                        Some(value) => {
                            write_field_value(values, value, path.kind)?;
                            Some(start..values.len())
                        }
                        None => None,
                    };
                    Ok(())
                })
        })
    }

    /// Fills the scratch values with `capture`, then renders the parts into `out`.
    fn with_slots(
        &self,
        out: &mut Vec<u8>,
        header: &WindowedHeader,
        capture: impl FnOnce(&mut String, &mut [Option<Range<usize>>]) -> crate::Result,
    ) -> crate::Result {
        SCRATCH.with(|cell| {
            let mut fresh = (String::new(), Vec::new());
            let mut borrowed = cell.try_borrow_mut();
            // A nested call (a template inside a template function) gets its own scratch.
            let (values, slots) = match &mut borrowed {
                Ok(scratch) => &mut **scratch,
                Err(_) => &mut fresh,
            };
            values.clear();
            slots.clear();
            slots.resize(self.paths.len(), None);
            capture(values, slots)?;
            self.render(values, slots, header, out)
        })
    }

    fn render(
        &self,
        values: &str,
        slots: &[Option<Range<usize>>],
        header: &WindowedHeader,
        out: &mut Vec<u8>,
    ) -> crate::Result {
        let timestamp = || {
            let millis = header.timestamp_millis();
            DateTime::from_timestamp_millis(millis).ok_or_else(|| {
                crate::Error::msg(format!("Element timestamp {millis} ms is out of UTC range"))
            })
        };
        for part in &self.parts {
            match part {
                Part::Literal(literal) => out.extend_from_slice(literal.as_bytes()),
                Part::Window => match header.single_window()? {
                    BoundedWindow::Global(_) => out.extend_from_slice(b"GlobalWindow"),
                    BoundedWindow::Interval(window) => write!(out, "{window}")?,
                },
                Part::PaneIndex => write!(out, "{}", header.pane().index().unwrap_or(0))?,
                Part::Year => write!(out, "{}", timestamp()?.year())?,
                Part::Month => write!(out, "{}", timestamp()?.month())?,
                Part::Day => write!(out, "{}", timestamp()?.day())?,
                Part::Field(slot) => {
                    let value = slots[*slot].clone().map_or("", |range| &values[range]);
                    if self.path_values {
                        self.check_path_value(*slot, value)?;
                    }
                    out.extend_from_slice(value.as_bytes());
                }
            }
        }
        Ok(())
    }

    fn check_path_value(&self, slot: usize, value: &str) -> crate::Result {
        let bad_segment = value
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."));
        if bad_segment || value.chars().any(char::is_control) {
            return Err(crate::Error::msg(format!(
                "Destination template '{}' gives the value '{}' for field '{}': a path part \
                 must not be empty, '.' or '..', or have a control character",
                self.raw,
                value.escape_debug(),
                self.paths[slot].raw
            )));
        }
        Ok(())
    }
}

fn resolve_field_path(schema: &Schema, raw_path: &str) -> crate::Result<FieldPath> {
    let segments: Vec<&str> = raw_path.split('.').collect();
    if segments.iter().any(|s| s.is_empty()) {
        return Err(crate::Error::msg(format!(
            "Invalid field path '{raw_path}' in destination template"
        )));
    }
    let mut current: &Schema = schema;
    let mut indices = Vec::with_capacity(segments.len());
    for (pos, &segment) in segments.iter().enumerate() {
        let Some(idx) = current.field_index(segment) else {
            return Err(crate::Error::msg(format!(
                "Invalid row schema does not contain field '{segment}'"
            )));
        };
        indices.push(idx);
        let field_type = &current.fields[idx].field_type;
        let is_last = pos + 1 == segments.len();
        if is_last {
            let kind = classify_leaf_type(field_type, raw_path)?;
            return Ok(FieldPath {
                indices,
                kind,
                raw: raw_path.to_string(),
            });
        }
        match &field_type.type_info {
            TypeInfo::Row(inner) => current = inner.as_ref(),
            TypeInfo::Atomic(_)
            | TypeInfo::Array(_)
            | TypeInfo::Iterable(_)
            | TypeInfo::Map(_, _)
            | TypeInfo::Logical { .. } => {
                return Err(crate::Error::msg(format!(
                    "Field '{segment}' in destination template path '{raw_path}' is not a Row"
                )));
            }
        }
    }
    Err(crate::Error::msg(format!(
        "Empty field path '{raw_path}' in destination template"
    )))
}

fn classify_leaf_type(field_type: &FieldType, raw_path: &str) -> crate::Result<LeafKind> {
    match &field_type.type_info {
        TypeInfo::Atomic(_) => Ok(LeafKind::Scalar),
        TypeInfo::Logical {
            urn,
            representation,
            ..
        } => {
            if urn == URN_MILLIS_INSTANT {
                Ok(LeafKind::MillisInstant)
            } else if urn == URN_DECIMAL {
                Ok(LeafKind::Decimal)
            } else {
                classify_leaf_type(representation, raw_path)
            }
        }
        TypeInfo::Array(_) | TypeInfo::Iterable(_) | TypeInfo::Map(_, _) | TypeInfo::Row(_) => {
            Err(crate::Error::msg(format!(
                "Field '{raw_path}' in destination template must be a scalar or logical scalar"
            )))
        }
    }
}

fn build_ops_row(schema: &Schema, paths: &[FieldPath], prefix: &[usize]) -> OpsTree {
    let mut children = Vec::with_capacity(schema.num_fields());
    for idx in 0..schema.num_fields() {
        let mut next_prefix = Vec::with_capacity(prefix.len() + 1);
        next_prefix.extend_from_slice(prefix);
        next_prefix.push(idx);
        children.push(build_ops_field(
            &schema.fields[idx].field_type,
            paths,
            &next_prefix,
        ));
    }
    OpsTree {
        op: WalkSlot::Ignore,
        children,
    }
}

fn build_ops_field(field_type: &FieldType, paths: &[FieldPath], prefix: &[usize]) -> OpsTree {
    let op = paths
        .iter()
        .enumerate()
        .find(|(_, p)| p.indices.as_slice() == prefix)
        .map_or(WalkSlot::Ignore, |(slot, p)| WalkSlot::Capture {
            slot,
            kind: p.kind,
        });
    let children = build_ops_children(&field_type.type_info, paths, prefix);
    OpsTree { op, children }
}

fn build_ops_children(type_info: &TypeInfo, paths: &[FieldPath], prefix: &[usize]) -> Vec<OpsTree> {
    match type_info {
        TypeInfo::Atomic(_) => Vec::new(),
        TypeInfo::Array(elem) | TypeInfo::Iterable(elem) => vec![ignore_tree(elem)],
        TypeInfo::Map(key, val) => vec![ignore_tree(key), ignore_tree(val)],
        TypeInfo::Row(inner) => {
            let any_descendant = paths.iter().any(|p| p.indices.starts_with(prefix));
            if any_descendant {
                build_ops_row(inner, paths, prefix).children
            } else {
                inner
                    .fields
                    .iter()
                    .map(|f| ignore_tree(&f.field_type))
                    .collect()
            }
        }
        TypeInfo::Logical { representation, .. } => {
            build_ops_children(&representation.type_info, paths, prefix)
        }
    }
}

fn ignore_tree(field_type: &FieldType) -> OpsTree {
    let children = match &field_type.type_info {
        TypeInfo::Atomic(_) => Vec::new(),
        TypeInfo::Array(elem) | TypeInfo::Iterable(elem) => vec![ignore_tree(elem)],
        TypeInfo::Map(key, val) => vec![ignore_tree(key), ignore_tree(val)],
        TypeInfo::Row(inner) => inner
            .fields
            .iter()
            .map(|f| ignore_tree(&f.field_type))
            .collect(),
        TypeInfo::Logical { representation, .. } => ignore_tree(representation).children,
    };
    OpsTree {
        op: WalkSlot::Ignore,
        children,
    }
}

/// The value at `indices` of `row`, or `None` when a field on the path is null.
fn row_field<'r>(row: &'r Row, indices: &[usize]) -> crate::Result<Option<&'r FieldValue>> {
    let Some((&last, parents)) = indices.split_last() else {
        return Ok(None);
    };
    let mut current = row;
    for &idx in parents {
        match current.values().get(idx) {
            Some(Some(FieldValue::Row(inner))) => current = inner,
            Some(None) => return Ok(None),
            Some(Some(_)) | None => {
                return Err(crate::Error::msg(
                    "A template field path does not match the row",
                ));
            }
        }
    }
    Ok(current.values().get(last).and_then(Option::as_ref))
}

fn write_field_value(out: &mut String, value: &FieldValue, kind: LeafKind) -> crate::Result {
    let written = match (value, kind) {
        (FieldValue::Int64(ms), LeafKind::MillisInstant) => {
            write!(out, "{}", Instant::from_millis(*ms))
        }
        (FieldValue::Int64(v), LeafKind::Scalar | LeafKind::Decimal) => write!(out, "{v}"),
        (
            FieldValue::Boolean(v),
            LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal,
        ) => write!(out, "{v}"),
        (FieldValue::Byte(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (FieldValue::Int16(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (FieldValue::Int32(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (FieldValue::Float(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (FieldValue::Double(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (FieldValue::String(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            out.push_str(v);
            Ok(())
        }
        (FieldValue::Bytes(bytes), LeafKind::Decimal) => {
            let (scale, unscaled) = decode_self_delimiting_decimal(bytes)?;
            return Ok(write_decimal(out, scale, unscaled)?);
        }
        (FieldValue::Bytes(bytes), LeafKind::Scalar | LeafKind::MillisInstant) => {
            out.push_str(&String::from_utf8_lossy(bytes));
            Ok(())
        }
        (
            FieldValue::Array(_) | FieldValue::Map(_) | FieldValue::Row(_),
            LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal,
        ) => {
            return Err(crate::Error::msg("A template field must be a scalar"));
        }
    };
    Ok(written?)
}

fn decode_self_delimiting_decimal(bytes: &[u8]) -> Result<(i64, &[u8]), CoderError> {
    let mut cursor = bytes;
    let scale = VarIntCoder::decode_varint(&mut cursor)?;
    let len = VarIntCoder::decode_varint(&mut cursor)?;
    let len = usize::try_from(len)
        .map_err(|_| CoderError::Format("Negative decimal byte length".into()))?;
    if cursor.len() != len || len == 0 || len > 16 {
        return Err(CoderError::Format("Not a self-delimiting decimal".into()));
    }
    Ok((scale, cursor))
}

fn write_wire_value(
    out: &mut String,
    value: WireValue<'_>,
    kind: LeafKind,
) -> Result<(), CoderError> {
    let written = match (value, kind) {
        (WireValue::Int64(ms), LeafKind::MillisInstant) => {
            write!(out, "{}", Instant::from_millis(ms))
        }
        (WireValue::Boolean(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (WireValue::Byte(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (WireValue::Int16(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (WireValue::Int32(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (WireValue::Int64(v), LeafKind::Scalar | LeafKind::Decimal) => write!(out, "{v}"),
        (WireValue::Float(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (WireValue::Double(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            write!(out, "{v}")
        }
        (WireValue::String(v), LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal) => {
            out.push_str(v);
            Ok(())
        }
        (
            WireValue::Bytes(bytes),
            LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal,
        ) => {
            out.push_str(&String::from_utf8_lossy(bytes));
            Ok(())
        }
        (
            WireValue::Decimal { scale, unscaled },
            LeafKind::Scalar | LeafKind::MillisInstant | LeafKind::Decimal,
        ) => return write_decimal(out, scale, unscaled),
    };
    written.map_err(|err| CoderError::Format(err.to_string()))
}

fn write_decimal(out: &mut String, scale: i64, unscaled: &[u8]) -> Result<(), CoderError> {
    if unscaled.is_empty() || unscaled.len() > 16 {
        return Err(CoderError::Format(format!(
            "Decimal unscaled value length {} is outside 1..=16 bytes",
            unscaled.len()
        )));
    }
    let fill = if (unscaled[0] & 0x80) != 0 {
        0xFFu8
    } else {
        0x00u8
    };
    let mut buf = [fill; 16];
    let start = 16 - unscaled.len();
    buf[start..].copy_from_slice(unscaled);
    let mantissa = i128::from_be_bytes(buf);
    if let Ok(scale_u32) = u32::try_from(scale)
        && let Ok(dec) = rust_decimal::Decimal::try_from_i128_with_scale(mantissa, scale_u32)
    {
        return write!(out, "{dec}").map_err(|err| CoderError::Format(err.to_string()));
    }
    let negative = mantissa < 0;
    let digits = mantissa.unsigned_abs().to_string();
    if negative {
        out.push('-');
    }
    if scale <= 0 {
        out.push_str(&digits);
        let zeros = usize::try_from(-scale).unwrap_or(0);
        for _ in 0..zeros {
            out.push('0');
        }
        return Ok(());
    }
    let frac = usize::try_from(scale).unwrap_or(0);
    if digits.len() <= frac {
        out.push_str("0.");
        for _ in 0..(frac - digits.len()) {
            out.push('0');
        }
        out.push_str(&digits);
    } else {
        let split = digits.len() - frac;
        out.push_str(&digits[..split]);
        out.push('.');
        out.push_str(&digits[split..]);
    }
    Ok(())
}
