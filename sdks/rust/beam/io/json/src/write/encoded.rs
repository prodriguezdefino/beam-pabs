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

//! Direct JSON writing from `beam:coder:row:v1` encoded row bytes.

use beam::coders::CoderError;
use beam::internals::{RowOps, RowVisitor, WireValue};
use beam::schema::{FieldType, Schema, TypeInfo, URN_DECIMAL, URN_MILLIS_INSTANT};

use super::format::{write_map_key_wire, write_scalar_wire};
use super::{encoding_order, field_prefix};

/// Where a visited node sits in its enclosing JSON container.
#[derive(Clone, Debug)]
enum Placement {
    /// A row field with pre-rendered `"name":` or `,"name":` prefix bytes.
    Field(Box<[u8]>),
    ArrayElement,
    MapKey,
    MapValue,
}

/// Structural role of a visited node.
#[derive(Clone, Copy, Debug)]
enum NodeKind {
    Scalar,
    Array,
    Map,
    Row,
    EmptyRow,
}

/// Per-node operation attached to a `RowWalk` for direct JSON output.
#[derive(Clone, Debug)]
pub(super) struct JsonOp {
    placement: Placement,
    kind: NodeKind,
    /// Number of enclosing non-root rows that end immediately after this node finishes.
    closing_braces: usize,
}

/// Tree implementing [`RowOps`] to compile a `RowWalk<JsonOp>` from a [`Schema`].
pub(super) struct WalkPlan {
    op: JsonOp,
    children: Box<[WalkPlan]>,
}

impl RowOps for WalkPlan {
    type Op = JsonOp;

    fn op(&self) -> JsonOp {
        self.op.clone()
    }

    fn child(&self, index: usize) -> Option<&Self> {
        self.children.get(index)
    }
}

impl WalkPlan {
    pub(super) fn compile_row(
        schema: &Schema,
        is_root: bool,
        parent_closes: usize,
    ) -> Result<Self, String> {
        let num_fields = schema.num_fields();
        let order = encoding_order(schema);
        let mut wire_positions = vec![0_usize; num_fields];
        match &order {
            Some(order) => {
                for (wire_pos, &field_index) in order.iter().enumerate() {
                    wire_positions[field_index] = wire_pos;
                }
            }
            None => {
                for (index, slot) in wire_positions.iter_mut().enumerate() {
                    *slot = index;
                }
            }
        }
        let children = schema
            .fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let wire_pos = wire_positions[index];
                let prefix = field_prefix(&field.name, wire_pos > 0)?;
                let closes = if !is_root && wire_pos + 1 == num_fields {
                    1 + parent_closes
                } else {
                    0
                };
                Self::compile_node(&field.field_type, Placement::Field(prefix), closes)
            })
            .collect::<Result<Vec<_>, String>>()?;
        let kind = if num_fields == 0 {
            NodeKind::EmptyRow
        } else {
            NodeKind::Row
        };
        Ok(Self {
            op: JsonOp {
                placement: Placement::ArrayElement,
                kind,
                closing_braces: parent_closes,
            },
            children: children.into_boxed_slice(),
        })
    }

    fn compile_node(
        field_type: &FieldType,
        placement: Placement,
        closing_braces: usize,
    ) -> Result<Self, String> {
        match &field_type.type_info {
            TypeInfo::Atomic(_) => Ok(Self {
                op: JsonOp {
                    placement,
                    kind: NodeKind::Scalar,
                    closing_braces,
                },
                children: Box::new([]),
            }),
            TypeInfo::Array(element) | TypeInfo::Iterable(element) => {
                let child = Self::compile_node(element, Placement::ArrayElement, 0)?;
                Ok(Self {
                    op: JsonOp {
                        placement,
                        kind: NodeKind::Array,
                        closing_braces,
                    },
                    children: Box::new([child]),
                })
            }
            TypeInfo::Map(key, value) => {
                let key_node = Self::compile_node(key, Placement::MapKey, 0)?;
                let value_node = Self::compile_node(value, Placement::MapValue, 0)?;
                Ok(Self {
                    op: JsonOp {
                        placement,
                        kind: NodeKind::Map,
                        closing_braces,
                    },
                    children: Box::new([key_node, value_node]),
                })
            }
            TypeInfo::Row(inner) => {
                let mut row = Self::compile_row(inner, false, closing_braces)?;
                row.op.placement = placement;
                Ok(row)
            }
            TypeInfo::Logical {
                urn,
                representation,
                ..
            } => match urn.as_str() {
                URN_DECIMAL | URN_MILLIS_INSTANT => Ok(Self {
                    op: JsonOp {
                        placement,
                        kind: NodeKind::Scalar,
                        closing_braces,
                    },
                    children: Box::new([]),
                }),
                _ => Self::compile_node(representation, placement, closing_braces),
            },
        }
    }
}

pub(super) struct WriteError(pub(super) String);

impl From<CoderError> for WriteError {
    fn from(error: CoderError) -> Self {
        Self(error.to_string())
    }
}

impl From<String> for WriteError {
    fn from(message: String) -> Self {
        Self(message)
    }
}

enum ContainerKind {
    Array { first: bool },
    Map { first: bool },
}

/// [`RowVisitor`] that writes `beam:coder:row:v1` values directly as JSON bytes.
pub(super) struct JsonVisitor {
    out: Vec<u8>,
    containers: Vec<ContainerKind>,
}

impl JsonVisitor {
    pub(super) fn new(out: Vec<u8>) -> Self {
        Self {
            out,
            containers: Vec::new(),
        }
    }

    pub(super) fn into_out(self) -> Vec<u8> {
        self.out
    }

    fn write_prefix(&mut self, placement: &Placement) {
        match placement {
            Placement::Field(prefix) => self.out.extend_from_slice(prefix),
            Placement::ArrayElement => {
                if let Some(ContainerKind::Array { first }) = self.containers.last_mut() {
                    if *first {
                        *first = false;
                    } else {
                        self.out.push(b',');
                    }
                }
            }
            Placement::MapKey => {
                if let Some(ContainerKind::Map { first }) = self.containers.last_mut() {
                    if *first {
                        *first = false;
                    } else {
                        self.out.push(b',');
                    }
                }
            }
            Placement::MapValue => {}
        }
    }

    fn close_rows(&mut self, count: usize) {
        if count > 0 {
            self.out.resize(self.out.len() + count, b'}');
        }
    }
}

impl RowVisitor for JsonVisitor {
    type Op = JsonOp;
    type Mark = ();
    type Error = WriteError;

    #[inline]
    fn null(&mut self, op: &JsonOp) -> Result<(), WriteError> {
        self.write_prefix(&op.placement);
        self.out.extend_from_slice(b"null");
        self.close_rows(op.closing_braces);
        Ok(())
    }

    #[inline]
    fn present(&mut self, op: &JsonOp) {
        self.write_prefix(&op.placement);
        match op.kind {
            NodeKind::Scalar | NodeKind::Array | NodeKind::Map => {}
            NodeKind::Row => self.out.push(b'{'),
            NodeKind::EmptyRow => {
                self.out.extend_from_slice(b"{}");
                self.close_rows(op.closing_braces);
            }
        }
    }

    #[inline]
    fn value(&mut self, op: &JsonOp, value: WireValue<'_>) -> Result<(), WriteError> {
        match op.placement {
            Placement::MapKey => {
                self.write_prefix(&op.placement);
                write_map_key_wire(&mut self.out, value)?;
                self.out.push(b':');
            }
            Placement::Field(_) | Placement::ArrayElement | Placement::MapValue => {
                write_scalar_wire(&mut self.out, value)?;
                self.close_rows(op.closing_braces);
            }
        }
        Ok(())
    }

    fn begin_container(&mut self, op: &JsonOp, _count: Option<usize>) -> Result<(), WriteError> {
        if matches!(op.placement, Placement::MapKey) {
            return Err(WriteError("key must be a string".to_string()));
        }
        match op.kind {
            NodeKind::Array => {
                self.out.push(b'[');
                self.containers.push(ContainerKind::Array { first: true });
            }
            NodeKind::Map => {
                self.out.push(b'{');
                self.containers.push(ContainerKind::Map { first: true });
            }
            NodeKind::Scalar | NodeKind::Row | NodeKind::EmptyRow => {}
        }
        Ok(())
    }

    fn end_container(&mut self, op: &JsonOp, _mark: (), _count: usize) -> Result<(), WriteError> {
        let _closed = self.containers.pop();
        match op.kind {
            NodeKind::Array => self.out.push(b']'),
            NodeKind::Map => self.out.push(b'}'),
            NodeKind::Scalar | NodeKind::Row | NodeKind::EmptyRow => {}
        }
        self.close_rows(op.closing_braces);
        Ok(())
    }
}
