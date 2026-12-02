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

//! Status reports and split records for active bundles.

use std::fmt;
use std::time::{Duration, Instant};

use beam_model::fn_execution::process_bundle_split_response::ChannelSplit;
use beam_model::fn_execution::{ProcessBundleSplitRequest, ProcessBundleSplitResponse};

/// Execution phase of an active bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum BundlePhase {
    /// Bundle processor reads inputs from the data channel.
    ReadingInput = 0,
    /// Bundle processor finishes active transforms and flushes outputs.
    Finishing = 1,
}

impl From<BundlePhase> for u8 {
    fn from(phase: BundlePhase) -> Self {
        phase as Self
    }
}

impl TryFrom<u8> for BundlePhase {
    type Error = u8;

    fn try_from(val: u8) -> Result<Self, Self::Error> {
        match val {
            0 => Ok(Self::ReadingInput),
            1 => Ok(Self::Finishing),
            other => Err(other),
        }
    }
}

impl fmt::Display for BundlePhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadingInput => write!(f, "reading input"),
            Self::Finishing => write!(f, "finishing"),
        }
    }
}

/// Status report row for one active bundle.
#[derive(Debug, Clone)]
pub struct ActiveBundleReport {
    /// The instruction ID of the bundle.
    pub instruction_id: String,
    /// The process bundle descriptor ID.
    pub descriptor_id: String,
    /// The transform ID active when sampled.
    pub current_transform: Option<String>,
    /// How long the bundle spent in the current state.
    pub lull: Duration,
    /// Number of elements read so far.
    pub elements_read: i64,
    /// The current execution phase of the bundle.
    pub phase: BundlePhase,
}

/// A split request of the runner and the answer of the bundle.
///
/// The record keeps typed values. It makes text only when a stall report or an enabled debug
/// line formats it, so other readers (for example a status page) can use the same values.
pub(in crate::bundle_processor) struct SplitRecord {
    pub(super) at: Instant,
    requested: Vec<RequestedSplit>,
    /// The index of the element that the bundle read when it answered.
    index: i64,
    primary_roots: usize,
    residual_roots: usize,
    channel_splits: Vec<ChannelBoundary>,
}

impl SplitRecord {
    pub(in crate::bundle_processor) fn new(
        request: &ProcessBundleSplitRequest,
        index: i64,
        response: &ProcessBundleSplitResponse,
    ) -> Self {
        Self {
            at: Instant::now(),
            requested: RequestedSplit::all(request),
            index,
            primary_roots: response.primary_roots.len(),
            residual_roots: response.residual_roots.len(),
            channel_splits: response
                .channel_splits
                .iter()
                .map(ChannelBoundary::from)
                .collect(),
        }
    }
}

impl fmt::Display for SplitRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "({}) at element {}: {} primary roots, {} residual roots, channel splits [{}]",
            Joined(&self.requested),
            self.index,
            self.primary_roots,
            self.residual_roots,
            Joined(&self.channel_splits)
        )
    }
}

/// One split that the runner asked for, at one transform.
pub(in crate::bundle_processor) struct RequestedSplit {
    transform_id: String,
    fraction_of_remainder: f64,
    estimated_input_elements: i64,
    allowed_split_points: usize,
}

impl RequestedSplit {
    pub(in crate::bundle_processor) fn all(request: &ProcessBundleSplitRequest) -> Vec<Self> {
        request
            .desired_splits
            .iter()
            .map(|(transform_id, desired)| Self {
                transform_id: transform_id.clone(),
                fraction_of_remainder: desired.fraction_of_remainder,
                estimated_input_elements: desired.estimated_input_elements,
                allowed_split_points: desired.allowed_split_points.len(),
            })
            .collect()
    }
}

impl fmt::Display for RequestedSplit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: fraction {:.3}, estimated {}, allowed {}",
            self.transform_id,
            self.fraction_of_remainder,
            self.estimated_input_elements,
            self.allowed_split_points
        )
    }
}

/// Where the bundle divided its input channel in the answer to a split request.
struct ChannelBoundary {
    transform_id: String,
    last_primary_element: i64,
    first_residual_element: i64,
}

impl From<&ChannelSplit> for ChannelBoundary {
    fn from(split: &ChannelSplit) -> Self {
        Self {
            transform_id: split.transform_id.clone(),
            last_primary_element: split.last_primary_element,
            first_residual_element: split.first_residual_element,
        }
    }
}

impl fmt::Display for ChannelBoundary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: last primary {}, first residual {}",
            self.transform_id, self.last_primary_element, self.first_residual_element
        )
    }
}

/// Formats a list of values, with `; ` between them.
pub(in crate::bundle_processor) struct Joined<'a, T>(pub(in crate::bundle_processor) &'a [T]);

impl<T: fmt::Display> fmt::Display for Joined<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().enumerate().try_for_each(|(i, item)| match i {
            0 => write!(f, "{item}"),
            _ => write!(f, "; {item}"),
        })
    }
}
