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

//! Wire layout, rebuild, and metadata flag tests for `WindowedHeader`.

use beam_core::coders::{CausedByDrain, ElementMetadata, PaneInfo, ValueKind, WindowedHeader};

#[test]
fn the_pane_bit_announces_metadata_only_when_present() {
    let header = WindowedHeader::global(42, PaneInfo::ON_TIME_AND_ONLY_FIRING);
    let pane_byte = *header.as_bytes().last().expect("pane byte");
    assert_eq!(pane_byte & 0x80, 0, "no metadata, no bit: {pane_byte:#04x}");
    assert_eq!(header.metadata(), ElementMetadata::default());

    let metadata = ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        value_kind: ValueKind::Delete,
        traceparent: Some("trace".to_string()),
        tracestate: None,
    };
    let header =
        WindowedHeader::global_with_metadata(42, PaneInfo::ON_TIME_AND_ONLY_FIRING, &metadata);
    let pane_byte = header.as_bytes()[WindowedHeader::WINDOWS_START];
    assert_eq!(
        pane_byte & 0x80,
        0x80,
        "the pane must announce the metadata that follows it: {pane_byte:#04x}"
    );
    assert_eq!(header.pane(), PaneInfo::ON_TIME_AND_ONLY_FIRING);
    assert_eq!(header.metadata(), metadata);
    assert_eq!(header.timestamp_millis(), 42);
}

#[test]
fn rebuilding_a_header_can_drop_and_restore_metadata() {
    let metadata = ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        ..Default::default()
    };
    let with = WindowedHeader::global_with_metadata(7, PaneInfo::NO_FIRING, &metadata);

    let without = with.rebuilt(9, PaneInfo::NO_FIRING, &ElementMetadata::default());
    assert_eq!(without.timestamp_millis(), 9);
    assert_eq!(without.metadata(), ElementMetadata::default());
    assert_eq!(
        without.as_bytes().last().expect("pane byte") & 0x80,
        0,
        "dropping the metadata must also clear the bit announcing it"
    );

    let restored = without.rebuilt(9, PaneInfo::NO_FIRING, &metadata);
    assert_eq!(restored.metadata(), metadata);
}

#[test]
fn rebuilding_keeps_the_windows_byte_for_byte() {
    let windows = vec![vec![1u8, 2, 3], vec![4, 5, 6, 7]];
    let original = WindowedHeader::new(100, &windows, PaneInfo::NO_FIRING);
    let rebuilt = original.rebuilt(
        200,
        PaneInfo::ON_TIME_AND_ONLY_FIRING,
        &ElementMetadata::default(),
    );

    assert_eq!(rebuilt.window_bytes(), original.window_bytes());
    assert_eq!(rebuilt.timestamp_millis(), 200);
    assert_eq!(rebuilt.pane(), PaneInfo::ON_TIME_AND_ONLY_FIRING);
    // The window count in the header prefix must match the copied windows.
    assert_eq!(
        &rebuilt.as_bytes()[8..12],
        &2i32.to_be_bytes(),
        "the window count must be copied through, not recomputed from a flattened blob"
    );
}

#[test]
fn rebuilding_an_absent_header_produces_a_global_window_one() {
    let rebuilt =
        WindowedHeader::default().rebuilt(5, PaneInfo::NO_FIRING, &ElementMetadata::default());
    assert!(!rebuilt.is_empty());
    assert_eq!(rebuilt.timestamp_millis(), 5);
    assert!(rebuilt.window_bytes().is_empty());
    assert_eq!(
        &rebuilt.as_bytes()[8..12],
        &1i32.to_be_bytes(),
        "the global window encodes to no bytes, but there is still one of it"
    );
}

#[test]
fn a_header_lifted_off_the_wire_equals_the_one_it_was_encoded_from() {
    let header = WindowedHeader::global(42, PaneInfo::ON_TIME_AND_ONLY_FIRING);
    let pane_start = WindowedHeader::WINDOWS_START; // Global window has zero length.
    let lifted = WindowedHeader::from_wire(header.as_bytes(), pane_start);
    assert_eq!(lifted, header);
    assert_eq!(lifted.pane(), PaneInfo::ON_TIME_AND_ONLY_FIRING);

    // Equality requires identical bytes and identical pane boundaries.
    assert_ne!(
        WindowedHeader::from_wire(header.as_bytes(), pane_start + 1),
        header
    );
    assert_ne!(
        WindowedHeader::global(43, PaneInfo::ON_TIME_AND_ONLY_FIRING),
        header
    );

    assert!(WindowedHeader::EMPTY.is_empty());
    assert!(WindowedHeader::default().is_empty());
    assert_eq!(
        *WindowedHeader::DEFAULT_GLOBAL,
        WindowedHeader::global(0, PaneInfo::NO_FIRING)
    );
    assert!(!header.is_empty());

    let debug = format!("{header:?}");
    assert!(
        debug.starts_with("WindowedHeader {") && debug.contains("pane_start: 12"),
        "{debug}"
    );
}
