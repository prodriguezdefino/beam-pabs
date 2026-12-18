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

//! Tests verifying `DoFn` access to element pane info and metadata propagation.

use beam_core::Instant;
use beam_core::coders::{
    CausedByDrain, DefaultCoder, ElementMetadata, PaneInfo, Timing, ValueKind, WindowedHeader,
};
use beam_core::internals::{ElementSink, Emitter, HandlerContext, OutputDeclarer};
use beam_core::transforms::Outputs;
use beam_core::values::PCollection;

/// Tagged outputs, so the tests can check that the tag survives the header rewrite.
enum Tagged {
    Side(i32),
    Late(i32),
}

impl Outputs for Tagged {
    type Collections = PCollection<i32>;

    fn declare(outputs: &mut OutputDeclarer<'_>) -> Self::Collections {
        outputs.declare::<i32>("late");
        outputs.declare("side")
    }

    fn emit_to(self, emitter: Emitter<'_>) -> Result<(), String> {
        match self {
            Self::Side(v) => emitter.push(Some("side"), v),
            Self::Late(v) => emitter.push(Some("late"), v),
        }
    }
}

/// Test sink that keeps the header of each pushed element, which `Vec<Vec<u8>>` drops.
#[derive(Default)]
struct HeaderSink {
    pushed: Vec<(Option<String>, WindowedHeader, Vec<u8>)>,
}

impl ElementSink for HeaderSink {
    fn push(&mut self, element: Vec<u8>) -> Result<(), String> {
        self.pushed.push((None, WindowedHeader::default(), element));
        Ok(())
    }

    fn push_tagged(&mut self, tag: &str, element: Vec<u8>) -> Result<(), String> {
        self.pushed
            .push((Some(tag.to_string()), WindowedHeader::default(), element));
        Ok(())
    }

    fn push_windowed(&mut self, header: &WindowedHeader, element: Vec<u8>) -> Result<(), String> {
        self.pushed.push((None, header.clone(), element));
        Ok(())
    }

    fn push_tagged_windowed(
        &mut self,
        tag: &str,
        header: &WindowedHeader,
        element: Vec<u8>,
    ) -> Result<(), String> {
        self.pushed
            .push((Some(tag.to_string()), header.clone(), element));
        Ok(())
    }
}

fn draining_metadata() -> ElementMetadata {
    ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        ..Default::default()
    }
}

/// Pane with indices large enough to need the two-index encoding, so it is wider than a byte.
fn multi_byte_pane() -> PaneInfo {
    PaneInfo::new(false, false, Timing::Late, Some(300), Some(7))
}

/// Emits `value` re-timestamped to 2s from a context over `header`.
fn emit_retimestamped<T: Outputs>(header: &WindowedHeader, value: T) -> HeaderSink {
    let mut sink = HeaderSink::default();
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(header);
        let mut ctx = hctx.as_process_context::<T>();
        ctx.output(value)
            .at(Instant::from_millis(2_000))
            .emit()
            .expect("emit");
    }
    sink
}

#[test]
fn a_dofn_sees_the_pane_and_metadata_of_its_element() {
    let header = WindowedHeader::global_with_metadata(
        1_000,
        PaneInfo::ON_TIME_AND_ONLY_FIRING,
        &draining_metadata(),
    );
    let mut sink = HeaderSink::default();
    let mut hctx = HandlerContext::new(&mut sink).with_header(&header);
    let ctx = hctx.as_process_context::<i32>();

    assert_eq!(ctx.timestamp(), Instant::from_millis(1_000));
    assert_eq!(ctx.pane(), PaneInfo::ON_TIME_AND_ONLY_FIRING);
    assert_eq!(ctx.metadata(), draining_metadata());
    assert!(ctx.is_draining());
}

#[test]
fn a_dofn_without_a_header_is_not_draining() {
    let mut sink = HeaderSink::default();
    let mut hctx = HandlerContext::new(&mut sink);
    let ctx = hctx.as_process_context::<i32>();

    assert_eq!(ctx.timestamp(), Instant::EPOCH);
    assert_eq!(ctx.pane(), PaneInfo::NO_FIRING);
    assert!(!ctx.is_draining());
}

#[test]
fn re_timestamping_an_output_keeps_its_pane_and_metadata() {
    // Re-timestamping must keep the pane info and metadata of the input. A fresh NO_FIRING
    // header would drop both, and the re-timestamped element would lose its drain flag.
    let header =
        WindowedHeader::global_with_metadata(1_000, multi_byte_pane(), &draining_metadata());
    for tag in [None, Some("side")] {
        let sink = match tag {
            None => emit_retimestamped(&header, 7i32),
            Some(_) => emit_retimestamped(&header, Tagged::Side(7)),
        };

        assert_eq!(sink.pushed.len(), 1, "{tag:?}: exactly one output");
        let (pushed_tag, out, _) = sink.pushed.first().expect("one output");
        assert_eq!(pushed_tag.as_deref(), tag);
        assert_eq!(out.timestamp_millis(), 2_000, "{tag:?}");
        assert_eq!(out.pane(), multi_byte_pane(), "{tag:?}");
        assert_eq!(out.metadata(), draining_metadata(), "{tag:?}");
    }
}

#[test]
fn a_plain_built_output_inherits_everything() {
    let header = WindowedHeader::global_with_metadata(
        1_000,
        PaneInfo::ON_TIME_AND_ONLY_FIRING,
        &draining_metadata(),
    );
    let mut sink = HeaderSink::default();
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(&header);
        let mut ctx = hctx.as_process_context::<i32>();
        ctx.output(7).emit().expect("emit");
    }

    assert_eq!(sink.pushed.len(), 1, "exactly one output");
    let (_, out, element) = sink.pushed.first().expect("one output");
    assert_eq!(out.timestamp_millis(), 1_000);
    assert_eq!(out.pane(), PaneInfo::ON_TIME_AND_ONLY_FIRING);
    assert_eq!(out.metadata(), draining_metadata());
    assert_eq!(element, &7i32.encode().expect("encode"));
}

#[test]
fn a_built_output_can_override_each_field() {
    let header = WindowedHeader::global(1_000, PaneInfo::NO_FIRING);
    let mut sink = HeaderSink::default();
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(&header);
        let mut ctx = hctx.as_process_context::<Tagged>();
        ctx.output(Tagged::Late(7))
            .at(Instant::from_millis(3_000))
            .with_pane(multi_byte_pane())
            .with_drain(CausedByDrain::CausedByDrain)
            .with_value_kind(ValueKind::Delete)
            .with_trace("00-trace-span-01", Some("vendor=1".to_string()))
            .emit()
            .expect("emit");
    }

    assert_eq!(sink.pushed.len(), 1, "exactly one output");
    let (tag, out, _) = sink.pushed.first().expect("one output");
    assert_eq!(tag.as_deref(), Some("late"));
    assert_eq!(out.timestamp_millis(), 3_000);
    assert_eq!(out.pane(), multi_byte_pane());
    assert_eq!(
        out.metadata(),
        ElementMetadata {
            drain: CausedByDrain::CausedByDrain,
            value_kind: ValueKind::Delete,
            traceparent: Some("00-trace-span-01".to_string()),
            tracestate: Some("vendor=1".to_string()),
        }
    );
}

#[test]
fn a_built_output_can_clear_inherited_metadata() {
    let header =
        WindowedHeader::global_with_metadata(1_000, PaneInfo::NO_FIRING, &draining_metadata());
    let mut sink = HeaderSink::default();
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(&header);
        let mut ctx = hctx.as_process_context::<i32>();
        ctx.output(7)
            .with_metadata(ElementMetadata::default())
            .emit()
            .expect("emit");
    }

    assert_eq!(sink.pushed.len(), 1, "exactly one output");
    let (_, out, _) = sink.pushed.first().expect("one output");
    assert_eq!(out.metadata(), ElementMetadata::default());
}

#[test]
fn a_multi_byte_pane_does_not_bleed_into_the_window_bytes() {
    // The window bytes are a state and timer key. The trailing VarInts of a multi-byte pane
    // must not attach to them, because this splits the key silently.
    let windows = vec![vec![0xAAu8; 8]];
    let header = WindowedHeader::new(1_000, &windows, multi_byte_pane());

    assert_eq!(header.window_bytes(), &[0xAAu8; 8]);
    assert_eq!(header.pane(), multi_byte_pane());

    let mut sink = HeaderSink::default();
    let mut hctx = HandlerContext::new(&mut sink).with_header(&header);
    let ctx = hctx.as_process_context::<i32>();
    assert_eq!(ctx.header().window_bytes(), &[0xAAu8; 8]);
}

#[test]
fn output_with_header_replays_saved_window_timestamp_pane_and_metadata() {
    let saved = WindowedHeader::with_metadata(
        1_500,
        &[vec![0xBBu8; 8]],
        multi_byte_pane(),
        &draining_metadata(),
    );
    let current = WindowedHeader::global(9_000, PaneInfo::NO_FIRING);

    // Capture a header from one element and replay it while processing a different element.
    let mut capture_sink = HeaderSink::default();
    let captured = {
        let mut hctx = HandlerContext::new(&mut capture_sink).with_header(&saved);
        hctx.as_process_context::<i32>().header().clone()
    };

    let mut sink = HeaderSink::default();
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(&current);
        let mut ctx = hctx.as_process_context::<Tagged>();
        ctx.output(Tagged::Side(42))
            .with_header(&captured)
            .emit()
            .expect("emit");
    }

    let [(tag, out, _)] = sink.pushed.as_slice() else {
        panic!("expected one output, got {}", sink.pushed.len());
    };
    assert_eq!(tag.as_deref(), Some("side"));
    assert_eq!(out.timestamp_millis(), 1_500);
    assert_eq!(out.window_bytes(), &[0xBBu8; 8]);
    assert_eq!(out.pane(), multi_byte_pane());
    assert_eq!(out.metadata(), draining_metadata());
}

#[test]
fn output_with_header_applies_metadata_overrides_against_stored_header_and_checks_at_bounds() {
    let saved_meta = ElementMetadata {
        drain: CausedByDrain::Normal,
        value_kind: ValueKind::Delete,
        traceparent: Some("00-saved-trace-01".to_string()),
        tracestate: Some("k=saved".to_string()),
    };
    let current_meta = ElementMetadata {
        drain: CausedByDrain::Normal,
        value_kind: ValueKind::Insert,
        traceparent: Some("00-current-trace-01".to_string()),
        tracestate: Some("k=current".to_string()),
    };
    let saved =
        WindowedHeader::with_metadata(1_500, &[vec![0xBBu8; 8]], multi_byte_pane(), &saved_meta);
    let current = WindowedHeader::global_with_metadata(9_000, PaneInfo::NO_FIRING, &current_meta);

    let mut sink = HeaderSink::default();
    {
        let mut hctx = HandlerContext::new(&mut sink).with_header(&current);
        let mut ctx = hctx.as_process_context::<i32>();
        // Setting drain BEFORE with_header must inherit value_kind and trace from `saved`,
        // not from `current`.
        ctx.output(7)
            .with_drain(CausedByDrain::CausedByDrain)
            .with_header(&saved)
            .emit()
            .expect("emit");

        // Out-of-range `.at(...)` must fail even with `with_header`.
        for bad_ts in [
            Instant::from_millis(i64::MIN),
            Instant::from_millis(Instant::MAX.as_millis() + 1),
        ] {
            let err = ctx
                .output(8)
                .with_header(&saved)
                .at(bad_ts)
                .emit()
                .expect_err("out-of-range timestamp must fail");
            assert!(err.to_string().contains("timestamp"), "{err}");
        }

        // Stored header with an out-of-range timestamp must fail both without and with overrides.
        let bad_header = WindowedHeader::global(i64::MIN, PaneInfo::NO_FIRING);
        assert!(ctx.output(9).with_header(&bad_header).emit().is_err());
        assert!(
            ctx.output(10)
                .with_header(&bad_header)
                .with_drain(CausedByDrain::CausedByDrain)
                .emit()
                .is_err()
        );

        // `with_metadata` clears earlier field-level overrides; later field overrides apply on top.
        ctx.output(11)
            .with_drain(CausedByDrain::CausedByDrain)
            .with_metadata(ElementMetadata::default())
            .with_value_kind(ValueKind::Insert)
            .emit()
            .expect("emit");
    }

    let [(_, first, _), (_, second, _)] = sink.pushed.as_slice() else {
        panic!("expected two outputs, got {}", sink.pushed.len());
    };
    assert_eq!(first.timestamp_millis(), 1_500);
    assert_eq!(first.window_bytes(), &[0xBBu8; 8]);
    assert_eq!(
        first.metadata(),
        ElementMetadata {
            drain: CausedByDrain::CausedByDrain,
            ..saved_meta
        }
    );
    assert_eq!(
        second.metadata(),
        ElementMetadata {
            value_kind: ValueKind::Insert,
            ..ElementMetadata::default()
        }
    );
}
