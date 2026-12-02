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

//! `FinishBundleContext` outputs.

use beam_core::coders::{
    CausedByDrain, DefaultCoder, ElementMetadata, PaneInfo, Timing, WindowedHeader,
};
use beam_core::internals::{BundleHandler, DoFnHandler, ElementSink, HandlerContext};
use beam_core::prelude::*;

/// Records each element with the header it was pushed under.
#[derive(Default)]
struct HeaderRecorder(Vec<(Option<WindowedHeader>, Vec<u8>)>);

impl ElementSink for HeaderRecorder {
    fn push(&mut self, element: Vec<u8>) -> std::result::Result<(), String> {
        self.0.push((None, element));
        Ok(())
    }

    fn push_windowed(
        &mut self,
        header: &WindowedHeader,
        element: Vec<u8>,
    ) -> std::result::Result<(), String> {
        self.0.push((Some(header.clone()), element));
        Ok(())
    }
}

fn window() -> IntervalWindow {
    IntervalWindow::new(Instant::from_millis(1_000), Instant::from_millis(2_000))
}

/// Emits one element from `finish_bundle`, into `window()` at 1.5s.
#[derive(Clone)]
struct EmitsAtFinish;

impl DoFn for EmitsAtFinish {
    type In = String;
    type Out = String;

    fn process_element(&mut self, _s: String, _ctx: &mut ProcessContext<'_, String>) -> Result {
        Ok(())
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, String>) -> Result {
        ctx.emit(
            "done".to_string(),
            BoundedWindow::Interval(window()),
            Instant::from_millis(1_500),
        )
    }
}

#[test]
fn finish_bundle_emit_carries_the_given_window_and_timestamp() {
    let mut handler = DoFnHandler::new(EmitsAtFinish);
    let mut sink = HeaderRecorder::default();
    handler
        .finish_bundle(&mut HandlerContext::new(&mut sink))
        .expect("finish_bundle");

    let [(Some(header), bytes)] = sink.0.as_slice() else {
        panic!("expected one windowed output, got {:?}", sink.0.len());
    };
    assert_eq!(String::decode(bytes).unwrap(), "done");
    assert_eq!(header.timestamp_millis(), 1_500);
    assert_eq!(
        header.single_window().expect("one window"),
        BoundedWindow::Interval(window())
    );
    assert_eq!(header.pane(), PaneInfo::NO_FIRING);
}

fn global() -> BoundedWindow {
    BoundedWindow::Global(beam_core::windowing::GlobalWindow)
}

#[test]
fn bundle_windows_keep_the_earliest_timestamp_of_each_window() {
    use beam_core::transforms::BundleWindows;

    let interval = BoundedWindow::Interval(window());
    let mut windows = BundleWindows::new();
    for (window, millis) in [
        (interval, 1_500),
        (global(), 40),
        (interval, 1_200),
        (global(), 70),
        (interval, 1_900),
    ] {
        windows.add(window, Instant::from_millis(millis));
    }
    assert_eq!(
        windows.drain().collect::<Vec<_>>(),
        [
            (interval, Instant::from_millis(1_200)),
            (global(), Instant::from_millis(40)),
        ]
    );
    assert_eq!(windows.drain().count(), 0, "drain removes every window");
}

#[test]
fn bundle_windows_take_removes_one_window() {
    use beam_core::transforms::BundleWindows;

    let interval = BoundedWindow::Interval(window());
    let mut windows = BundleWindows::default();
    assert_eq!(windows.take(&global()), None);
    windows.add(global(), Instant::from_millis(9));
    windows.add(interval, Instant::from_millis(1_100));
    windows.add(global(), Instant::from_millis(3));
    assert_eq!(windows.take(&global()), Some(Instant::from_millis(3)));
    assert_eq!(windows.take(&global()), None, "take removes the window");
    assert_eq!(
        windows.drain().collect::<Vec<_>>(),
        [(interval, Instant::from_millis(1_100))]
    );
}

/// Buffers each element with its wire header and replays it in `finish_bundle`.
#[derive(Clone, Default)]
struct ReplayInFinish {
    buffered: Vec<(String, WindowedHeader)>,
}

impl DoFn for ReplayInFinish {
    type In = String;
    type Out = String;

    fn process_element(&mut self, value: String, ctx: &mut ProcessContext<'_, String>) -> Result {
        self.buffered.push((value, ctx.header().clone()));
        Ok(())
    }

    fn finish_bundle(&mut self, ctx: &mut FinishBundleContext<'_, String>) -> Result {
        self.buffered
            .drain(..)
            .try_for_each(|(value, header)| ctx.output_with_header(value, &header).emit())
    }
}

#[test]
fn finish_bundle_output_with_header_preserves_window_pane_and_metadata() {
    let pane = PaneInfo::new(false, false, Timing::Late, Some(300), Some(7));
    let metadata = ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        ..Default::default()
    };
    let mut encoded_window = Vec::new();
    BoundedWindow::Interval(window())
        .encode(&mut encoded_window)
        .expect("encode window");
    let input_header = WindowedHeader::with_metadata(1_500, &[encoded_window], pane, &metadata);

    let mut handler = DoFnHandler::new(ReplayInFinish::default());
    let mut sink = HeaderRecorder::default();
    let encoded = "buffered".to_string().encode().expect("encode element");
    {
        let mut ctx = HandlerContext::new(&mut sink).with_header(&input_header);
        handler.process(&encoded, &mut ctx).expect("process");
    }
    handler
        .finish_bundle(&mut HandlerContext::new(&mut sink))
        .expect("finish_bundle");

    let [(Some(out), bytes)] = sink.0.as_slice() else {
        panic!("expected one windowed output, got {}", sink.0.len());
    };
    assert_eq!(String::decode(bytes).unwrap(), "buffered");
    assert_eq!(out.timestamp_millis(), 1_500);
    assert_eq!(
        out.single_window().expect("one window"),
        BoundedWindow::Interval(window())
    );
    assert_eq!(out.pane(), pane);
    assert_eq!(out.metadata(), metadata);
}
