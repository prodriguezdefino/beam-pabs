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

//! DoFns that set the output timestamps and watermark holds of timers and outputs.

use std::time::Duration;

use beam::prelude::*;

/// Two event-time timer families: one with the default hold and one with an explicit hold.
#[derive(Timers)]
pub enum OutputTimestampTimer {
    #[timer(event_time)]
    DefaultHold,
    #[timer(event_time)]
    ExplicitHold,
}

/// Sets one timer with the default watermark hold and one timer with an earlier hold.
#[derive(Clone)]
pub struct TimerOutputTimestampDoFn;

impl StatefulDoFn for TimerOutputTimestampDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, String);
    type State = ();
    type Timer = OutputTimestampTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _val: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(OutputTimestampTimer::DefaultHold)
            .at(Instant::from_millis(2_000))?;
        ctx.timer(OutputTimestampTimer::ExplicitHold)
            .hold(Instant::from_millis(500))
            .at(Instant::from_millis(2_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let label = match timer {
            OutputTimestampTimer::DefaultHold => "default",
            OutputTimestampTimer::ExplicitHold => "held",
        };
        ctx.emit((key.clone(), label.to_string()))
    }
}

/// Event-time timers of [`EventTimeOutputHoldDoFn`].
#[derive(Timers)]
pub enum EventTimeHoldTimer {
    #[timer(event_time)]
    Held,
    #[timer(event_time)]
    Default,
}

/// Sets `Held` at 10 s with a hold at 500 ms, and `Default` at 2.5 s with the default hold.
/// Emits `key:label` when a timer fires.
#[derive(Clone)]
pub struct EventTimeOutputHoldDoFn;

impl StatefulDoFn for EventTimeOutputHoldDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ();
    type Timer = EventTimeHoldTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(EventTimeHoldTimer::Held)
            .hold(Instant::from_millis(500))
            .at(Instant::from_millis(10_000))?;
        ctx.timer(EventTimeHoldTimer::Default)
            .at(Instant::from_millis(2_500))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let label = match timer {
            EventTimeHoldTimer::Held => "held",
            EventTimeHoldTimer::Default => "default",
        };
        ctx.emit(format!("{key}:{label}"))
    }
}

/// Processing-time timer of [`ProcessingTimeOutputHoldDoFn`].
#[derive(Timers)]
pub enum ProcessingTimeHoldTimer {
    #[timer(processing_time)]
    Flush,
}

/// Sets a processing-time timer that holds the watermark at 500 ms, and emits the key when
/// it fires.
#[derive(Clone)]
pub struct ProcessingTimeOutputHoldDoFn;

impl StatefulDoFn for ProcessingTimeOutputHoldDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ();
    type Timer = ProcessingTimeHoldTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(ProcessingTimeHoldTimer::Flush)
            .hold(Instant::from_millis(500))
            .after(Duration::from_secs(1))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            ProcessingTimeHoldTimer::Flush => ctx.emit(key.clone()),
        }
    }
}

/// The outputs of [`TaggedOutputTimestampDoFn`].
#[derive(Outputs)]
pub enum ShiftedOutputs {
    /// The value, at its own second.
    Main(i64),
    /// `tagged:<value>`, 500 ms later.
    Tagged(String),
}

/// Emits each value `v` to the main output at `v` seconds, and to the tagged output 500 ms
/// later. Both times are before the input timestamp.
#[derive(Clone)]
pub struct TaggedOutputTimestampDoFn;

impl DoFn for TaggedOutputTimestampDoFn {
    type In = i64;
    type Out = ShiftedOutputs;

    fn process_element(&mut self, v: i64, ctx: &mut ProcessContext<'_, ShiftedOutputs>) -> Result {
        let at = Instant::from_millis(v * 1_000);
        ctx.output(ShiftedOutputs::Main(v)).at(at).emit()?;
        ctx.output(ShiftedOutputs::Tagged(format!("tagged:{v}")))
            .at(at + Duration::from_millis(500))
            .emit()
    }

    fn allowed_timestamp_skew(&self) -> Duration {
        Duration::MAX
    }
}

/// Event-time timer of [`UpstreamHoldDoFn`].
#[derive(Timers)]
pub enum UpstreamHoldTimer {
    #[timer(event_time)]
    Release,
}

/// Holds the output watermark at 5 s on value `1` until its 20 s timer emits `3`.
#[derive(Clone)]
pub struct UpstreamHoldDoFn;

impl StatefulDoFn for UpstreamHoldDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = ();
    type Timer = UpstreamHoldTimer;

    fn process_element(
        &mut self,
        key: &Self::Key,
        value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        if value == 1 {
            ctx.timer(UpstreamHoldTimer::Release)
                .hold(Instant::from_millis(5_000))
                .at(Instant::from_millis(20_000))?;
        }
        ctx.emit((key.clone(), value))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            UpstreamHoldTimer::Release => ctx.emit((key.clone(), 3)),
        }
    }
}

/// Buffered values of [`DownstreamCollectTimerDoFn`].
#[derive(State)]
pub struct DownstreamHoldState {
    pub values: BagState<i64>,
}

/// Event-time timer of [`DownstreamCollectTimerDoFn`].
#[derive(Timers)]
pub enum DownstreamFlushTimer {
    #[timer(event_time)]
    Flush,
}

/// Buffers values per key and flushes them sorted when its 10 s event-time timer fires.
#[derive(Clone)]
pub struct DownstreamCollectTimerDoFn;

impl StatefulDoFn for DownstreamCollectTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, Vec<i64>);
    type State = DownstreamHoldState;
    type Timer = DownstreamFlushTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.values.append(&value)?;
        ctx.timer(DownstreamFlushTimer::Flush)
            .at(Instant::from_millis(10_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            DownstreamFlushTimer::Flush => {
                let mut values = state.values.read()?;
                state.values.clear()?;
                values.sort_unstable();
                ctx.emit((key.clone(), values))
            }
        }
    }
}

/// State cell of [`TimerWithoutHoldDoFn`].
#[derive(State)]
pub struct WithoutHoldState {
    pub outcome: ValueState<String>,
}

/// Event-time timers of [`TimerWithoutHoldDoFn`].
#[derive(Timers)]
pub enum WithoutHoldTimers {
    #[timer(event_time)]
    NoHold,
    #[timer(event_time)]
    Verify,
}

/// Sets a `without_hold()` timer before a verification timer and checks that `on_timer` of
/// `NoHold` rejects default-timestamp emission.
#[derive(Clone)]
pub struct TimerWithoutHoldDoFn;

impl StatefulDoFn for TimerWithoutHoldDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = WithoutHoldState;
    type Timer = WithoutHoldTimers;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _val: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let ts = ctx.timestamp();
        ctx.timer(WithoutHoldTimers::NoHold)
            .without_hold()
            .at(ts + Duration::from_millis(10))?;
        ctx.timer(WithoutHoldTimers::Verify)
            .at(ts + Duration::from_millis(20))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            WithoutHoldTimers::NoHold => match ctx.emit("unexpected".to_string()) {
                Ok(()) => Err(Error::msg("expected without_hold emission to fail")),
                Err(err) if err.to_string().contains("Cannot output with timestamp") => {
                    state.outcome.write(&format!("{key}:rejected"))
                }
                Err(err) => Err(err),
            },
            WithoutHoldTimers::Verify => {
                let outcome = state.outcome.read()?.unwrap_or_default();
                state.outcome.clear()?;
                ctx.emit(outcome)
            }
        }
    }
}

/// State cell of [`UpstreamWithoutHoldDoFn`].
#[derive(State)]
pub struct UpstreamNoHoldState {
    pub cleaned: ValueState<bool>,
}

/// Sets a 20 s `without_hold()` timer on value `1` so the stage watermark is not held back.
#[derive(Clone)]
pub struct UpstreamWithoutHoldDoFn;

impl StatefulDoFn for UpstreamWithoutHoldDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = UpstreamNoHoldState;
    type Timer = UpstreamHoldTimer;

    fn process_element(
        &mut self,
        key: &Self::Key,
        value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        if value == 1 {
            state.cleaned.write(&false)?;
            ctx.timer(UpstreamHoldTimer::Release)
                .without_hold()
                .at(Instant::from_millis(20_000))?;
        }
        ctx.emit((key.clone(), value))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        _key: &Self::Key,
        state: &mut Self::State,
        _ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            UpstreamHoldTimer::Release => state.cleaned.clear(),
        }
    }
}
