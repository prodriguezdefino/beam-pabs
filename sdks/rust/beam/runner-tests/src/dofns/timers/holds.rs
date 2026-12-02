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
