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

//! Stateful DoFns whose timers use the window, a side input, an option or an alignment.

use std::time::Duration;

use beam::prelude::*;
use beam::values::AnySideInput;

/// Stores the value for [`TimerWithSideInputDoFn`] until its timer fires.
#[derive(State)]
pub struct TimerSideInputState {
    pub value: ValueState<i64>,
}

/// Event-time timer family for [`TimerWithSideInputDoFn`].
#[derive(Timers)]
pub enum TimerSideInputTimer {
    #[timer(event_time)]
    Apply,
}

/// Reads a singleton side input inside `on_timer` to scale the stored value of each key.
#[derive(Clone)]
pub struct TimerWithSideInputDoFn {
    pub multiplier: SingletonView<i64>,
}

impl StatefulDoFn for TimerWithSideInputDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = TimerSideInputState;
    type Timer = TimerSideInputTimer;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        vec![&self.multiplier]
    }

    fn process_element(
        &mut self,
        _key: &Self::Key,
        val: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.value.write(&val)?;
        ctx.timer(TimerSideInputTimer::Apply)
            .at(Instant::from_millis(1_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            TimerSideInputTimer::Apply => {
                if let Some(val) = state.value.read()? {
                    let factor = ctx.side_input(&self.multiplier)?;
                    state.value.clear()?;
                    ctx.emit((key.clone(), val * factor))?;
                }
                Ok(())
            }
        }
    }
}

/// The value that [`EmitAtWindowEndDoFn`] holds until its timer fires.
#[derive(State)]
pub struct HeldValueState {
    pub value: ValueState<i64>,
}

/// Event-time timer at the end of the window, for [`EmitAtWindowEndDoFn`].
#[derive(Timers)]
pub enum WindowEndTimer {
    #[timer(event_time)]
    End,
}

/// Holds the last value of each key and window, and emits it from a timer at the end of
/// the window.
#[derive(Clone)]
pub struct EmitAtWindowEndDoFn;

impl StatefulDoFn for EmitAtWindowEndDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = HeldValueState;
    type Timer = WindowEndTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.value.write(&value)?;
        ctx.timer(WindowEndTimer::End)
            .at(ctx.window()?.max_timestamp())
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            WindowEndTimer::End => match state.value.read()? {
                Some(value) => ctx.emit((key.clone(), value)),
                None => Err(format!("the timer of key {key} fired without a value").into()),
            },
        }
    }
}

/// Event-time timer of [`PipelineOptionsDoFn`].
#[derive(Timers)]
pub enum OptionsTimer {
    #[timer(event_time)]
    Fire,
}

/// Emits `option`, which the builder reads from the pipeline options, from
/// `process_element` and from `on_timer`.
#[derive(Clone)]
pub struct PipelineOptionsDoFn {
    pub option: String,
}

impl StatefulDoFn for PipelineOptionsDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ();
    type Timer = OptionsTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.emit(format!("process:{}", self.option))?;
        ctx.timer(OptionsTimer::Fire)
            .at(Instant::from_millis(1_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        _key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            OptionsTimer::Fire => ctx.emit(format!("timer:{}", self.option)),
        }
    }
}

/// Tracks whether [`EndOfGlobalWindowTimer::EndOfWindow`] ran before window expiration.
#[derive(State)]
pub struct EndOfGlobalWindowState {
    timer_ran: ValueState<bool>,
}

/// The event-time timer of [`EndOfGlobalWindowDoFn`].
#[derive(Timers)]
pub enum EndOfGlobalWindowTimer {
    #[timer(event_time)]
    EndOfWindow,
}

/// Emits the firing checks at the end of the global window: a timer at `max_timestamp` and
/// `on_window_expiration` after it.
#[derive(Clone)]
pub struct EndOfGlobalWindowDoFn;

impl StatefulDoFn for EndOfGlobalWindowDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, bool);
    type State = EndOfGlobalWindowState;
    type Timer = EndOfGlobalWindowTimer;
    const ON_WINDOW_EXPIRATION: bool = true;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(EndOfGlobalWindowTimer::EndOfWindow)
            .at(ctx.window()?.max_timestamp())
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        _key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            EndOfGlobalWindowTimer::EndOfWindow => {
                state.timer_ran.write(&true)?;
                let at_end = ctx.fire_timestamp() == Some(Instant::END_OF_GLOBAL_WINDOW)
                    && ctx.timestamp() == Instant::END_OF_GLOBAL_WINDOW;
                ctx.emit(("timer".to_string(), at_end))
            }
        }
    }

    fn on_window_expiration(
        &mut self,
        _key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let timer_ran = state.timer_ran.read()?.unwrap_or(false);
        let fire_ok = ctx
            .fire_timestamp()
            .is_some_and(|fire| fire >= Instant::END_OF_GLOBAL_WINDOW && fire < Instant::MAX);
        let hold_ok = ctx.timestamp() == Instant::END_OF_GLOBAL_WINDOW;
        ctx.emit(("expiration".to_string(), timer_ran && fire_ok && hold_ok))
    }
}

/// Event-time timer family of [`AlignedTimerDoFn`].
#[derive(Timers)]
pub enum AlignedTimer {
    #[timer(event_time)]
    Snap,
}

/// Sets an event-time timer with `.with_align(period).after(offset)` and emits `(3, ts)` on
/// the element and `(42, ts)` when the timer fires.
#[derive(Clone)]
pub struct AlignedTimerDoFn {
    pub period: Duration,
    pub offset: Duration,
}

impl StatefulDoFn for AlignedTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = (i64, Instant);
    type State = ();
    type Timer = AlignedTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _val: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(AlignedTimer::Snap)
            .with_align(self.period)
            .after(self.offset)?;
        let ts = ctx.timestamp();
        ctx.emit((3, ts))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        _key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            AlignedTimer::Snap => {
                let ts = ctx.timestamp();
                ctx.emit((42, ts))
            }
        }
    }
}
