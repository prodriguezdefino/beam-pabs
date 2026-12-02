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

//! Stateful DoFns that check timer firing order, looping timers and time-sorted input.

use std::time::Duration;

use beam::prelude::*;

/// Records fired timer tags in firing order for [`TimerStrictOrderingDoFn`].
#[derive(State)]
pub struct TimerOrderState {
    pub fired: ValueState<Vec<String>>,
}

/// Dynamic event-time timer family for [`TimerStrictOrderingDoFn`].
#[derive(Timers)]
pub enum TimerOrderTimer {
    #[timer(event_time)]
    Step(String),
}

/// Sets three event-time timers out of timestamp order and records the firing sequence.
#[derive(Clone)]
pub struct TimerStrictOrderingDoFn;

impl StatefulDoFn for TimerStrictOrderingDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, String);
    type State = TimerOrderState;
    type Timer = TimerOrderTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _val: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(TimerOrderTimer::Step("t3000".to_string()))
            .at(Instant::from_millis(3_000))?;
        ctx.timer(TimerOrderTimer::Step("t1000".to_string()))
            .at(Instant::from_millis(1_000))?;
        ctx.timer(TimerOrderTimer::Step("t2000".to_string()))
            .at(Instant::from_millis(2_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            TimerOrderTimer::Step(tag) => {
                let fire_ts = ctx
                    .fire_timestamp()
                    .ok_or("missing fire timestamp in on_timer")?;
                let mut steps = state.fired.read()?.unwrap_or_default();
                steps.push(format!("{tag}@{}", fire_ts.as_millis()));
                if tag == "t3000" {
                    state.fired.clear()?;
                    ctx.emit((key.clone(), steps.join("->")))
                } else {
                    state.fired.write(&steps)
                }
            }
        }
    }
}

/// Holds the remaining loop iterations for [`TimerLoopingDoFn`].
#[derive(State)]
pub struct TimerLoopState {
    pub remaining: ValueState<i64>,
}

/// Event-time timer family that rearms itself in [`TimerLoopingDoFn`].
#[derive(Timers)]
pub enum TimerLoopTimer {
    #[timer(event_time)]
    Tick,
}

/// Rearms an event-time timer from `on_timer` until the remaining count reaches zero.
#[derive(Clone)]
pub struct TimerLoopingDoFn;

impl StatefulDoFn for TimerLoopingDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = TimerLoopState;
    type Timer = TimerLoopTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        count: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.remaining.write(&count)?;
        ctx.timer(TimerLoopTimer::Tick)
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
            TimerLoopTimer::Tick => {
                let Some(remaining) = state.remaining.read()? else {
                    return Ok(());
                };
                let fire_ts = ctx
                    .fire_timestamp()
                    .ok_or("missing fire timestamp in on_timer")?;
                ctx.emit(format!("{key}:step={remaining}:ts={}", fire_ts.as_millis()))?;
                if remaining > 1 {
                    state.remaining.write(&(remaining - 1))?;
                    ctx.timer(TimerLoopTimer::Tick)
                        .at(fire_ts + Duration::from_secs(1))?;
                } else {
                    state.remaining.clear()?;
                }
                Ok(())
            }
        }
    }
}

/// Tracks the last timestamp and received values for [`TimeSortedInputDoFn`].
#[derive(State)]
pub struct TimeSortedState {
    pub last_timestamp: ValueState<i64>,
    pub values: ValueState<Vec<i64>>,
}

/// Event-time flush timer for [`TimeSortedInputDoFn`].
#[derive(Timers)]
pub enum TimeSortedTimer {
    #[timer(event_time)]
    Flush,
}

/// Declares `REQUIRES_TIME_SORTED_INPUT` and checks that timestamps arrive in order per key.
#[derive(Clone)]
pub struct TimeSortedInputDoFn;

impl StatefulDoFn for TimeSortedInputDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, Vec<i64>);
    type State = TimeSortedState;
    type Timer = TimeSortedTimer;

    const REQUIRES_TIME_SORTED_INPUT: bool = true;

    fn process_element(
        &mut self,
        key: &Self::Key,
        val: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let ts = ctx.timestamp().as_millis();
        if let Some(prev_ts) = state.last_timestamp.read()?
            && ts < prev_ts
        {
            return Err(format!("key {key} received timestamp {ts} after {prev_ts}").into());
        }
        state.last_timestamp.write(&ts)?;
        let mut values = state.values.read()?.unwrap_or_default();
        values.push(val);
        state.values.write(&values)?;
        ctx.timer(TimeSortedTimer::Flush)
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
            TimeSortedTimer::Flush => {
                if let Some(values) = state.values.read()? {
                    state.last_timestamp.clear()?;
                    state.values.clear()?;
                    ctx.emit((key.clone(), values))?;
                }
                Ok(())
            }
        }
    }
}

/// The number of firings of [`TimerPingPongDoFn`] for each key.
#[derive(State)]
pub struct PingPongState {
    pub fired: ValueState<i64>,
}

/// Two event-time timers that set each other, for [`TimerPingPongDoFn`].
#[derive(Timers)]
pub enum PingPongTimer {
    #[timer(event_time)]
    Ping,
    #[timer(event_time)]
    Pong,
}

/// Sets `Ping` at 1 s. Each firing sets the other timer one second later, until `firings`
/// timers fired for the key.
#[derive(Clone)]
pub struct TimerPingPongDoFn {
    pub firings: i64,
}

impl StatefulDoFn for TimerPingPongDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = PingPongState;
    type Timer = PingPongTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(PingPongTimer::Ping)
            .at(Instant::from_millis(1_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let fire_ts = ctx
            .fire_timestamp()
            .ok_or("missing fire timestamp in on_timer")?;
        let fired = state.fired.read()?.unwrap_or(0) + 1;
        state.fired.write(&fired)?;
        let (label, next) = match timer {
            PingPongTimer::Ping => ("ping", PingPongTimer::Pong),
            PingPongTimer::Pong => ("pong", PingPongTimer::Ping),
        };
        ctx.emit(format!("{key}:{label}@{}", fire_ts.as_millis()))?;
        if fired < self.firings {
            ctx.timer(next).at(fire_ts + Duration::from_secs(1))
        } else {
            Ok(())
        }
    }
}

/// The firing times that [`TimerFiringOrderDoFn`] saw for each key.
#[derive(State)]
pub struct FiringTimesState {
    pub fired: ValueState<Vec<i64>>,
}

/// One event-time timer for each element, tagged with the element timestamp.
#[derive(Timers)]
pub enum ElementTimer {
    #[timer(event_time)]
    At(String),
}

/// Sets a timer at the timestamp of each element and fails if the timers of a key fire out
/// of timestamp order. Emits the firing times after `expected` firings.
#[derive(Clone)]
pub struct TimerFiringOrderDoFn {
    pub expected: usize,
}

impl StatefulDoFn for TimerFiringOrderDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, Vec<i64>);
    type State = FiringTimesState;
    type Timer = ElementTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let ts = ctx.timestamp();
        ctx.timer(ElementTimer::At(ts.as_millis().to_string()))
            .at(ts)
    }

    fn on_timer(
        &mut self,
        _timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let fire_ts = ctx
            .fire_timestamp()
            .ok_or("missing fire timestamp in on_timer")?
            .as_millis();
        let mut fired = state.fired.read()?.unwrap_or_default();
        if let Some(last) = fired.last()
            && fire_ts < *last
        {
            return Err(format!("key {key}: timer at {fire_ts} fired after {fired:?}").into());
        }
        fired.push(fire_ts);
        if fired.len() == self.expected {
            state.fired.clear()?;
            ctx.emit((key.clone(), fired))
        } else {
            state.fired.write(&fired)
        }
    }
}
