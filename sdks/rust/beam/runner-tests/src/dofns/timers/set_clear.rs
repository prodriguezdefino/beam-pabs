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

//! Stateful DoFns that set, reset and clear timers, including timers with dynamic tags.

use std::time::Duration;

use beam::prelude::*;

/// Collects the tags of fired dynamic timers for [`DynamicTimerDoFn`].
#[derive(State)]
pub struct DynamicTimerState {
    pub tags: BagState<String>,
}

/// A dynamic-tag timer family and a summary timer family for [`DynamicTimerDoFn`].
#[derive(Timers)]
pub enum DynamicTimer {
    #[timer(event_time)]
    Action(String),
    #[timer(event_time)]
    Summary,
}

/// Sets three tagged timers, clears one before it fires, and emits the surviving tags.
#[derive(Clone)]
pub struct DynamicTimerDoFn;

impl StatefulDoFn for DynamicTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = DynamicTimerState;
    type Timer = DynamicTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _val: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(DynamicTimer::Action("keep_a".to_string()))
            .at(Instant::from_millis(1_000))?;
        ctx.timer(DynamicTimer::Action("cancel_b".to_string()))
            .at(Instant::from_millis(1_500))?;
        ctx.timer(DynamicTimer::Action("keep_c".to_string()))
            .at(Instant::from_millis(2_000))?;
        ctx.timer(DynamicTimer::Action("cancel_b".to_string()))
            .clear()?;
        ctx.timer(DynamicTimer::Summary)
            .at(Instant::from_millis(3_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            DynamicTimer::Action(tag) => state.tags.append(&tag),
            DynamicTimer::Summary => {
                let mut tags = state.tags.read()?;
                tags.sort();
                state.tags.clear()?;
                ctx.emit(format!("{key}:{}", tags.join("+")))
            }
        }
    }
}

/// Buffers per-key totals until a processing-time timer flushes them.
#[derive(State)]
pub struct ProcessingTimeState {
    pub pending: ValueState<i64>,
}

/// Processing-time flush timer for [`ProcessingTimeTimerDoFn`].
#[derive(Timers)]
pub enum ProcessingTimeTimer {
    #[timer(processing_time)]
    Flush,
}

/// Accumulates values per key and flushes them from a processing-time timer one second later.
#[derive(Clone)]
pub struct ProcessingTimeTimerDoFn;

impl StatefulDoFn for ProcessingTimeTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = ProcessingTimeState;
    type Timer = ProcessingTimeTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        val: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let next = state.pending.read()?.unwrap_or(0) + val;
        state.pending.write(&next)?;
        ctx.timer(ProcessingTimeTimer::Flush)
            .after(Duration::from_secs(1))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            ProcessingTimeTimer::Flush => {
                if let Some(total) = state.pending.read()? {
                    state.pending.clear()?;
                    ctx.emit((key.clone(), total))?;
                }
                Ok(())
            }
        }
    }
}

/// The number of elements of each key, for the DoFns that reset a timer per element.
#[derive(State)]
pub struct ElementCountState {
    pub count: ValueState<i64>,
}

/// Event-time timer of [`EventTimeTimerResetDoFn`].
#[derive(Timers)]
pub enum EventTimeResetTimer {
    #[timer(event_time)]
    Fire,
}

/// Sets its timer twice for each element. The last time, `count` seconds, replaces the
/// earlier ones, so the timer fires once for each key.
#[derive(Clone)]
pub struct EventTimeTimerResetDoFn;

impl StatefulDoFn for EventTimeTimerResetDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ElementCountState;
    type Timer = EventTimeResetTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let count = state.count.read()?.unwrap_or(0) + 1;
        state.count.write(&count)?;
        ctx.timer(EventTimeResetTimer::Fire)
            .at(Instant::from_millis(9_000))?;
        ctx.timer(EventTimeResetTimer::Fire)
            .at(Instant::from_millis(count * 1_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            EventTimeResetTimer::Fire => {
                let fire_ts = ctx
                    .fire_timestamp()
                    .ok_or("missing fire timestamp in on_timer")?;
                let count = state.count.read()?.unwrap_or(0);
                ctx.emit(format!("{key}:count={count}@{}", fire_ts.as_millis()))
            }
        }
    }
}

/// Processing-time timer of [`ProcessingTimeTimerResetDoFn`].
#[derive(Timers)]
pub enum ProcessingTimeResetTimer {
    #[timer(processing_time)]
    Fire,
}

/// Sets its processing-time timer again for each element, so the timer fires once for each
/// key and sees the count of all elements.
#[derive(Clone)]
pub struct ProcessingTimeTimerResetDoFn;

impl StatefulDoFn for ProcessingTimeTimerResetDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ElementCountState;
    type Timer = ProcessingTimeResetTimer;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let count = state.count.read()?.unwrap_or(0) + 1;
        state.count.write(&count)?;
        ctx.timer(ProcessingTimeResetTimer::Fire)
            .after(Duration::from_secs(10))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            ProcessingTimeResetTimer::Fire => {
                let count = state.count.read()?.unwrap_or(0);
                ctx.emit(format!("{key}:count={count}"))
            }
        }
    }
}

/// A processing-time timer family with dynamic tags, for [`ProcessingTimerFamilyDoFn`].
#[derive(Timers)]
pub enum ProcessingTimerFamily {
    #[timer(processing_time)]
    Tick(String),
}

/// Sets the tags `a` and `b` of a processing-time family, and emits `key:tag` for each tag
/// that fires.
#[derive(Clone)]
pub struct ProcessingTimerFamilyDoFn;

impl StatefulDoFn for ProcessingTimerFamilyDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ();
    type Timer = ProcessingTimerFamily;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(ProcessingTimerFamily::Tick("a".to_string()))
            .after(Duration::from_secs(1))?;
        ctx.timer(ProcessingTimerFamily::Tick("b".to_string()))
            .after(Duration::from_secs(2))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            ProcessingTimerFamily::Tick(tag) => ctx.emit(format!("{key}:{tag}")),
        }
    }
}

/// Event-time timer of [`SetAndClearEventTimeTimerDoFn`].
#[derive(Timers)]
pub enum SetAndClearEventTimer {
    #[timer(event_time)]
    Cleared,
}

/// Sets and clears an event-time timer in `process_element`. Emits `fired:<key>` if it fires.
#[derive(Clone)]
pub struct SetAndClearEventTimeTimerDoFn;

impl StatefulDoFn for SetAndClearEventTimeTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ();
    type Timer = SetAndClearEventTimer;

    fn process_element(
        &mut self,
        key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(SetAndClearEventTimer::Cleared)
            .at(Instant::from_millis(1_000))?;
        ctx.timer(SetAndClearEventTimer::Cleared).clear()?;
        ctx.emit(format!("processed:{key}"))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            SetAndClearEventTimer::Cleared => ctx.emit(format!("fired:{key}")),
        }
    }
}

/// Event-time timers of [`ClearEventTimeTimerInTimerDoFn`].
#[derive(Timers)]
pub enum TwoEventTimers {
    #[timer(event_time)]
    First,
    #[timer(event_time)]
    Second,
}

/// Sets two event-time timers, and clears `Second` when `First` fires.
#[derive(Clone)]
pub struct ClearEventTimeTimerInTimerDoFn;

impl StatefulDoFn for ClearEventTimeTimerInTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ();
    type Timer = TwoEventTimers;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(TwoEventTimers::First)
            .at(Instant::from_millis(1_000))?;
        ctx.timer(TwoEventTimers::Second)
            .at(Instant::from_millis(2_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            TwoEventTimers::First => {
                ctx.timer(TwoEventTimers::Second).clear()?;
                ctx.emit(format!("{key}:first"))
            }
            TwoEventTimers::Second => ctx.emit(format!("{key}:second")),
        }
    }
}

/// Processing-time timer of [`SetAndClearProcessingTimeTimerDoFn`].
#[derive(Timers)]
pub enum SetAndClearProcessingTimer {
    #[timer(processing_time)]
    Cleared,
}

/// Sets and clears a processing-time timer in `process_element`.
#[derive(Clone)]
pub struct SetAndClearProcessingTimeTimerDoFn;

impl StatefulDoFn for SetAndClearProcessingTimeTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ();
    type Timer = SetAndClearProcessingTimer;

    fn process_element(
        &mut self,
        key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(SetAndClearProcessingTimer::Cleared)
            .after(Duration::from_secs(5))?;
        ctx.timer(SetAndClearProcessingTimer::Cleared).clear()?;
        ctx.emit(format!("processed:{key}"))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            SetAndClearProcessingTimer::Cleared => ctx.emit(format!("fired:{key}")),
        }
    }
}

/// Processing-time timers of [`ClearProcessingTimeTimerInTimerDoFn`].
#[derive(Timers)]
pub enum TwoProcessingTimers {
    #[timer(processing_time)]
    First,
    #[timer(processing_time)]
    Second,
}

/// Sets two processing-time timers, and clears `Second` when `First` fires.
#[derive(Clone)]
pub struct ClearProcessingTimeTimerInTimerDoFn;

impl StatefulDoFn for ClearProcessingTimeTimerInTimerDoFn {
    type Key = String;
    type Value = i64;
    type Out = String;
    type State = ();
    type Timer = TwoProcessingTimers;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        ctx.timer(TwoProcessingTimers::First)
            .after(Duration::from_secs(5))?;
        ctx.timer(TwoProcessingTimers::Second)
            .after(Duration::from_secs(10))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        key: &Self::Key,
        _state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            TwoProcessingTimers::First => {
                ctx.timer(TwoProcessingTimers::Second).clear()?;
                ctx.emit(format!("{key}:first"))
            }
            TwoProcessingTimers::Second => ctx.emit(format!("{key}:second")),
        }
    }
}
