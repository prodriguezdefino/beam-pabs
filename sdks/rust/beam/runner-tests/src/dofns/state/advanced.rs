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

//! Multimap, window expiration, ordered-list range, and time-sorted stateful DoFns.

use beam::prelude::*;

use super::{OrderedListLogState, PLAYERS};

/// The multimap cell of [`MultimapScoresDoFn`] and [`MultimapMutateDoFn`]: the scores of
/// each player.
#[derive(State)]
pub struct MultimapScoresState {
    pub scores: MultimapState<String, i64>,
}

/// Formats the entries of `scores` as `alice=10+20,bob=5`, with keys and values sorted.
fn sorted_entries(scores: &MultimapState<String, i64>) -> Result<String> {
    let mut entries = scores.entries()?;
    entries.sort();
    Ok(entries
        .into_iter()
        .map(|(player, mut points)| {
            points.sort_unstable();
            let points: Vec<String> = points.iter().map(i64::to_string).collect();
            format!("{player}={}", points.join("+"))
        })
        .collect::<Vec<_>>()
        .join(","))
}

#[derive(Timers)]
pub enum MultimapScoresTimer {
    #[timer(event_time, id = "report")]
    Report,
}

/// Adds every score of a player to a `MultimapState`. A timer in a later bundle reads the
/// committed entries back.
#[derive(Clone)]
pub struct MultimapScoresDoFn;

impl StatefulDoFn for MultimapScoresDoFn {
    type Key = String;
    type Value = (String, i64);
    type Out = String;
    type State = MultimapScoresState;
    type Timer = MultimapScoresTimer;

    fn process_element(
        &mut self,
        _team: &Self::Key,
        (player, points): Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.scores.put(&player, &points)?;
        ctx.timer(MultimapScoresTimer::Report)
            .at(Instant::from_millis(1_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        team: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            MultimapScoresTimer::Report => {
                let ghost = "ghost".to_string();
                ctx.emit(format!(
                    "{team}|{}|ghost:{}:{}",
                    sorted_entries(&state.scores)?,
                    state.scores.contains_key(&ghost)?,
                    state.scores.get(&ghost)?.len()
                ))
            }
        }
    }
}

#[derive(Debug, Timers)]
pub enum MultimapMutateTimer {
    #[timer(event_time, id = "mutate")]
    Mutate,
    #[timer(event_time, id = "verify")]
    Verify,
}

/// Writes scores in `process_element`, changes them in the `mutate` timer and reads them
/// back in the `verify` timer, each in its own bundle.
///
/// The `mutate` timer removes `alice` and `ghost` from `teamA` and then adds a new score for
/// `alice`. It clears every other team and then adds a score for `dave`.
#[derive(Clone)]
pub struct MultimapMutateDoFn;

impl StatefulDoFn for MultimapMutateDoFn {
    type Key = String;
    type Value = (String, i64);
    type Out = String;
    type State = MultimapScoresState;
    type Timer = MultimapMutateTimer;

    fn process_element(
        &mut self,
        _team: &Self::Key,
        (player, points): Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.scores.put(&player, &points)?;
        ctx.timer(MultimapMutateTimer::Mutate)
            .at(Instant::from_millis(1_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        team: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            MultimapMutateTimer::Mutate => {
                ctx.emit(format!("before:{team}|{}", sorted_entries(&state.scores)?))?;
                match team.as_str() {
                    "teamA" => {
                        state.scores.remove(&"alice".to_string())?;
                        state.scores.remove(&"ghost".to_string())?;
                        state.scores.put(&"alice".to_string(), &99)?;
                    }
                    _ => {
                        state.scores.clear()?;
                        state.scores.put(&"dave".to_string(), &1)?;
                    }
                }
                ctx.timer(MultimapMutateTimer::Verify)
                    .at(Instant::from_millis(2_000))
            }
            MultimapMutateTimer::Verify => ctx.emit(format!(
                "after:{team}|{}|alice:{}",
                sorted_entries(&state.scores)?,
                state.scores.contains_key(&"alice".to_string())?
            )),
        }
    }
}

/// The buffer of [`SumOnWindowExpirationDoFn`].
#[derive(State)]
pub struct BufferedValues {
    pub buffer: BagState<i64>,
}

/// Buffers the values of each key and window, and emits their sum when the window expires.
#[derive(Clone)]
pub struct SumOnWindowExpirationDoFn;

impl StatefulDoFn for SumOnWindowExpirationDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = BufferedValues;
    type Timer = NoTimers;
    const ON_WINDOW_EXPIRATION: bool = true;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        value: Self::Value,
        state: &mut Self::State,
        _ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.buffer.append(&value)
    }

    fn on_window_expiration(
        &mut self,
        key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let values = state.buffer.read()?;
        if values.is_empty() {
            Ok(())
        } else {
            ctx.emit((key.clone(), values.into_iter().sum()))
        }
    }
}

/// The cell of [`SameIdCounterDoFn`] and [`SameIdStepDoFn`]. Both DoFns use the id `foo`.
#[derive(State)]
pub struct SameIdState {
    #[state(id = "foo")]
    pub value: ValueState<i64>,
}

/// Emits the number of elements that it saw before for the key, under the key `sizzle`.
#[derive(Clone)]
pub struct SameIdCounterDoFn;

impl StatefulDoFn for SameIdCounterDoFn {
    type Key = String;
    type Value = i64;
    type Out = (String, i64);
    type State = SameIdState;
    type Timer = NoTimers;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let current = state.value.read()?.unwrap_or(0);
        state.value.write(&(current + 1))?;
        ctx.emit(("sizzle".to_string(), current))
    }
}

/// Emits 13 for the first element of a key, and 13 more for each next element.
#[derive(Clone)]
pub struct SameIdStepDoFn;

impl StatefulDoFn for SameIdStepDoFn {
    type Key = String;
    type Value = i64;
    type Out = i64;
    type State = SameIdState;
    type Timer = NoTimers;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let current = state.value.read()?.unwrap_or(13);
        state.value.write(&(current + 13))?;
        ctx.emit(current)
    }
}

/// The outputs of [`StatefulParityDoFn`]: one PCollection per variant.
#[derive(Outputs)]
pub enum StateParity {
    Evens(i64),
    Odds(i64),
}

/// Counts the elements of each key, and sends each count to the output of its parity.
#[derive(Clone)]
pub struct StatefulParityDoFn;

impl StatefulDoFn for StatefulParityDoFn {
    type Key = String;
    type Value = i64;
    type Out = StateParity;
    type State = SameIdState;
    type Timer = NoTimers;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        _value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let current = state.value.read()?.unwrap_or(0);
        state.value.write(&(current + 1))?;
        match current % 2 {
            0 => ctx.emit(StateParity::Evens(current)),
            _ => ctx.emit(StateParity::Odds(current)),
        }
    }
}

/// Removes every key of a committed `MultimapState` in the `mutate` timer, and checks both
/// `keys` and `entries` in the same bundle and in the `verify` timer of a later bundle.
#[derive(Clone)]
pub struct MultimapRemoveAllDoFn;

impl StatefulDoFn for MultimapRemoveAllDoFn {
    type Key = String;
    type Value = (String, i64);
    type Out = String;
    type State = MultimapScoresState;
    type Timer = MultimapMutateTimer;

    fn process_element(
        &mut self,
        _team: &Self::Key,
        (player, points): Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.scores.put(&player, &points)?;
        ctx.timer(MultimapMutateTimer::Mutate)
            .at(Instant::from_millis(1_000))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        team: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            MultimapMutateTimer::Mutate => {
                let mut players = state.scores.keys()?;
                players.sort();
                let empty_after = players
                    .iter()
                    .map(|player| {
                        state.scores.remove(player)?;
                        let empty =
                            state.scores.keys()?.is_empty() && state.scores.entries()?.is_empty();
                        Ok(format!("{player}={empty}"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                ctx.timer(MultimapMutateTimer::Verify)
                    .at(Instant::from_millis(2_000))?;
                ctx.emit(format!(
                    "mutate:{team}|empty_after:{}",
                    empty_after.join(",")
                ))
            }
            MultimapMutateTimer::Verify => {
                let present = PLAYERS
                    .map(String::from)
                    .iter()
                    .map(|player| state.scores.contains_key(player))
                    .collect::<Result<Vec<_>>>()?;
                let empty = state.scores.keys()?.is_empty() && state.scores.entries()?.is_empty();
                ctx.emit(format!(
                    "verify:{team}|empty:{empty}|any_key:{}",
                    present.contains(&true)
                ))
            }
        }
    }
}

/// Adds each event to an ordered list, and reads four ranges when the window expires.
#[derive(Clone)]
pub struct OrderedListRangeDoFn;

impl StatefulDoFn for OrderedListRangeDoFn {
    type Key = String;
    type Value = (i64, String);
    type Out = Vec<(i64, String)>;
    type State = OrderedListLogState;
    type Timer = NoTimers;
    const ON_WINDOW_EXPIRATION: bool = true;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        (timestamp, value): Self::Value,
        state: &mut Self::State,
        _ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.events.add(Instant::from_millis(timestamp), &value)
    }

    fn on_window_expiration(
        &mut self,
        _key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        [(0, 12), (0, 13), (13, 53), (52, 98)]
            .into_iter()
            .try_for_each(|(start, end)| {
                let range = Instant::from_millis(start)..Instant::from_millis(end);
                let events = state
                    .events
                    .read_range(range)?
                    .into_iter()
                    .map(|(ts, value)| (ts.as_millis(), value))
                    .collect();
                ctx.emit(events)
            })
    }
}

/// The cell of [`TimeSortedDeltaDoFn`].
#[derive(State)]
pub struct LastValueState {
    pub last: ValueState<i64>,
}

/// Requires time-sorted input and emits the difference from the value before it.
///
/// The first value of a key gives 1. When each value is its timestamp in milliseconds and
/// no value is missing, every output is 1.
#[derive(Clone)]
pub struct TimeSortedDeltaDoFn;

impl StatefulDoFn for TimeSortedDeltaDoFn {
    type Key = String;
    type Value = i64;
    type Out = i64;
    type State = LastValueState;
    type Timer = NoTimers;
    const REQUIRES_TIME_SORTED_INPUT: bool = true;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        value: Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let last = state.last.read()?.unwrap_or(value - 1);
        state.last.write(&value)?;
        ctx.emit(value - last)
    }
}

/// Event-time timer of [`OrderedListRangeDeleteDoFn`].
#[derive(Timers)]
pub enum OrderedListDeleteTimer {
    #[timer(event_time)]
    Delete,
}

/// Adds timestamped events to an ordered list, clears `[0, 43 ms)` when its 42 ms timer fires,
/// and emits the remaining entries when the window expires.
#[derive(Clone)]
pub struct OrderedListRangeDeleteDoFn;

impl StatefulDoFn for OrderedListRangeDeleteDoFn {
    type Key = String;
    type Value = (i64, String);
    type Out = (i64, String);
    type State = OrderedListLogState;
    type Timer = OrderedListDeleteTimer;
    const ON_WINDOW_EXPIRATION: bool = true;

    fn process_element(
        &mut self,
        _key: &Self::Key,
        (timestamp, value): Self::Value,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state.events.add(Instant::from_millis(timestamp), &value)?;
        ctx.timer(OrderedListDeleteTimer::Delete)
            .at(Instant::from_millis(42))
    }

    fn on_timer(
        &mut self,
        timer: Self::Timer,
        _key: &Self::Key,
        state: &mut Self::State,
        _ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        match timer {
            OrderedListDeleteTimer::Delete => state
                .events
                .clear_range(Instant::EPOCH..Instant::from_millis(43)),
        }
    }

    fn on_window_expiration(
        &mut self,
        _key: &Self::Key,
        state: &mut Self::State,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        state
            .events
            .read()?
            .into_iter()
            .try_for_each(|(ts, value)| ctx.emit((ts.as_millis(), value)))
    }
}

/// The state of [`WriteIfAbsentDoFn`]. The field names are the state ids.
#[derive(State)]
pub struct WriteIfAbsentState {
    pub values: MapState<String, i64>,
    pub keys: SetState<String>,
    pub count: ValueState<i64>,
}

/// Writes each value with `put_if_absent` (key `a`) or `compute_if_absent` (other keys), and
/// each key with `insert_if_absent`. After the fourth element, emits `key=value` for each map
/// entry and `set=` with the keys of the set.
#[derive(Clone)]
pub struct WriteIfAbsentDoFn;

impl StatefulDoFn for WriteIfAbsentDoFn {
    type Key = String;
    type Value = (String, i64);
    type Out = String;
    type State = WriteIfAbsentState;
    type Timer = NoTimers;

    fn process_element(
        &mut self,
        _key: &String,
        (key, value): (String, i64),
        state: &mut WriteIfAbsentState,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> Result {
        let _previous = if key == "a" {
            state.values.put_if_absent(&key, &value)?
        } else {
            state.values.compute_if_absent(&key, |_| value)?
        };
        state.keys.insert_if_absent(&key)?;
        let count = state.count.read()?.unwrap_or(0) + 1;
        state.count.write(&count)?;
        if count < 4 {
            return Ok(());
        }
        let mut entries = state.values.entries()?;
        entries.sort();
        entries
            .into_iter()
            .try_for_each(|(key, value)| ctx.emit(format!("{key}={value}")))?;
        let mut keys = state.keys.read()?;
        keys.sort();
        ctx.emit(format!("set={}", keys.join("+")))
    }
}
