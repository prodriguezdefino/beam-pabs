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

//! The exactly-once writer of an unbounded input: each shard appends to a buffered stream at
//! offsets that state keeps, and a timer flushes the rows after the bundle commits.

use std::sync::Arc;
use std::time::Duration;

use beam::coders::DefaultCoder;
use beam::destinations::{ResolveBytesFn, ResolveCache, with_destination};
use beam::schema::{Row, Schema};
use beam::transforms::{ProcessContext, State, StatefulContext, StatefulDoFn, Timers, ValueState};
use beam::values::{AnySideInput, SingletonView};
use beam_io_arrow::EncodedBatch;
use google_cloud_bigquery::client::Write;

use super::buffered_pool::{BufferedStreamPool, TimerAction};
use super::encode::{Encoder, LazyEncoder};
use super::projection::Selection;
use super::table::{Destination, ResolvedTable, TableLoader};

pub use super::buffered_pool::{StreamState, StreamStateCoder};

/// The state of a shard.
#[derive(State)]
pub struct ShardState {
    /// The buffered stream of the shard.
    pub(super) stream: ValueState<StreamState>,
}

/// The timers of a shard.
#[derive(Timers)]
pub enum ShardTimer {
    /// Flushes the rows after the last flush, or finalizes an idle stream.
    #[timer(processing_time, id = "flush")]
    Flush,
    /// Flushes and finalizes the stream at the end of the global window.
    #[timer(event_time, id = "expiry")]
    Expiry,
}

/// Target-specific key, encoder lookup, and rejection formatting for [`WriteBufferedFn`].
pub trait BufferedTarget: Clone + Send + Sync + 'static {
    type Key: DefaultCoder + Clone;
    type Resolved;

    fn shard(key: &Self::Key) -> &i64;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        Vec::new()
    }

    fn start_bundle(&mut self) -> beam::Result {
        Ok(())
    }

    fn resolve(
        &mut self,
        key: &Self::Key,
        ctx: &ProcessContext<'_, Row>,
    ) -> beam::Result<Self::Resolved>;

    fn encoder(resolved: &Self::Resolved) -> &(Encoder, String);

    fn format_rejected(&self, row: Row, resolved: &Self::Resolved) -> beam::Result<Row>;
}

/// Static destination target for [`WriteBufferedFn`], keyed by shard `i64`.
#[derive(Clone)]
pub struct StaticTarget {
    encoder: LazyEncoder,
}

impl BufferedTarget for StaticTarget {
    type Key = i64;
    type Resolved = Arc<(Encoder, String)>;

    fn shard(key: &i64) -> &i64 {
        key
    }

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        vec![self.encoder.side_input()]
    }

    fn resolve(
        &mut self,
        _key: &i64,
        ctx: &ProcessContext<'_, Row>,
    ) -> beam::Result<Self::Resolved> {
        self.encoder.get_or_init(ctx)
    }

    fn encoder(resolved: &Self::Resolved) -> &(Encoder, String) {
        resolved
    }

    fn format_rejected(&self, row: Row, _resolved: &Self::Resolved) -> beam::Result<Row> {
        Ok(row)
    }
}

/// Routed destination target for [`WriteBufferedFn`], keyed by `(key_bytes, shard)`.
pub struct RoutedTarget {
    tables: TableLoader,
    names: ResolveCache<ResolvedTable>,
    routed_errors: Arc<Schema>,
}

impl Clone for RoutedTarget {
    fn clone(&self) -> Self {
        Self {
            tables: self.tables.clone(),
            names: self.names.clone(),
            routed_errors: Arc::clone(&self.routed_errors),
        }
    }
}

impl BufferedTarget for RoutedTarget {
    type Key = (Vec<u8>, i64);
    type Resolved = (Arc<(Encoder, String)>, Arc<ResolvedTable>);

    fn shard((_, shard): &(Vec<u8>, i64)) -> &i64 {
        shard
    }

    fn start_bundle(&mut self) -> beam::Result {
        self.names.start_bundle();
        Ok(())
    }

    fn resolve(
        &mut self,
        (key_bytes, _): &(Vec<u8>, i64),
        _ctx: &ProcessContext<'_, Row>,
    ) -> beam::Result<Self::Resolved> {
        let table = self.names.get(key_bytes)?.name;
        let encoder = self.tables.load(&table)?;
        Ok((encoder, table))
    }

    fn encoder((encoder, _): &Self::Resolved) -> &(Encoder, String) {
        encoder
    }

    fn format_rejected(&self, row: Row, (_, table): &Self::Resolved) -> beam::Result<Row> {
        with_destination(&self.routed_errors, row, &table.spec)
    }
}

/// Appends each batch of a shard to the buffered stream of that shard, at the offset in state,
/// and flushes committed rows on a processing-time timer.
///
/// The runner commits the new offset with the bundle. A timer set in the bundle fires only
/// after that commit, so its flush makes only committed rows visible. A retried bundle finds
/// its offset written: it flushes the rows before that offset, which committed bundles wrote,
/// finalizes the stream and appends to a new one. The rows of the failed attempt stay in the
/// old stream, after the flushed offset, so nobody reads them.
///
/// The flush timer fires `frequency` after the first append to an idle stream. Once it
/// flushes the committed rows it schedules an idle check, and finalizes the stream if no
/// append came. A timer at the end of the global window flushes and finalizes the stream when
/// the pipeline drains.
pub struct WriteBufferedFn<T = StaticTarget> {
    target: T,
    frequency: Duration,
    pool: BufferedStreamPool,
}

impl WriteBufferedFn<StaticTarget> {
    pub fn new(
        destination: SingletonView<Destination>,
        selection: Arc<Selection>,
        errors: Arc<Schema>,
        client: Option<Arc<Write>>,
        frequency: Duration,
        append_timeout: Duration,
    ) -> Self {
        Self {
            target: StaticTarget {
                encoder: LazyEncoder::new(destination, selection, errors),
            },
            frequency,
            pool: BufferedStreamPool::new(client, append_timeout),
        }
    }
}

impl WriteBufferedFn<RoutedTarget> {
    pub fn routed(
        tables: TableLoader,
        resolve: ResolveBytesFn<ResolvedTable>,
        routed_errors: Arc<Schema>,
        client: Option<Arc<Write>>,
        frequency: Duration,
        append_timeout: Duration,
    ) -> Self {
        Self {
            target: RoutedTarget {
                tables,
                names: ResolveCache::new(resolve),
                routed_errors,
            },
            frequency,
            pool: BufferedStreamPool::new(client, append_timeout),
        }
    }
}

impl<T> WriteBufferedFn<T> {
    /// Flushes the committed rows of `state` and finalizes its stream. Fails if BigQuery does
    /// not confirm that every committed row is visible.
    pub fn retire(&mut self, encoder: &(Encoder, String), state: &StreamState) -> beam::Result {
        self.pool.retire(encoder, state)
    }
}

/// Each copy starts with no writers and fresh target state.
impl<T: Clone> Clone for WriteBufferedFn<T> {
    fn clone(&self) -> Self {
        Self {
            target: self.target.clone(),
            frequency: self.frequency,
            pool: BufferedStreamPool::new(self.pool.client.clone(), self.pool.append_timeout),
        }
    }
}

impl<T: BufferedTarget> StatefulDoFn for WriteBufferedFn<T> {
    type Key = T::Key;
    type Value = EncodedBatch;
    type Out = Row;
    type State = ShardState;
    type Timer = ShardTimer;

    fn side_inputs(&self) -> Vec<&dyn AnySideInput> {
        self.target.side_inputs()
    }

    fn start_bundle(&mut self) -> beam::Result {
        self.target.start_bundle()
    }

    fn process_element(
        &mut self,
        key: &T::Key,
        batch: EncodedBatch,
        cells: &mut ShardState,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> beam::Result {
        let resolved = self.target.resolve(key, ctx)?;
        let window_max = ctx.window()?.max_timestamp();
        let outcome = self.pool.append_batch(
            T::shard(key),
            T::encoder(&resolved),
            batch,
            cells,
            self.frequency,
            window_max,
        )?;
        for row in outcome.rejected {
            ctx.emit(self.target.format_rejected(row, &resolved)?)?;
        }
        if let Some(dur) = outcome.flush_after {
            ctx.timer(ShardTimer::Flush).after(dur)?;
        }
        if let Some(ts) = outcome.expiry_at {
            ctx.timer(ShardTimer::Expiry).at(ts)?;
        }
        Ok(())
    }

    fn on_timer(
        &mut self,
        timer: ShardTimer,
        key: &T::Key,
        cells: &mut ShardState,
        ctx: &mut StatefulContext<'_, Self>,
    ) -> beam::Result {
        let Some(state) = cells.stream.read()? else {
            return Ok(());
        };
        let resolved = self.target.resolve(key, ctx)?;
        match self
            .pool
            .handle_timer(timer, T::encoder(&resolved), state, cells)?
        {
            TimerAction::ScheduleFlush(dur) => ctx.timer(ShardTimer::Flush).after(dur),
            TimerAction::ClearExpiry => ctx.timer(ShardTimer::Expiry).clear(),
            TimerAction::ClearFlush => ctx.timer(ShardTimer::Flush).clear(),
        }
    }
}
