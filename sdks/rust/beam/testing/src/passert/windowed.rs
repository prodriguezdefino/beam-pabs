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

//! Assertions about `(element, window)` pairs.

use std::fmt::{self, Debug};

use beam::Instant;
use beam::coders::DefaultCoder;
use beam::transforms::{ParDo, Windowed};
use beam::values::PCollection;
use beam::windowing::{BoundedWindow, IntervalWindow, is_globally_windowed};

use super::builder::PAssert;

/// Starts an assertion about `(element, window)` pairs: every element of `pcoll`,
/// paired with each [`IntervalWindow`] it is assigned to.
///
/// An element in several windows (for instance sliding windows) appears once per
/// window. Pane information is not included; combine [`PAssert::in_final_pane`] and
/// friends with [`that`](super::that) for that.
///
/// Adds a step reading each element's windows. It fails the pipeline if an element is
/// in the global window or its windows are not interval windows. A `pcoll` in the global
/// window is a construction error, so an empty `pcoll` cannot pass.
///
/// ```no_run
/// # use beam::prelude::*;
/// # use beam_testing::{TestPipeline, passert};
/// # fn example(p: &TestPipeline, counts: &PCollection<(String, i64)>) {
/// passert::that_windowed("PAssert", counts).contains_in_any_order([
///     (("a".to_string(), 2), IntervalWindow::new(Instant::from_millis(0), Instant::from_millis(10_000))),
///     (("a".to_string(), 1), IntervalWindow::new(Instant::from_millis(10_000), Instant::from_millis(20_000))),
/// ]);
/// # }
/// ```
#[must_use = "an assertion checks nothing until a method such as `contains_in_any_order` is called"]
pub fn that_windowed<T: DefaultCoder>(
    name: impl Into<String>,
    pcoll: &PCollection<T>,
) -> WindowedAssert<T> {
    // Each check adds the step in its own name scope, so two assertions do not collide.
    let input = pcoll.clone();
    let reify = move || {
        // An empty input never runs the step below, so reject the global window here.
        if is_globally_windowed(&input) {
            input.pipeline().record_invalid_construction(
                "that_windowed needs a windowed input, but the input is in the global window",
            );
        }
        input.apply(
            "ReifyWindows",
            ParDo::from_fn(
                move |Windowed {
                          value: element,
                          window,
                      }: Windowed<T>,
                      ctx| {
                    let BoundedWindow::Interval(w) = window else {
                        return Err(
                            "ReifyWindows: the element is in the global window; window and pane \
                             selection only apply to interval-windowed collections, such as the \
                             output of a windowed aggregation"
                                .into(),
                        );
                    };
                    ctx.emit((element, (w.start, w.end)))
                },
            ),
        )
    };
    WindowedAssert {
        inner: PAssert::reading(name, pcoll, reify),
    }
}

/// An assertion about `(element, window)` pairs, built by [`that_windowed`].
pub struct WindowedAssert<T> {
    inner: PAssert<(T, (Instant, Instant))>,
}

impl<T> Clone for WindowedAssert<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: 'static> Debug for WindowedAssert<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WindowedAssert")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<T: DefaultCoder> WindowedAssert<T> {
    /// Asserts that the collection holds exactly the `(element, window)` pairs
    /// `expected`, in any order.
    pub fn contains_in_any_order<I>(self, expected: I) -> Self
    where
        I: IntoIterator<Item = (T, IntervalWindow)>,
        T: PartialEq + Debug,
    {
        let expected: Vec<(T, (Instant, Instant))> = expected
            .into_iter()
            .map(|(e, w)| (e, (w.start, w.end)))
            .collect();
        Self {
            inner: self.inner.contains_in_any_order(expected),
        }
    }

    /// Asserts that `check` accepts every `(element, window)` pair at once.
    pub fn satisfies<F>(self, check: F) -> Self
    where
        F: Fn(&[(T, IntervalWindow)]) -> beam::Result + Send + Sync + 'static,
    {
        let inner = self.inner.apply_owned_check(move |pairs| {
            let pairs: Vec<(T, IntervalWindow)> = pairs
                .into_iter()
                .map(|(e, (start, end))| (e, IntervalWindow::new(start, end)))
                .collect();
            check(&pairs)
        });
        Self { inner }
    }
}
