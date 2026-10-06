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

//! Fault-tolerant, sharded, and rolling file writes.
//!
//! # How a write executes
//!
//! Elements go to uniquely named *temporary* files, which are renamed to their final names
//! after every temporary file of a window is written. So a failed or retried bundle can
//! leave orphaned temporary files, but never a partial or duplicated final file.
//!
//! ```text
//!             ┌─ fixed shards ── AssignShard ─ GroupByKey ─ WriteShards ─┐
//! input ──────┤                                                          ├─ Finalize ─ filenames
//!             └─ runner-chosen ─ WriteBundles ───────────────────────────┘
//! ```
//!
//! * **Fixed sharding** ([`with_num_shards`](WriteFiles::with_num_shards)) spreads elements
//!   round-robin over `n` shard keys; each shard of each window becomes one file.
//!   [`without_sharding`](WriteFiles::without_sharding) writes exactly the requested path.
//! * **Runner-chosen sharding** (default, `num_shards == 0`) writes one file per bundle and
//!   window, capped at [`DEFAULT_MAX_OPEN_WRITERS`](beam::destinations::DEFAULT_MAX_OPEN_WRITERS)
//!   open files per bundle.
//! * **Rolling** ([`with_max_records_per_file`](WriteFiles::with_max_records_per_file),
//!   [`with_max_bytes_per_file`](WriteFiles::with_max_bytes_per_file)) starts a new file
//!   when the current one reaches a limit, in either sharding mode.
//! * **Routed writes** ([`with_destination`](WriteFiles::with_destination),
//!   [`with_routed_input`](WriteFiles::with_routed_input)) resolve an output prefix for
//!   each key and write temporary files next to each prefix. Keys with the same prefix
//!   share one finalization.
//!
//! Finalization renames the files to [`FilenamePolicy::file_path`], by default
//! `prefix-SSSSS-of-NNNNN.ext`. Fixed shards keep their shard index. Otherwise the files of
//! each window and firing are numbered `0..n`. Two files with the same name are an error, not
//! an overwrite. Without windowed writes a static write finalizes once after the whole input
//! is written, so an empty input still produces its (empty) output files; a routed write
//! produces files only for destinations that receive elements.
//!
//! # Temporary files
//!
//! * **Unwindowed writes** delete all orphaned temporary files and the temporary
//!   directories after the last finalization.
//! * **Windowed writes** remove only their own finalized temporary files, and remove the
//!   temporary directory only when empty, to avoid races with concurrent bundles. Failed
//!   bundles can leave orphaned files.
//!
//! The temporary directory name holds the random run ID of the job, so two runs with the
//! same job name do not share it.
//!
//! For windowed writes to object stores such as `gs://` or `s3://`, use a dedicated
//! [`with_temp_directory`](WriteFiles::with_temp_directory) prefix or the default
//! `.temp-beam-*` sibling, and add a bucket lifecycle rule that deletes objects older than
//! 1–3 days.

mod bundles;
mod finalize;
mod options;
mod routing;
mod sharding;
mod temp_dirs;
mod writer;

use std::collections::HashMap;
use std::sync::Arc;

use beam::coders::{DefaultCoder, URN_KV};
use beam::destinations::{
    Direct, DirectRouting, Keyed, NoFailures, ResolveBytesFn, ResolveCache, RouteKeyFn,
    RoutingMode, WriteRouted, resolve_static,
};
use beam::internals::{PipelineInternals, map_windowing_strategy};
use beam::pipeline::{Pipeline, URN_RUST_DOFN, URN_WRITE_FILES};
use beam::transforms::display_data::{DisplayDataBuilder, HasDisplayData};
use beam::transforms::{GroupByKey, Impulse, PTransform, ParDo, WithKeys};
use beam::values::{IsBounded, PCollection};
use beam::windowing::{AccumulationMode, GlobalWindows, Trigger, WindowInto};
use beam_model::pipeline::{
    FunctionSpec, WindowingStrategy, WriteFilesPayload,
    accumulation_mode::Enum as AccumulationModeProto,
};
use prost::Message;

use crate::compression::Compression;
use crate::filename_policy::FilenamePolicy;
use crate::sink::{FileSink, StreamCompression};

use bundles::{FileBundleSink, ResolvedDestination};
// Exposed only so that tests/ can exercise finalization (retry, shard fallback, cleanup).
#[doc(hidden)]
pub use finalize::Finalizer;
use finalize::{
    CleanupRoutedFn, FinalizeRoutedUnwindowedFn, FinalizeRoutedWindowedFn, FinalizeUnwindowedFn,
    FinalizeWindowedFn, KeyResultsFn, KeyRoutedResultsFn,
};
#[doc(hidden)]
pub use options::WriteFilesOptions;
#[doc(hidden)]
pub use routing::FileRouting;
#[doc(hidden)]
pub use sharding::RoundRobinShards;
use sharding::{AssignRoutedShardFn, WriteRoutedShardsFn, WriteShardsFn};
#[doc(hidden)]
pub use temp_dirs::default_temp_directory;
use temp_dirs::{TempDirs, job_token, resolve_destinations};
use writer::validate_prefix;
#[doc(hidden)]
pub use writer::{FileResult, WriterConfig};

/// Default shard template: `-00000-of-00004`.
pub const DEFAULT_SHARD_TEMPLATE: &str = "-SSSSS-of-NNNNN";

/// Writes a `PCollection<T>` (or routed `PCollection<(K, T)>`) to files through a [`FileSink`]
/// and returns the final paths.
///
/// ```no_run
/// use beam_io_file::{FormatSink, TextFormat, WriteFiles};
/// # use beam::values::PCollection;
/// # fn f(lines: PCollection<String>) {
/// let filenames = lines.apply(
///     "WriteParts",
///     WriteFiles::new("/tmp/out/part", FormatSink::new(TextFormat))
///         .with_suffix(".txt")
///         .with_num_shards(4),
/// );
/// # }
/// ```
pub struct WriteFiles<T: 'static, M: RoutingMode = Direct> {
    prefix: String,
    sink: Arc<dyn FileSink<T>>,
    options: WriteFilesOptions,
    routing: FileRouting<T, M>,
}

impl<T: 'static, M: RoutingMode> Clone for WriteFiles<T, M>
where
    FileRouting<T, M>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            prefix: self.prefix.clone(),
            sink: Arc::clone(&self.sink),
            options: self.options.clone(),
            routing: self.routing.clone(),
        }
    }
}

impl<T: 'static, M: RoutingMode> std::fmt::Debug for WriteFiles<T, M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteFiles")
            .field("prefix", &self.prefix)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl<T: 'static> WriteFiles<T, Direct> {
    /// Creates a write to `prefix` through `sink`.
    pub fn new<S: FileSink<T>>(prefix: impl Into<String>, sink: S) -> Self {
        Self::routed(prefix, sink, FileRouting::default())
    }

    /// Takes a key from each element with `route`. `resolve` gives the output prefix for a
    /// key and the prefix of the write.
    pub fn with_destination<K, F, R>(mut self, route: F, resolve: R) -> Self
    where
        K: DefaultCoder,
        F: Fn(&T) -> K + Send + Sync + 'static,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        self.routing = self.routing.with_destination(&self.prefix, route, resolve);
        self
    }

    /// Writes `(K, T)` pairs. `resolve` gives the output prefix for a key and the prefix of
    /// the write.
    pub fn with_routed_input<K, R>(self, resolve: R) -> WriteFiles<T, Keyed<K>>
    where
        K: DefaultCoder,
        R: Fn(&K, &str) -> beam::Result<String> + Send + Sync + 'static,
    {
        let routing = self.routing.with_routed_input(&self.prefix, resolve);
        WriteFiles {
            prefix: self.prefix,
            sink: self.sink,
            options: self.options,
            routing,
        }
    }
}

impl<T: 'static, M: RoutingMode> WriteFiles<T, M> {
    /// Creates a write to `prefix` through `sink` with `routing`.
    #[doc(hidden)]
    pub fn routed<S: FileSink<T>>(
        prefix: impl Into<String>,
        sink: S,
        routing: FileRouting<T, M>,
    ) -> Self {
        Self {
            prefix: prefix.into(),
            sink: Arc::new(sink),
            options: WriteFilesOptions::default(),
            routing,
        }
    }

    /// Sets inner write file options.
    #[doc(hidden)]
    pub fn with_options(mut self, options: WriteFilesOptions) -> Self {
        self.options = options;
        self
    }

    /// Appends `suffix` (for example, `".json"`) to every output file.
    pub fn with_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.options.suffix = suffix.into();
        self
    }

    /// Compresses each output file with `compression` and appends its extension.
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.options.compression = compression;
        self
    }

    /// Sets a fixed shard count. Without windowed writes, every shard produces a file, empty
    /// shards too. `0` (the default) writes one file per bundle.
    pub fn with_num_shards(mut self, num_shards: u32) -> Self {
        self.options.num_shards = num_shards;
        self
    }

    /// Overrides the shard template; see [`format_shard_template`](crate::format_shard_template).
    pub fn with_shard_template(mut self, template: impl Into<String>) -> Self {
        self.options.shard_template = template.into();
        self
    }

    /// Writes a single file named exactly `prefix + suffix`.
    pub fn without_sharding(self) -> Self {
        self.with_num_shards(1).with_shard_template("")
    }

    /// Rolls to a new file when a file has written `max_records` elements.
    pub fn with_max_records_per_file(mut self, max_records: u64) -> Self {
        self.options.max_records_per_file = Some(max_records);
        self
    }

    /// Rolls to a new file when a file has written roughly `max_bytes` bytes. With
    /// compression it counts compressed bytes, which lag the bytes still in the buffers.
    pub fn with_max_bytes_per_file(mut self, max_bytes: u64) -> Self {
        self.options.max_bytes_per_file = Some(max_bytes);
        self
    }

    /// Writes separate files per window and pane. Required for unbounded input. Orphaned
    /// temporary files are not deleted; see the module docs.
    ///
    /// With fixed shards, each firing of a shard writes one file, named by the pane of that
    /// firing and the shard index. A shard with no data in a firing writes no file.
    pub fn with_windowed_writes(mut self) -> Self {
        self.options.windowed_writes = true;
        self
    }

    /// Configures how final file names are derived.
    pub fn with_filename_policy<P: FilenamePolicy>(mut self, policy: P) -> Self {
        self.options.policy = Arc::new(policy);
        self
    }

    /// Places temporary files under `dir` instead of next to the output. `dir` must be on
    /// the output's filesystem, because files are moved by rename.
    pub fn with_temp_directory(mut self, dir: impl Into<String>) -> Self {
        self.options.temp_directory = Some(dir.into());
        self
    }

    /// Returns the output file path prefix.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Whether windowed writes are enabled.
    pub fn is_windowed_writes(&self) -> bool {
        self.options.windowed_writes
    }

    fn is_rolling(&self) -> bool {
        self.options.max_records_per_file.is_some() || self.options.max_bytes_per_file.is_some()
    }

    /// The error for a codec that this write cannot use.
    fn compression_error(&self) -> Option<String> {
        match self.options.compression {
            Compression::Auto => Some(
                "Compression::Auto is not supported for writing; choose a specific codec"
                    .to_string(),
            ),
            Compression::Uncompressed => None,
            codec @ (Compression::Gzip
            | Compression::Zstd
            | Compression::Deflate
            | Compression::Snappy) => match self.sink.stream_compression() {
                StreamCompression::Supported => None,
                StreamCompression::Unsupported(hint) => Some(format!(
                    "the sink does not accept {codec} stream compression: {hint}"
                )),
            },
        }
    }

    /// Records the construction errors of the options. Only a static write checks its
    /// prefix: a routed write gives its prefix to `resolve`.
    fn record_common_errors(&self, pipeline: &Pipeline, is_unbounded: bool, is_static: bool) {
        let unwindowed = (is_unbounded && !self.options.windowed_writes).then(|| {
            "an unbounded PCollection must be written with windowed writes \
             (.with_windowed_writes())"
                .to_string()
        });
        let invalid_prefix = is_static
            .then(|| validate_prefix(&self.prefix).err().map(|e| e.to_string()))
            .flatten();
        unwindowed
            .into_iter()
            .chain(invalid_prefix)
            .chain(self.compression_error())
            .for_each(|reason| pipeline.record_invalid_construction(reason));
    }

    fn write_files_spec(&self) -> FunctionSpec {
        let payload = WriteFilesPayload {
            sink: Some(FunctionSpec {
                urn: URN_RUST_DOFN.to_string(),
                payload: Vec::new(),
            }),
            format_function: None,
            windowed_writes: self.options.windowed_writes,
            runner_determined_sharding: self.options.num_shards == 0,
            side_inputs: HashMap::new(),
            auto_sharded: false,
        }
        .encode_to_vec();
        FunctionSpec {
            urn: URN_WRITE_FILES.to_string(),
            payload,
        }
    }

    fn build_writer_and_finalizer(
        &self,
        pipeline: &Pipeline,
    ) -> (TempDirs, Arc<WriterConfig<T>>, Arc<Finalizer<T>>) {
        let scope = pipeline.scope_name().unwrap_or_default();
        let temp_dirs = TempDirs {
            explicit: self.options.temp_directory.clone(),
            token: job_token(pipeline, &scope),
        };
        let writer = Arc::new(WriterConfig {
            sink: Arc::clone(&self.sink),
            temp_dir: temp_dirs.for_prefix(&self.prefix),
            compression: self.options.compression,
            max_records: self.options.max_records_per_file,
            max_bytes: self.options.max_bytes_per_file,
        });
        let finalizer = Arc::new(Finalizer {
            prefix: self.prefix.clone(),
            suffix: self.options.suffix.clone(),
            shard_template: self.options.shard_template.clone(),
            num_shards: self.options.num_shards,
            rolling: self.is_rolling(),
            policy: Arc::clone(&self.options.policy),
            writer: Arc::clone(&writer),
        });
        (temp_dirs, writer, finalizer)
    }

    fn rewindow_if_unwindowed<E: 'static>(&self, input: &PCollection<E>) -> PCollection<E> {
        if self.options.windowed_writes {
            input.clone()
        } else {
            input.apply(
                "RewindowIntoGlobal",
                WindowInto::new(GlobalWindows)
                    .with_trigger(Trigger::Default)
                    .with_accumulation_mode(AccumulationMode::Discarding),
            )
        }
    }
}

impl<T: DefaultCoder, M: RoutingMode> WriteFiles<T, M> {
    fn expand_static(&self, pipeline: &Pipeline, input: &PCollection<T>) -> PCollection<String> {
        // Without windowed writes every element belongs in the same set of files. The step
        // does not depend on the input strategy: a worker does not know the strategy of a
        // cross-language output, and it must build the same graph.
        let input = self.rewindow_if_unwindowed(input);
        let (_, writer, finalizer) = self.build_writer_and_finalizer(pipeline);

        let results: PCollection<(String, Vec<Vec<u8>>)> = if self.options.num_shards > 0 {
            let shards = RoundRobinShards::new(self.options.num_shards);
            input
                .apply(
                    "AssignShard",
                    WithKeys::new(move |_: &T| shards.next_shard()),
                )
                .apply("GroupByShard", GroupByKey::new())
                .apply(
                    "WriteShards",
                    ParDo::new(WriteShardsFn::<T> {
                        writer: Arc::clone(&writer),
                        prefix: self.prefix.clone(),
                    }),
                )
        } else {
            let static_dest = ResolvedDestination {
                prefix: self.prefix.clone(),
                temp_dir: writer.temp_dir.clone(),
            };
            input.apply(
                "WriteBundles",
                ParDo::new(WriteRouted::<_, Direct, NoFailures>::new(
                    Arc::new(FileBundleSink::new(Arc::clone(&writer))),
                    resolve_static(static_dest),
                )),
            )
        };

        if self.options.windowed_writes {
            // One key per window gives each firing its own pane index. Discard fired
            // panes, so each file reaches the finalizer once.
            let results = map_windowing_strategy(results, |strategy| WindowingStrategy {
                accumulation_mode: AccumulationModeProto::Discarding as i32,
                ..strategy
            });
            results
                .apply("KeyResults", ParDo::new(KeyResultsFn))
                .apply("GatherResults", GroupByKey::<(), (Vec<u8>, Vec<u8>)>::new())
                .apply("Finalize", ParDo::new(FinalizeWindowedFn { finalizer }))
        } else {
            // A single finalization driven by an impulse, reading every result as a side
            // input. Unlike a GroupByKey this still fires when nothing was written.
            let impulse = pipeline.apply("FinalizeImpulse", Impulse::new());
            impulse.apply(
                "Finalize",
                ParDo::new(FinalizeUnwindowedFn {
                    finalizer,
                    results: results.as_iter(),
                }),
            )
        }
    }

    /// Writes routed `input`, where `route` gives the key of a [`Direct`] element. The
    /// results of all keys with one output prefix go to one finalization.
    fn expand_routed(
        &self,
        pipeline: &Pipeline,
        input: &PCollection<M::Input<T>>,
        route: Option<RouteKeyFn<T>>,
        resolve: ResolveBytesFn<String>,
    ) -> PCollection<String> {
        let input = self.rewindow_if_unwindowed(input);
        let (temp_dirs, writer, finalizer) = self.build_writer_and_finalizer(pipeline);
        let names = resolve_destinations(resolve, temp_dirs.clone());

        let results: PCollection<(String, Vec<Vec<u8>>)> = if self.options.num_shards > 0 {
            input
                .apply(
                    "AssignShard",
                    ParDo::new(AssignRoutedShardFn::<T, M>::new(
                        self.options.num_shards,
                        route,
                    )),
                )
                .with_coder_derived_from(&input, |p, coder_id| {
                    let shard_key = <(Vec<u8>, i32)>::register_coder(p);
                    match M::record_coder_id(p, coder_id) {
                        Some(record) => p.register_coder(URN_KV, vec![shard_key, record]),
                        None => <((Vec<u8>, i32), T)>::register_coder(p),
                    }
                })
                .apply("GroupByShard", GroupByKey::new())
                .apply(
                    "WriteShards",
                    ParDo::new(WriteRoutedShardsFn::new(
                        Arc::clone(&writer),
                        ResolveCache::new(names),
                    )),
                )
        } else {
            let sink = Arc::new(FileBundleSink::routed(Arc::clone(&writer)));
            input.apply(
                "WriteBundles",
                ParDo::new(
                    WriteRouted::<_, M, NoFailures>::new(sink, names).with_optional_route(route),
                ),
            )
        };

        if self.options.windowed_writes {
            let results = map_windowing_strategy(results, |strategy| WindowingStrategy {
                accumulation_mode: AccumulationModeProto::Discarding as i32,
                ..strategy
            });
            results
                .apply("KeyResults", ParDo::new(KeyRoutedResultsFn))
                .apply(
                    "GatherResults",
                    GroupByKey::<String, (Vec<u8>, Vec<Vec<u8>>)>::new(),
                )
                .apply(
                    "Finalize",
                    ParDo::new(FinalizeRoutedWindowedFn {
                        finalizer,
                        temp_dirs,
                    }),
                )
        } else {
            let filenames = results
                .apply("GatherResults", GroupByKey::<String, Vec<Vec<u8>>>::new())
                .apply(
                    "Finalize",
                    ParDo::new(FinalizeRoutedUnwindowedFn {
                        finalizer,
                        temp_dirs: temp_dirs.clone(),
                    }),
                );
            pipeline.apply("CleanupImpulse", Impulse::new()).apply(
                "Cleanup",
                ParDo::new(CleanupRoutedFn {
                    temp_dirs,
                    results: results.as_iter(),
                    finalized: filenames.as_iter(),
                }),
            );
            filenames
        }
    }
}

impl<T: 'static, M: RoutingMode> HasDisplayData for WriteFiles<T, M> {
    fn populate_display_data(&self, builder: &mut DisplayDataBuilder) {
        builder.add_text("filenamePrefix", &self.prefix);
        if !self.options.suffix.is_empty() {
            builder.add_text("fileSuffix", &self.options.suffix);
        }
        builder.add_text("stream_compression", self.options.compression.to_string());
        builder.add_integer("numShards", i64::from(self.options.num_shards));
        if !self.options.shard_template.is_empty() {
            builder.add_text("shardNameTemplate", &self.options.shard_template);
        }
        if let Some(max) = self.options.max_records_per_file {
            builder.add_integer("maxRecordsPerFile", saturating_i64(max));
        }
        if let Some(max) = self.options.max_bytes_per_file {
            builder.add_integer("maxBytesPerFile", saturating_i64(max));
        }
        if self.options.windowed_writes {
            builder.add_text("windowedWrites", "true");
        }
    }
}

/// A routing error is a construction error, and the write then expands as a static write.
impl<T: DefaultCoder> PTransform<PCollection<T>> for WriteFiles<T, Direct> {
    type Output = PCollection<String>;

    fn expand(self, input: &PCollection<T>) -> PCollection<String> {
        let pipeline = input.pipeline();
        let is_static = !matches!(self.routing.routing, Ok(DirectRouting::Route { .. }));
        let is_unbounded = input.is_bounded() == IsBounded::Unbounded;
        self.record_common_errors(pipeline, is_unbounded, is_static);
        let spec = self.write_files_spec();

        crate::composite::expand(pipeline, &self, Some(spec), |pipeline| {
            match &self.routing.routing {
                Ok(DirectRouting::Static) => self.expand_static(pipeline, input),
                Ok(DirectRouting::Route { route, resolve }) => self.expand_routed(
                    pipeline,
                    input,
                    Some(Arc::clone(route)),
                    Arc::clone(resolve),
                ),
                // Only a row write takes a template, and it gives a route function here.
                Ok(DirectRouting::Template(template)) => {
                    pipeline.record_invalid_construction(format!(
                        "the destination template '{template}' needs a row write"
                    ));
                    self.expand_static(pipeline, input)
                }
                Err(err) => {
                    pipeline.record_invalid_construction(err);
                    self.expand_static(pipeline, input)
                }
            }
        })
    }
}

impl<T: DefaultCoder, K: DefaultCoder> PTransform<PCollection<(K, T)>> for WriteFiles<T, Keyed<K>> {
    type Output = PCollection<String>;

    fn expand(self, input: &PCollection<(K, T)>) -> PCollection<String> {
        let pipeline = input.pipeline();
        self.record_common_errors(pipeline, input.is_bounded() == IsBounded::Unbounded, false);
        let spec = self.write_files_spec();

        crate::composite::expand(pipeline, &self, Some(spec), |pipeline| {
            let resolve = match &self.routing.routing {
                Ok(resolve) => Arc::clone(resolve),
                Err(err) => {
                    pipeline.record_invalid_construction(err);
                    resolve_static(self.prefix.clone())
                }
            };
            self.expand_routed(pipeline, input, None, resolve)
        })
    }
}

fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}
