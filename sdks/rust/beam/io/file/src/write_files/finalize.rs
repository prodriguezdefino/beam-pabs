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

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use beam::coders::{BeamIterable, DefaultCoder, PaneInfo};
use beam::transforms::{DoFn, ProcessContext, Windowed, WithFinalizer};
use beam::values::IterView;
use beam::windowing::IntervalWindow;

use super::TempDirs;
use super::writer::{FileResult, OpenFile, WriterConfig, decode_result, remove_temp};
use crate::filename_policy::{FileNamingContext, FilenamePolicy, Windowing};
use crate::filesystem::{FileSystem, get_filesystem};

/// Names and moves the temporary files of one window firing into place.
///
/// Public only for the crate's integration tests; not part of the supported API.
#[doc(hidden)]
pub struct Finalizer<T> {
    pub prefix: String,
    pub suffix: String,
    pub shard_template: String,
    pub num_shards: u32,
    pub rolling: bool,
    pub policy: Arc<dyn FilenamePolicy>,
    pub writer: Arc<WriterConfig<T>>,
}

impl<T: 'static> Finalizer<T> {
    /// Copies this finalizer for the routed destination `prefix`.
    pub(super) fn for_destination(&self, prefix: String, temp_dirs: &TempDirs) -> Self {
        let temp_dir = temp_dirs.for_prefix(&prefix);
        Self {
            prefix,
            suffix: self.suffix.clone(),
            shard_template: self.shard_template.clone(),
            num_shards: self.num_shards,
            rolling: self.rolling,
            policy: Arc::clone(&self.policy),
            writer: Arc::new(self.writer.with_temp_dir(temp_dir)),
        }
    }

    /// Finalizes `results`, returning the final path of every file.
    ///
    /// Without windowing, fixed sharding keeps each file at its shard index and writes an
    /// empty file for each shard without data. Otherwise the files are numbered by position.
    pub fn finalize(
        &self,
        mut results: Vec<FileResult>,
        windowing: Windowing,
    ) -> beam::Result<Vec<String>> {
        results.sort_by(|a, b| {
            (a.shard, a.sequence, &a.temp_path).cmp(&(b.shard, b.sequence, &b.temp_path))
        });
        results.dedup();

        let by_shard = match windowing {
            Windowing::Unwindowed => self.fixed_shard_layout(&results),
            Windowing::Windowed { .. } => None,
        };

        let moves: Vec<(Option<&str>, String)> = if let Some(by_shard) = by_shard {
            (0..self.num_shards)
                .map(|index| {
                    let temp = by_shard.get(&index).map(|r| r.temp_path.as_str());
                    (temp, self.target(windowing, index, self.num_shards))
                })
                .collect()
        } else if results.is_empty() {
            // Nothing written: produce one empty file so empty input yields empty output.
            match windowing {
                Windowing::Unwindowed => vec![(None, self.target(windowing, 0, 1))],
                Windowing::Windowed { .. } => Vec::new(),
            }
        } else {
            let total = u32::try_from(results.len())
                .map_err(|_| format!("Too many output files: {}", results.len()))?;
            (0..total)
                .zip(results.iter())
                .map(|(index, result)| {
                    (
                        Some(result.temp_path.as_str()),
                        self.target(windowing, index, total),
                    )
                })
                .collect()
        };
        self.apply(moves)
    }

    /// Finalizes the files of one firing of a windowed write with fixed shards.
    ///
    /// Each result comes with the pane of the shard firing that wrote it. A shard writes one
    /// file per firing, so its pane and shard index name the file. Shards without data get
    /// no file, because a later firing can still write them.
    pub fn finalize_shards(
        &self,
        mut results: Vec<(PaneInfo, FileResult)>,
        window: Option<IntervalWindow>,
    ) -> beam::Result<Vec<String>> {
        results.sort_by(|(_, a), (_, b)| {
            (a.shard, a.sequence, &a.temp_path).cmp(&(b.shard, b.sequence, &b.temp_path))
        });
        results.dedup();
        let moves = results
            .iter()
            .map(|(pane, result)| {
                let shard = result
                    .shard
                    .filter(|shard| *shard < self.num_shards)
                    .ok_or_else(|| {
                        format!(
                            "The temporary file '{}' has no shard in 0..{}",
                            result.temp_path, self.num_shards
                        )
                    })?;
                let windowing = Windowing::Windowed {
                    window,
                    pane: *pane,
                };
                Ok((
                    Some(result.temp_path.as_str()),
                    self.target(windowing, shard, self.num_shards),
                ))
            })
            .collect::<beam::Result<Vec<_>>>()?;
        self.apply(moves)
    }

    /// The final path of file `index` of `total`.
    fn target(&self, windowing: Windowing, index: u32, total: u32) -> String {
        let path = self.policy.file_path(
            &self.prefix,
            &FileNamingContext {
                windowing,
                shard_index: index,
                num_shards: total,
                shard_template: &self.shard_template,
                suffix: &self.suffix,
            },
        );
        self.writer.compression.append_suffix(path)
    }

    /// Moves each temporary file to its target, or writes an empty file at the target.
    ///
    /// Two files with the same target would overwrite each other, so a repeated target is an
    /// error before any file moves.
    fn apply(&self, moves: Vec<(Option<&str>, String)>) -> beam::Result<Vec<String>> {
        let mut targets: Vec<&str> = moves.iter().map(|(_, target)| target.as_str()).collect();
        targets.sort_unstable();
        if let Some(pair) = targets.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(format!(
                "Two output files have the same name '{}'. Use a shard template with the \
                 shard index (for example \"-SSSSS-of-NNNNN\") or a filename policy that \
                 gives each file its own name",
                pair[0]
            )
            .into());
        }
        moves
            .into_iter()
            .map(|(temp, target)| {
                match temp {
                    Some(temp) => move_into_place(temp, &target)?,
                    None => self.write_empty(&target)?,
                }
                Ok(target)
            })
            .collect()
    }

    /// Maps shard index to result when fixed sharding produced one file per shard.
    fn fixed_shard_layout<'r>(
        &self,
        results: &'r [FileResult],
    ) -> Option<BTreeMap<u32, &'r FileResult>> {
        if self.num_shards == 0 || self.rolling {
            return None;
        }
        results
            .iter()
            .try_fold(BTreeMap::new(), |mut by_shard, result| {
                let shard = result.shard.filter(|s| *s < self.num_shards)?;
                if by_shard.insert(shard, result).is_some() {
                    return None;
                }
                Some(by_shard)
            })
    }

    /// Writes an empty file (header and footer only) in `temp_dir` and moves it to `target`.
    fn write_empty(&self, target: &str) -> beam::Result {
        let result = self
            .writer
            .open(None, 0)
            .and_then(OpenFile::close)
            .map_err(|e| e.context(format!("Failed to write empty file '{target}'")))?;
        move_into_place(&result.temp_path, target).inspect_err(|_| remove_temp(&result.temp_path))
    }

    /// Removes the temporary directory and its contents. Call this only after the single
    /// finalization of a non-windowed write, when nothing else can write there.
    pub fn cleanup(&self) {
        remove_temp_dir(&self.writer.temp_dir);
    }

    /// Removes the temporary directory if it is empty, for windowed writes. A writer that
    /// finds the directory missing recreates it.
    pub fn remove_temp_dir_if_empty(&self) {
        let dir = &self.writer.temp_dir;
        match get_filesystem(dir) {
            Ok(fs) => {
                if let Err(e) = fs.remove_dir(dir)
                    && e.kind() != io::ErrorKind::NotFound
                    && e.kind() != io::ErrorKind::DirectoryNotEmpty
                {
                    tracing::warn!("WriteFiles: failed to remove temporary directory '{dir}': {e}");
                }
            }
            Err(e) => {
                tracing::warn!(
                    "WriteFiles: failed to get filesystem for temporary directory '{dir}': {e}"
                );
            }
        }
    }
}

/// Removes `dir` and the files in it.
fn remove_temp_dir(dir: &str) {
    let Ok(fs) = get_filesystem(dir) else {
        return;
    };
    match fs.match_files(&format!("{dir}/*")) {
        Ok(leftovers) => {
            for path in leftovers {
                if let Err(e) = fs.remove(&path) {
                    tracing::warn!("WriteFiles: failed to remove temporary file '{path}': {e}");
                }
            }
        }
        Err(e) => tracing::warn!("WriteFiles: failed to list temporary directory '{dir}': {e}"),
    }
    if let Err(e) = fs.remove_dir(dir) {
        tracing::warn!("WriteFiles: failed to remove temporary directory '{dir}': {e}");
    }
}

/// Renames `temp` to `target`, tolerating a rename already done by an earlier attempt.
fn move_into_place(temp: &str, target: &str) -> beam::Result {
    let fs = filesystem_for(temp)?;
    match fs.rename(temp, target) {
        Ok(()) => Ok(()),
        // A retried finalization finds its earlier renames already done.
        Err(e) if e.kind() == io::ErrorKind::NotFound && fs.exists(target).unwrap_or(false) => {
            Ok(())
        }
        Err(e) => Err(format!("Failed to move '{temp}' to '{target}': {e}").into()),
    }
}

fn filesystem_for(path: &str) -> beam::Result<Arc<dyn FileSystem>> {
    get_filesystem(path)
        .map_err(|e| beam::Error::from(e).context(format!("Failed to get filesystem for '{path}'")))
}

/// Keys each static result by one constant key, so that each window gathers under one key.
#[derive(Clone)]
pub(super) struct KeyResultsFn;

impl DoFn for KeyResultsFn {
    type In = (String, Vec<Vec<u8>>);
    type Out = ((), (Vec<u8>, Vec<u8>));

    fn process_element(
        &mut self,
        (_key, batch): Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let mut pane = Vec::new();
        out.pane().encode(false, &mut pane)?;
        for result in batch {
            out.emit(((), (pane.clone(), result)))?;
        }
        Ok(())
    }
}

/// Keys each routed result by its output prefix and adds the pane that wrote it.
#[derive(Clone)]
pub(super) struct KeyRoutedResultsFn;

impl DoFn for KeyRoutedResultsFn {
    type In = (String, Vec<Vec<u8>>);
    type Out = (String, (Vec<u8>, Vec<Vec<u8>>));

    fn process_element(
        &mut self,
        (prefix, batch): Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let mut pane = Vec::new();
        out.pane().encode(false, &mut pane)?;
        out.emit((prefix, (pane, batch)))
    }
}

/// Finalizes one window firing of a static windowed write.
pub(super) struct FinalizeWindowedFn<T> {
    pub(super) finalizer: Arc<Finalizer<T>>,
}

impl<T> Clone for FinalizeWindowedFn<T> {
    fn clone(&self) -> Self {
        Self {
            finalizer: Arc::clone(&self.finalizer),
        }
    }
}

impl<T: DefaultCoder> DoFn for FinalizeWindowedFn<T> {
    type In = Windowed<((), BeamIterable<(Vec<u8>, Vec<u8>)>)>;
    type Out = WithFinalizer<String>;

    fn process_element(
        &mut self,
        Windowed {
            value: ((), encoded),
            window,
        }: Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let results = encoded
            .try_into_iter()
            .map(|item| {
                let (pane, bytes) =
                    item.map_err(|e| beam::Error::from(e).context("Failed to read file results"))?;
                Ok((
                    PaneInfo::decode(&mut pane.as_slice())?.0,
                    decode_result(&bytes)?,
                ))
            })
            .collect::<beam::Result<Vec<_>>>()?;
        finalize_window_group(&self.finalizer, results, window.interval(), out)
    }
}

/// Finalizes one `(prefix, window)` firing of a routed windowed write.
pub(super) struct FinalizeRoutedWindowedFn<T> {
    pub(super) finalizer: Arc<Finalizer<T>>,
    pub(super) temp_dirs: TempDirs,
}

impl<T> Clone for FinalizeRoutedWindowedFn<T> {
    fn clone(&self) -> Self {
        Self {
            finalizer: Arc::clone(&self.finalizer),
            temp_dirs: self.temp_dirs.clone(),
        }
    }
}

impl<T: DefaultCoder> DoFn for FinalizeRoutedWindowedFn<T> {
    type In = Windowed<(String, BeamIterable<(Vec<u8>, Vec<Vec<u8>>)>)>;
    type Out = WithFinalizer<String>;

    fn process_element(
        &mut self,
        Windowed {
            value: (prefix, encoded),
            window,
        }: Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let dest_finalizer = Arc::new(self.finalizer.for_destination(prefix, &self.temp_dirs));
        let mut results = Vec::new();
        for item in encoded.try_into_iter() {
            let (pane, batch) =
                item.map_err(|e| beam::Error::from(e).context("Failed to read file results"))?;
            let pane_info = PaneInfo::decode(&mut pane.as_slice())?.0;
            for bytes in batch {
                results.push((pane_info, decode_result(&bytes)?));
            }
        }
        finalize_window_group(&dest_finalizer, results, window.interval(), out)
    }
}

fn finalize_window_group<T: 'static>(
    finalizer: &Arc<Finalizer<T>>,
    results: Vec<(PaneInfo, FileResult)>,
    window: Option<IntervalWindow>,
    out: &mut ProcessContext<WithFinalizer<String>>,
) -> beam::Result {
    let targets = if finalizer.num_shards > 0 && !finalizer.rolling {
        finalizer.finalize_shards(results, window)?
    } else {
        // The firing names the files, and the position in the firing tells them apart.
        finalizer.finalize(
            results.into_iter().map(|(_, result)| result).collect(),
            Windowing::Windowed {
                window,
                pane: out.pane(),
            },
        )?
    };
    let cleanup_ref = Arc::clone(finalizer);
    out.finalizer(move || {
        tracing::debug!("Bundle finalizer: removing temp directory if empty for windowed write");
        cleanup_ref.remove_temp_dir_if_empty();
        Ok(())
    })
    .register()?;
    targets.into_iter().try_for_each(|t| out.emit(t.into()))
}

/// Finalizes a static non-windowed write, once, after all of its files are written.
pub(super) struct FinalizeUnwindowedFn<T> {
    pub(super) finalizer: Arc<Finalizer<T>>,
    pub(super) results: IterView<(String, Vec<Vec<u8>>)>,
}

impl<T> Clone for FinalizeUnwindowedFn<T> {
    fn clone(&self) -> Self {
        Self {
            finalizer: Arc::clone(&self.finalizer),
            results: self.results.clone(),
        }
    }
}

impl<T: DefaultCoder> DoFn for FinalizeUnwindowedFn<T> {
    type In = Vec<u8>;
    type Out = WithFinalizer<String>;

    fn side_inputs(&self) -> Vec<&dyn beam::values::AnySideInput> {
        vec![&self.results]
    }

    fn process_element(
        &mut self,
        _impulse: Vec<u8>,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let mut results = Vec::new();
        for item in out.side_input(&self.results)?.iter()? {
            let (_key, batch) = item?;
            for bytes in batch {
                results.push(decode_result(&bytes)?);
            }
        }
        let targets = self.finalizer.finalize(results, Windowing::Unwindowed)?;
        let finalizer = Arc::clone(&self.finalizer);
        out.finalizer(move || {
            tracing::debug!("Bundle finalizer: executing cleanup for unwindowed write");
            finalizer.cleanup();
            Ok(())
        })
        .register()?;
        targets.into_iter().try_for_each(|t| out.emit(t.into()))
    }
}

/// Finalizes one output prefix of a routed non-windowed write.
pub(super) struct FinalizeRoutedUnwindowedFn<T> {
    pub(super) finalizer: Arc<Finalizer<T>>,
    pub(super) temp_dirs: TempDirs,
}

impl<T> Clone for FinalizeRoutedUnwindowedFn<T> {
    fn clone(&self) -> Self {
        Self {
            finalizer: Arc::clone(&self.finalizer),
            temp_dirs: self.temp_dirs.clone(),
        }
    }
}

impl<T: DefaultCoder> DoFn for FinalizeRoutedUnwindowedFn<T> {
    type In = (String, BeamIterable<Vec<Vec<u8>>>);
    type Out = String;

    fn process_element(
        &mut self,
        (prefix, batches): Self::In,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let dest_finalizer = self.finalizer.for_destination(prefix, &self.temp_dirs);
        let mut results = Vec::new();
        for item in batches.try_into_iter() {
            let batch =
                item.map_err(|e| beam::Error::from(e).context("Failed to read file results"))?;
            for bytes in batch {
                results.push(decode_result(&bytes)?);
            }
        }
        dest_finalizer
            .finalize(results, Windowing::Unwindowed)?
            .into_iter()
            .try_for_each(|target| out.emit(target))
    }
}

/// Removes the temporary directories of a routed non-windowed write and the files left in
/// them. It runs one time, after every destination is finalized.
///
/// Destinations can share a temporary directory, so one finalization cannot remove it.
pub(super) struct CleanupRoutedFn {
    pub(super) temp_dirs: TempDirs,
    pub(super) results: IterView<(String, Vec<Vec<u8>>)>,
    /// The final file names. The side input makes the step wait for every finalization.
    pub(super) finalized: IterView<String>,
}

impl Clone for CleanupRoutedFn {
    fn clone(&self) -> Self {
        Self {
            temp_dirs: self.temp_dirs.clone(),
            results: self.results.clone(),
            finalized: self.finalized.clone(),
        }
    }
}

impl DoFn for CleanupRoutedFn {
    type In = Vec<u8>;
    type Out = String;

    fn side_inputs(&self) -> Vec<&dyn beam::values::AnySideInput> {
        vec![&self.results, &self.finalized]
    }

    fn process_element(
        &mut self,
        _impulse: Vec<u8>,
        out: &mut ProcessContext<Self::Out>,
    ) -> beam::Result {
        let mut dirs = BTreeSet::new();
        for item in out.side_input(&self.results)?.iter()? {
            let (prefix, _) = item?;
            dirs.insert(self.temp_dirs.for_prefix(&prefix));
        }
        dirs.iter().for_each(|dir| remove_temp_dir(dir));
        Ok(())
    }
}
