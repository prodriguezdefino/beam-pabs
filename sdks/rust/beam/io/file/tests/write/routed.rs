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

//! Open-writer limits and routed file writes (`with_destination`, `with_routed_input`).

use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use beam::Instant;
use beam::destinations::DEFAULT_MAX_OPEN_WRITERS;
use beam::prelude::*;
use beam::transforms::WithTimestamps;
use beam::windowing::{FixedWindows, WindowInto};
use beam_io_file::{FileOutput, FileSink, FileSinkWriter, WriteFiles, textio};
use beam_testing::{TestPipeline, passert};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "beam-routed-write-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, rel: &str) -> String {
        self.0.join(rel).to_string_lossy().into_owned()
    }

    fn all_files(&self) -> Vec<(String, Vec<String>)> {
        let mut out = Vec::new();
        collect_files(&self.0, &self.0, &mut out);
        out.sort();
        out
    }

    /// The temporary directories that a write left under the scratch directory.
    fn temp_dirs(&self) -> Vec<PathBuf> {
        let mut out = Vec::new();
        collect_temp_dirs(&self.0, &mut out);
        out
    }
}

fn collect_temp_dirs(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.map(Result::unwrap) {
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with(".temp-beam-")
            {
                out.push(path.clone());
            }
            collect_temp_dirs(&path, out);
        }
    }
}

fn sorted_lines(files: &[(String, Vec<String>)]) -> Vec<String> {
    let mut lines: Vec<String> = files.iter().flat_map(|(_, l)| l.clone()).collect();
    lines.sort();
    lines
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, Vec<String>)>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.map(Result::unwrap) {
        let path = entry.path();
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            collect_files(root, &path, out);
        } else if file_type.is_file() {
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let lines = fs::read_to_string(&path)
                .unwrap()
                .lines()
                .map(str::to_string)
                .collect();
            out.push((rel, lines));
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
struct CountingTextSink {
    active_open: Arc<AtomicUsize>,
    peak_open: Arc<AtomicUsize>,
    total_opened: Arc<AtomicUsize>,
}

impl CountingTextSink {
    fn new() -> Self {
        Self {
            active_open: Arc::new(AtomicUsize::new(0)),
            peak_open: Arc::new(AtomicUsize::new(0)),
            total_opened: Arc::new(AtomicUsize::new(0)),
        }
    }
}

struct CountingTextWriter {
    out: Option<FileOutput>,
    active_open: Arc<AtomicUsize>,
}

impl FileSink<String> for CountingTextSink {
    fn open(&self, out: FileOutput) -> Result<Box<dyn FileSinkWriter<String>>> {
        let cur = self.active_open.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_open.fetch_max(cur, Ordering::SeqCst);
        self.total_opened.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(CountingTextWriter {
            out: Some(out),
            active_open: Arc::clone(&self.active_open),
        }))
    }
}

impl FileSinkWriter<String> for CountingTextWriter {
    fn write(&mut self, element: &String) -> Result {
        if let Some(out) = &mut self.out {
            writeln!(out, "{element}")?;
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<FileOutput> {
        self.active_open.fetch_sub(1, Ordering::SeqCst);
        self.out
            .take()
            .ok_or_else(|| Error::msg("writer already finished"))
    }
}

impl Drop for CountingTextWriter {
    fn drop(&mut self) {
        if self.out.is_some() {
            self.active_open.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[tokio::test]
async fn windowed_bundle_write_caps_open_files_at_limit_and_finalizes_all_windows() {
    let s = Scratch::new();
    let sink = CountingTextSink::new();
    // 32 distinct 1-minute windows visited twice in one bundle force LRU eviction past 20.
    let mut input = Vec::new();
    for pass in 0..2 {
        for win in 0..32i64 {
            input.push(format!("{win}:{pass}"));
        }
    }

    let p = TestPipeline::new();
    p.apply("Create", Create::new(input.clone()))
        .apply(
            "Timestamps",
            WithTimestamps::new(|item: &String| {
                let win: i64 = item.split(':').next().unwrap().parse().unwrap();
                Instant::from_millis(win * 60_000 + 1_000)
            })
            .with_allowed_timestamp_skew(Duration::MAX),
        )
        .apply(
            "Windows",
            WindowInto::new(FixedWindows::of(Duration::from_secs(60))),
        )
        .apply(
            "Write",
            WriteFiles::new(s.path("win"), sink.clone())
                .with_suffix(".txt")
                .with_windowed_writes(),
        );
    p.run().await.expect("windowed write pipeline must succeed");

    let peak = sink.peak_open.load(Ordering::SeqCst);
    let opened = sink.total_opened.load(Ordering::SeqCst);
    assert!(
        peak <= DEFAULT_MAX_OPEN_WRITERS,
        "peak open files {peak} exceeded DEFAULT_MAX_OPEN_WRITERS ({DEFAULT_MAX_OPEN_WRITERS})"
    );
    assert!(
        opened > 32,
        "expected LRU eviction to reopen evicted windows, opened={opened}"
    );
    assert_eq!(sink.active_open.load(Ordering::SeqCst), 0);

    let files = s.all_files();
    assert!(files.len() >= 32, "{files:?}");
    let mut written: Vec<String> = files.into_iter().flat_map(|(_, l)| l).collect();
    written.sort();
    let mut expected = input;
    expected.sort();
    assert_eq!(written, expected);
}

#[tokio::test]
async fn routed_destination_with_runner_shards_writes_each_destination_directory() {
    let s = Scratch::new();
    let input = vec![
        "us:one".to_string(),
        "eu:two".to_string(),
        "us:three".to_string(),
        "ap:four".to_string(),
    ];

    let p = TestPipeline::new();
    let written_paths = p.apply("Create", Create::new(input)).apply(
        "WriteByRegion",
        textio::Write::new(s.path("regions"))
            .with_suffix(".txt")
            .with_destination(
                |line: &String| line.split(':').next().unwrap().to_string(),
                |region: &String, base: &str| Ok(format!("{base}/{region}/part")),
            ),
    );
    passert::that("ExpectedPaths", &written_paths).contains_in_any_order(vec![
        s.path("regions/ap/part-00000-of-00001.txt"),
        s.path("regions/eu/part-00000-of-00001.txt"),
        s.path("regions/us/part-00000-of-00001.txt"),
    ]);
    p.run().await.expect("routed write must succeed");

    let files = s.all_files();
    assert_eq!(
        files,
        vec![
            (
                "regions/ap/part-00000-of-00001.txt".to_string(),
                vec!["ap:four".to_string()]
            ),
            (
                "regions/eu/part-00000-of-00001.txt".to_string(),
                vec!["eu:two".to_string()]
            ),
            (
                "regions/us/part-00000-of-00001.txt".to_string(),
                vec!["us:one".to_string(), "us:three".to_string()]
            ),
        ]
    );
}

#[tokio::test]
async fn routed_input_with_fixed_shards_writes_shards_per_active_destination() {
    let s = Scratch::new();
    let pairs = vec![
        ("t1".to_string(), "a".to_string()),
        ("t2".to_string(), "x".to_string()),
        ("t1".to_string(), "b".to_string()),
        ("t1".to_string(), "c".to_string()),
    ];

    let p = TestPipeline::new();
    // Configure options both before and after `with_routed_input`.
    let written = p.apply("Create", Create::new(pairs)).apply(
        "WriteRouted",
        textio::Write::new(s.path("tenants"))
            .with_num_shards(2)
            .with_routed_input(|tenant: &String, base: &str| Ok(format!("{base}/{tenant}/events")))
            .with_suffix(".log"),
    );
    passert::that("Paths", &written).contains_in_any_order(vec![
        s.path("tenants/t1/events-00000-of-00002.log"),
        s.path("tenants/t1/events-00001-of-00002.log"),
        s.path("tenants/t2/events-00000-of-00002.log"),
        s.path("tenants/t2/events-00001-of-00002.log"),
    ]);
    p.run()
        .await
        .expect("routed fixed-shard write must succeed");

    let files = s.all_files();
    assert_eq!(files.len(), 4, "{files:?}");
    let mut t1: Vec<String> = files
        .iter()
        .filter(|(p, _)| p.starts_with("tenants/t1/"))
        .flat_map(|(_, l)| l.clone())
        .collect();
    t1.sort();
    assert_eq!(t1, ["a", "b", "c"]);

    let t2: Vec<String> = files
        .iter()
        .filter(|(p, _)| p.starts_with("tenants/t2/"))
        .flat_map(|(_, l)| l.clone())
        .collect();
    assert_eq!(t2, ["x"]);
    assert!(!Path::new(&s.path("tenants/t3")).exists());
}

#[tokio::test]
async fn routed_windowed_write_finalizes_each_destination_and_window() {
    let s = Scratch::new();
    let input = vec![
        (0_i64, "us", "u0"),
        (5_000, "eu", "e0"),
        (65_000, "us", "u1"),
    ]
    .into_iter()
    .map(|(ts, reg, val)| format!("{ts}:{reg}:{val}"))
    .collect::<Vec<_>>();

    let p = TestPipeline::new();
    let paths = p
        .apply("Create", Create::new(input))
        .apply(
            "Timestamps",
            WithTimestamps::new(|line: &String| {
                let ts: i64 = line.split(':').next().unwrap().parse().unwrap();
                Instant::from_millis(ts)
            })
            .with_allowed_timestamp_skew(Duration::MAX),
        )
        .apply(
            "Window",
            WindowInto::new(FixedWindows::of(Duration::from_secs(60))),
        )
        .apply(
            "Write",
            textio::Write::new(s.path("w"))
                .with_destination(
                    |line: &String| line.split(':').nth(1).unwrap().to_string(),
                    |region: &String, base: &str| Ok(format!("{base}/{region}/log")),
                )
                .with_windowed_writes()
                .with_shard_template("-S-of-N")
                .with_suffix(".txt"),
        );
    passert::that("WindowedPaths", &paths).contains_in_any_order(vec![
        s.path("w/eu/log-0-60000-0-of-1.txt"),
        s.path("w/us/log-0-60000-0-of-1.txt"),
        s.path("w/us/log-60000-120000-0-of-1.txt"),
    ]);
    p.run().await.expect("routed windowed write must succeed");
}

#[tokio::test]
async fn routed_empty_input_produces_no_files() {
    let s = Scratch::new();
    let p = TestPipeline::new();
    let paths = p.apply("Empty", Create::new(Vec::<String>::new())).apply(
        "WriteEmptyRouted",
        textio::Write::new(s.path("empty"))
            .with_num_shards(3)
            .with_destination(
                |line: &String| line.clone(),
                |k: &String, base: &str| Ok(format!("{base}/{k}/part.txt")),
            ),
    );
    passert::that("NoPaths", &paths).empty();
    p.run().await.expect("empty routed write must succeed");
    assert!(s.all_files().is_empty());
}

#[tokio::test]
async fn routed_resolve_returning_invalid_prefix_fails_at_runtime() {
    let p = TestPipeline::new();
    p.apply("Create", Create::new(vec!["x".to_string()])).apply(
        "BadResolve",
        textio::Write::new("").with_destination(
            |line: &String| line.clone(),
            |_k: &String, _base: &str| Ok("gs://bucket-without-path".to_string()),
        ),
    );
    let err = p
        .run()
        .await
        .expect_err("invalid resolved prefix must fail");
    assert!(
        err.to_string().contains("gs://bucket-without-path"),
        "unexpected error: {err}"
    );
}

/// Writes `input` routed by the text before `:`, with every key resolved to one prefix.
async fn write_with_one_prefix(s: &Scratch, input: &[String], num_shards: u32) {
    let p = TestPipeline::new();
    p.apply("Create", Create::new(input.to_vec())).apply(
        "WriteOnePrefix",
        textio::Write::new(s.path("same"))
            .with_suffix(".txt")
            .with_num_shards(num_shards)
            .with_destination(
                |line: &String| line.split(':').next().unwrap().to_string(),
                |_key: &String, base: &str| Ok(format!("{base}/part")),
            ),
    );
    p.run()
        .await
        .expect("routed write with one prefix must succeed");
}

#[tokio::test]
async fn routed_keys_with_one_prefix_share_one_finalization() {
    let input: Vec<String> = ["a:1", "b:2", "a:3", "b:4"].map(String::from).to_vec();
    let mut expected = input.clone();
    expected.sort();
    for num_shards in [0, 2] {
        let s = Scratch::new();
        write_with_one_prefix(&s, &input, num_shards).await;

        let files = s.all_files();
        let total = format!("-of-{:05}.txt", files.len());
        assert!(
            files
                .iter()
                .all(|(path, _)| path.starts_with("same/part-") && path.ends_with(&total)),
            "num_shards={num_shards}: {files:?}"
        );
        assert_eq!(sorted_lines(&files), expected, "num_shards={num_shards}");
        assert_eq!(s.temp_dirs(), Vec::<PathBuf>::new());
    }
}

#[tokio::test]
async fn routed_bundle_with_more_destinations_than_writers_finalizes_every_file() {
    let s = Scratch::new();
    let keys = DEFAULT_MAX_OPEN_WRITERS + 5;
    let input: Vec<String> = (0..2)
        .flat_map(|pass| (0..keys).map(move |key| format!("k{key:02}:{pass}")))
        .collect();

    let p = TestPipeline::new();
    p.apply("Create", Create::new(input.clone())).apply(
        "WriteManyKeys",
        textio::Write::new(s.path("many"))
            .with_suffix(".txt")
            .with_destination(
                |line: &String| line.split(':').next().unwrap().to_string(),
                |key: &String, base: &str| Ok(format!("{base}/{key}/part")),
            ),
    );
    p.run()
        .await
        .expect("routed write with many keys must succeed");

    let files = s.all_files();
    assert!(
        files.len() > keys,
        "closing the least recently used writer must give more files than keys: {}",
        files.len()
    );
    for key in 0..keys {
        let dir = format!("many/k{key:02}/part-");
        assert!(
            files.iter().any(|(path, _)| path.starts_with(&dir)),
            "{dir}"
        );
    }
    let mut expected = input;
    expected.sort();
    assert_eq!(sorted_lines(&files), expected);
    assert_eq!(s.temp_dirs(), Vec::<PathBuf>::new());
}

#[tokio::test]
async fn routed_windowed_write_keeps_the_records_of_one_key_in_each_window() {
    let s = Scratch::new();
    let input = vec![
        "0:a".to_string(),
        "61000:b".to_string(),
        "1000:c".to_string(),
    ];

    let p = TestPipeline::new();
    p.apply("Create", Create::new(input))
        .apply(
            "Timestamps",
            WithTimestamps::new(|line: &String| {
                Instant::from_millis(line.split(':').next().unwrap().parse().unwrap())
            })
            .with_allowed_timestamp_skew(Duration::MAX),
        )
        .apply(
            "Window",
            WindowInto::new(FixedWindows::of(Duration::from_secs(60))),
        )
        .apply(
            "Write",
            textio::Write::new(s.path("w"))
                .with_destination(
                    |_line: &String| "one".to_string(),
                    |key: &String, base: &str| Ok(format!("{base}/{key}/log")),
                )
                .with_windowed_writes()
                .with_shard_template("-S-of-N")
                .with_suffix(".txt"),
        );
    p.run().await.expect("routed windowed write must succeed");

    let files = s.all_files();
    let window_lines = |prefix: &str| {
        let in_window: Vec<_> = files
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .cloned()
            .collect();
        sorted_lines(&in_window)
    };
    assert_eq!(window_lines("w/one/log-0-60000-"), ["0:a", "1000:c"]);
    assert_eq!(window_lines("w/one/log-60000-120000-"), ["61000:b"]);
}
