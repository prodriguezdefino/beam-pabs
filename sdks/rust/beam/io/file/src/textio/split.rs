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

//! Text record readers and newline alignment. Generic splitting is in
//! [`crate::filebasedsource`].

use crate::filesystem::FileSystem;
use beam::transforms::ProcessContext;
use beam::transforms::sdf::{OffsetRangeTracker, RestrictionTracker};
use std::io::{BufRead, BufReader, Read};

pub(crate) use crate::filebasedsource::FileRecordReader;

/// Reads newline-delimited text records using a byte-range tracker.
#[derive(Clone, Copy, Debug, Default)]
pub struct TextLineReader;

impl FileRecordReader<String> for TextLineReader {
    fn read_records(
        &self,
        fs: &dyn FileSystem,
        file: &str,
        tracker: &OffsetRangeTracker,
        ctx: &mut ProcessContext<'_, String>,
    ) -> beam::Result {
        read_file_lines_with_tracker(fs, file, tracker, |line| ctx.emit(line))
    }
}

/// Reads newline-delimited text records paired with filename using a byte-range tracker.
#[derive(Clone, Copy, Debug, Default)]
pub struct TextLineWithFilenameReader;

impl FileRecordReader<(String, String)> for TextLineWithFilenameReader {
    fn read_records(
        &self,
        fs: &dyn FileSystem,
        file: &str,
        tracker: &OffsetRangeTracker,
        ctx: &mut ProcessContext<'_, (String, String)>,
    ) -> beam::Result {
        let filename = file.to_string();
        // Each emitted pair owns its file name copy for downstream consumers.
        read_file_lines_with_tracker(fs, file, tracker, |line| ctx.emit((filename.clone(), line)))
    }
}

/// Default buffer size for text file reads (4 MiB).
const TEXTIO_BUFFER_SIZE: usize = 4 * 1024 * 1024;

/// Reads up to and including the next `\r`, `\n`, or `\r\n` delimiter from `reader`.
/// When `out` is `Some`, appends the line bytes (excluding the delimiter) to it.
/// Returns `(bytes_consumed, found_delimiter)`.
fn scan_line(
    reader: &mut impl BufRead,
    mut out: Option<&mut Vec<u8>>,
    err_context: &'static str,
) -> beam::Result<(u64, bool)> {
    let mut consumed = 0u64;
    loop {
        let available = reader
            .fill_buf()
            .map_err(|e| beam::Error::from(e).context(err_context))?;
        if available.is_empty() {
            return Ok((consumed, false));
        }
        if let Some((idx, b)) = available
            .iter()
            .copied()
            .enumerate()
            .find(|&(_, b)| b == b'\r' || b == b'\n')
        {
            if let Some(buf) = out.as_deref_mut() {
                buf.extend_from_slice(&available[..idx]);
            }
            reader.consume(idx + 1);
            consumed += (idx + 1) as u64;
            if b == b'\r' {
                let next = reader
                    .fill_buf()
                    .map_err(|e| beam::Error::from(e).context(err_context))?;
                if next.first() == Some(&b'\n') {
                    reader.consume(1);
                    consumed += 1;
                }
            }
            return Ok((consumed, true));
        }
        let len = available.len();
        if let Some(buf) = out.as_deref_mut() {
            buf.extend_from_slice(available);
        }
        reader.consume(len);
        consumed += len as u64;
    }
}

/// An iterator-like reader yielding lines with their starting byte offsets.
struct OffsetLines<R> {
    reader: R,
    current_offset: u64,
    buf: Vec<u8>,
}

impl<R: BufRead> OffsetLines<R> {
    fn new(reader: R, start_offset: u64) -> Self {
        Self {
            reader,
            current_offset: start_offset,
            buf: Vec::with_capacity(1024),
        }
    }

    /// Read the next line, returning the line's starting offset and line content.
    fn next_line(&mut self) -> beam::Result<Option<(i64, String)>> {
        let line_offset = i64::try_from(self.current_offset).unwrap_or(i64::MAX);
        self.buf.clear();

        let (consumed, found_delimiter) =
            scan_line(&mut self.reader, Some(&mut self.buf), "Failed to read line")?;
        self.current_offset += consumed;

        if !found_delimiter && self.buf.is_empty() {
            return Ok(None);
        }

        std::str::from_utf8(&self.buf)
            .map_err(|e| beam::Error::from(e).context("UTF-8 decode error"))
            .map(|line| Some((line_offset, line.to_string())))
    }
}

fn skip_to_next_record(reader: &mut BufReader<Box<dyn Read + Send>>) -> beam::Result<u64> {
    let (skipped, _) = scan_line(reader, None, "Failed to skip partial line")?;
    Ok(skipped)
}

fn open_offset_reader(
    fs: &dyn FileSystem,
    file: &str,
    start: u64,
) -> beam::Result<OffsetLines<BufReader<Box<dyn Read + Send>>>> {
    let open_offset = if start > 0 {
        start.saturating_sub(1)
    } else {
        0
    };
    let mut reader = BufReader::with_capacity(
        TEXTIO_BUFFER_SIZE,
        fs.open_read_range(file, open_offset, 0).map_err(|e| {
            beam::Error::from(e).context(format!("Failed to open range for '{file}'"))
        })?,
    );

    let mut current_offset = open_offset;
    if start > 0 {
        let mut first_byte = [0u8; 1];
        let n = reader.read(&mut first_byte).map_err(|e| {
            beam::Error::from(e).context(format!("Failed to read prefix byte from '{file}'"))
        })?;
        if n > 0 {
            current_offset += 1;
            if first_byte[0] == b'\r' {
                let next = reader.fill_buf().map_err(|e| {
                    beam::Error::from(e).context(format!("Failed to read '{file}'"))
                })?;
                if !next.is_empty() && next[0] == b'\n' {
                    reader.consume(1);
                    current_offset += 1;
                }
            } else if first_byte[0] != b'\n' {
                let bytes_skipped = skip_to_next_record(&mut reader)?;
                current_offset += bytes_skipped;
            }
        }
    }

    Ok(OffsetLines::new(reader, current_offset))
}

fn read_file_lines_with_tracker<F>(
    fs: &dyn FileSystem,
    file: &str,
    tracker: &OffsetRangeTracker,
    mut on_line: F,
) -> beam::Result
where
    F: FnMut(String) -> beam::Result,
{
    let rest = tracker.current_restriction();
    if rest.is_empty() {
        return Ok(());
    }

    let start_offset = u64::try_from(rest.start.max(0)).unwrap_or(0);
    let mut lines = open_offset_reader(fs, file, start_offset)?;
    while let Some((offset, line)) = lines.next_line()? {
        if offset >= rest.end || !tracker.try_claim(&offset) {
            break;
        }
        on_line(line)?;
    }

    let end_offset = u64::try_from(rest.end.max(0)).unwrap_or(0);
    if lines.current_offset >= end_offset {
        tracker.try_claim(&rest.end);
    }

    Ok(())
}
