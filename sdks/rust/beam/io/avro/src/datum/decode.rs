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

//! Decodes batches of Avro datums into [`Row`]s, one result for each frame.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_avro::reader::{Decoder as BatchDecoder, ReaderBuilder};
use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
use beam::schema::{Row, Schema};
use beam_io_arrow::arrow_array::RecordBatch;

use super::{BATCH_ROWS, CONFLUENT_MAGIC, Frame, avro_error};

/// Why a frame that does not hold one datum fails.
const NOT_ONE_DATUM: &str = "The value is not one Avro datum: it ends early or has bytes after it";

/// Stateful batch decoder of Avro datums for one reader worker.
///
/// It keeps the writer schema of each schema ID that it got, and one `arrow-avro` decoder for
/// all of them.
#[derive(Default)]
pub struct DatumDecoder(Option<Reader>);

struct Reader {
    decoder: BatchDecoder,
    writers: HashMap<u32, Arc<str>>,
}

impl DatumDecoder {
    /// Decodes `frames` into one [`Row`] result per frame, in their order.
    ///
    /// `writer` gives the writer schema of a schema ID that the decoder does not have yet. A
    /// frame whose writer schema fails gets that error. A frame that does not decode gets its
    /// own error, and the other frames still decode.
    pub fn decode_frames(
        &mut self,
        read_schema: &Arc<str>,
        row_schema: &Arc<Schema>,
        frames: &[Frame<'_>],
        writer: impl FnMut(u32) -> Result<Arc<str>, String>,
    ) -> Vec<Result<Row, String>> {
        let NewWriters { added, failed } = self.new_writers(frames, writer);
        if failed.is_empty() {
            return decode_known(&mut self.0, read_schema, row_schema, added, frames);
        }
        let failure = |id: u32| failed.iter().find(|(failed, _)| *failed == id);
        let usable: Vec<Frame<'_>> = frames
            .iter()
            .filter(|frame| failure(frame.schema_id).is_none())
            .copied()
            .collect();
        let mut rows =
            decode_known(&mut self.0, read_schema, row_schema, added, &usable).into_iter();
        frames
            .iter()
            .map(|frame| match failure(frame.schema_id) {
                Some((_, e)) => Err(e.clone()),
                None => rows
                    .next()
                    .unwrap_or_else(|| Err("The batch gave fewer rows than frames".to_string())),
            })
            .collect()
    }

    /// The writer schemas of the IDs in `frames` that the decoder does not have, and the IDs
    /// whose writer schema fails.
    fn new_writers(
        &self,
        frames: &[Frame<'_>],
        mut writer: impl FnMut(u32) -> Result<Arc<str>, String>,
    ) -> NewWriters {
        let known = |id: &u32| self.0.as_ref().is_some_and(|r| r.writers.contains_key(id));
        let mut added: Vec<(u32, Arc<str>)> = Vec::new();
        let mut failed: Vec<(u32, String)> = Vec::new();
        let mut previous = None;
        for &Frame { schema_id, .. } in frames {
            // Most batches have one schema ID, so compare with the previous ID first.
            let seen = previous == Some(schema_id)
                || known(&schema_id)
                || added.iter().any(|(id, _)| *id == schema_id)
                || failed.iter().any(|(id, _)| *id == schema_id);
            previous = Some(schema_id);
            if !seen {
                match writer(schema_id) {
                    Ok(schema) => added.push((schema_id, schema)),
                    Err(e) => failed.push((schema_id, e)),
                }
            }
        }
        NewWriters { added, failed }
    }
}

/// The writer schemas of the new IDs of a batch, and the new IDs whose writer schema fails.
struct NewWriters {
    added: Vec<(u32, Arc<str>)>,
    failed: Vec<(u32, String)>,
}

/// Decodes `frames`, whose writer schemas the reader has or `added` gives.
fn decode_known(
    slot: &mut Option<Reader>,
    read_schema: &Arc<str>,
    row_schema: &Arc<Schema>,
    added: Vec<(u32, Arc<str>)>,
    frames: &[Frame<'_>],
) -> Vec<Result<Row, String>> {
    if frames.is_empty() {
        return Vec::new();
    }
    match reader_for(slot, read_schema, added) {
        Ok(reader) => decode_isolating(reader, read_schema, row_schema, frames),
        Err(e) => frames.iter().map(|_| Err(e.clone())).collect(),
    }
}

/// The reader in `slot`, built again when `added` has writer schemas.
fn reader_for<'a>(
    slot: &'a mut Option<Reader>,
    read_schema: &Arc<str>,
    added: Vec<(u32, Arc<str>)>,
) -> Result<&'a mut Reader, String> {
    let reader = match (slot.take(), added.is_empty()) {
        (Some(reader), true) => reader,
        (old, _) => {
            let mut writers = old.map(|old| old.writers).unwrap_or_default();
            writers.extend(added);
            Reader {
                decoder: build_decoder(read_schema, &writers)?,
                writers,
            }
        }
    };
    Ok(slot.insert(reader))
}

/// Why a batch of frames failed to decode.
enum BatchFailure {
    /// Feeding frame `index` failed.
    At { index: usize, error: String },
    /// Flushing accumulated frames failed; any frame in the slice can be the cause.
    Flush(String),
}

/// Failure during [`feed`]: either parsing the current frame or flushing a full batch.
enum FeedError {
    Decode(String),
    Flush(String),
}

/// Decodes `frames` as one batch. After a frame fails, rebuilds the decoder and isolates the
/// bad frame without dropping valid frames.
fn decode_isolating(
    reader: &mut Reader,
    read_schema: &Arc<str>,
    row_schema: &Arc<Schema>,
    frames: &[Frame<'_>],
) -> Vec<Result<Row, String>> {
    let mut out = Vec::with_capacity(frames.len());
    let mut rest = frames;
    while !rest.is_empty() {
        let failure = match decode_batch(&mut reader.decoder, rest, row_schema) {
            Ok(rows) => {
                out.extend(rows);
                break;
            }
            Err(failure) => failure,
        };
        // The decoder can hold part of a datum after a failure.
        match build_decoder(read_schema, &reader.writers) {
            Ok(decoder) => reader.decoder = decoder,
            Err(e) => {
                out.extend(rest.iter().map(|_| Err(e.clone())));
                break;
            }
        }
        match failure {
            BatchFailure::At { index, error } => {
                out.extend(decode_isolating(
                    reader,
                    read_schema,
                    row_schema,
                    &rest[..index],
                ));
                out.push(Err(error));
                rest = &rest[index + 1..];
            }
            BatchFailure::Flush(error) => {
                if rest.len() == 1 {
                    out.push(Err(error));
                    break;
                }
                // A flush error can belong to any frame in `rest`, so split to isolate it.
                let mid = rest.len() / 2;
                out.extend(decode_isolating(
                    reader,
                    read_schema,
                    row_schema,
                    &rest[..mid],
                ));
                rest = &rest[mid..];
            }
        }
    }
    out
}

pub(super) fn build_decoder(
    read_schema: &Arc<str>,
    writers: &HashMap<u32, Arc<str>>,
) -> Result<BatchDecoder, String> {
    let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
    for (id, writer) in writers {
        store
            .set(Fingerprint::Id(*id), AvroSchema::new(writer.to_string()))
            .map_err(|e| format!("The writer schema {id}: {e}"))?;
    }
    ReaderBuilder::new()
        .with_batch_size(BATCH_ROWS)
        .with_reader_schema(AvroSchema::new(read_schema.to_string()))
        .with_writer_schema_store(store)
        .build_decoder()
        .map_err(|e| format!("The Avro schemas do not resolve: {e}"))
}

/// Decodes `frames` into rows, or fails with the frame index or a batch flush failure.
fn decode_batch(
    decoder: &mut BatchDecoder,
    frames: &[Frame<'_>],
    row_schema: &Arc<Schema>,
) -> Result<Vec<Result<Row, String>>, BatchFailure> {
    let mut batches = Vec::new();
    let mut flushed = 0;
    for (index, &Frame { schema_id, datum }) in frames.iter().enumerate() {
        // The decoder takes the header and the datum in two calls, so the datum is not copied.
        let [a, b, c, d] = schema_id.to_be_bytes();
        let header = [CONFLUENT_MAGIC, a, b, c, d];
        feed(decoder, &header, &mut batches, &mut flushed)
            .and_then(|()| feed(decoder, datum, &mut batches, &mut flushed))
            .and_then(|()| {
                if flushed + decoder.batch_size() - decoder.capacity() == index + 1 {
                    Ok(())
                } else {
                    Err(FeedError::Decode(NOT_ONE_DATUM.to_string()))
                }
            })
            .map_err(|err| match err {
                FeedError::Decode(error) => BatchFailure::At { index, error },
                FeedError::Flush(error) => BatchFailure::Flush(error),
            })?;
    }
    batches.extend(
        decoder
            .flush()
            .map_err(|e| BatchFailure::Flush(avro_error(e)))?,
    );
    Ok(batches
        .iter()
        .flat_map(|batch| {
            beam_io_arrow::convert_rows(batch, |rows| {
                beam_io_arrow::record_batch_to_rows(rows, row_schema)
            })
        })
        .map(|row| row.map_err(|(_, _, e)| e.to_string()))
        .collect())
}

/// Gives all of `bytes` to `decoder`, and flushes a full batch into `batches`.
fn feed(
    decoder: &mut BatchDecoder,
    bytes: &[u8],
    batches: &mut Vec<RecordBatch>,
    flushed: &mut usize,
) -> Result<(), FeedError> {
    let mut rest = bytes;
    while !rest.is_empty() {
        let consumed = decoder
            .decode(rest)
            .map_err(|e| FeedError::Decode(avro_error(e)))?;
        rest = &rest[consumed..];
        match (rest.is_empty(), decoder.batch_is_empty()) {
            (true, _) => {}
            (false, false) => {
                let batch = decoder
                    .flush()
                    .map_err(|e| FeedError::Flush(avro_error(e)))?;
                *flushed += batch.as_ref().map_or(0, RecordBatch::num_rows);
                batches.extend(batch);
            }
            (false, true) => return Err(FeedError::Decode(NOT_ONE_DATUM.to_string())),
        }
    }
    Ok(())
}
