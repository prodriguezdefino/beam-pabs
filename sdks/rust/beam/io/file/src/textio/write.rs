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

//! Sink transform for writing text files.

use crate::sink::TextFormat;

crate::define_format_write! {
    elem = String,
    format = TextFormat,
    write_docs = [
        /// Writes each element of a `PCollection<String>` as one line of text.
        ///
        /// Built on [`WriteFiles`](crate::WriteFiles); outputs the written file paths. By default
        /// the runner chooses the shard count, and the shard goes before the extension:
        /// `"/out/words.txt"` produces `/out/words-00000-of-00003.txt`.
    ],
    new_doc = "Writes files named after `prefix`, e.g. `/out/words.txt` or `gs://b/out/part`.",
    dest_doc = "Takes a key from each line with `route`. `resolve` gives the output prefix for a key and the prefix of the write.",
    routed_doc = "Writes `(K, String)` pairs. `resolve` gives the output prefix for a key and the prefix of the write.",
    compression_doc = "Compresses each output file with `compression` and appends its extension.",
}
