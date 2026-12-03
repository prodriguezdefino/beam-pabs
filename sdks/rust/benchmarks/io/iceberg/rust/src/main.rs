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

//! Binary of the Iceberg benchmark in a Rust pipeline.

use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    beam_benchmark_io::run_with_options(
        |options, args: &beam_benchmark_iceberg::Args| {
            // A Kafka read with no end is a streaming job.
            if args.shape == beam_benchmark_iceberg::Shape::Ingest
                && args.kafka.max_read_seconds.is_none()
            {
                options.streaming = true;
            }
        },
        beam_benchmark_iceberg::build_pipeline,
    )
    .await
}
