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

//! Fast tests of the Google Cloud BigQuery connectors with no service and no runtime: table
//! specs, schemas, options, pipeline shapes, the pure parts of the Storage Read and Storage
//! Write connectors and the cross-language transforms (`xlang`). `bigquery_service` holds
//! the tests against in-process fakes.

mod schema;
mod table;
mod xlang;

mod read {
    mod construction;
    mod failures;
    mod options;
    mod restriction;
}

mod write {
    mod buffer;
    mod buffered;
    mod construction;
    mod encode;
    mod options;
    mod projection;
    mod schema;
}
