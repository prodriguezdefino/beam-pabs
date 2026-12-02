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

//! The output of a write to an external service.

use std::collections::HashMap;

use crate::pipeline::Pipeline;
use crate::schema::Row;
use crate::values::{PCollection, POutput};

/// The output of a write to an external service: the rows that the write did not write.
#[derive(Clone, Debug)]
pub struct WriteResult {
    /// Rows that did not convert or that the service rejected, with the reason, in the global
    /// window. Each connector gives the schema of these rows.
    pub failures: PCollection<Row>,
}

impl POutput for WriteResult {
    fn pipeline(&self) -> &Pipeline {
        self.failures.pipeline()
    }

    fn pcollection_ids(&self) -> HashMap<String, String> {
        HashMap::from([("failures".to_string(), self.failures.id().to_string())])
    }
}
