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

//! Connector tests (one binary): the connection, Google authentication, offset commits, the
//! time limits of a read call, the parked assignments of the read, the delivery results of the
//! write and the expansion of the read and the write. No test connects to a broker.

mod auth;
mod call;
mod client;
mod commits;
mod delivery;
mod parking;
mod read;
mod restriction;
mod routed_write;
mod timestamps;
mod watch;
mod write;
