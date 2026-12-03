/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.gradle.rust.container

import static org.junit.Assert.assertEquals
import static org.junit.Assert.assertThrows

import groovy.transform.CompileStatic
import org.gradle.api.GradleException
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class RustContainerTasksTest {

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  @Test
  void parseWorkspaceRustVersionReadsWorkspacePackageOnly() {
    File cargoToml = tempDir.newFile('Cargo.toml')
    cargoToml.setText('''\
[workspace]
members = ["beam"]

[package]
rust-version = "1.0.0"

[workspace.package]
edition = "2024"
rust-version = "1.100.1" # matches Dockerfile.builder

[workspace.dependencies]
rust-version = "1.50.0"
''', 'UTF-8')

    assertEquals('1.100.1', RustContainerTasks.parseWorkspaceRustVersion(cargoToml))
  }

  @Test
  void parseWorkspaceRustVersionFailsWhenMissingOrAbsent() {
    File missing = new File(tempDir.root, 'missing.toml')
    assertThrows(GradleException) {
      RustContainerTasks.parseWorkspaceRustVersion(missing)
    }

    File withoutVersion = tempDir.newFile('NoVersion.toml')
    withoutVersion.setText('''\
[workspace.package]
edition = "2024"
''', 'UTF-8')
    assertThrows(GradleException) {
      RustContainerTasks.parseWorkspaceRustVersion(withoutVersion)
    }
  }
}
