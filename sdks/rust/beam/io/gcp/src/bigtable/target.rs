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

//! Bigtable read and write targets (tables, materialized views, authorized views) and their
//! `x-goog-request-params` routing headers.

use std::str::FromStr;

use beam::metrics::{
    ApiRequest, LABEL_BIGTABLE_PROJECT_ID, LABEL_INSTANCE_ID, LABEL_TABLE_ID, Metrics,
};
use google_cloud_gax_internal::routing_parameter;
use serde::{Deserialize, Serialize};

use super::proto::{MutateRowsRequest, ReadRowsRequest, SampleRowKeysRequest};

/// Borrowed view shared by [`ReadTarget`] and [`WriteTarget`].
enum TableOrView<'a> {
    Table {
        project: &'a str,
        instance: &'a str,
        table: &'a str,
    },
    MaterializedView {
        project: &'a str,
        instance: &'a str,
        view: &'a str,
    },
    AuthorizedView {
        project: &'a str,
        instance: &'a str,
        table: &'a str,
        view: &'a str,
    },
}

impl<'a> TableOrView<'a> {
    fn validate(&self) -> beam::Result {
        match *self {
            Self::Table {
                project,
                instance,
                table,
            } => {
                require_non_empty("project_id", project)?;
                require_non_empty("instance_id", instance)?;
                require_non_empty("table_id", table)
            }
            Self::MaterializedView {
                project,
                instance,
                view,
            } => {
                require_non_empty("project_id", project)?;
                require_non_empty("instance_id", instance)?;
                require_non_empty("materialized_view_id", view)
            }
            Self::AuthorizedView {
                project,
                instance,
                table,
                view,
            } => {
                require_non_empty("project_id", project)?;
                require_non_empty("instance_id", instance)?;
                require_non_empty("table_id", table)?;
                require_non_empty("authorized_view_id", view)
            }
        }
    }

    fn resource_name(&self) -> String {
        match *self {
            Self::Table {
                project,
                instance,
                table,
            } => format!("projects/{project}/instances/{instance}/tables/{table}"),
            Self::MaterializedView {
                project,
                instance,
                view,
            } => format!("projects/{project}/instances/{instance}/materializedViews/{view}"),
            Self::AuthorizedView {
                project,
                instance,
                table,
                view,
            } => format!(
                "projects/{project}/instances/{instance}/tables/{table}/authorizedViews/{view}"
            ),
        }
    }

    fn routing_header(&self, app_profile: Option<&str>) -> String {
        match *self {
            Self::Table {
                project,
                instance,
                table,
            }
            | Self::AuthorizedView {
                project,
                instance,
                table,
                ..
            } => {
                let table_name = format!("projects/{project}/instances/{instance}/tables/{table}");
                routing_params("table_name", &table_name, app_profile)
            }
            Self::MaterializedView {
                project, instance, ..
            } => {
                let instance_name = format!("projects/{project}/instances/{instance}");
                routing_params("name", &instance_name, app_profile)
            }
        }
    }

    fn apply_fields(
        &self,
        app_profile: Option<&str>,
        app_profile_id: &mut String,
        table_name: &mut String,
        materialized_view_name: Option<&mut String>,
        authorized_view_name: &mut String,
    ) {
        if let Some(profile) = app_profile.filter(|p| !p.is_empty()) {
            *app_profile_id = profile.to_string();
        }
        let name = self.resource_name();
        match self {
            Self::Table { .. } => *table_name = name,
            Self::MaterializedView { .. } => {
                if let Some(slot) = materialized_view_name {
                    *slot = name;
                }
            }
            Self::AuthorizedView { .. } => *authorized_view_name = name,
        }
    }

    fn lineage_segments(&self) -> [&'a str; 3] {
        match *self {
            Self::Table {
                project,
                instance,
                table,
            }
            | Self::AuthorizedView {
                project,
                instance,
                table,
                ..
            } => [project, instance, table],
            Self::MaterializedView {
                project,
                instance,
                view,
            } => [project, instance, view],
        }
    }

    fn api_request(&self, method: &'static str) -> ApiRequest {
        let [project, instance, table] = self.lineage_segments();
        Metrics::api_request(
            "BigTable",
            method,
            format!("//bigtable.googleapis.com/{}", self.resource_name()),
        )
        .with_label(LABEL_BIGTABLE_PROJECT_ID, project)
        .with_label(LABEL_INSTANCE_ID, instance)
        .with_label(LABEL_TABLE_ID, table)
    }
}

/// The Bigtable resource that a read targets.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReadTarget {
    /// Reads from `projects/{project}/instances/{instance}/tables/{table}`.
    Table {
        project: String,
        instance: String,
        table: String,
    },
    /// Reads from `projects/{project}/instances/{instance}/materializedViews/{view}`.
    MaterializedView {
        project: String,
        instance: String,
        view: String,
    },
    /// Reads from `projects/{project}/instances/{instance}/tables/{table}/authorizedViews/{view}`.
    AuthorizedView {
        project: String,
        instance: String,
        table: String,
        view: String,
    },
}

impl ReadTarget {
    /// Creates a target for a table.
    pub fn table(
        project: impl Into<String>,
        instance: impl Into<String>,
        table: impl Into<String>,
    ) -> Self {
        Self::Table {
            project: project.into(),
            instance: instance.into(),
            table: table.into(),
        }
    }

    /// Creates a target for a materialized view.
    pub fn materialized_view(
        project: impl Into<String>,
        instance: impl Into<String>,
        view: impl Into<String>,
    ) -> Self {
        Self::MaterializedView {
            project: project.into(),
            instance: instance.into(),
            view: view.into(),
        }
    }

    /// Creates a target for an authorized view of a table.
    pub fn authorized_view(
        project: impl Into<String>,
        instance: impl Into<String>,
        table: impl Into<String>,
        view: impl Into<String>,
    ) -> Self {
        Self::AuthorizedView {
            project: project.into(),
            instance: instance.into(),
            table: table.into(),
            view: view.into(),
        }
    }

    fn as_view(&self) -> TableOrView<'_> {
        match self {
            Self::Table {
                project,
                instance,
                table,
            } => TableOrView::Table {
                project,
                instance,
                table,
            },
            Self::MaterializedView {
                project,
                instance,
                view,
            } => TableOrView::MaterializedView {
                project,
                instance,
                view,
            },
            Self::AuthorizedView {
                project,
                instance,
                table,
                view,
            } => TableOrView::AuthorizedView {
                project,
                instance,
                table,
                view,
            },
        }
    }

    /// Checks that all resource identifiers of the target are non-empty.
    pub fn validate(&self) -> beam::Result {
        self.as_view().validate()
    }

    /// Returns the full resource name of the target.
    pub fn resource_name(&self) -> String {
        self.as_view().resource_name()
    }

    /// Returns the `x-goog-request-params` header value for `self` and `app_profile`.
    #[doc(hidden)]
    pub fn routing_header(&self, app_profile: Option<&str>) -> String {
        self.as_view().routing_header(app_profile)
    }

    /// Sets the target resource field and `app_profile` on a [`SampleRowKeysRequest`].
    #[doc(hidden)]
    pub fn apply_to_sample(&self, req: &mut SampleRowKeysRequest, app_profile: Option<&str>) {
        self.as_view().apply_fields(
            app_profile,
            &mut req.app_profile_id,
            &mut req.table_name,
            Some(&mut req.materialized_view_name),
            &mut req.authorized_view_name,
        );
    }

    /// Sets the target resource field and `app_profile` on a [`ReadRowsRequest`].
    #[doc(hidden)]
    pub fn apply_to_read(&self, req: &mut ReadRowsRequest, app_profile: Option<&str>) {
        self.as_view().apply_fields(
            app_profile,
            &mut req.app_profile_id,
            &mut req.table_name,
            Some(&mut req.materialized_view_name),
            &mut req.authorized_view_name,
        );
    }

    /// Returns `[project, instance, table_or_view]` for Beam source lineage.
    pub(crate) fn lineage_segments(&self) -> [&str; 3] {
        self.as_view().lineage_segments()
    }

    /// Returns a handle that records the calls of `method` on the target.
    pub(crate) fn api_request(&self, method: &'static str) -> ApiRequest {
        self.as_view().api_request(method)
    }
}

/// The Bigtable resource that a write targets. Materialized views are read-only.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WriteTarget {
    /// Writes to `projects/{project}/instances/{instance}/tables/{table}`.
    Table {
        project: String,
        instance: String,
        table: String,
    },
    /// Writes to `projects/{project}/instances/{instance}/tables/{table}/authorizedViews/{view}`.
    AuthorizedView {
        project: String,
        instance: String,
        table: String,
        view: String,
    },
}

impl WriteTarget {
    /// Creates a write target for a table.
    pub fn table(
        project: impl Into<String>,
        instance: impl Into<String>,
        table: impl Into<String>,
    ) -> Self {
        Self::Table {
            project: project.into(),
            instance: instance.into(),
            table: table.into(),
        }
    }

    /// Creates a write target for an authorized view of a table.
    pub fn authorized_view(
        project: impl Into<String>,
        instance: impl Into<String>,
        table: impl Into<String>,
        view: impl Into<String>,
    ) -> Self {
        Self::AuthorizedView {
            project: project.into(),
            instance: instance.into(),
            table: table.into(),
            view: view.into(),
        }
    }

    fn as_view(&self) -> TableOrView<'_> {
        match self {
            Self::Table {
                project,
                instance,
                table,
            } => TableOrView::Table {
                project,
                instance,
                table,
            },
            Self::AuthorizedView {
                project,
                instance,
                table,
                view,
            } => TableOrView::AuthorizedView {
                project,
                instance,
                table,
                view,
            },
        }
    }

    /// Checks that all resource identifiers of the target are non-empty.
    pub fn validate(&self) -> beam::Result {
        self.as_view().validate()
    }

    /// Resolves the name that a destination template gives. A name without `projects/`
    /// replaces the table ID, and keeps the project, instance and view ID of `self`.
    pub(crate) fn resolve_template(&self, name: &str) -> beam::Result<Self> {
        if name.starts_with("projects/") {
            return name.parse();
        }
        let target = match self {
            Self::Table {
                project, instance, ..
            } => Self::table(project, instance, name),
            Self::AuthorizedView {
                project,
                instance,
                view,
                ..
            } => Self::authorized_view(project, instance, name, view),
        };
        target.validate()?;
        Ok(target)
    }

    /// Returns the full resource name of the target.
    pub fn resource_name(&self) -> String {
        self.as_view().resource_name()
    }

    /// Returns the `x-goog-request-params` header value for `self` and `app_profile`.
    #[doc(hidden)]
    pub fn routing_header(&self, app_profile: Option<&str>) -> String {
        self.as_view().routing_header(app_profile)
    }

    /// Sets the target resource field and `app_profile` on a [`MutateRowsRequest`].
    #[doc(hidden)]
    pub fn apply_to_mutate(&self, req: &mut MutateRowsRequest, app_profile: Option<&str>) {
        self.as_view().apply_fields(
            app_profile,
            &mut req.app_profile_id,
            &mut req.table_name,
            None,
            &mut req.authorized_view_name,
        );
    }

    /// Returns `[project, instance, table]` for Beam sink lineage.
    pub(crate) fn lineage_segments(&self) -> [&str; 3] {
        self.as_view().lineage_segments()
    }

    /// Returns a handle that records the calls of `method` on the target.
    pub(crate) fn api_request(&self, method: &'static str) -> ApiRequest {
        self.as_view().api_request(method)
    }
}

/// Parses a full resource name: `projects/{project}/instances/{instance}/tables/{table}`, with
/// an optional `/authorizedViews/{view}`.
impl FromStr for WriteTarget {
    type Err = beam::Error;

    fn from_str(name: &str) -> beam::Result<Self> {
        let parts: Vec<&str> = name.split('/').collect();
        let target = match parts.as_slice() {
            ["projects", project, "instances", instance, "tables", table] => {
                Self::table(*project, *instance, *table)
            }
            [
                "projects",
                project,
                "instances",
                instance,
                "tables",
                table,
                "authorizedViews",
                view,
            ] => Self::authorized_view(*project, *instance, *table, *view),
            _ => {
                return Err(beam::Error::msg(format!(
                    "invalid Bigtable write target '{name}'"
                )));
            }
        };
        target.validate()?;
        Ok(target)
    }
}

fn require_non_empty(field: &str, value: &str) -> beam::Result {
    if value.is_empty() {
        Err(beam::Error::msg(format!("{field} must not be empty")))
    } else {
        Ok(())
    }
}

/// Returns the percent-encoded `x-goog-request-params` value of a resource and `app_profile`.
fn routing_params(key: &str, resource: &str, app_profile: Option<&str>) -> String {
    let profile = app_profile
        .filter(|p| !p.is_empty())
        .map(|p| ("app_profile_id", p));
    routing_parameter::format(&[Some((key, resource)), profile])
}
