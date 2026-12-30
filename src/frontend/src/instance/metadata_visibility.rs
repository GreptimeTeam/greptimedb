// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use auth::{DASHBOARD_QUERY, PIPELINE_QUERY, PermissionCheckerRef, PermissionReq, PermissionResp};
use catalog::system_schema::visibility::{
    MetadataObject, MetadataResource, MetadataVisibilityProvider,
};
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use session::context::QueryContext;

pub(crate) struct PermissionBasedVisibility(pub(crate) PermissionCheckerRef);

impl MetadataVisibilityProvider for PermissionBasedVisibility {
    fn is_visible(
        &self,
        ctx: &QueryContext,
        object: MetadataObject<'_>,
    ) -> Result<bool, BoxedError> {
        let req = match object {
            MetadataObject::Table {
                catalog,
                schema,
                table,
                is_physical_metric_table,
                is_system_object,
            } => {
                // A system-schema object is decided by the system-table policy,
                // which also governs a direct SELECT on that relation.
                if is_system_object {
                    PermissionReq::SystemTableMetadataRead {
                        catalog,
                        schema,
                        table,
                    }
                } else {
                    PermissionReq::TableMetadataRead {
                        catalog,
                        schema,
                        table,
                        is_physical_metric_table,
                    }
                }
            }
            MetadataObject::Schema { catalog, schema } => {
                PermissionReq::SchemaRead { catalog, schema }
            }
            MetadataObject::Resource {
                catalog,
                kind,
                name,
            } => match kind {
                MetadataResource::Dashboard => PermissionReq::Dashboard {
                    catalog,
                    action: DASHBOARD_QUERY,
                    name: Some(name),
                },
                MetadataResource::Pipeline => PermissionReq::Pipeline {
                    catalog,
                    action: PIPELINE_QUERY,
                    name: Some(name),
                },
                MetadataResource::Flow => PermissionReq::FlowRead { catalog, name },
                MetadataResource::Trigger => PermissionReq::TriggerRead { catalog, name },
            },
        };
        match self.0.check_permission(ctx.current_user(), req) {
            Ok(PermissionResp::Allow) => Ok(true),
            Ok(PermissionResp::Reject) => Ok(false),
            Err(error)
                if matches!(
                    error.status_code(),
                    StatusCode::PermissionDenied | StatusCode::AccessDenied
                ) =>
            {
                Ok(false)
            }
            Err(error) => Err(BoxedError::new(error)),
        }
    }
}
