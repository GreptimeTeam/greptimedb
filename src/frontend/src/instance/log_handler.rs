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

use std::sync::Arc;

use api::v1::RowInsertRequests;
use async_trait::async_trait;
use auth::{
    LOG_WRITE, PIPELINE_DELETE, PIPELINE_INSERT, PIPELINE_QUERY, PermissionChecker,
    PermissionCheckerRef, PermissionReq,
};
use client::Output;
use common_error::ext::BoxedError;
use datatypes::timestamp::TimestampNanosecond;
use pipeline::{Pipeline, PipelineInfo, PipelineOptions, PipelineVersion};
use servers_api::error::{
    AuthSnafu, Error as ServerError, ExecuteGrpcRequestSnafu, PipelineSnafu, Result as ServerResult,
};
use servers_api::interceptor::{LogIngestInterceptor, LogIngestInterceptorRef};
use servers_api::query_handler::{ElasticsearchMetadataKind, PipelineHandler};
use session::context::{QueryContext, QueryContextRef};
use snafu::ResultExt;
use table::Table;

use crate::instance::Instance;

impl Instance {
    async fn prepare_log_insert(
        &self,
        log: RowInsertRequests,
        ctx: QueryContextRef,
    ) -> ServerResult<RowInsertRequests> {
        self.plugins
            .get::<PermissionCheckerRef>()
            .as_ref()
            .check_permission(ctx.current_user(), PermissionReq::Action(LOG_WRITE))
            .context(AuthSnafu)?;

        let log = self
            .plugins
            .get::<LogIngestInterceptorRef<ServerError>>()
            .as_ref()
            .pre_ingest(log, ctx.clone())?;

        self.check_row_insert_permission(&log, &ctx, PermissionReq::Action(LOG_WRITE))
            .context(AuthSnafu)?;

        Ok(log)
    }
}

#[async_trait]
impl PipelineHandler for Instance {
    async fn insert(&self, log: RowInsertRequests, ctx: QueryContextRef) -> ServerResult<Output> {
        let log = self.prepare_log_insert(log, ctx.clone()).await?;
        self.handle_log_inserts(log, Arc::new(ctx.fork())).await
    }

    async fn insert_all(
        &self,
        inputs: Vec<(QueryContextRef, RowInsertRequests)>,
    ) -> ServerResult<Vec<ServerResult<Output>>> {
        let mut prepared = Vec::with_capacity(inputs.len());
        for (ctx, log) in inputs {
            let log = self.prepare_log_insert(log, ctx.clone()).await?;
            // Detach from context clones retained by pre-ingest hooks so the
            // checked schema cannot change before this batch is written.
            prepared.push((Arc::new(ctx.fork()), log));
        }

        operator::insert::admit_row_insert_batches(&mut prepared)
            .await
            .map_err(BoxedError::new)
            .context(servers_api::error::ExecuteGrpcQuerySnafu)?;

        let mut outputs = Vec::with_capacity(prepared.len());
        for (ctx, log) in prepared {
            outputs.push(self.handle_log_inserts(log, ctx).await);
        }
        Ok(outputs)
    }

    fn check_pipeline_query_permission(
        &self,
        query_ctx: &QueryContextRef,
        name: Option<&str>,
    ) -> ServerResult<()> {
        self.check_permission(
            query_ctx,
            PermissionReq::Pipeline {
                catalog: query_ctx.current_catalog(),
                action: PIPELINE_QUERY,
                name,
            },
        )
    }

    async fn get_pipeline(
        &self,
        name: &str,
        version: PipelineVersion,
        query_ctx: QueryContextRef,
    ) -> ServerResult<Arc<Pipeline>> {
        self.pipeline_operator
            .get_pipeline(query_ctx, name, version)
            .await
            .context(PipelineSnafu)
    }

    async fn insert_pipeline(
        &self,
        name: &str,
        content_type: &str,
        pipeline: &str,
        query_ctx: QueryContextRef,
    ) -> ServerResult<PipelineInfo> {
        self.check_permission(
            &query_ctx,
            PermissionReq::Pipeline {
                catalog: query_ctx.current_catalog(),
                action: PIPELINE_INSERT,
                name: Some(name),
            },
        )?;
        self.pipeline_operator
            .insert_pipeline(name, content_type, pipeline, query_ctx)
            .await
            .context(PipelineSnafu)
    }

    async fn delete_pipeline(
        &self,
        name: &str,
        version: PipelineVersion,
        ctx: QueryContextRef,
    ) -> ServerResult<Option<()>> {
        self.check_permission(
            &ctx,
            PermissionReq::Pipeline {
                catalog: ctx.current_catalog(),
                action: PIPELINE_DELETE,
                name: Some(name),
            },
        )?;
        self.pipeline_operator
            .delete_pipeline(name, version, ctx)
            .await
            .context(PipelineSnafu)
    }

    async fn get_table(
        &self,
        table: &str,
        query_ctx: &QueryContext,
    ) -> std::result::Result<Option<Arc<Table>>, catalog::error::Error> {
        let catalog = query_ctx.current_catalog();
        let schema = query_ctx.current_schema();
        self.catalog_manager
            .table(catalog, &schema, table, None)
            .await
    }

    fn pipeline_options(&self) -> &PipelineOptions {
        self.pipeline_operator.options()
    }

    fn build_pipeline(&self, pipeline: &str) -> ServerResult<Pipeline> {
        self.pipeline_operator
            .build_pipeline(pipeline)
            .context(PipelineSnafu)
    }

    async fn get_pipeline_str(
        &self,
        name: &str,
        version: PipelineVersion,
        query_ctx: QueryContextRef,
    ) -> ServerResult<(String, TimestampNanosecond)> {
        self.check_permission(
            &query_ctx,
            PermissionReq::Pipeline {
                catalog: query_ctx.current_catalog(),
                action: PIPELINE_QUERY,
                name: Some(name),
            },
        )?;
        self.pipeline_operator
            .get_pipeline_str(name, version, query_ctx)
            .await
            .context(PipelineSnafu)
    }

    async fn put_elasticsearch_metadata(
        &self,
        kind: ElasticsearchMetadataKind,
        db: &str,
        name: &str,
        body: &str,
        query_ctx: QueryContextRef,
    ) -> ServerResult<()> {
        self.put_elasticsearch_metadata_inner(kind, db, name, body, query_ctx)
            .await
    }

    async fn list_elasticsearch_metadata(
        &self,
        kind: ElasticsearchMetadataKind,
        db: &str,
        name: Option<&str>,
        query_ctx: QueryContextRef,
    ) -> ServerResult<Vec<(String, String)>> {
        self.list_elasticsearch_metadata_inner(kind, db, name, query_ctx)
            .await
    }

    async fn delete_elasticsearch_metadata(
        &self,
        kind: ElasticsearchMetadataKind,
        db: &str,
        name: &str,
        query_ctx: QueryContextRef,
    ) -> ServerResult<bool> {
        self.delete_elasticsearch_metadata_inner(kind, db, name, query_ctx)
            .await
    }
}

impl Instance {
    pub async fn handle_log_inserts(
        &self,
        log: RowInsertRequests,
        ctx: QueryContextRef,
    ) -> ServerResult<Output> {
        self.inserter
            .handle_log_inserts(log, ctx, self.statement_executor.as_ref())
            .await
            .map_err(BoxedError::new)
            .context(ExecuteGrpcRequestSnafu)
    }

    pub async fn handle_trace_inserts(
        &self,
        rows: RowInsertRequests,
        ctx: QueryContextRef,
    ) -> ServerResult<Output> {
        self.inserter
            .handle_trace_inserts(rows, ctx, self.statement_executor.as_ref())
            .await
            .map_err(BoxedError::new)
            .context(ExecuteGrpcRequestSnafu)
    }
}
