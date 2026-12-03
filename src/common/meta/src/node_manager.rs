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

use api::region::RegionResponse;
use api::v1::flow::{DirtyWindowRequests, FlowRequest, FlowResponse};
use api::v1::region::{InsertRequests, RegionRequest};
pub use common_base::AffectedRows;
use common_query::request::{BatchScanEstimateRequest, QueryRequest};
use common_recordbatch::SendableRecordBatchStream;
use store_api::storage::RegionId;

use crate::error::Result;
use crate::peer::Peer;

/// The trait for handling requests to datanode.
#[async_trait::async_trait]
pub trait Datanode: Send + Sync {
    /// Handles DML, and DDL requests.
    async fn handle_request(&self, request: Arc<RegionRequest>) -> Result<RegionResponse>;

    /// Handles query requests
    async fn handle_query(&self, request: QueryRequest) -> Result<SendableRecordBatchStream>;

    /// Estimates expected output rows for a batch of regions sharing a scan subplan.
    ///
    /// Implementations that do not support memory-only scan estimation return an empty vector,
    /// which callers treat as unknown.
    async fn handle_batch_estimate(
        &self,
        _request: BatchScanEstimateRequest,
    ) -> Result<Vec<(RegionId, Option<u64>)>> {
        Ok(Vec::new())
    }
}

impl dyn Datanode + '_ {
    /// Handles an owned or shared request without cloning its payload.
    pub async fn handle<R>(&self, request: R) -> Result<RegionResponse>
    where
        R: Into<Arc<RegionRequest>> + Send,
    {
        self.handle_request(request.into()).await
    }
}

pub type DatanodeRef = Arc<dyn Datanode>;

/// The trait for handling requests to flownode
#[async_trait::async_trait]
pub trait Flownode: Send + Sync {
    async fn handle(&self, request: FlowRequest) -> Result<FlowResponse>;

    async fn handle_inserts(&self, request: InsertRequests) -> Result<FlowResponse>;

    /// Handles requests to mark time window as dirty.
    async fn handle_mark_window_dirty(&self, req: DirtyWindowRequests) -> Result<FlowResponse>;
}

pub type FlownodeRef = Arc<dyn Flownode>;

/// Datanode manager
#[async_trait::async_trait]
pub trait DatanodeManager: Send + Sync {
    async fn datanode(&self, node: &Peer) -> DatanodeRef;
}

pub type DatanodeManagerRef = Arc<dyn DatanodeManager>;

/// Flownode manager
#[async_trait::async_trait]
pub trait FlownodeManager: Send + Sync {
    async fn flownode(&self, node: &Peer) -> FlownodeRef;
}

pub type FlownodeManagerRef = Arc<dyn FlownodeManager>;

/// Node manager
pub trait NodeManager: DatanodeManager + FlownodeManager {}

impl<T: DatanodeManager + FlownodeManager> NodeManager for T {}

pub type NodeManagerRef = Arc<dyn NodeManager>;
