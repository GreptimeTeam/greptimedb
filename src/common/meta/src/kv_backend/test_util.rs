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

use std::any::Any;
use std::sync::{Arc, Mutex};

use derive_builder::Builder;
use futures::future::BoxFuture;

use crate::error::{Error, Result};
use crate::kv_backend::memory::MemoryKvBackend;
use crate::kv_backend::txn::{Txn, TxnRequest, TxnResponse};
use crate::kv_backend::{
    BatchDeleteRequest, BatchDeleteResponse, BatchGetRequest, BatchGetResponse, BatchPutRequest,
    BatchPutResponse, DeleteRangeRequest, DeleteRangeResponse, KvBackend, KvBackendCapabilities,
    KvBackendRef, PutRequest, PutResponse, RangeRequest, RangeResponse, TxnCapability, TxnService,
};

pub type MockFn<Req, Resp> = Arc<dyn Fn(Req) -> Result<Resp> + Send + Sync>;

/// An asynchronous callback for mock backend operations.
pub type AsyncMockFn<Req, Resp> =
    Arc<dyn Fn(Req) -> BoxFuture<'static, Result<Resp>> + Send + Sync>;

/// A mock kv backend for testing.
#[derive(Builder)]
pub struct MockKvBackend {
    #[builder(default)]
    pub capabilities: KvBackendCapabilities,
    #[builder(setter(strip_option), default)]
    pub range_fn: Option<MockFn<RangeRequest, RangeResponse>>,
    /// Takes precedence over the synchronous range callback when set.
    #[builder(setter(strip_option), default)]
    pub range_async_fn: Option<AsyncMockFn<RangeRequest, RangeResponse>>,
    #[builder(setter(strip_option), default)]
    pub put_fn: Option<MockFn<PutRequest, PutResponse>>,
    #[builder(setter(strip_option), default)]
    pub batch_put_fn: Option<MockFn<BatchPutRequest, BatchPutResponse>>,
    #[builder(setter(strip_option), default)]
    pub batch_get_fn: Option<MockFn<BatchGetRequest, BatchGetResponse>>,
    #[builder(setter(strip_option), default)]
    pub delete_range_fn: Option<MockFn<DeleteRangeRequest, DeleteRangeResponse>>,
    #[builder(setter(strip_option), default)]
    pub batch_delete_fn: Option<MockFn<BatchDeleteRequest, BatchDeleteResponse>>,
    #[builder(setter(strip_option), default)]
    pub txn: Option<MockFn<Txn, TxnResponse>>,
    #[builder(setter(strip_option), default)]
    pub max_txn_ops: Option<usize>,
}

#[async_trait::async_trait]
impl TxnService for MockKvBackend {
    type Error = crate::error::Error;

    async fn txn(&self, txn: Txn) -> Result<TxnResponse> {
        if let Some(f) = &self.txn {
            f(txn)
        } else {
            unimplemented!()
        }
    }

    fn txn_capability(&self) -> Option<TxnCapability> {
        self.max_txn_ops
            .or_else(|| self.txn.as_ref().map(|_| usize::MAX))
            .map(|max_ops| TxnCapability { max_ops })
    }
}

#[async_trait::async_trait]
impl KvBackend for MockKvBackend {
    fn capabilities(&self) -> KvBackendCapabilities {
        self.capabilities
    }

    fn name(&self) -> &str {
        "mock_kv_backend"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn range(&self, req: RangeRequest) -> Result<RangeResponse> {
        if let Some(f) = &self.range_async_fn {
            f(req).await
        } else if let Some(f) = &self.range_fn {
            f(req)
        } else {
            unimplemented!()
        }
    }

    async fn put(&self, req: PutRequest) -> Result<PutResponse> {
        if let Some(f) = &self.put_fn {
            f(req)
        } else {
            unimplemented!()
        }
    }

    async fn batch_put(&self, req: BatchPutRequest) -> Result<BatchPutResponse> {
        if let Some(f) = &self.batch_put_fn {
            f(req)
        } else {
            unimplemented!()
        }
    }

    async fn batch_get(&self, req: BatchGetRequest) -> Result<BatchGetResponse> {
        if let Some(f) = &self.batch_get_fn {
            f(req)
        } else {
            unimplemented!()
        }
    }

    async fn delete_range(&self, req: DeleteRangeRequest) -> Result<DeleteRangeResponse> {
        if let Some(f) = &self.delete_range_fn {
            f(req)
        } else {
            unimplemented!()
        }
    }

    async fn batch_delete(&self, req: BatchDeleteRequest) -> Result<BatchDeleteResponse> {
        if let Some(f) = &self.batch_delete_fn {
            f(req)
        } else {
            unimplemented!()
        }
    }
}

/// A [KvBackend] that runs `before_txn` before each transaction of `inner`.
pub struct TxnObservingKvBackend {
    /// The kv backend every request is forwarded to.
    pub inner: KvBackendRef,
    /// Runs before each transaction is forwarded to `inner`.
    pub before_txn: Box<dyn Fn() + Send + Sync>,
}

#[async_trait::async_trait]
impl TxnService for TxnObservingKvBackend {
    type Error = crate::error::Error;

    async fn txn(&self, txn: Txn) -> Result<TxnResponse> {
        (self.before_txn)();
        self.inner.txn(txn).await
    }

    fn txn_capability(&self) -> Option<TxnCapability> {
        self.inner.txn_capability()
    }
}

#[async_trait::async_trait]
impl KvBackend for TxnObservingKvBackend {
    fn capabilities(&self) -> KvBackendCapabilities {
        self.inner.capabilities()
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn range(&self, req: RangeRequest) -> Result<RangeResponse> {
        self.inner.range(req).await
    }

    async fn put(&self, req: PutRequest) -> Result<PutResponse> {
        self.inner.put(req).await
    }

    async fn batch_put(&self, req: BatchPutRequest) -> Result<BatchPutResponse> {
        self.inner.batch_put(req).await
    }

    async fn batch_get(&self, req: BatchGetRequest) -> Result<BatchGetResponse> {
        self.inner.batch_get(req).await
    }

    async fn delete_range(&self, req: DeleteRangeRequest) -> Result<DeleteRangeResponse> {
        self.inner.delete_range(req).await
    }

    async fn batch_delete(&self, req: BatchDeleteRequest) -> Result<BatchDeleteResponse> {
        self.inner.batch_delete(req).await
    }
}

/// A [KvBackend] that panics on a transaction with more than `max_txn_ops` compares and
/// operations in total, and records the size of each transaction.
pub struct TxnOpLimitKvBackend {
    pub inner: Arc<MemoryKvBackend<Error>>,
    pub max_txn_ops: usize,
    pub txn_op_counts: Mutex<Vec<usize>>,
}

#[async_trait::async_trait]
impl TxnService for TxnOpLimitKvBackend {
    type Error = Error;

    async fn txn(&self, txn: Txn) -> Result<TxnResponse> {
        let TxnRequest {
            compare,
            success,
            failure,
        } = txn.req();
        let txn_ops = compare.len() + success.len() + failure.len();
        assert!(
            txn_ops <= self.max_txn_ops,
            "txn ops {txn_ops} exceeds limit {}",
            self.max_txn_ops
        );
        self.txn_op_counts.lock().unwrap().push(txn_ops);
        self.inner.txn(txn).await
    }

    fn txn_capability(&self) -> Option<TxnCapability> {
        Some(TxnCapability {
            max_ops: self.max_txn_ops,
        })
    }
}

#[async_trait::async_trait]
impl KvBackend for TxnOpLimitKvBackend {
    fn name(&self) -> &str {
        "txn_op_limit"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn range(&self, req: RangeRequest) -> Result<RangeResponse> {
        self.inner.range(req).await
    }

    async fn put(&self, req: PutRequest) -> Result<PutResponse> {
        self.inner.put(req).await
    }

    async fn batch_put(&self, req: BatchPutRequest) -> Result<BatchPutResponse> {
        self.inner.batch_put(req).await
    }

    async fn batch_get(&self, req: BatchGetRequest) -> Result<BatchGetResponse> {
        self.inner.batch_get(req).await
    }

    async fn delete_range(&self, req: DeleteRangeRequest) -> Result<DeleteRangeResponse> {
        self.inner.delete_range(req).await
    }

    async fn batch_delete(&self, req: BatchDeleteRequest) -> Result<BatchDeleteResponse> {
        self.inner.batch_delete(req).await
    }
}
