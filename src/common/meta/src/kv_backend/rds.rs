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
use std::collections::HashMap;
use std::marker::PhantomData;
#[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
use std::sync::{LazyLock, OnceLock};
use std::time::Duration;

use backon::{BackoffBuilder, ExponentialBuilder};
use common_telemetry::{debug, info};
use strum::AsRefStr;

use crate::error::{Error, RdsTransactionRetryFailedSnafu, Result, UnexpectedSnafu};
use crate::kv_backend::txn::{
    Compare, Txn as KvTxn, TxnOp, TxnOpResponse, TxnResponse as KvTxnResponse,
};
use crate::kv_backend::{
    ClosableKvBackend, KvBackend, KvBackendCapabilities, TxnCapability, TxnService,
};
use crate::metrics::METRIC_META_TXN_REQUEST;
use crate::rpc::KeyValue;
use crate::rpc::store::{
    BatchDeleteRequest, BatchDeleteResponse, BatchGetRequest, BatchGetResponse, BatchPutRequest,
    BatchPutResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest, PutResponse,
    RangeRequest, RangeResponse,
};

const RDS_STORE_OP_BATCH_GET: &str = "batch_get";
const RDS_STORE_OP_BATCH_PUT: &str = "batch_put";
const RDS_STORE_OP_RANGE_QUERY: &str = "range_query";
const RDS_STORE_OP_RANGE_DELETE: &str = "range_delete";
const RDS_STORE_OP_BATCH_DELETE: &str = "batch_delete";

#[cfg(feature = "pg_kvbackend")]
pub mod postgres;
#[cfg(feature = "pg_kvbackend")]
pub use postgres::PgStore;

#[cfg(feature = "mysql_kvbackend")]
mod mysql;
#[cfg(feature = "mysql_kvbackend")]
pub use mysql::MySqlStore;

const RDS_STORE_TXN_RETRY_COUNT: usize = 3;

const EMPTY: &[u8] = &[0];

/// Type of range template.
#[derive(Debug, Clone, Copy, AsRefStr)]
enum RangeTemplateType {
    Point,
    Range,
    Full,
    LeftBounded,
    // Kept distinct for metrics; the SQL uses the same byte bounds as Range.
    Prefix,
}

impl RangeTemplateType {
    /// Builds the parameters using the bounds defined by [RangeRequest].
    fn build_params(&self, key: Vec<u8>, range_end: Vec<u8>) -> Vec<Vec<u8>> {
        match self {
            RangeTemplateType::Point | RangeTemplateType::LeftBounded => vec![key],
            RangeTemplateType::Range | RangeTemplateType::Prefix => vec![key, range_end],
            RangeTemplateType::Full => vec![],
        }
    }
}

/// Templates for range request.
#[derive(Debug, Clone)]
struct RangeTemplate {
    point: String,
    range: String,
    full: String,
    left_bounded: String,
}

impl RangeTemplate {
    /// Gets the template for the given type.
    fn get(&self, typ: RangeTemplateType) -> &str {
        match typ {
            RangeTemplateType::Point => &self.point,
            RangeTemplateType::Range | RangeTemplateType::Prefix => &self.range,
            RangeTemplateType::Full => &self.full,
            RangeTemplateType::LeftBounded => &self.left_bounded,
        }
    }

    /// Adds limit to the template.
    fn with_limit(template: &str, limit: i64) -> String {
        if limit == 0 {
            return format!("{};", template);
        }
        format!("{} LIMIT {};", template, limit)
    }
}

fn is_prefix_range(start: &[u8], end: &[u8]) -> bool {
    match (start.split_last(), end.split_last()) {
        (Some((start_last, start_prefix)), Some((end_last, end_prefix))) => {
            start_last.checked_add(1) == Some(*end_last) && start_prefix == end_prefix
        }
        _ => false,
    }
}

/// Determine the template type for range request.
fn range_template(key: &[u8], range_end: &[u8]) -> RangeTemplateType {
    match (key, range_end) {
        (_, &[]) => RangeTemplateType::Point,
        (EMPTY, EMPTY) => RangeTemplateType::Full,
        (_, EMPTY) => RangeTemplateType::LeftBounded,
        (start, end) => {
            if is_prefix_range(start, end) {
                RangeTemplateType::Prefix
            } else {
                RangeTemplateType::Range
            }
        }
    }
}

/// Maximum keys or key-value pairs per statement, read once on first use.
/// `GREPTIME_RDS_BATCH_SIZE` accepts 1..=65_535; other values use 65_535.
/// Each backend additionally caps writes by its bind-parameter limit.
#[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
pub(crate) static RDS_BATCH_SIZE: LazyLock<usize> = LazyLock::new(|| {
    let value = std::env::var("GREPTIME_RDS_BATCH_SIZE").ok();
    parse_batch_size(value.as_deref())
});

#[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
static RUSTLS_CRYPTO_PROVIDER_INIT: OnceLock<std::result::Result<(), String>> = OnceLock::new();

#[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
pub(crate) fn ensure_rustls_crypto_provider_installed() -> Result<()> {
    RUSTLS_CRYPTO_PROVIDER_INIT
        .get_or_init(|| {
            if rustls::crypto::CryptoProvider::get_default().is_some() {
                return Ok(());
            }

            match rustls::crypto::CryptoProvider::install_default(
                rustls::crypto::aws_lc_rs::default_provider(),
            ) {
                Ok(()) => Ok(()),
                Err(_provider) if rustls::crypto::CryptoProvider::get_default().is_some() => {
                    Ok(())
                }
                Err(provider) => Err(format!(
                    "Failed to install rustls CryptoProvider, existing default: {:?}, attempted provider: {:?}",
                    rustls::crypto::CryptoProvider::get_default(),
                    provider
                )),
            }
        })
        .clone()
        .map_err(|err_msg| {
            info!("Failed to install rustls crypto provider: {err_msg}");
            UnexpectedSnafu { err_msg }.build()
        })
}

/// Query executor for rds. It can execute queries or generate a transaction executor.
#[async_trait::async_trait]
pub trait Executor: Send + Sync {
    type Transaction<'a>: 'a + Transaction<'a>
    where
        Self: 'a;

    fn name() -> &'static str;

    async fn query(&mut self, query: &str, params: &[&Vec<u8>]) -> Result<Vec<KeyValue>>;

    /// Some queries don't need to return any result, such as `DELETE`.
    async fn execute(&mut self, query: &str, params: &[&Vec<u8>]) -> Result<()> {
        self.query(query, params).await?;
        Ok(())
    }

    async fn txn_executor<'a>(&'a mut self) -> Result<Self::Transaction<'a>>;

    /// Starts a read-only transaction whose plain reads share one snapshot.
    async fn read_only_txn_executor<'a>(&'a mut self) -> Result<Self::Transaction<'a>>;
}

/// Transaction query executor for rds. It can execute queries in transaction or commit the transaction.
#[async_trait::async_trait]
pub trait Transaction<'a>: Send + Sync {
    async fn query(&mut self, query: &str, params: &[&Vec<u8>]) -> Result<Vec<KeyValue>>;

    async fn execute(&mut self, query: &str, params: &[&Vec<u8>]) -> Result<()> {
        self.query(query, params).await?;
        Ok(())
    }

    async fn commit(self) -> Result<()>;
}

/// Factory for creating default and transaction query executors.
#[async_trait::async_trait]
pub trait ExecutorFactory<T: Executor>: Send + Sync {
    /// Closes the connection pool to new acquisitions. This affects all shared pool handles.
    /// MySQL waits for checked-out connections to be returned; PostgreSQL allows them to
    /// finish and releases them when returned. Stop consumers before closing the backend.
    async fn close(&self);

    async fn default_executor(&self) -> Result<T>;

    async fn txn_executor<'a>(&self, default_executor: &'a mut T) -> Result<T::Transaction<'a>>;
}

/// Rds backed store for metsrv
pub struct RdsStore<T, S, R>
where
    T: Executor + Send + Sync,
    S: ExecutorFactory<T> + Send + Sync,
{
    max_txn_ops: usize,
    txn_retry_count: usize,
    executor_factory: S,
    sql_template_set: R,
    _phantom: PhantomData<T>,
}

pub enum ExecutorImpl<'a, T: Executor + 'a> {
    Default(T),
    Txn(T::Transaction<'a>),
}

impl<T: Executor> ExecutorImpl<'_, T> {
    async fn query(&mut self, query: &str, params: &Vec<&Vec<u8>>) -> Result<Vec<KeyValue>> {
        match self {
            Self::Default(executor) => executor.query(query, params).await,
            Self::Txn(executor) => executor.query(query, params).await,
        }
    }

    #[allow(dead_code)] // Used in #[cfg(feature = "mysql_kvbackend")]
    async fn execute(&mut self, query: &str, params: &Vec<&Vec<u8>>) -> Result<()> {
        match self {
            Self::Default(executor) => executor.execute(query, params).await,
            Self::Txn(executor) => executor.execute(query, params).await,
        }
    }

    async fn commit(self) -> Result<()> {
        match self {
            Self::Txn(executor) => executor.commit().await,
            _ => Ok(()),
        }
    }
}

#[async_trait::async_trait]
pub trait KvQueryExecutor<T: Executor> {
    async fn range_with_query_executor(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        req: RangeRequest,
    ) -> Result<RangeResponse>;

    async fn put_with_query_executor(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        req: PutRequest,
    ) -> Result<PutResponse> {
        let kv = KeyValue {
            key: req.key,
            value: req.value,
        };
        let mut res = self
            .batch_put_with_query_executor(
                query_executor,
                BatchPutRequest {
                    kvs: vec![kv],
                    prev_kv: req.prev_kv,
                },
            )
            .await?;

        if !res.prev_kvs.is_empty() {
            debug_assert!(req.prev_kv);
            return Ok(PutResponse {
                prev_kv: Some(res.prev_kvs.remove(0)),
            });
        }
        Ok(PutResponse::default())
    }

    /// Applies all writes atomically. Implementations that split a request across
    /// statements must run them in one transaction, reusing the caller's transaction if present.
    async fn batch_put_with_query_executor(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        req: BatchPutRequest,
    ) -> Result<BatchPutResponse>;

    /// Batch get with certain client. It's needed for a client with transaction.
    async fn batch_get_with_query_executor(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        req: BatchGetRequest,
    ) -> Result<BatchGetResponse>;

    async fn delete_range_with_query_executor(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        req: DeleteRangeRequest,
    ) -> Result<DeleteRangeResponse>;

    async fn batch_delete_with_query_executor(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        req: BatchDeleteRequest,
    ) -> Result<BatchDeleteResponse>;
}

impl<T, S, R> RdsStore<T, S, R>
where
    Self: KvQueryExecutor<T> + Send + Sync,
    T: Executor + Send + Sync,
    S: ExecutorFactory<T> + Send + Sync,
{
    async fn execute_txn_cmp(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        cmp: &[Compare],
    ) -> Result<bool> {
        let batch_get_req = BatchGetRequest {
            keys: cmp.iter().map(|c| c.key.clone()).collect(),
        };
        let res = self
            .batch_get_with_query_executor(query_executor, batch_get_req)
            .await?;
        debug!("batch get res: {:?}", res);
        let res_map = res
            .kvs
            .into_iter()
            .map(|kv| (kv.key, kv.value))
            .collect::<HashMap<Vec<u8>, Vec<u8>>>();
        for c in cmp {
            let value = res_map.get(&c.key);
            if !c.compare_value(value) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Execute a batch of transaction operations. This function is only used for transactions with the same operation type.
    async fn try_batch_txn(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        txn_ops: &[TxnOp],
    ) -> Result<Option<Vec<TxnOpResponse>>> {
        if !check_txn_ops(txn_ops)? {
            return Ok(None);
        }
        // Safety: txn_ops is not empty
        match txn_ops.first().unwrap() {
            TxnOp::Delete(_) => self.handle_batch_delete(query_executor, txn_ops).await,
            TxnOp::Put(_, _) => self.handle_batch_put(query_executor, txn_ops).await,
            TxnOp::Get(_) => self.handle_batch_get(query_executor, txn_ops).await,
        }
    }

    async fn handle_batch_delete(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        txn_ops: &[TxnOp],
    ) -> Result<Option<Vec<TxnOpResponse>>> {
        let mut batch_del_req = BatchDeleteRequest {
            keys: vec![],
            prev_kv: true,
        };
        for op in txn_ops {
            if let TxnOp::Delete(key) = op {
                batch_del_req.keys.push(key.clone());
            }
        }
        let res = self
            .batch_delete_with_query_executor(query_executor, batch_del_req)
            .await?;
        let res_map = res
            .prev_kvs
            .into_iter()
            .map(|kv| (kv.key, kv.value))
            .collect::<HashMap<Vec<u8>, Vec<u8>>>();
        let mut resps = Vec::with_capacity(txn_ops.len());
        for op in txn_ops {
            if let TxnOp::Delete(key) = op {
                let value = res_map.get(key);
                resps.push(TxnOpResponse::ResponseDelete(DeleteRangeResponse {
                    deleted: if value.is_some() { 1 } else { 0 },
                    prev_kvs: vec![],
                }));
            }
        }
        Ok(Some(resps))
    }

    async fn handle_batch_put(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        txn_ops: &[TxnOp],
    ) -> Result<Option<Vec<TxnOpResponse>>> {
        let mut batch_put_req = BatchPutRequest {
            kvs: vec![],
            prev_kv: false,
        };
        for op in txn_ops {
            if let TxnOp::Put(key, value) = op {
                batch_put_req.kvs.push(KeyValue {
                    key: key.clone(),
                    value: value.clone(),
                });
            }
        }
        let _ = self
            .batch_put_with_query_executor(query_executor, batch_put_req)
            .await?;
        let mut resps = Vec::with_capacity(txn_ops.len());
        for op in txn_ops {
            if let TxnOp::Put(_, _) = op {
                resps.push(TxnOpResponse::ResponsePut(PutResponse { prev_kv: None }));
            }
        }
        Ok(Some(resps))
    }

    async fn handle_batch_get(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        txn_ops: &[TxnOp],
    ) -> Result<Option<Vec<TxnOpResponse>>> {
        let mut batch_get_req = BatchGetRequest { keys: vec![] };
        for op in txn_ops {
            if let TxnOp::Get(key) = op {
                batch_get_req.keys.push(key.clone());
            }
        }
        let res = self
            .batch_get_with_query_executor(query_executor, batch_get_req)
            .await?;
        let res_map = res
            .kvs
            .into_iter()
            .map(|kv| (kv.key, kv.value))
            .collect::<HashMap<Vec<u8>, Vec<u8>>>();
        let mut resps = Vec::with_capacity(txn_ops.len());
        for op in txn_ops {
            if let TxnOp::Get(key) = op {
                let value = res_map.get(key);
                resps.push(TxnOpResponse::ResponseGet(RangeResponse {
                    kvs: value
                        .map(|v| {
                            vec![KeyValue {
                                key: key.clone(),
                                value: v.clone(),
                            }]
                        })
                        .unwrap_or_default(),
                    more: false,
                }));
            }
        }
        Ok(Some(resps))
    }

    async fn execute_txn_op(
        &self,
        query_executor: &mut ExecutorImpl<'_, T>,
        op: &TxnOp,
    ) -> Result<TxnOpResponse> {
        match op {
            TxnOp::Put(key, value) => {
                let res = self
                    .put_with_query_executor(
                        query_executor,
                        PutRequest {
                            key: key.clone(),
                            value: value.clone(),
                            prev_kv: false,
                        },
                    )
                    .await?;
                Ok(TxnOpResponse::ResponsePut(res))
            }
            TxnOp::Get(key) => {
                let res = self
                    .range_with_query_executor(
                        query_executor,
                        RangeRequest {
                            key: key.clone(),
                            range_end: vec![],
                            limit: 1,
                            keys_only: false,
                        },
                    )
                    .await?;
                Ok(TxnOpResponse::ResponseGet(res))
            }
            TxnOp::Delete(key) => {
                let res = self
                    .delete_range_with_query_executor(
                        query_executor,
                        DeleteRangeRequest {
                            key: key.clone(),
                            range_end: vec![],
                            prev_kv: false,
                        },
                    )
                    .await?;
                Ok(TxnOpResponse::ResponseDelete(res))
            }
        }
    }

    async fn txn_inner(&self, txn: &KvTxn) -> Result<KvTxnResponse> {
        let mut default_executor = self.executor_factory.default_executor().await?;
        let mut txn_executor = ExecutorImpl::Txn(
            self.executor_factory
                .txn_executor(&mut default_executor)
                .await?,
        );
        let mut success = true;
        if txn.c_when {
            success = self
                .execute_txn_cmp(&mut txn_executor, &txn.req.compare)
                .await?;
        }
        let mut responses = vec![];
        if success && txn.c_then {
            match self
                .try_batch_txn(&mut txn_executor, &txn.req.success)
                .await?
            {
                Some(res) => responses.extend(res),
                None => {
                    for txnop in &txn.req.success {
                        let res = self.execute_txn_op(&mut txn_executor, txnop).await?;
                        responses.push(res);
                    }
                }
            }
        } else if !success && txn.c_else {
            match self
                .try_batch_txn(&mut txn_executor, &txn.req.failure)
                .await?
            {
                Some(res) => responses.extend(res),
                None => {
                    for txnop in &txn.req.failure {
                        let res = self.execute_txn_op(&mut txn_executor, txnop).await?;
                        responses.push(res);
                    }
                }
            }
        }

        txn_executor.commit().await?;
        Ok(KvTxnResponse {
            responses,
            succeeded: success,
        })
    }
}

#[async_trait::async_trait]
impl<T, S, R> KvBackend for RdsStore<T, S, R>
where
    R: 'static,
    Self: KvQueryExecutor<T> + Send + Sync,
    T: Executor + 'static,
    S: ExecutorFactory<T> + 'static,
{
    fn capabilities(&self) -> KvBackendCapabilities {
        KvBackendCapabilities {
            atomic_batch_put: true,
        }
    }

    fn name(&self) -> &str {
        T::name()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn range(&self, req: RangeRequest) -> Result<RangeResponse> {
        let client = self.executor_factory.default_executor().await?;
        let mut query_executor = ExecutorImpl::Default(client);
        self.range_with_query_executor(&mut query_executor, req)
            .await
    }

    async fn put(&self, req: PutRequest) -> Result<PutResponse> {
        let client = self.executor_factory.default_executor().await?;
        let mut query_executor = ExecutorImpl::Default(client);
        self.put_with_query_executor(&mut query_executor, req).await
    }

    async fn batch_put(&self, req: BatchPutRequest) -> Result<BatchPutResponse> {
        let client = self.executor_factory.default_executor().await?;
        let mut query_executor = ExecutorImpl::Default(client);
        self.batch_put_with_query_executor(&mut query_executor, req)
            .await
    }

    async fn batch_get(&self, req: BatchGetRequest) -> Result<BatchGetResponse> {
        let client = self.executor_factory.default_executor().await?;
        let mut query_executor = ExecutorImpl::Default(client);
        self.batch_get_with_query_executor(&mut query_executor, req)
            .await
    }

    async fn delete_range(&self, req: DeleteRangeRequest) -> Result<DeleteRangeResponse> {
        let client = self.executor_factory.default_executor().await?;
        let mut query_executor = ExecutorImpl::Default(client);
        self.delete_range_with_query_executor(&mut query_executor, req)
            .await
    }

    async fn batch_delete(&self, req: BatchDeleteRequest) -> Result<BatchDeleteResponse> {
        let client = self.executor_factory.default_executor().await?;
        let mut query_executor = ExecutorImpl::Default(client);
        self.batch_delete_with_query_executor(&mut query_executor, req)
            .await
    }
}

#[async_trait::async_trait]
impl<T, S, R> TxnService for RdsStore<T, S, R>
where
    Self: KvQueryExecutor<T> + Send + Sync,
    T: Executor + 'static,
    S: ExecutorFactory<T> + 'static,
{
    type Error = Error;

    async fn txn(&self, txn: KvTxn) -> Result<KvTxnResponse> {
        let _timer = METRIC_META_TXN_REQUEST
            .with_label_values(&[T::name(), "txn"])
            .start_timer();

        let mut backoff = ExponentialBuilder::default()
            .with_min_delay(Duration::from_millis(10))
            .with_max_delay(Duration::from_millis(200))
            .with_max_times(self.txn_retry_count)
            .build();

        loop {
            match self.txn_inner(&txn).await {
                Ok(res) => return Ok(res),
                Err(e) => {
                    if e.is_serialization_error() {
                        let d = backoff.next();
                        if let Some(d) = d {
                            tokio::time::sleep(d).await;
                            continue;
                        }
                        break;
                    } else {
                        return Err(e);
                    }
                }
            }
        }

        RdsTransactionRetryFailedSnafu {}.fail()
    }

    fn txn_capability(&self) -> Option<TxnCapability> {
        Some(TxnCapability {
            max_ops: self.max_txn_ops,
        })
    }
}

#[async_trait::async_trait]
impl<T, S, R> ClosableKvBackend for RdsStore<T, S, R>
where
    R: 'static,
    Self: KvQueryExecutor<T> + Send + Sync,
    T: Executor + 'static,
    S: ExecutorFactory<T> + 'static,
{
    async fn close(&self) -> Result<()> {
        self.executor_factory.close().await;
        Ok(())
    }
}

/// Parses an optional row limit without exceeding the statement's parameter budget.
#[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
fn parse_batch_size(value: Option<&str>) -> usize {
    value
        .and_then(|value| value.parse().ok())
        .filter(|size| (1..=u16::MAX as usize).contains(size))
        .unwrap_or(u16::MAX as usize)
}

/// Checks if the transaction operations are the same type.
fn check_txn_ops(txn_ops: &[TxnOp]) -> Result<bool> {
    if txn_ops.is_empty() {
        return Ok(false);
    }
    let same = txn_ops.windows(2).all(|a| {
        matches!(
            (&a[0], &a[1]),
            (TxnOp::Put(_, _), TxnOp::Put(_, _))
                | (TxnOp::Get(_), TxnOp::Get(_))
                | (TxnOp::Delete(_), TxnOp::Delete(_))
        )
    });
    Ok(same)
}

#[macro_export]
macro_rules! record_rds_sql_execute_elapsed {
    ($result:expr, $label_store:expr,$label_op:expr,$label_type:expr) => {{
        let timer = std::time::Instant::now();
        $result
            .inspect(|_| {
                $crate::metrics::RDS_SQL_EXECUTE_ELAPSED
                    .with_label_values(&[$label_store, "success", $label_op, $label_type])
                    .observe(timer.elapsed().as_millis() as f64)
            })
            .inspect_err(|_| {
                $crate::metrics::RDS_SQL_EXECUTE_ELAPSED
                    .with_label_values(&[$label_store, "error", $label_op, $label_type])
                    .observe(timer.elapsed().as_millis() as f64);
            })
    }};
}

#[cfg(all(test, any(feature = "pg_kvbackend", feature = "mysql_kvbackend")))]
mod tests {
    use super::*;

    #[test]
    fn test_parse_batch_size() {
        for (value, expected) in [
            (None, 65_535),
            (Some("1"), 1),
            (Some("1024"), 1024),
            (Some("65535"), 65_535),
            (Some("0"), 65_535),
            (Some("65536"), 65_535),
            (Some("-1"), 65_535),
            (Some("invalid"), 65_535),
            (Some(""), 65_535),
            (Some("18446744073709551616"), 65_535),
        ] {
            assert_eq!(parse_batch_size(value), expected, "{value:?}");
        }
    }

    #[test]
    fn test_range_bounds_preserve_metric_labels() {
        let cases: &[(&[u8], &[u8], &str)] = &[
            (b"key", b"", "Point"),
            (b"\0", b"\0", "Full"),
            (b"key", b"\0", "LeftBounded"),
            (b"", b"\0", "LeftBounded"),
            (b"\xff\xff", b"\0", "LeftBounded"),
            (b"prefix/", b"prefix0", "Prefix"),
            (b"a", b"z", "Range"),
            (b"a\xff", b"b", "Range"),
            // A last byte of 0xff must not wrap to zero for reversed bounds.
            (b"a\xff", b"a\0", "Range"),
        ];

        for &(key, range_end, expected) in cases {
            assert_eq!(
                range_template(key, range_end).as_ref(),
                expected,
                "key={key:?}, range_end={range_end:?}"
            );
        }
    }
}
