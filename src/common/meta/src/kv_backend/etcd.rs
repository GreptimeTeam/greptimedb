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
use std::collections::VecDeque;
use std::fs;
use std::future::Future;
use std::sync::Arc;

use common_telemetry::{debug, info};
use etcd_client::{
    Certificate, Client, DeleteOptions, GetOptions, Identity, PutOptions, TlsOptions, Txn, TxnOp,
    TxnOpResponse, TxnResponse,
};
use snafu::{ResultExt, ensure};

use crate::error::{self, Error, LoadTlsCertificateSnafu, Result};
use crate::kv_backend::txn::{Txn as KvTxn, TxnResponse as KvTxnResponse};
use crate::kv_backend::{KvBackend, KvBackendRef, TxnCapability, TxnService};
use crate::metrics::METRIC_META_TXN_REQUEST;
use crate::rpc::KeyValue;
use crate::rpc::store::{
    BatchDeleteRequest, BatchDeleteResponse, BatchGetRequest, BatchGetResponse, BatchPutRequest,
    BatchPutResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest, PutResponse,
    RangeRequest, RangeResponse,
};

const DEFAULT_MAX_DECODING_SIZE: usize = 32 * 1024 * 1024; // 32MB

pub struct EtcdStore {
    client: Client,
    // Maximum number of operations permitted in a transaction.
    // The etcd default configuration's `--max-txn-ops` is 128.
    //
    // For more detail, see: https://etcd.io/docs/v3.5/op-guide/configuration/
    max_txn_ops: usize,
    // Maximum decoding message size in bytes. Default 32MB.
    max_decoding_size: usize,
}

impl EtcdStore {
    pub async fn with_endpoints<E, S>(endpoints: S, max_txn_ops: usize) -> Result<KvBackendRef>
    where
        E: AsRef<str>,
        S: AsRef<[E]>,
    {
        let client = Client::connect(endpoints, None)
            .await
            .context(error::ConnectEtcdSnafu)?;

        Ok(Self::with_etcd_client(client, max_txn_ops))
    }

    pub fn with_etcd_client(client: Client, max_txn_ops: usize) -> KvBackendRef {
        info!("Connected to etcd");
        Arc::new(Self {
            client,
            max_txn_ops,
            max_decoding_size: DEFAULT_MAX_DECODING_SIZE,
        })
    }

    pub fn set_max_decoding_size(&mut self, max_decoding_size: usize) {
        self.max_decoding_size = max_decoding_size;
    }

    fn kv_client(&self) -> etcd_client::KvClient {
        self.client
            .kv_client()
            .max_decoding_message_size(self.max_decoding_size)
    }

    async fn do_multi_txn(&self, txn_ops: Vec<TxnOp>) -> Result<Vec<TxnResponse>> {
        let max_txn_ops = self.max_txn_ops;
        if txn_ops.len() < max_txn_ops {
            // fast path
            let _timer = METRIC_META_TXN_REQUEST
                .with_label_values(&["etcd", "txn"])
                .start_timer();
            let txn = Txn::new().and_then(txn_ops);
            let txn_res = self
                .kv_client()
                .txn(txn)
                .await
                .context(error::EtcdFailedSnafu)?;
            return Ok(vec![txn_res]);
        }

        let txns = txn_ops
            .chunks(max_txn_ops)
            .map(|part| async move {
                let _timer = METRIC_META_TXN_REQUEST
                    .with_label_values(&["etcd", "txn"])
                    .start_timer();
                let txn = Txn::new().and_then(part);
                self.kv_client().txn(txn).await
            })
            .collect::<Vec<_>>();

        futures::future::try_join_all(txns)
            .await
            .context(error::EtcdFailedSnafu)
    }

    /// Reads `keys` in a single etcd txn.
    ///
    /// Returns the key-values in the order of `keys`; missing keys are skipped.
    /// Callers pass at most `max_txn_ops` keys, so `do_multi_txn` issues one txn.
    async fn txn_get(
        &self,
        keys: &[Vec<u8>],
        options: &Option<GetOptions>,
    ) -> Result<Vec<KeyValue>> {
        let get_ops = keys
            .iter()
            .map(|key| TxnOp::get(key.clone(), options.clone()))
            .collect::<Vec<_>>();
        let txn_responses = self.do_multi_txn(get_ops).await?;

        let mut kvs = Vec::with_capacity(keys.len());
        for txn_res in txn_responses {
            for op_res in txn_res.op_responses() {
                let mut get_res = match op_res {
                    TxnOpResponse::Get(get_res) => get_res,
                    _ => unreachable!(),
                };
                kvs.extend(get_res.take_kvs().into_iter().map(KeyValue::from));
            }
        }

        Ok(kvs)
    }
}

#[async_trait::async_trait]
impl KvBackend for EtcdStore {
    fn name(&self) -> &str {
        "Etcd"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn range(&self, req: RangeRequest) -> Result<RangeResponse> {
        let Get { key, options } = req.try_into()?;

        let mut res = self
            .kv_client()
            .get(key, options)
            .await
            .context(error::EtcdFailedSnafu)?;

        let kvs = res
            .take_kvs()
            .into_iter()
            .map(KeyValue::from)
            .collect::<Vec<_>>();

        Ok(RangeResponse {
            kvs,
            more: res.more(),
        })
    }

    async fn put(&self, req: PutRequest) -> Result<PutResponse> {
        let Put {
            key,
            value,
            options,
        } = req.try_into()?;

        let mut res = self
            .kv_client()
            .put(key, value, options)
            .await
            .context(error::EtcdFailedSnafu)?;

        let prev_kv = res.take_prev_key().map(KeyValue::from);
        Ok(PutResponse { prev_kv })
    }

    async fn batch_put(&self, req: BatchPutRequest) -> Result<BatchPutResponse> {
        let BatchPut { kvs, options } = req.try_into()?;

        let put_ops = kvs
            .into_iter()
            .map(|kv| TxnOp::put(kv.key, kv.value, options.clone()))
            .collect::<Vec<_>>();

        let txn_responses = self.do_multi_txn(put_ops).await?;

        let mut prev_kvs = vec![];
        for txn_res in txn_responses {
            for op_res in txn_res.op_responses() {
                match op_res {
                    TxnOpResponse::Put(mut put_res) => {
                        if let Some(prev_kv) = put_res.take_prev_key().map(KeyValue::from) {
                            prev_kvs.push(prev_kv);
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }

        Ok(BatchPutResponse { prev_kvs })
    }

    async fn batch_get(&self, req: BatchGetRequest) -> Result<BatchGetResponse> {
        let BatchGet { keys, options } = req.try_into()?;

        // Each chunk fits in one txn. A chunk whose values together exceed the
        // response size limit is split further by `get_with_split`.
        let groups = keys
            .chunks(self.max_txn_ops)
            .map(|chunk| get_with_split(chunk, |keys| self.txn_get(keys, &options)));
        let kvs = futures::future::try_join_all(groups)
            .await?
            .into_iter()
            .flatten()
            .collect();

        Ok(BatchGetResponse { kvs })
    }

    async fn delete_range(&self, req: DeleteRangeRequest) -> Result<DeleteRangeResponse> {
        let Delete { key, options } = req.try_into()?;

        let mut res = self
            .kv_client()
            .delete(key, options)
            .await
            .context(error::EtcdFailedSnafu)?;

        let prev_kvs = res
            .take_prev_kvs()
            .into_iter()
            .map(KeyValue::from)
            .collect::<Vec<_>>();

        Ok(DeleteRangeResponse {
            deleted: res.deleted(),
            prev_kvs,
        })
    }

    async fn batch_delete(&self, req: BatchDeleteRequest) -> Result<BatchDeleteResponse> {
        let BatchDelete { keys, options } = req.try_into()?;

        let mut prev_kvs = Vec::with_capacity(keys.len());

        let delete_ops = keys
            .into_iter()
            .map(|key| TxnOp::delete(key, options.clone()))
            .collect::<Vec<_>>();

        let txn_responses = self.do_multi_txn(delete_ops).await?;

        for txn_res in txn_responses {
            for op_res in txn_res.op_responses() {
                match op_res {
                    TxnOpResponse::Delete(mut delete_res) => {
                        delete_res
                            .take_prev_kvs()
                            .into_iter()
                            .map(KeyValue::from)
                            .for_each(|kv| {
                                prev_kvs.push(kv);
                            });
                    }
                    _ => unreachable!(),
                }
            }
        }

        Ok(BatchDeleteResponse { prev_kvs })
    }
}

#[async_trait::async_trait]
impl TxnService for EtcdStore {
    type Error = Error;

    async fn txn(&self, txn: KvTxn) -> Result<KvTxnResponse> {
        let _timer = METRIC_META_TXN_REQUEST
            .with_label_values(&["etcd", "txn"])
            .start_timer();

        let max_operations = txn.max_operations();

        let etcd_txn: Txn = txn.into();
        let txn_res = self
            .kv_client()
            .txn(etcd_txn)
            .await
            .context(error::EtcdTxnFailedSnafu { max_operations })?;
        txn_res.try_into()
    }

    fn txn_capability(&self) -> Option<TxnCapability> {
        Some(TxnCapability {
            max_ops: self.max_txn_ops,
        })
    }
}

struct Get {
    key: Vec<u8>,
    options: Option<GetOptions>,
}

impl TryFrom<RangeRequest> for Get {
    type Error = Error;

    fn try_from(req: RangeRequest) -> Result<Self> {
        let RangeRequest {
            key,
            range_end,
            limit,
            keys_only,
        } = req;

        ensure!(!key.is_empty(), error::EmptyKeySnafu);

        let mut options = GetOptions::default();
        if !range_end.is_empty() {
            options = options.with_range(range_end);
            if limit > 0 {
                options = options.with_limit(limit);
            }
        }
        if keys_only {
            options = options.with_keys_only();
        }

        Ok(Get {
            key,
            options: Some(options),
        })
    }
}

struct Put {
    key: Vec<u8>,
    value: Vec<u8>,
    options: Option<PutOptions>,
}

impl TryFrom<PutRequest> for Put {
    type Error = Error;

    fn try_from(req: PutRequest) -> Result<Self> {
        let PutRequest {
            key,
            value,
            prev_kv,
        } = req;

        let mut options = PutOptions::default();
        if prev_kv {
            options = options.with_prev_key();
        }

        Ok(Put {
            key,
            value,
            options: Some(options),
        })
    }
}

struct BatchGet {
    keys: Vec<Vec<u8>>,
    options: Option<GetOptions>,
}

impl TryFrom<BatchGetRequest> for BatchGet {
    type Error = Error;

    fn try_from(req: BatchGetRequest) -> Result<Self> {
        let BatchGetRequest { keys } = req;

        let options = GetOptions::default();

        Ok(BatchGet {
            keys,
            options: Some(options),
        })
    }
}

struct BatchPut {
    kvs: Vec<KeyValue>,
    options: Option<PutOptions>,
}

impl TryFrom<BatchPutRequest> for BatchPut {
    type Error = Error;

    fn try_from(req: BatchPutRequest) -> Result<Self> {
        let BatchPutRequest { kvs, prev_kv } = req;

        let mut options = PutOptions::default();
        if prev_kv {
            options = options.with_prev_key();
        }

        Ok(BatchPut {
            kvs,
            options: Some(options),
        })
    }
}

struct BatchDelete {
    keys: Vec<Vec<u8>>,
    options: Option<DeleteOptions>,
}

impl TryFrom<BatchDeleteRequest> for BatchDelete {
    type Error = Error;

    fn try_from(req: BatchDeleteRequest) -> Result<Self> {
        let BatchDeleteRequest { keys, prev_kv } = req;

        let mut options = DeleteOptions::default();
        if prev_kv {
            options = options.with_prev_key();
        }

        Ok(BatchDelete {
            keys,
            options: Some(options),
        })
    }
}

struct Delete {
    key: Vec<u8>,
    options: Option<DeleteOptions>,
}

impl TryFrom<DeleteRangeRequest> for Delete {
    type Error = Error;

    fn try_from(req: DeleteRangeRequest) -> Result<Self> {
        let DeleteRangeRequest {
            key,
            range_end,
            prev_kv,
        } = req;

        ensure!(!key.is_empty(), error::EmptyKeySnafu);

        let mut options = DeleteOptions::default();
        if !range_end.is_empty() {
            options = options.with_range(range_end);
        }
        if prev_kv {
            options = options.with_prev_key();
        }

        Ok(Delete {
            key,
            options: Some(options),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum TlsMode {
    #[default]
    Disable,
    Require,
}

/// TLS configuration for Etcd connections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsOption {
    pub mode: TlsMode,
    pub cert_path: String,
    pub key_path: String,
    pub ca_cert_path: String,
}

/// Creates a Etcd [`TlsOptions`] from a [`TlsOption`].
///
/// This function builds the TLS options for etcd client connections based on the provided
/// [`TlsOption`]. It supports disabling TLS, setting a custom CA certificate, and configuring
/// client identity for mutual TLS authentication.
///
/// Note: All TlsMode variants except [`TlsMode::Disable`] will be treated as enabling TLS.
pub fn create_etcd_tls_options(tls_config: &TlsOption) -> Result<Option<TlsOptions>> {
    // If TLS mode is disabled, return None to indicate no TLS configuration.
    if matches!(tls_config.mode, TlsMode::Disable) {
        return Ok(None);
    }

    info!("Creating etcd TLS with mode: {:?}", tls_config.mode);
    // Start with default TLS options.
    let mut etcd_tls_opts = TlsOptions::new();

    // If a CA certificate path is provided, load the CA certificate and add it to the options.
    if !tls_config.ca_cert_path.is_empty() {
        debug!("Using CA certificate from {}", tls_config.ca_cert_path);
        let ca_cert_pem = fs::read(&tls_config.ca_cert_path).context(LoadTlsCertificateSnafu {
            path: &tls_config.ca_cert_path,
        })?;
        let ca_cert = Certificate::from_pem(ca_cert_pem);
        etcd_tls_opts = etcd_tls_opts.ca_certificate(ca_cert);
    }

    // If both client certificate and key paths are provided, load them and set the client identity.
    if !tls_config.cert_path.is_empty() && !tls_config.key_path.is_empty() {
        info!("Loading client certificate for mutual TLS");
        debug!(
            "Using client certificate from {} and key from {}",
            tls_config.cert_path, tls_config.key_path
        );
        let cert_pem = fs::read(&tls_config.cert_path).context(LoadTlsCertificateSnafu {
            path: &tls_config.cert_path,
        })?;
        let key_pem = fs::read(&tls_config.key_path).context(LoadTlsCertificateSnafu {
            path: &tls_config.key_path,
        })?;
        let identity = Identity::from_pem(cert_pem, key_pem);
        etcd_tls_opts = etcd_tls_opts.identity(identity);
    }

    // Always enable native TLS roots for additional trust anchors.
    etcd_tls_opts = etcd_tls_opts.with_native_roots();

    Ok(Some(etcd_tls_opts))
}

/// Reads `keys` with `fetch`, splitting a group in half and retrying both halves
/// when its response exceeds the size limit.
///
/// The returned key-values keep the order of `keys`. Errors that are not about
/// the response size are returned as is, and so is a size error for a single key,
/// since that value can't be read by splitting further.
///
/// Every split makes the group strictly smaller, so for `n` keys there are at
/// most `2n - 1` calls to `fetch`.
///
/// Consistency: a group that fits is read in one txn, so at one revision. Once a
/// group is split, its halves are separate txns and can observe different
/// revisions. A batch get was already not one snapshot across `max_txn_ops`
/// chunks, which run as separate txns; splitting extends that to within a chunk,
/// and only for a chunk that would otherwise fail with the size error.
async fn get_with_split<'a, F, Fut>(keys: &'a [Vec<u8>], fetch: F) -> Result<Vec<KeyValue>>
where
    F: Fn(&'a [Vec<u8>]) -> Fut,
    Fut: Future<Output = Result<Vec<KeyValue>>>,
{
    let mut kvs = Vec::with_capacity(keys.len());
    // Groups still to read, in key order. The front one is read next.
    let mut pending = VecDeque::from([keys]);
    while let Some(group) = pending.pop_front() {
        if group.is_empty() {
            continue;
        }
        match fetch(group).await {
            Ok(group_kvs) => kvs.extend(group_kvs),
            Err(err) if group.len() > 1 && err.is_exceeded_size_limit() => {
                let (left, right) = group.split_at(group.len() / 2);
                debug!(
                    "Batch get of {} keys exceeded the response size limit, retrying as {} and {} keys",
                    group.len(),
                    left.len(),
                    right.len()
                );
                pending.push_front(right);
                pending.push_front(left);
            }
            Err(err) => return Err(err),
        }
    }

    Ok(kvs)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use etcd_client::ConnectOptions;

    use super::*;

    #[test]
    fn test_parse_get() {
        let req = RangeRequest {
            key: b"test_key".to_vec(),
            range_end: b"test_range_end".to_vec(),
            limit: 64,
            keys_only: true,
        };

        let get: Get = req.try_into().unwrap();

        assert_eq!(b"test_key".to_vec(), get.key);
        let _ = get.options.unwrap();
    }

    #[test]
    fn test_parse_put() {
        let req = PutRequest {
            key: b"test_key".to_vec(),
            value: b"test_value".to_vec(),
            prev_kv: true,
        };

        let put: Put = req.try_into().unwrap();

        assert_eq!(b"test_key".to_vec(), put.key);
        assert_eq!(b"test_value".to_vec(), put.value);
        let _ = put.options.unwrap();
    }

    #[test]
    fn test_parse_batch_get() {
        let req = BatchGetRequest {
            keys: vec![b"k1".to_vec(), b"k2".to_vec(), b"k3".to_vec()],
        };

        let batch_get: BatchGet = req.try_into().unwrap();
        let keys = batch_get.keys;

        assert_eq!(b"k1".to_vec(), keys.first().unwrap().clone());
        assert_eq!(b"k2".to_vec(), keys.get(1).unwrap().clone());
        assert_eq!(b"k3".to_vec(), keys.get(2).unwrap().clone());
    }

    #[test]
    fn test_parse_batch_put() {
        let req = BatchPutRequest {
            kvs: vec![KeyValue {
                key: b"test_key".to_vec(),
                value: b"test_value".to_vec(),
            }],
            prev_kv: true,
        };

        let batch_put: BatchPut = req.try_into().unwrap();

        let kv = batch_put.kvs.first().unwrap();
        assert_eq!(b"test_key", kv.key());
        assert_eq!(b"test_value", kv.value());
        let _ = batch_put.options.unwrap();
    }

    #[test]
    fn test_parse_batch_delete() {
        let req = BatchDeleteRequest {
            keys: vec![b"k1".to_vec(), b"k2".to_vec(), b"k3".to_vec()],
            prev_kv: true,
        };

        let batch_delete: BatchDelete = req.try_into().unwrap();

        assert_eq!(batch_delete.keys.len(), 3);
        assert_eq!(b"k1".to_vec(), batch_delete.keys.first().unwrap().clone());
        assert_eq!(b"k2".to_vec(), batch_delete.keys.get(1).unwrap().clone());
        assert_eq!(b"k3".to_vec(), batch_delete.keys.get(2).unwrap().clone());
        let _ = batch_delete.options.unwrap();
    }

    #[test]
    fn test_parse_delete() {
        let req = DeleteRangeRequest {
            key: b"test_key".to_vec(),
            range_end: b"test_range_end".to_vec(),
            prev_kv: true,
        };

        let delete: Delete = req.try_into().unwrap();

        assert_eq!(b"test_key".to_vec(), delete.key);
        let _ = delete.options.unwrap();
    }

    fn size_limit_error() -> Error {
        let status = tonic::Status::out_of_range(
            "Error, decoded message length too large: found 30 bytes, the limit is: 20 bytes",
        );
        Err::<(), _>(etcd_client::Error::GRpcStatus(status))
            .context(error::EtcdFailedSnafu)
            .unwrap_err()
    }

    /// Returns a fetch fn that reads from `store` and fails with a size error when
    /// the values of a group add up to more than `limit` bytes. Every call records
    /// the group size in `calls`.
    fn fake_fetch<'a>(
        store: &'a HashMap<Vec<u8>, Vec<u8>>,
        limit: usize,
        calls: &'a Mutex<Vec<usize>>,
    ) -> impl Fn(&[Vec<u8>]) -> futures::future::Ready<Result<Vec<KeyValue>>> + 'a {
        move |keys| {
            calls.lock().unwrap().push(keys.len());
            let kvs = keys
                .iter()
                .filter_map(|key| {
                    store.get(key).map(|value| KeyValue {
                        key: key.clone(),
                        value: value.clone(),
                    })
                })
                .collect::<Vec<_>>();
            let size = kvs.iter().map(|kv| kv.value.len()).sum::<usize>();
            if size > limit {
                futures::future::ready(Err(size_limit_error()))
            } else {
                futures::future::ready(Ok(kvs))
            }
        }
    }

    #[tokio::test]
    async fn test_get_with_split_returns_values_that_fit_alone() {
        let keys = (0..8)
            .map(|i| format!("key{i}").into_bytes())
            .collect::<Vec<_>>();
        // `key3` is missing, every other value is 10 bytes.
        let store = keys
            .iter()
            .filter(|key| key.as_slice() != b"key3")
            .map(|key| (key.clone(), vec![b'v'; 10]))
            .collect::<HashMap<_, _>>();
        let calls = Mutex::new(vec![]);

        // At most two values fit in one response.
        let kvs = get_with_split(&keys, fake_fetch(&store, 20, &calls))
            .await
            .unwrap();

        let got = kvs.into_iter().map(|kv| kv.key).collect::<Vec<_>>();
        let expected = keys
            .iter()
            .filter(|key| key.as_slice() != b"key3")
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(expected, got);
        // 8 -> 4 + 4 -> (2 + 2) + (2 + 2)
        assert_eq!(vec![8, 4, 2, 2, 4, 2, 2], *calls.lock().unwrap());
    }

    #[tokio::test]
    async fn test_get_with_split_single_oversized_value() {
        let keys = vec![b"small".to_vec(), b"big".to_vec()];
        let store = HashMap::from([
            (b"small".to_vec(), vec![b'v'; 10]),
            (b"big".to_vec(), vec![b'v'; 30]),
        ]);
        let calls = Mutex::new(vec![]);

        let err = get_with_split(&keys, fake_fetch(&store, 20, &calls))
            .await
            .unwrap_err();

        assert!(err.is_exceeded_size_limit(), "{err:?}");
        assert_eq!(vec![2, 1, 1], *calls.lock().unwrap());
    }

    #[tokio::test]
    async fn test_get_with_split_propagates_other_errors() {
        let keys = vec![b"k1".to_vec(), b"k2".to_vec()];
        let calls = Mutex::new(0);

        let err = get_with_split(&keys, |_| {
            *calls.lock().unwrap() += 1;
            futures::future::ready(
                Err::<Vec<KeyValue>, _>(etcd_client::Error::GRpcStatus(
                    tonic::Status::unavailable("etcd is down"),
                ))
                .context(error::EtcdFailedSnafu),
            )
        })
        .await
        .unwrap_err();

        assert!(!err.is_exceeded_size_limit(), "{err:?}");
        assert_eq!(1, *calls.lock().unwrap());
    }

    #[tokio::test]
    async fn test_get_with_split_empty_keys() {
        let calls = Mutex::new(vec![]);
        let store = HashMap::new();

        let kvs = get_with_split(&[], fake_fetch(&store, 20, &calls))
            .await
            .unwrap();

        assert!(kvs.is_empty());
        assert!(calls.lock().unwrap().is_empty());
    }

    use crate::kv_backend::test::{
        prepare_kv_with_prefix, test_kv_batch_delete_with_prefix, test_kv_batch_get_with_prefix,
        test_kv_compare_and_put_with_prefix, test_kv_delete_range_with_prefix,
        test_kv_put_with_prefix, test_kv_range_2_with_prefix, test_kv_range_with_prefix,
        test_txn_compare_equal, test_txn_compare_greater, test_txn_compare_less,
        test_txn_compare_not_equal, test_txn_one_compare_op, text_txn_multi_compare_op,
        unprepare_kv,
    };
    use crate::maybe_skip_etcd_tls_integration_test;
    use crate::test_util::etcd_certs_dir;

    async fn build_kv_backend() -> Option<EtcdStore> {
        let endpoints = std::env::var("GT_ETCD_ENDPOINTS").unwrap_or_default();
        if endpoints.is_empty() {
            return None;
        }

        let endpoints = endpoints
            .split(',')
            .map(|s| s.to_string())
            .collect::<Vec<String>>();

        let client = Client::connect(endpoints, None)
            .await
            .expect("malformed endpoints");

        Some(EtcdStore {
            client,
            max_txn_ops: 128,
            max_decoding_size: DEFAULT_MAX_DECODING_SIZE,
        })
    }

    #[tokio::test]
    async fn test_put() {
        if let Some(kv_backend) = build_kv_backend().await {
            let prefix = b"put/";
            prepare_kv_with_prefix(&kv_backend, prefix.to_vec()).await;
            test_kv_put_with_prefix(&kv_backend, prefix.to_vec()).await;
            unprepare_kv(&kv_backend, prefix).await;
        }
    }

    #[tokio::test]
    async fn test_range() {
        if let Some(kv_backend) = build_kv_backend().await {
            let prefix = b"range/";
            prepare_kv_with_prefix(&kv_backend, prefix.to_vec()).await;
            test_kv_range_with_prefix(&kv_backend, prefix.to_vec()).await;
            unprepare_kv(&kv_backend, prefix).await;
        }
    }

    #[tokio::test]
    async fn test_range_2() {
        if let Some(kv_backend) = build_kv_backend().await {
            test_kv_range_2_with_prefix(&kv_backend, b"range2/".to_vec()).await;
        }
    }

    #[tokio::test]
    async fn test_batch_get() {
        if let Some(kv_backend) = build_kv_backend().await {
            let prefix = b"batchGet/";
            prepare_kv_with_prefix(&kv_backend, prefix.to_vec()).await;
            test_kv_batch_get_with_prefix(&kv_backend, prefix.to_vec()).await;
            unprepare_kv(&kv_backend, prefix).await;
        }
    }

    #[tokio::test]
    async fn test_batch_get_exceeds_response_size_limit() {
        let Some(mut kv_backend) = build_kv_backend().await else {
            return;
        };
        // Small limit so each value fits alone but the batch doesn't.
        kv_backend.set_max_decoding_size(1024 * 1024);
        let prefix = b"batchGetSizeLimit/";
        let key = |name: &str| [prefix.as_slice(), name.as_bytes()].concat();

        let mut keys = vec![];
        for i in 0..8 {
            let key = key(&format!("key{i}"));
            // One put per key, a single request with every value would hit etcd's
            // `--max-request-bytes`.
            kv_backend
                .put(PutRequest {
                    key: key.clone(),
                    value: vec![b'v'; 300 * 1024],
                    prev_kv: false,
                })
                .await
                .unwrap();
            keys.push(key);
        }
        let mut request_keys = keys.clone();
        request_keys.insert(4, key("missing"));

        let resp = kv_backend
            .batch_get(BatchGetRequest { keys: request_keys })
            .await
            .unwrap();
        let got = resp.kvs.into_iter().map(|kv| kv.key).collect::<Vec<_>>();
        assert_eq!(keys, got);

        // A single value over the limit can't be split, the error is returned.
        let big = key("big");
        kv_backend
            .put(PutRequest {
                key: big.clone(),
                value: vec![b'v'; 1200 * 1024],
                prev_kv: false,
            })
            .await
            .unwrap();
        let err = kv_backend
            .batch_get(BatchGetRequest {
                keys: vec![keys[0].clone(), big],
            })
            .await
            .unwrap_err();
        assert!(err.is_exceeded_size_limit(), "{err:?}");

        unprepare_kv(&kv_backend, prefix).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_compare_and_put() {
        if let Some(kv_backend) = build_kv_backend().await {
            let kv_backend = Arc::new(kv_backend);
            test_kv_compare_and_put_with_prefix(kv_backend, b"compareAndPut/".to_vec()).await;
        }
    }

    #[tokio::test]
    async fn test_delete_range() {
        if let Some(kv_backend) = build_kv_backend().await {
            let prefix = b"deleteRange/";
            prepare_kv_with_prefix(&kv_backend, prefix.to_vec()).await;
            test_kv_delete_range_with_prefix(&kv_backend, prefix.to_vec()).await;
            unprepare_kv(&kv_backend, prefix).await;
        }
    }

    #[tokio::test]
    async fn test_batch_delete() {
        if let Some(kv_backend) = build_kv_backend().await {
            let prefix = b"batchDelete/";
            prepare_kv_with_prefix(&kv_backend, prefix.to_vec()).await;
            test_kv_batch_delete_with_prefix(&kv_backend, prefix.to_vec()).await;
            unprepare_kv(&kv_backend, prefix).await;
        }
    }

    #[tokio::test]
    async fn test_etcd_txn() {
        if let Some(kv_backend) = build_kv_backend().await {
            test_txn_one_compare_op(&kv_backend).await;
            text_txn_multi_compare_op(&kv_backend).await;
            test_txn_compare_equal(&kv_backend).await;
            test_txn_compare_greater(&kv_backend).await;
            test_txn_compare_less(&kv_backend).await;
            test_txn_compare_not_equal(&kv_backend).await;
        }
    }

    async fn create_etcd_client_with_tls(endpoints: &[String], tls_config: &TlsOption) -> Client {
        let endpoints = endpoints
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>();
        let connect_options =
            ConnectOptions::new().with_tls(create_etcd_tls_options(tls_config).unwrap().unwrap());

        Client::connect(&endpoints, Some(connect_options))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_create_etcd_client_with_mtls_and_ca() {
        maybe_skip_etcd_tls_integration_test!();
        let endpoints = std::env::var("GT_ETCD_TLS_ENDPOINTS")
            .unwrap()
            .split(',')
            .map(|s| s.to_string())
            .collect::<Vec<_>>();

        let cert_dir = etcd_certs_dir();
        let tls_config = TlsOption {
            mode: TlsMode::Require,
            ca_cert_path: cert_dir.join("ca.crt").to_string_lossy().to_string(),
            cert_path: cert_dir.join("client.crt").to_string_lossy().to_string(),
            key_path: cert_dir
                .join("client-key.pem")
                .to_string_lossy()
                .to_string(),
        };
        let mut client = create_etcd_client_with_tls(&endpoints, &tls_config).await;
        let _ = client.get(b"hello", None).await.unwrap();
    }
}
