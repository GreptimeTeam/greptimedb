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

use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use client::OutputData;
use common_base::readable_size::ReadableSize;
use common_meta::DatanodeId;
use common_meta::kv_backend::KvBackendRef;
use common_meta::range_stream::{DEFAULT_PAGE_SIZE, PaginationStream};
use common_meta::rpc::KeyValue;
use common_meta::rpc::store::{BatchPutRequest, DeleteRangeRequest, RangeRequest};
use common_procedure::{ProcedureId, ProcedureManagerRef, watcher};
use common_query::Output;
use common_recordbatch::util;
use common_telemetry::tracing::info;
use common_telemetry::warn;
use common_test_util::find_workspace_path;
use common_wal::config::kafka::common::{KafkaConnectionConfig, KafkaTopicConfig};
use common_wal::config::kafka::{DatanodeKafkaConfig, MetasrvKafkaConfig};
use common_wal::config::{DatanodeWalConfig, MetasrvWalConfig};
use datanode::datanode::Datanode;
use frontend::instance::Instance;
use frontend::service_config::PromqlRollupCacheOptions;
use futures::TryStreamExt;
use meta_srv::metasrv::Metasrv;
use rstest_reuse::{self, template};
use servers::query_handler::sql::SqlQueryHandler;
use session::context::{QueryContext, QueryContextRef};
use tower::ServiceExt;

use crate::cluster::{GreptimeDbCluster, GreptimeDbClusterBuilder};
use crate::standalone::{GreptimeDbStandalone, GreptimeDbStandaloneBuilder};
pub(crate) use crate::test_util::MockInstanceImpl;
use crate::test_util::StorageType;
use crate::tests::{MockDistributedInstance, create_distributed_instance};

#[async_trait::async_trait]
pub(crate) trait RebuildableMockInstance: MockInstance {
    // Rebuilds the instance and returns rebuilt frontend instance.
    async fn rebuild(&mut self);
}

#[async_trait]
pub trait MockInstance: Sync + Send {
    fn frontend(&self) -> Arc<Instance>;

    fn is_distributed_mode(&self) -> bool;
}

impl MockInstance for GreptimeDbStandalone {
    fn frontend(&self) -> Arc<Instance> {
        self.fe_instance().clone()
    }

    fn is_distributed_mode(&self) -> bool {
        false
    }
}

impl MockInstance for MockDistributedInstance {
    fn frontend(&self) -> Arc<Instance> {
        self.frontend()
    }

    fn is_distributed_mode(&self) -> bool {
        true
    }
}

/// For test purpose.
#[allow(clippy::large_enum_variant)]
pub(crate) enum MockInstanceBuilder {
    Standalone(GreptimeDbStandaloneBuilder),
    Distributed(GreptimeDbClusterBuilder),
}

impl MockInstance for MockInstanceImpl {
    fn frontend(&self) -> Arc<Instance> {
        MockInstanceImpl::frontend(self)
    }

    fn is_distributed_mode(&self) -> bool {
        matches!(self, &MockInstanceImpl::Distributed(_))
    }
}

impl MockInstanceBuilder {
    async fn build(&self) -> MockInstanceImpl {
        match self {
            MockInstanceBuilder::Standalone(builder) => {
                MockInstanceImpl::Standalone(builder.build().await)
            }
            MockInstanceBuilder::Distributed(builder) => {
                MockInstanceImpl::Distributed(builder.build(false).await)
            }
        }
    }

    async fn rebuild(&self, instance: MockInstanceImpl) -> MockInstanceImpl {
        match self {
            MockInstanceBuilder::Standalone(builder) => {
                let MockInstanceImpl::Standalone(mut instance) = instance else {
                    unreachable!()
                };
                instance.datanode.shutdown().await.unwrap();
                instance.procedure_manager.stop().await.unwrap();
                let GreptimeDbStandalone {
                    opts,
                    guard,
                    kv_backend,
                    procedure_manager,
                    event_recorder_handle,
                    frontend,
                    datanode,
                    mito_engine,
                    flow_engine,
                } = instance;
                // Procedure loaders retain the old datanode, including its WAL lock.
                drop((
                    frontend,
                    datanode,
                    mito_engine,
                    procedure_manager,
                    event_recorder_handle,
                    flow_engine,
                ));
                let (procedure_manager, event_recorder_handle) =
                    standalone::build_procedure_manager(kv_backend.clone(), opts.procedure);
                MockInstanceImpl::Standalone(
                    builder
                        .build_with(
                            kv_backend,
                            guard,
                            opts,
                            procedure_manager,
                            event_recorder_handle,
                            true,
                        )
                        .await,
                )
            }
            MockInstanceBuilder::Distributed(builder) => {
                let MockInstanceImpl::Distributed(instance) = instance else {
                    unreachable!()
                };
                let GreptimeDbCluster {
                    guards,
                    datanode_options,
                    mut datanode_instances,
                    ..
                } = instance;
                for (id, instance) in datanode_instances.iter_mut() {
                    instance
                        .shutdown()
                        .await
                        .unwrap_or_else(|_| panic!("Failed to shutdown datanode {}", id));
                }

                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                MockInstanceImpl::Distributed(
                    builder.build_with(datanode_options, false, guards).await,
                )
            }
        }
    }
}

pub(crate) struct TestContext {
    instance: Option<MockInstanceImpl>,
    builder: MockInstanceBuilder,
}

impl TestContext {
    pub(crate) async fn new(builder: MockInstanceBuilder) -> Self {
        let instance = builder.build().await;

        Self {
            instance: Some(instance),
            builder,
        }
    }

    pub(crate) fn metasrv(&self) -> &Arc<Metasrv> {
        self.instance.as_ref().unwrap().metasrv()
    }

    pub(crate) fn frontend(&self) -> Arc<Instance> {
        self.instance.as_ref().unwrap().frontend()
    }

    pub(crate) fn datanodes(&self) -> &HashMap<DatanodeId, Datanode> {
        self.instance.as_ref().unwrap().datanodes()
    }
}

#[async_trait::async_trait]
impl RebuildableMockInstance for TestContext {
    async fn rebuild(&mut self) {
        info!("Rebuilding the instance");
        let instance = self.builder.rebuild(self.instance.take().unwrap()).await;
        self.instance = Some(instance);
    }
}

impl MockInstance for TestContext {
    fn frontend(&self) -> Arc<Instance> {
        self.instance.as_ref().unwrap().frontend()
    }

    fn is_distributed_mode(&self) -> bool {
        self.instance.as_ref().unwrap().is_distributed_mode()
    }
}

pub(crate) async fn standalone() -> Arc<dyn MockInstance> {
    let test_name = uuid::Uuid::new_v4().to_string();
    let instance = GreptimeDbStandaloneBuilder::new(&test_name).build().await;
    Arc::new(instance)
}

/// A ten-minute tail older than every fixed test point, and an hour-long ttl so a filled
/// span outlives the test.
pub(crate) fn rollup_cache_options() -> PromqlRollupCacheOptions {
    PromqlRollupCacheOptions {
        enable: true,
        max_bytes: ReadableSize::mb(256),
        tail: Duration::from_secs(600),
        ttl: Duration::from_secs(3_600),
    }
}

pub(crate) async fn standalone_with_rollup_cache() -> Arc<dyn MockInstance> {
    standalone_with_rollup_cache_options(rollup_cache_options()).await
}

pub(crate) async fn standalone_with_rollup_cache_options(
    options: PromqlRollupCacheOptions,
) -> Arc<dyn MockInstance> {
    let test_name = uuid::Uuid::new_v4().to_string();
    let instance = GreptimeDbStandaloneBuilder::new(&test_name)
        .with_promql_rollup_cache(options)
        .build()
        .await;
    Arc::new(instance)
}

/// The HTTP application of `frontend`, with its result order marked irrelevant
/// ([`servers::http::prometheus::range_query`] runs the statement as unordered),
/// which is the path the rollup cache serves. A direct
/// `PrometheusHandler::do_query` builds an ordered statement and never reaches the
/// cache.
pub(crate) fn prometheus_http_app(frontend: &Arc<Instance>) -> Router {
    let server = crate::test_util::build_test_prom_server(frontend.clone(), false, None).build();
    server.build(server.make_app()).unwrap()
}

/// The parameters of one Prometheus HTTP range query.
pub(crate) struct PromRangeQuery<'a> {
    pub(crate) query: &'a str,
    pub(crate) start: &'a str,
    pub(crate) end: &'a str,
    pub(crate) step: &'a str,
    /// The lookback each point folds, stated explicitly because a stored span depends on
    /// the input history its first point reaches back to.
    pub(crate) lookback: &'a str,
    /// Ask the range endpoint to skip the rollup cache (`nocache=1`).
    pub(crate) nocache: bool,
}

impl<'a> PromRangeQuery<'a> {
    pub(crate) fn new(
        query: &'a str,
        start: &'a str,
        end: &'a str,
        step: &'a str,
        lookback: &'a str,
    ) -> Self {
        Self {
            query,
            start,
            end,
            step,
            lookback,
            nocache: false,
        }
    }

    /// The same query with `nocache=1`, which the range endpoint turns into the
    /// query context's "do not use the rollup cache" hint.
    pub(crate) fn without_cache(mut self) -> Self {
        self.nocache = true;
        self
    }
}

/// One series of a Prometheus range answer: its sorted `name=value` label set and its
/// `(timestamp_ms, value)` samples, keeping the value text the endpoint answered.
pub(crate) struct PromRangeSeries {
    pub(crate) labels: String,
    pub(crate) samples: Vec<(i64, String)>,
}

/// Every series of the PromQL range answer of `app`, read out of the JSON a Prometheus
/// client sees.
pub(crate) async fn promql_range_series(
    app: &Router,
    request: &PromRangeQuery<'_>,
) -> Vec<PromRangeSeries> {
    let query = urlencoding::encode(request.query);
    let mut uri = format!(
        "/v1/prometheus/api/v1/query_range?query={query}&start={}&end={}&step={}&lookback={}",
        request.start, request.end, request.step, request.lookback
    );
    if request.nocache {
        uri.push_str("&nocache=1");
    }
    let http_request = axum::http::Request::builder()
        .method("GET")
        .uri(uri)
        // The handler reads its parameters from the query string or from a form body,
        // and its form extractor requires the header even when the body is empty.
        .header("content-type", "application/x-www-form-urlencoded")
        .body(axum::body::Body::empty())
        .unwrap();
    let response = app.clone().oneshot(http_request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap_or_else(|_| {
        panic!(
            "the range answer is not JSON: {}",
            String::from_utf8_lossy(&body)
        )
    });
    assert!(
        status.is_success(),
        "the range query failed: {status} {body}"
    );
    assert_eq!("success", body["status"], "{body}");
    let result = body["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("the range answer holds a result: {body}"));
    result
        .iter()
        .map(|series| {
            let labels = series["metric"]
                .as_object()
                .unwrap_or_else(|| panic!("a series holds its labels: {body}"));
            let mut labels = labels
                .iter()
                .map(|(name, value)| {
                    let value = value
                        .as_str()
                        .unwrap_or_else(|| panic!("a series label value is a string: {body}"));
                    format!("{name}={value}")
                })
                .collect::<Vec<_>>();
            labels.sort();
            let samples = series["values"]
                .as_array()
                .unwrap_or_else(|| panic!("the series holds its samples: {body}"))
                .iter()
                .map(|sample| {
                    let timestamp = sample[0]
                        .as_f64()
                        .unwrap_or_else(|| panic!("a sample timestamp is a number: {body}"));
                    let value = sample[1]
                        .as_str()
                        .unwrap_or_else(|| panic!("a sample value is a string: {body}"));
                    // The API reports seconds since the epoch; the query states milliseconds.
                    ((timestamp * 1000.0).round() as i64, value.to_string())
                })
                .collect();
            PromRangeSeries {
                labels: labels.join(","),
                samples,
            }
        })
        .collect()
}

/// The `(timestamp_ms, value)` points of the single series of the PromQL range answer of `app`.
pub(crate) async fn promql_range_points(
    app: &Router,
    request: &PromRangeQuery<'_>,
) -> Vec<(i64, f64)> {
    let series = promql_range_series(app, request).await;
    assert_eq!(1, series.len(), "one series answers the range");
    series
        .into_iter()
        .next()
        .unwrap()
        .samples
        .into_iter()
        .map(|(timestamp, value)| {
            let value = value
                .parse::<f64>()
                .unwrap_or_else(|_| panic!("a sample value is a float: {value}"));
            (timestamp, value)
        })
        .collect()
}

pub(crate) async fn distributed() -> Arc<dyn MockInstance> {
    let test_name = uuid::Uuid::new_v4().to_string();
    let instance = create_distributed_instance(&test_name).await;
    Arc::new(instance)
}

pub(crate) async fn standalone_with_multiple_object_stores() -> Arc<dyn MockInstance> {
    let _ = dotenv::dotenv();
    let test_name = uuid::Uuid::new_v4().to_string();
    let mut storage_types = StorageType::build_storage_types_based_on_env();
    // File is the default storage, remove it to avoid panic
    storage_types.retain(|x| *x != StorageType::File);

    let instance = GreptimeDbStandaloneBuilder::new(&test_name)
        .with_store_providers(storage_types)
        .build()
        .await;
    Arc::new(instance)
}

pub(crate) async fn distributed_with_multiple_object_stores() -> Arc<dyn MockInstance> {
    let _ = dotenv::dotenv();
    let test_name = uuid::Uuid::new_v4().to_string();
    let mut storage_types = StorageType::build_storage_types_based_on_env();
    // File is the default storage, remove it to avoid panic
    storage_types.retain(|x| *x != StorageType::File);

    let cluster = GreptimeDbClusterBuilder::new(&test_name)
        .await
        .with_store_providers(storage_types)
        .build(false)
        .await;
    Arc::new(MockDistributedInstance(cluster))
}

pub(crate) async fn standalone_with_kafka_wal() -> Option<Box<dyn RebuildableMockInstance>> {
    let _ = dotenv::dotenv();
    let endpoints = env::var("GT_KAFKA_ENDPOINTS").unwrap_or_default();
    common_telemetry::init_default_ut_logging();
    if endpoints.is_empty() {
        warn!("The endpoints is empty, skipping the test");
        return None;
    }

    let endpoints = endpoints
        .split(',')
        .map(|s| s.trim().to_string())
        .collect::<Vec<_>>();
    let test_name = uuid::Uuid::new_v4().to_string();
    let builder = GreptimeDbStandaloneBuilder::new(&test_name).with_datanode_wal_config(
        DatanodeWalConfig::Kafka(DatanodeKafkaConfig {
            connection: KafkaConnectionConfig {
                broker_endpoints: endpoints,
                ..Default::default()
            },
            kafka_topic: KafkaTopicConfig {
                topic_name_prefix: test_name.clone(),
                num_topics: 3,
                ..Default::default()
            },
            ..Default::default()
        }),
    );
    let instance = TestContext::new(MockInstanceBuilder::Standalone(builder)).await;
    Some(Box::new(instance))
}

pub(crate) async fn distributed_with_kafka_wal() -> Option<Box<dyn RebuildableMockInstance>> {
    let _ = dotenv::dotenv();
    let endpoints = env::var("GT_KAFKA_ENDPOINTS").unwrap_or_default();
    common_telemetry::init_default_ut_logging();
    if endpoints.is_empty() {
        warn!("The endpoints is empty, skipping the test");
        return None;
    }

    let endpoints = endpoints
        .split(',')
        .map(|s| s.trim().to_string())
        .collect::<Vec<_>>();
    let test_name = uuid::Uuid::new_v4().to_string();
    let builder = GreptimeDbClusterBuilder::new(&test_name)
        .await
        .with_datanode_wal_config(DatanodeWalConfig::Kafka(DatanodeKafkaConfig {
            connection: KafkaConnectionConfig {
                broker_endpoints: endpoints.clone(),
                ..Default::default()
            },
            ..Default::default()
        }))
        .with_metasrv_wal_config(MetasrvWalConfig::Kafka(MetasrvKafkaConfig {
            connection: KafkaConnectionConfig {
                broker_endpoints: endpoints,
                ..Default::default()
            },
            kafka_topic: KafkaTopicConfig {
                topic_name_prefix: test_name.clone(),
                num_topics: 3,
                ..Default::default()
            },
            ..Default::default()
        }));
    let instance = TestContext::new(MockInstanceBuilder::Distributed(builder)).await;
    Some(Box::new(instance))
}

#[template]
#[rstest]
#[case::test_with_standalone(standalone_with_kafka_wal())]
#[case::test_with_distributed(distributed_with_kafka_wal())]
#[awt]
#[tokio::test(flavor = "multi_thread")]
pub(crate) fn both_instances_cases_with_kafka_wal(
    #[future]
    #[case]
    rebuildable_instance: Option<Box<dyn RebuildableMockInstance>>,
) {
}

#[template]
#[rstest]
#[case::test_with_standalone(standalone_with_multiple_object_stores())]
#[case::test_with_distributed(distributed_with_multiple_object_stores())]
#[awt]
#[tokio::test(flavor = "multi_thread")]
pub(crate) fn both_instances_cases_with_custom_storages(
    #[future]
    #[case]
    instance: Arc<dyn MockInstance>,
) {
}

#[template]
#[rstest]
#[case::test_with_standalone(standalone())]
#[case::test_with_distributed(distributed())]
#[awt]
#[tokio::test(flavor = "multi_thread")]
pub(crate) fn both_instances_cases(
    #[future]
    #[case]
    instance: Arc<dyn MockInstance>,
) {
}

#[template]
#[rstest]
#[case::test_with_standalone(standalone())]
#[awt]
#[tokio::test(flavor = "multi_thread")]
pub(crate) fn standalone_instance_case(
    #[future]
    #[case]
    instance: Arc<dyn MockInstance>,
) {
}

pub(crate) async fn check_unordered_output_stream(output: Output, expected: &str) {
    let sort_table = |table: &str| -> String {
        let replaced = table.replace("\\n", "\n");
        let mut lines = replaced.split('\n').collect::<Vec<_>>();
        lines.sort();
        lines
            .into_iter()
            .map(|s| s.to_string())
            .reduce(|acc, e| format!("{acc}\\n{e}"))
            .unwrap()
    };

    let recordbatches = match output.data {
        OutputData::Stream(stream) => util::collect_batches(stream).await.unwrap(),
        OutputData::RecordBatches(recordbatches) => recordbatches,
        _ => unreachable!(),
    };
    let pretty_print = sort_table(&recordbatches.pretty_print().unwrap());
    let expected = sort_table(expected);
    assert_eq!(
        pretty_print,
        expected,
        "\n{}",
        recordbatches.pretty_print().unwrap()
    );
}

pub fn prepare_path(p: &str) -> String {
    #[cfg(windows)]
    let p = {
        // We need unix style path even in the Windows, because the path is used in object-store, must
        // be delimited with '/'. Inside the object-store, it will be converted to file system needed
        // path in the end.
        p.replace('\\', "/")
    };

    p.to_string()
}

/// Creates a temporary local-file test directory inside the standalone test sandbox.
pub fn create_local_file_test_dir(prefix: &str) -> tempfile::TempDir {
    let parent = find_workspace_path("target/local-file-tests");
    std::fs::create_dir_all(&parent).unwrap();
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(parent)
        .unwrap()
}

/// Find the testing file resource under workspace root to be used in object store.
pub fn find_testing_resource(path: &str) -> String {
    let p = find_workspace_path(path).display().to_string();

    prepare_path(&p)
}

pub async fn try_execute_sql(
    instance: &Arc<Instance>,
    sql: &str,
) -> servers::error::Result<Output> {
    try_execute_sql_with(instance, sql, QueryContext::arc()).await
}

pub async fn try_execute_sql_with(
    instance: &Arc<Instance>,
    sql: &str,
    query_ctx: QueryContextRef,
) -> servers::error::Result<Output> {
    instance.do_query(sql, query_ctx).await.remove(0)
}

/// Dump the kv backend to a vector of key-value pairs.
pub async fn dump_kvbackend(kv_backend: &KvBackendRef) -> Vec<(Vec<u8>, Vec<u8>)> {
    let req = RangeRequest::new().with_range(vec![0], vec![0]);
    let stream = PaginationStream::new(kv_backend.clone(), req, DEFAULT_PAGE_SIZE, |kv| {
        Ok((kv.key, kv.value))
    })
    .into_stream();
    stream.try_collect::<Vec<_>>().await.unwrap()
}

/// Clear the kv backend and restore the key-value pairs.
pub async fn restore_kvbackend(kv_backend: &KvBackendRef, keyvalues: Vec<(Vec<u8>, Vec<u8>)>) {
    // Clear the kv backend before restoring.
    let req = DeleteRangeRequest::new().with_range(vec![0], vec![0]);
    kv_backend.delete_range(req).await.unwrap();

    let mut req = BatchPutRequest::default();
    for (key, value) in keyvalues {
        req.kvs.push(KeyValue { key, value });
    }
    kv_backend.batch_put(req).await.unwrap();
}

/// Wait for the procedure to complete.
pub async fn wait_procedure(procedure_manager: &ProcedureManagerRef, procedure_id: ProcedureId) {
    let mut watcher = procedure_manager.procedure_watcher(procedure_id).unwrap();
    watcher::wait(&mut watcher).await.unwrap();
}
