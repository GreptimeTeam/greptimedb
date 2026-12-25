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
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use api::v1::{Mutation, OpType, Rows, WalEntry};
use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use common_wal::options::{KafkaWalOptions, WAL_OPTIONS_KEY, WalOptions};
use futures::{StreamExt, stream};
use log_store::noop::log_store::NoopLogStore;
use object_store::ErrorKind;
use prost::Message;
use rstest::rstest;
use rstest_reuse::apply;
use snafu::ResultExt;
use store_api::logstore::entry::{Entry, NaiveEntry};
use store_api::logstore::provider::Provider;
use store_api::region_engine::RegionEngine;
use store_api::region_request::{
    PathType, RegionCatchupRequest, RegionCloseRequest, RegionOpenRequest, RegionRequest,
};
use store_api::storage::{RegionId, ScanRequest};
use tokio::sync::{Notify, Semaphore};

use super::MitoEngine;
use crate::config::MitoConfig;
use crate::engine::object_store_wal_test::count_rows;
use crate::error::{self, Result};
use crate::test_util::{
    CreateRequestBuilder, LogStoreFactory, TestEnv, build_rows, kafka_log_store_factory,
    multiple_log_store_factories, prepare_test_for_kafka_log_store, put_rows,
    raft_engine_log_store_factory, rows_schema,
};
use crate::wal::EntryId;
use crate::wal::entry_distributor::WalSource;
use crate::wal::raw_entry_reader::{EntryStream, RawEntryReader};

#[apply(multiple_log_store_factories)]
async fn test_batch_open(factory: Option<LogStoreFactory>) {
    test_batch_open_with_format(factory.clone(), false).await;
    test_batch_open_with_format(factory, true).await;
}

async fn test_batch_open_with_format(factory: Option<LogStoreFactory>, flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };
    let mut env = TestEnv::with_prefix("open-batch-regions")
        .await
        .with_log_store_factory(factory.clone());
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let topic = prepare_test_for_kafka_log_store(&factory).await;

    let num_regions = 3u32;
    let table_dir_fn = |region_id| format!("test/{region_id}");
    let mut region_schema = HashMap::new();

    for id in 1..=num_regions {
        let engine = engine.clone();
        let topic = topic.clone();
        let region_id = RegionId::new(1, id);
        let request = CreateRequestBuilder::new()
            .table_dir(&table_dir_fn(region_id))
            .kafka_topic(topic.clone())
            .build();
        let column_schemas = rows_schema(&request);
        region_schema.insert(region_id, column_schemas);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
    }

    for i in 0..10 {
        for region_number in 1..=num_regions {
            let region_id = RegionId::new(1, region_number);
            let rows = Rows {
                schema: region_schema[&region_id].clone(),
                rows: build_rows(
                    (region_number as usize) * 120 + i as usize,
                    (region_number as usize) * 120 + i as usize + 1,
                ),
            };
            put_rows(&engine, region_id, rows).await;
        }
    }

    let assert_result = |engine: MitoEngine| async move {
        for i in 1..=num_regions {
            let region_id = RegionId::new(1, i);
            let request = ScanRequest::default();
            let stream = engine.scan_to_stream(region_id, request).await.unwrap();
            let batches = RecordBatches::try_collect(stream).await.unwrap();
            let mut expected = String::new();
            expected.push_str(
                "+-------+---------+---------------------+\n| tag_0 | field_0 | ts                  |\n+-------+---------+---------------------+\n",
            );
            for row in 0..10 {
                expected.push_str(&format!(
                    "| {}   | {}.0   | 1970-01-01T00:{:02}:{:02} |\n",
                    i * 120 + row,
                    i * 120 + row,
                    2 * i,
                    row
                ));
            }
            expected.push_str("+-------+---------+---------------------+");
            assert_eq!(expected, batches.pretty_print().unwrap());
        }
    };
    assert_result(engine.clone()).await;

    let mut options = HashMap::new();
    if let Some(topic) = &topic {
        options.insert(
            WAL_OPTIONS_KEY.to_string(),
            serde_json::to_string(&WalOptions::Kafka(KafkaWalOptions::new(topic.clone()))).unwrap(),
        );
    };
    let mut requests = (1..=num_regions)
        .map(|id| {
            let region_id = RegionId::new(1, id);
            (
                region_id,
                RegionOpenRequest {
                    engine: String::new(),
                    table_dir: table_dir_fn(region_id),
                    options: options.clone(),
                    skip_wal_replay: false,
                    path_type: PathType::Bare,
                    checkpoint: None,
                    requirements: Default::default(),
                },
            )
        })
        .collect::<Vec<_>>();
    requests.push((
        RegionId::new(1, 4),
        RegionOpenRequest {
            engine: String::new(),
            table_dir: "no-exists".to_string(),
            options: options.clone(),
            skip_wal_replay: false,
            path_type: PathType::Bare,
            checkpoint: None,
            requirements: Default::default(),
        },
    ));

    // Reopen engine.
    let engine = env
        .reopen_engine(
            engine,
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
        )
        .await;
    let mut results = engine
        .handle_batch_open_requests(4, requests)
        .await
        .unwrap();
    let (_, result) = results.pop().unwrap();
    assert_eq!(
        result.unwrap_err().status_code(),
        StatusCode::RegionNotFound
    );
    for (_, result) in results {
        assert!(result.is_ok());
    }
    assert_result(engine.clone()).await;
}

#[apply(multiple_log_store_factories)]
async fn test_batch_open_err(factory: Option<LogStoreFactory>) {
    test_batch_open_err_with_format(factory.clone(), false).await;
    test_batch_open_err_with_format(factory, true).await;
}

async fn test_batch_open_err_with_format(factory: Option<LogStoreFactory>, flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };
    let mut env = TestEnv::with_prefix("open-batch-regions-err")
        .await
        .with_log_store_factory(factory.clone());
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let topic = prepare_test_for_kafka_log_store(&factory).await;
    let mut options = HashMap::new();
    if let Some(topic) = &topic {
        options.insert(
            WAL_OPTIONS_KEY.to_string(),
            serde_json::to_string(&WalOptions::Kafka(KafkaWalOptions::new(topic.clone()))).unwrap(),
        );
    };
    let num_regions = 3u32;
    let table_dir = "test".to_string();
    let requests = (1..=num_regions)
        .map(|id| {
            (
                RegionId::new(1, id),
                RegionOpenRequest {
                    engine: String::new(),
                    table_dir: table_dir.clone(),
                    options: options.clone(),
                    skip_wal_replay: false,
                    path_type: PathType::Bare,
                    checkpoint: None,
                    requirements: Default::default(),
                },
            )
        })
        .collect::<Vec<_>>();

    let results = engine
        .handle_batch_open_requests(3, requests)
        .await
        .unwrap();
    for (_, result) in results {
        assert_eq!(
            result.unwrap_err().status_code(),
            StatusCode::RegionNotFound
        );
    }
}

/// How the stream of a [TopicReader] ends once it yielded its entries.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ReadEnd {
    Complete,
    Error,
    Panic,
}

/// Reads a topic that holds `entries`.
struct TopicReader {
    entries: Vec<Entry>,
    end: ReadEnd,
}

impl RawEntryReader for TopicReader {
    fn read(&self, _provider: &Provider, _start_id: EntryId) -> Result<EntryStream<'static>> {
        let end = self.end;
        let tail = stream::iter((end != ReadEnd::Complete).then_some(())).map(move |_| match end {
            ReadEnd::Error => {
                let error = object_store::Error::new(ErrorKind::Unexpected, "broken topic");
                Err(error.set_temporary()).context(error::OpenDalSnafu)
            }
            _ => panic!("broken topic"),
        });
        let entries = stream::iter(self.entries.clone().into_iter().map(Ok));
        Ok(entries.chain(tail).boxed())
    }
}

/// Opens, or catches up, two regions that share a topic whose reading ends as `end` says after
/// one of the two entries of each region.
#[rstest]
#[case::open_error(false, ReadEnd::Error)]
#[case::open_panic(false, ReadEnd::Panic)]
#[case::catchup_error(true, ReadEnd::Error)]
#[case::catchup_panic(true, ReadEnd::Panic)]
#[tokio::test]
async fn test_early_end_of_topic_fails_its_regions(#[case] catchup: bool, #[case] end: ReadEnd) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("early-end-of-topic").await;
    // Each region has a worker of its own.
    let config = MitoConfig {
        num_workers: 2,
        ..Default::default()
    };
    let engine = env
        .create_engine_with_log_store(config, Arc::new(NoopLogStore))
        .await;
    let topic = "topic".to_string();
    let region_ids = [RegionId::new(1, 1), RegionId::new(1, 2)];
    let mut open_requests = Vec::new();
    let mut entries = Vec::new();
    for region_id in region_ids {
        let request = CreateRequestBuilder::new()
            .table_dir(&format!("test/{region_id}"))
            .kafka_topic(Some(topic.clone()))
            .build();
        let schema = rows_schema(&request);
        open_requests.push((
            region_id,
            RegionOpenRequest {
                engine: String::new(),
                table_dir: request.table_dir.clone(),
                options: request.options.clone(),
                skip_wal_replay: catchup,
                path_type: PathType::Bare,
                checkpoint: None,
                requirements: Default::default(),
            },
        ));
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        engine
            .handle_request(
                region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        for entry_id in 1..=2 {
            let mutation = Mutation {
                op_type: OpType::Put as i32,
                sequence: entry_id,
                rows: Some(Rows {
                    schema: schema.clone(),
                    rows: build_rows(entry_id as usize, entry_id as usize + 1),
                }),
                write_hint: None,
            };
            entries.push(Entry::Naive(NaiveEntry {
                provider: Provider::kafka_provider(topic.clone()),
                region_id,
                entry_id,
                data: WalEntry {
                    mutations: vec![mutation],
                    bulk_entries: vec![],
                }
                .encode_to_vec(),
            }));
        }
    }
    entries.sort_by_key(|entry| entry.entry_id());

    let read_topic = |entries: &[Entry], end| {
        let entries = entries.to_vec();
        let reader = TopicReader { entries, end };
        *engine.inner.wal_raw_entry_reader.write().unwrap() = Some(Arc::new(reader));
    };
    let replay = || async {
        if !catchup {
            return engine
                .handle_batch_open_requests(2, open_requests.clone())
                .await;
        }
        let requests = region_ids.map(|id| (id, RegionCatchupRequest::default()));
        engine
            .handle_batch_catchup_requests(2, requests.to_vec())
            .await
    };
    if catchup {
        engine
            .handle_batch_open_requests(2, open_requests.clone())
            .await
            .unwrap();
    }

    read_topic(&entries[..2], end);
    let results = replay().await;
    for region_id in region_ids {
        assert_eq!(catchup, engine.is_region_exists(region_id));
    }
    let results = results.unwrap();
    assert_eq!(2, results.len());
    for (_, result) in results {
        let error = result.unwrap_err();
        let (cause, hint) = match end {
            ReadEnd::Error => ("broken topic", RetryHint::Retryable),
            _ => ("WAL distribution stopped", RetryHint::NonRetryable),
        };
        assert!(format!("{error:?}").contains(cause), "{error:?}");
        assert_eq!(hint, error.retry_hint());
    }

    read_topic(&entries, ReadEnd::Complete);
    for (_, result) in replay().await.unwrap() {
        result.unwrap();
    }
    for region_id in region_ids {
        assert_eq!(2, count_rows(&engine, region_id).await);
    }

    // A worker that refuses the request of one region does not fail the other.
    let [refused, healthy] = region_ids;
    if !catchup {
        let close = RegionRequest::Close(RegionCloseRequest::default());
        engine.handle_request(healthy, close).await.unwrap();
    }
    engine.inner.workers.refuse_requests(refused);
    let mut results: HashMap<_, _> = replay().await.unwrap().into_iter().collect();
    let error = results.remove(&refused).unwrap().unwrap_err();
    let error = error.as_any().downcast_ref::<error::Error>();
    assert!(matches!(error, Some(error::Error::WorkerStopped { .. })));
    results.remove(&healthy).unwrap().unwrap();
    assert!(results.is_empty());
    assert_eq!(2, count_rows(&engine, healthy).await);
}

/// Reads a topic without entries that ends once the semaphore has a permit.
struct HeldTopicReader {
    entered: Arc<Notify>,
    release: Arc<Semaphore>,
}

impl RawEntryReader for HeldTopicReader {
    fn read(&self, _provider: &Provider, _start_id: EntryId) -> Result<EntryStream<'static>> {
        let (entered, release) = (self.entered.clone(), self.release.clone());
        let end = async move {
            entered.notify_one();
            let _permit = release.acquire().await.unwrap();
        };
        Ok(stream::once(end).filter_map(|_| ready(None)).boxed())
    }
}

/// The regions of a topic hold a permit until the read of the topic ends.
#[tokio::test]
async fn test_topic_replay_holds_its_permit() {
    let mut env = TestEnv::with_prefix("topic-replay-permit").await;
    let engine = env
        .create_engine_with_log_store(MitoConfig::default(), Arc::new(NoopLogStore))
        .await;
    let region_id = RegionId::new(1, 1);
    let topic = "topic".to_string();
    let request = CreateRequestBuilder::new()
        .kafka_topic(Some(topic.clone()))
        .build();
    let open = RegionOpenRequest {
        engine: String::new(),
        table_dir: request.table_dir.clone(),
        options: request.options.clone(),
        skip_wal_replay: false,
        path_type: PathType::Bare,
        checkpoint: None,
        requirements: Default::default(),
    };
    let close = RegionRequest::Close(RegionCloseRequest::default());
    for request in [RegionRequest::Create(request), close] {
        engine.handle_request(region_id, request).await.unwrap();
    }

    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Semaphore::new(0)));
    *engine.inner.wal_raw_entry_reader.write().unwrap() = Some(Arc::new(HeldTopicReader {
        entered: entered.clone(),
        release: release.clone(),
    }));
    let permits = Arc::new(Semaphore::new(1));
    let replay = engine.inner.open_regions_together(
        WalSource::Shared(Provider::kafka_provider(topic)),
        vec![(region_id, open)],
        permits.clone(),
    );
    let check = async {
        entered.notified().await;
        assert_eq!(0, permits.available_permits());
        release.add_permits(1);
    };
    let replay = async { tokio::join!(replay, check).0 };
    let responses = tokio::time::timeout(Duration::from_secs(10), replay).await;
    responses.unwrap().unwrap().remove(0).1.unwrap();
    assert!(engine.is_region_exists(region_id));
    assert_eq!(1, permits.available_permits());
}
