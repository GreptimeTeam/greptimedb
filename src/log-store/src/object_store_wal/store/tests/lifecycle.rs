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

use super::*;

async fn keys(object_store: &ObjectStore) -> Vec<String> {
    let mut keys = object_store
        .list_with(&format!("{PREFIX}/"))
        .recursive(true)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .map(|entry| entry.path().to_string())
        .collect::<Vec<_>>();
    keys.sort_unstable();
    keys
}

#[tokio::test]
async fn test_store_rejects_invalid_config() {
    let _serialized = SERIALIZED.lock().await;
    for (config, expected_reason) in [
        (
            config(Duration::from_millis(9), 1),
            r#"flush_interval = "9ms": must be at least 10ms"#,
        ),
        (
            early_sealing(Duration::from_secs(1), Duration::from_secs(2), true),
            r#"durable_batch_wait = "2s": must be greater than 0 and at most flush_interval (1s)"#,
        ),
        (
            config(Duration::from_secs(1), 0),
            r#"max_batch_bytes = "0B": must be greater than 0"#,
        ),
        (
            ObjectStoreWalConfig {
                prefix: "/absolute".to_string(),
                ..config(Duration::from_secs(1), 1)
            },
            r#"object prefix "/absolute/datanodes/1/epochs/2" is empty or absolute"#,
        ),
        (
            ObjectStoreWalConfig {
                max_unpersisted_bytes: ReadableSize(0),
                ..config(Duration::from_secs(1), 1)
            },
            r#"max_unpersisted_bytes = "0B": must be greater than 0"#,
        ),
        (
            ObjectStoreWalConfig {
                max_unpersisted_age: Duration::ZERO,
                ..config(Duration::from_secs(1), 1)
            },
            r#"max_unpersisted_age = "0ns": must be greater than 0"#,
        ),
    ] {
        let error = ObjectStoreLogStore::try_new(memory_store(), &config, 1, 2)
            .await
            .err()
            .unwrap();
        let Error::InvalidWalObjectStore { reason, .. } = &error else {
            panic!("unexpected error for {config:?}: {error:?}");
        };
        assert_eq!(reason, expected_reason);
    }
}

#[tokio::test]
async fn test_resolve_object_store_provider() {
    let _guard = SERIALIZED.lock().await;
    let storage = memory_store();
    let config = eager();
    let region_id = RegionId::new(1, 1);
    for node_id in [1, 2] {
        let store = ObjectStoreLogStore::try_new(storage.clone(), &config, node_id, 0)
            .await
            .unwrap();
        let expected = Provider::object_store_provider(region_id, config.node_prefix(node_id, 0));
        let metadata_provider = Provider::object_store_provider(region_id, config.prefix.clone());
        assert!(matches!(
            store.latest_entry_id(&metadata_provider),
            Err(Error::MismatchedWalPrefix { .. })
        ));
        let resolved = store.resolve_provider(metadata_provider).unwrap();
        assert_eq!(resolved, expected);
        assert_eq!(store.latest_entry_id(&resolved).unwrap(), 0);
        assert_eq!(store.resolve_provider(expected.clone()).unwrap(), expected);
        for prefix in ["other/wal".to_string(), config.node_prefix(3, 0)] {
            assert!(matches!(
                store.resolve_provider(Provider::object_store_provider(region_id, prefix)),
                Err(Error::MismatchedWalPrefix { .. })
            ));
        }
        assert_eq!(
            store.resolve_provider(Provider::noop_provider()).unwrap(),
            Provider::noop_provider()
        );
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_recovers_only_its_node_and_generation() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let config = ObjectStoreWalConfig::default();
    let identities = [(1, 2), (3, 2), (1, 4)];
    for (index, (node_id, generation)) in identities.iter().enumerate() {
        let io = ObjectStoreIo::new(
            object_store.clone(),
            config.node_prefix(*node_id, *generation),
        )
        .unwrap();
        put_fixture(
            &io,
            0,
            &[Record {
                region_id: region(1),
                entry_id: index as u64 + 1,
                payload: Bytes::from_static(b"entry"),
            }],
        )
        .await;
    }
    // A root-level object must not be part of any node's recovery.
    let root_io = ObjectStoreIo::new(object_store.clone(), &config.prefix).unwrap();
    root_io
        .put_if_absent(0, Bytes::from_static(b"invalid"))
        .await
        .unwrap();
    for (index, (node_id, generation)) in identities.iter().enumerate() {
        let store =
            ObjectStoreLogStore::try_new(object_store.clone(), &config, *node_id, *generation)
                .await
                .unwrap();
        for (other_index, (other_node, other_generation)) in identities.iter().enumerate() {
            let provider = Provider::object_store_provider(
                region(1),
                config.node_prefix(*other_node, *other_generation),
            );
            if index == other_index {
                assert_eq!(store.latest_entry_id(&provider).unwrap(), index as u64 + 1);
            } else {
                assert!(matches!(
                    store.latest_entry_id(&provider),
                    Err(Error::MismatchedWalPrefix { .. })
                ));
            }
        }
        let root_provider = Provider::object_store_provider(region(1), config.prefix.clone());
        assert!(matches!(
            store.latest_entry_id(&root_provider),
            Err(Error::MismatchedWalPrefix { .. })
        ));
        store.stop().await.unwrap();
    }
}

/// A writer that stores the object whether it exists or not, as an object
/// store that ignores the condition of a create does.
struct OverwritingWriter {
    store: ObjectStore,
    path: String,
    content: Vec<u8>,
}

impl oio::Write for OverwritingWriter {
    async fn write(&mut self, buffer: mock::Buffer) -> mock::Result<()> {
        self.content.extend_from_slice(&buffer.to_bytes());
        Ok(())
    }

    async fn close(&mut self) -> mock::Result<mock::Metadata> {
        let content = std::mem::take(&mut self.content);
        self.store.write(&self.path, content).await
    }

    async fn abort(&mut self) -> mock::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn test_store_open_deletes_its_conditional_create_probe() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    store.stop().await.unwrap();

    assert_eq!(
        vec![object_path(&object_store, 0)],
        keys(&object_store).await
    );
}

#[tokio::test]
async fn test_store_open_refuses_an_object_store_that_ignores_conditional_create() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let target = object_store.clone();
    let ignoring = object_store.clone().layer(
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, _| {
                Box::new(OverwritingWriter {
                    store: target.clone(),
                    path: path.to_string(),
                    content: Vec::new(),
                })
            }))
            .build()
            .unwrap(),
    );

    let error = ObjectStoreLogStore::try_new(ignoring, &eager(), 1, 2)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::InvalidWalObjectStore { reason, .. }
                if reason.contains("overwrote the existing object")),
        "unexpected error: {error:?}"
    );
    // The open stops before it writes a start object, and deletes the
    // probe.
    assert!(keys(&object_store).await.is_empty());
}

#[tokio::test]
async fn test_store_open_accepts_a_retried_first_probe_create() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let lose_next = Arc::new(AtomicBool::new(true));
    let losing = lose_next.clone();
    let retrying = object_store.clone().layer(
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                if losing.swap(false, Ordering::SeqCst) {
                    Box::new(LosingWriter(inner))
                } else {
                    inner
                }
            }))
            .build()
            .unwrap(),
    );

    // The first write of the open is the first create of the probe.
    let store = open(retrying, &eager()).await;
    assert!(!lose_next.load(Ordering::SeqCst));
    store.stop().await.unwrap();
    assert_eq!(
        vec![object_path(&object_store, 0)],
        keys(&object_store).await
    );
}

#[tokio::test]
async fn test_store_recovery_ignores_a_probe_left_behind() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    // OpenDAL's unit deleter refuses every delete, so the probe stays.
    let undeletable = object_store.clone().layer(
        MockLayerBuilder::default()
            .deleter_factory(Arc::new(|_| Box::new(())))
            .build()
            .unwrap(),
    );
    open(undeletable, &eager()).await.stop().await.unwrap();
    let probe_prefix = format!("{PREFIX}/probes/");
    let probes = keys(&object_store)
        .await
        .into_iter()
        .filter(|key| key.starts_with(&probe_prefix))
        .collect::<Vec<_>>();
    assert_eq!(1, probes.len(), "{probes:?}");

    // The next open recovers the start object of the first one only.
    let store = open(object_store.clone(), &eager()).await;
    let io = ObjectStoreIo::new(object_store, PREFIX).unwrap();
    assert_eq!(vec![0, 1], object_seqs(&io).await);
    store.stop().await.unwrap();
}

/// Copies every object under the prefix of `from` to the same key in `to`.
async fn copy_objects(from: &ObjectStore, to: &ObjectStore) {
    let io = ObjectStoreIo::new(from.clone(), PREFIX).unwrap();
    for object in io.list().await.unwrap() {
        let bytes = from.read(&object.path).await.unwrap().to_vec();
        to.write(&object.path, bytes).await.unwrap();
    }
}

#[tokio::test]
async fn test_store_history_is_missing_from_a_prefix_found_empty() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        storage_provider: "wal-store".to_string(),
        ..eager()
    };
    let object_store = memory_store();
    let store = open(object_store.clone(), &config).await;

    // A region written since the store opened holds its history through
    // its entries, not past them.
    let written = append(&store, region(2), "a").await.unwrap().last_entry_ids[&region(2)];
    assert_eq!(None, missing_history(&store, region(2), 0).await);
    assert_eq!(None, missing_history(&store, region(2), written).await);
    assert!(
        missing_history(&store, region(2), written + 1)
            .await
            .is_some()
    );

    // No other region has a history under a prefix that held no object,
    // not even one that never flushed. The store admitted an append, so
    // it keeps its objects.
    for entry_id in [0, id(0, 1), id(7, 1)] {
        let message = missing_history(&store, region(1), entry_id).await.unwrap();
        for expected in [
            &region(1).to_string(),
            PREFIX,
            // A memory store names itself by its address as its bucket.
            "storage provider \"wal-store\" (memory, bucket ",
            "root \"/\")",
            "the prefix held no object when the prefix was listed",
            "copy every object under the prefix",
            "`[wal].accept_missing_history = true`",
        ] {
            assert!(message.contains(expected), "{message}");
        }
    }
    assert_eq!(vec![1], object_seqs(store.io.as_ref()).await);

    // A region created on the store has its history here without any
    // entry.
    store.start_region_history(&provider(region(3))).unwrap();
    assert_eq!(None, missing_history(&store, region(3), 0).await);

    // The provider must select the store's prefix.
    let foreign = Provider::object_store_provider(region(1), "wal/datanodes/9/epochs/2".into());
    assert!(matches!(
        store.check_region_history(&foreign, 0).await.unwrap_err(),
        Error::MismatchedWalPrefix { .. }
    ));
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_withdraws_its_start_object_when_it_refuses_a_region() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();

    // Every open of the prefix refuses the region, since each refusal
    // deletes the start object the open wrote and the next open finds
    // the prefix empty again.
    for _ in 0..2 {
        let store = open(object_store.clone(), &eager()).await;
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        let indexed_objects = METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get();
        let indexed_bytes = METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get();
        assert!(missing_history(&store, region(1), 0).await.is_some());
        assert!(object_seqs(store.io.as_ref()).await.is_empty());
        // The catalog and the indexed gauges no longer hold the object.
        assert!(!store.catalog.read().unwrap().contains_object(0));
        assert_eq!(
            (indexed_objects - 1, indexed_bytes - object_len(&[]) as i64),
            (
                METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get(),
                METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get()
            )
        );

        // The store accepts nothing more, and refuses again without a
        // second delete.
        assert!(store.append_budget.is_closed());
        assert!(missing_history(&store, region(2), 0).await.is_some());
        let entry = Entry::Naive(NaiveEntry {
            provider: provider(region(2)),
            region_id: region(2),
            entry_id: 0,
            data: b"a".to_vec(),
        });
        for error in [
            store.append_batch(vec![entry]).await.unwrap_err(),
            store
                .start_region_history(&provider(region(3)))
                .unwrap_err(),
        ] {
            assert!(
                matches!(unwrap_shared(&error), Error::WalStartWithdrawn { .. }),
                "{error:?}"
            );
        }
        store.stop().await.unwrap();
    }

    // A store whose region history started keeps its start object.
    let store = open(object_store.clone(), &eager()).await;
    store.start_region_history(&provider(region(3))).unwrap();
    assert!(missing_history(&store, region(1), 0).await.is_some());
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    assert_eq!(None, missing_history(&store, region(3), 0).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_withdrawal_outlives_its_caller_and_holds_up_stop() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (io, mut parked) = ParkedIo::parking_creates(object_store.clone());
    let store = open_over(io.clone(), &eager()).await;
    io.deletes_parked.store(true, Ordering::SeqCst);

    // The refusal that withdraws the start object is cancelled once the
    // actor started its delete.
    let first = {
        let store = store.clone();
        tokio::spawn(async move { store.check_region_history(&provider(region(1)), 0).await })
    };
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, object_seq);
    first.abort();

    // A later withdrawal request and stop reach the actor, and a
    // durability wait queued behind them is answered, so the actor
    // handled both; neither is answered while the delete is in flight.
    let (withdrawn_tx, mut withdrawn) = oneshot::channel();
    store
        .command_tx
        .send(Command::Withdraw {
            response: withdrawn_tx,
        })
        .await
        .unwrap();
    store.begin_stop();
    let (stopped_tx, mut stopped) = oneshot::channel();
    store
        .command_tx
        .send(Command::Stop {
            response: stopped_tx,
        })
        .await
        .unwrap();
    let (answered_tx, answered) = oneshot::channel();
    store
        .command_tx
        .send(Command::WaitDurable {
            region_id: region(1),
            entry_id: 1,
            response: answered_tx,
        })
        .await
        .unwrap();
    timeout(WAIT, answered).await.unwrap().unwrap().unwrap_err();
    assert!(withdrawn.try_recv().is_err());
    assert!(stopped.try_recv().is_err());

    release.send(true).unwrap();
    timeout(WAIT, withdrawn).await.unwrap().unwrap();
    timeout(WAIT, stopped).await.unwrap().unwrap().unwrap();
    assert!(object_seqs(io.as_ref()).await.is_empty());
    assert!(missing_history(&store, region(2), 0).await.is_some());

    // The next open finds the prefix empty and refuses the region again.
    let store = open(object_store, &eager()).await;
    assert!(missing_history(&store, region(1), 0).await.is_some());
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_withdrawal_keeps_the_chain_of_a_successor() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (io, mut parked) = ParkedIo::parking_creates(object_store.clone());
    let store = open_over(io.clone(), &eager()).await;
    io.deletes_parked.store(true, Ordering::SeqCst);

    // While the withdrawal of start object 0 waits on its delete, a
    // successor opens the prefix, links its start object 1 to object 0
    // and stops before any append.
    let refused = {
        let store = store.clone();
        tokio::spawn(async move { store.check_region_history(&provider(region(1)), 0).await })
    };
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, object_seq);
    let successor = open(object_store.clone(), &eager()).await;
    assert_eq!(vec![0, 1], object_seqs(successor.io.as_ref()).await);
    successor.stop().await.unwrap();
    release.send(true).unwrap();
    timeout(WAIT, refused).await.unwrap().unwrap().unwrap_err();
    store.stop().await.unwrap();

    // Object 1 reclaims the deleted object 0, so its chain is complete.
    let store = open(object_store, &eager()).await;
    assert_eq!(vec![1, 2], object_seqs(store.io.as_ref()).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_keeps_indexing_a_start_object_whose_withdrawal_failed() {
    let _serialized = SERIALIZED.lock().await;
    let (io, mut parked) = ParkedIo::parking_creates(memory_store());
    let store = open_over(io.clone(), &eager()).await;
    io.deletes_parked.store(true, Ordering::SeqCst);
    let indexed_objects = METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get();
    let indexed_bytes = METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get();

    let refused = {
        let store = store.clone();
        tokio::spawn(async move { store.check_region_history(&provider(region(1)), 0).await })
    };
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, object_seq);
    release.send(false).unwrap();
    assert!(matches!(
        timeout(WAIT, refused).await.unwrap().unwrap().unwrap_err(),
        Error::MissingWalHistory { .. }
    ));

    // The object is still there, so the catalog and the indexed gauges
    // keep it.
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    assert!(store.catalog.read().unwrap().contains_object(0));
    assert_eq!(
        (indexed_objects, indexed_bytes),
        (
            METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get(),
            METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get()
        )
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_history_is_missing_above_the_newest_object_holding_entries() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    // The start object 0, then objects 1 and 2 of region 1.
    let store = open(object_store.clone(), &eager()).await;
    append(&store, region(1), "a").await.unwrap();
    append(&store, region(1), "b").await.unwrap();
    store.stop().await.unwrap();

    // Every restart writes one more start object, but the newest object
    // holding entries stays object 2, so a refused open does not let
    // the next one pass a watermark of object 3.
    for start_object in [3, 4] {
        let store = open(object_store.clone(), &eager()).await;
        assert!(
            store.storage.starts_with("the default storage (memory, ")
                && store.storage.ends_with("root \"/\")"),
            "{}",
            store.storage
        );
        for region_id in [region(1), region(2)] {
            for entry_id in [0, id(1, 1), id(2, 1), id(2, POSITION_LIMIT - 1)] {
                assert_eq!(None, missing_history(&store, region_id, entry_id).await);
            }
            for entry_id in [id(3, 1), id(9, 1)] {
                let message = missing_history(&store, region_id, entry_id).await.unwrap();
                let reason = format!(
                    "its watermark, entry {entry_id}, names object {}, but the prefix held entries only in objects below 3 when the prefix was listed",
                    entry_id >> 20
                );
                assert!(message.contains(&reason), "{message}");
            }
        }
        assert_eq!(
            Some(&start_object),
            object_seqs(store.io.as_ref()).await.last()
        );
        store.stop().await.unwrap();
    }

    // An entry written since then lies above the objects found, and the
    // catalog holds it.
    let store = open(object_store, &eager()).await;
    let written = append(&store, region(2), "c").await.unwrap().last_entry_ids[&region(2)];
    assert_eq!(id(6, 1), written);
    assert_eq!(None, missing_history(&store, region(2), written).await);
    assert!(missing_history(&store, region(1), written).await.is_some());
    store.stop().await.unwrap();

    // A prefix that holds only start objects holds no entry.
    let object_store = memory_store();
    open(object_store.clone(), &eager())
        .await
        .stop()
        .await
        .unwrap();
    let store = open(object_store, &eager()).await;
    assert_eq!(None, missing_history(&store, region(1), 0).await);
    let message = missing_history(&store, region(1), id(0, 1)).await.unwrap();
    assert!(
        message.contains("names object 0, but the prefix held no entry when the prefix was listed"),
        "{message}"
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_history_survives_collection_down_to_the_newest_object() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    // Region 1 flushes object 1; object 2 of region 2 carries the boundary
    // past it, so only object 2 is left once region 2 flushes it too.
    let flushed_1 = append(&store, region(1), "a").await.unwrap().last_entry_ids[&region(1)];
    store
        .obsolete(&provider(region(1)), region(1), flushed_1)
        .await
        .unwrap();
    let flushed_2 = append(&store, region(2), "b").await.unwrap().last_entry_ids[&region(2)];
    store
        .obsolete(&provider(region(2)), region(2), flushed_2)
        .await
        .unwrap();
    assert_eq!(vec![2], collected_object_seqs(&store).await);
    store.stop().await.unwrap();

    // The object region 1 flushed is gone, but the newest object stays
    // and keeps the next sequence above it.
    let store = open(object_store, &eager()).await;
    assert_eq!(0, latest(&store, region(1)));
    assert_eq!(None, missing_history(&store, region(1), flushed_1).await);
    assert_eq!(None, missing_history(&store, region(2), flushed_2).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_history_survives_collection_down_to_a_release_object() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    // Region 1 flushes object 1; the release of region 2 seals object 2,
    // which holds only its release record and carries the boundary past
    // object 1.
    let flushed = append(&store, region(1), "a").await.unwrap().last_entry_ids[&region(1)];
    store
        .obsolete(&provider(region(1)), region(1), flushed)
        .await
        .unwrap();
    store
        .release_region(&provider(region(2)), region(2))
        .await
        .unwrap();
    assert_eq!(vec![2], collected_object_seqs(&store).await);
    store.stop().await.unwrap();

    // The object holding the release record bounds the history.
    let store = open(object_store, &eager()).await;
    assert_eq!(None, missing_history(&store, region(1), flushed).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_keeps_its_objects_after_a_release_when_it_refuses_a_region() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    // The release seals object 1, which collects the start object.
    store
        .release_region(&provider(region(2)), region(2))
        .await
        .unwrap();
    assert_eq!(vec![1], collected_object_seqs(&store).await);

    // The refusal leaves the object holding the release record, and the
    // store keeps accepting appends.
    assert!(missing_history(&store, region(1), 0).await.is_some());
    assert_eq!(vec![1], object_seqs(store.io.as_ref()).await);
    append(&store, region(3), "a").await.unwrap();
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_history_moves_with_a_copy_of_the_objects() {
    let _serialized = SERIALIZED.lock().await;
    let old_location = memory_store();
    let store = open(old_location.clone(), &eager()).await;
    let flushed = append(&store, region(1), "a").await.unwrap().last_entry_ids[&region(1)];
    store
        .obsolete(&provider(region(1)), region(1), flushed)
        .await
        .unwrap();
    let unflushed = append(&store, region(1), "b").await.unwrap().last_entry_ids[&region(1)];
    assert_eq!(vec![2], collected_object_seqs(&store).await);
    store.stop().await.unwrap();

    // Another location without the objects does not hold the history.
    let store = open(memory_store(), &eager()).await;
    assert!(missing_history(&store, region(1), flushed).await.is_some());
    store.stop().await.unwrap();

    // A copy of every object does, and replays the unflushed entry.
    let new_location = memory_store();
    copy_objects(&old_location, &new_location).await;
    let store = open(new_location, &eager()).await;
    assert_eq!(None, missing_history(&store, region(1), flushed).await);
    assert_eq!(
        expected_entries(region(1), &[(unflushed, "b")]),
        read_entries(&store, region(1), flushed + 1).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_accepts_a_missing_history_when_configured() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        accept_missing_history: true,
        ..eager()
    };
    let store = open(memory_store(), &config).await;
    let accepted = METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.get();
    store
        .check_region_history(&provider(region(1)), id(5, 1))
        .await
        .unwrap();
    assert_eq!(
        accepted + 1,
        METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.get()
    );

    // The accepted region's history starts in this store, so a second
    // open of it is not counted again, and neither is a history the
    // prefix holds.
    store
        .check_region_history(&provider(region(1)), id(5, 1))
        .await
        .unwrap();
    let written = append(&store, region(2), "a").await.unwrap().last_entry_ids[&region(2)];
    store
        .check_region_history(&provider(region(2)), written)
        .await
        .unwrap();
    assert_eq!(
        accepted + 1,
        METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.get()
    );

    // Once Mito records the accepted watermark, the region's next id is
    // above it.
    store
        .obsolete(&provider(region(1)), region(1), id(5, 1))
        .await
        .unwrap();
    assert_eq!(
        HashMap::from([(region(1), id(6, 1))]),
        append(&store, region(1), "b").await.unwrap().last_entry_ids
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_rejects_exhausted_sequence() {
    let _serialized = SERIALIZED.lock().await;
    for (object_seq, entry_id) in [(u64::MAX, 1), (OBJECT_SEQ_LIMIT - 1, 1), (0, u64::MAX)] {
        let object_store = memory_store();
        put_object(&object_store, object_seq, region(1), &[entry_id]).await;
        let error = ObjectStoreLogStore::try_new(object_store, &eager(), 1, 2)
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::WalObjectSequenceExhausted { .. }),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn test_store_rejects_foreign_providers() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let region_id = region(1);
    let other = Provider::object_store_provider(region_id, "other/prefix".to_string());
    let raft = Provider::raft_engine_provider(region_id.as_u64());
    for foreign in [&other, &raft] {
        let entry = Entry::Naive(NaiveEntry {
            provider: foreign.clone(),
            region_id,
            entry_id: 0,
            data: b"a1".to_vec(),
        });
        let errors = [
            store.append_batch(vec![entry]).await.unwrap_err(),
            store.latest_entry_id(foreign).unwrap_err(),
            store.read(foreign, 0).await.err().unwrap(),
            store.create_namespace(foreign).await.unwrap_err(),
            store.delete_namespace(foreign).await.unwrap_err(),
            store.obsolete(foreign, region_id, 1).await.unwrap_err(),
            store.obsolete_all(foreign, region_id).await.unwrap_err(),
            store.entry(Vec::new(), 1, region_id, foreign).unwrap_err(),
        ];
        for error in errors {
            if foreign == &raft {
                assert!(matches!(error, Error::InvalidProvider { .. }), "{error:?}");
            } else {
                assert!(
                    matches!(&error,
                        Error::MismatchedWalPrefix { expected, actual, .. }
                        if expected == PREFIX && actual == "other/prefix"),
                    "{error:?}"
                );
            }
        }
    }
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_stop_is_idempotent() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let (first, second) = tokio::join!(store.stop(), store.stop());
    first.unwrap();
    second.unwrap();
    timeout(WAIT, store.command_tx.closed()).await.unwrap();
    store.stop().await.unwrap();
    assert!(store.stopped.load(Ordering::Acquire));
    // Even an empty append fails once stop began.
    assert_stopped(&store.append_batch(Vec::new()).await.unwrap_err());
}

#[tokio::test]
async fn test_store_stop_with_actor_gone() {
    let _serialized = SERIALIZED.lock().await;
    let (store, command_rx) = open_intercepting_commands().await;
    drop(command_rx);
    store.stop().await.unwrap();
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_actor_exits_when_the_store_is_dropped() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let io = Arc::downgrade(&store.io);
    let stopped = Arc::downgrade(&store.stopped);
    drop(store);
    timeout(WAIT, async {
        while stopped.strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(io.upgrade().is_none());
}

#[tokio::test]
async fn test_store_retains_first_terminal_error() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let first = set_terminal(
        &store.terminal_error,
        CorruptedWalObjectSnafu { reason: "first" }.build(),
    );
    let second = set_terminal(
        &store.terminal_error,
        CorruptedWalObjectSnafu { reason: "second" }.build(),
    );
    assert!(Arc::ptr_eq(&first, &second));
    let region_id = region(1);
    let provider = provider(region_id);
    let errors = [
        store.append_batch(Vec::new()).await.unwrap_err(),
        store.latest_entry_id(&provider).unwrap_err(),
        store.read(&provider, 0).await.err().unwrap(),
        store.create_namespace(&provider).await.unwrap_err(),
        store.delete_namespace(&provider).await.unwrap_err(),
        store.list_namespaces().await.unwrap_err(),
        store.obsolete(&provider, region_id, 1).await.unwrap_err(),
        store.obsolete_all(&provider, region_id).await.unwrap_err(),
        store
            .entry(Vec::new(), 1, region_id, &provider)
            .unwrap_err(),
    ];
    for error in errors {
        match error {
            Error::ObjectStoreWal { source, .. } => assert!(Arc::ptr_eq(&first, &source)),
            error => panic!("{error:?}"),
        }
    }
    assert!(store.catalog.read().unwrap().watermarks().is_empty());
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_stop_with_several_creates_in_flight() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    // Every slot is taken; the last batch waits for one.
    let appends = spawn_appends(&store, region_id, MAX_IN_FLIGHT_CREATES + 1).await;
    let mut releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    assert!(parked.try_recv().is_err());

    let stop = begin_spawned_stop(&store).await;
    assert!(!stop.is_finished());
    // Nothing is assigned an id after stop began, so a watermark needs no
    // floor even while creates are in flight.
    store
        .obsolete(&provider(region(2)), region(2), id(9, 1))
        .await
        .unwrap();
    assert_eq!(Some(id(9, 1)), watermark(&store, region(2)));

    // The creates in flight run to completion in any order and are
    // acknowledged; the batch that never started learns of the stop.
    for object_seq in [3, 1, 4, 2] {
        releases.remove(&object_seq).unwrap().send(true).unwrap();
    }
    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    let mut appends = appends.into_iter();
    let last = MAX_IN_FLIGHT_CREATES as u64;
    for object_seq in 1..=last {
        let response = timeout(WAIT, appends.next().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(object_seq, 1))]),
            response.last_entry_ids
        );
    }
    let error = timeout(WAIT, appends.next().unwrap())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_stopped(&error);
    // No create was started after stop began.
    assert!(parked.try_recv().is_err());
    assert_eq!(
        (0..=last).collect::<Vec<_>>(),
        object_seqs(io.as_ref()).await
    );
    assert_eq!(id(last, 1), latest(&store, region_id));
    timeout(WAIT, store.command_tx.closed()).await.unwrap();
}

#[tokio::test]
async fn test_store_open_starts_the_first_epoch_on_an_empty_prefix() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    store.stop().await.unwrap();
    let io = ObjectStoreIo::new(object_store, PREFIX).unwrap();
    let start = decode_header(&io.get(0).await.unwrap()).unwrap();
    assert_eq!(1, start.epoch);
    assert_eq!(None, start.prev);
    assert_eq!(vec![0], object_seqs(&io).await);
}

#[tokio::test]
async fn test_store_start_object_moves_past_an_earlier_epoch() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let fixtures = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    put_fixture(&fixtures, 0, &[]).await;
    // An object lands at the sequence of the start object after
    // recovery listed the prefix.
    let late = encode_object(chain_header(1, 1, None), &[]).unwrap().bytes;
    let io = Arc::new(RacingIo {
        inner: ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap(),
        late: Mutex::new(Some((1, late))),
    });
    let store = open_io(io, &eager()).await.unwrap();
    let start = decode_header(&fixtures.get(2).await.unwrap()).unwrap();
    assert_eq!(3, start.epoch);
    assert_eq!(Some(0), start.prev.map(|prev| prev.object_seq));
    // Object 3 carries the boundary past the late object, which
    // recovery never listed.
    append(&store, region(1), "a").await.unwrap();
    assert_eq!(vec![3], collected_object_seqs(&store).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_open_fails_when_its_start_object_is_already_present() {
    let _serialized = SERIALIZED.lock().await;
    // On an empty prefix and after object 0 of epoch 1, another open that
    // recovered the same objects wrote the very start object this open
    // writes.
    for present in [false, true] {
        let object_store = memory_store();
        let fixtures = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
        let (start_seq, epoch, tip) = if present {
            put_fixture(&fixtures, 0, &[]).await;
            (1, 2, Some((0, 1)))
        } else {
            (0, 1, None)
        };
        // A prefix without segments is reclaimed up to the start object.
        let header = Header {
            version: FormatVersion::V2,
            reclaim_boundary: start_seq,
            ..chain_header(start_seq, epoch, tip)
        };
        let same = encode_object(header, &[]).unwrap().bytes;
        let io = Arc::new(RacingIo {
            inner: ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap(),
            late: Mutex::new(Some((start_seq, same))),
        });
        let error = open_io(io, &eager()).await.unwrap_err();
        assert!(
            matches!(&error, Error::UnconfirmedWalEpochStart { epoch: actual, path, .. }
                    if *actual == epoch && path == &fixtures.object_path(start_seq)),
            "unexpected error: {error:?}"
        );
        assert_eq!(RetryHint::Retryable, error.retry_hint());

        // The next open counts that object and starts a later epoch.
        open(object_store, &eager()).await.stop().await.unwrap();
        let start = decode_header(&fixtures.get(start_seq + 1).await.unwrap()).unwrap();
        assert_eq!(epoch + 1, start.epoch);
        assert_eq!(
            Some(ChainLink {
                object_seq: start_seq,
                epoch,
            }),
            start.prev
        );
    }
}

#[tokio::test]
async fn test_store_opens_racing_across_a_late_object_take_distinct_epochs() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    put_fixture(&io, 0, &[]).await;
    // Open A recovers object 0 and pauses before its start object.
    let recovered = recover(&io).await.unwrap();
    // A late object of epoch 1 lands at sequence 2, across the gap at
    // sequence 1, and open B, which lists it, completes.
    put_object_with_header(&io, chain_header(2, 1, Some((0, 1))), &[]).await;
    open(object_store, &eager()).await.stop().await.unwrap();
    let b = decode_header(&io.get(3).await.unwrap()).unwrap();
    assert_eq!(4, b.epoch);

    // Open A resumes at the sequence it recovered: the epoch follows from
    // the sequence it claims, so it differs from the epoch of open B.
    let a = start_epoch(
        &io,
        FormatVersion::V2,
        recovered.next_object_seq,
        recovered.tip,
        recovered.reclaim_boundary,
    )
    .await
    .unwrap()
    .0;
    assert_eq!(
        ChainLink {
            object_seq: 1,
            epoch: 2,
        },
        a
    );
}

#[tokio::test]
async fn test_store_open_rejects_an_epoch_above_the_next_sequence() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    // No instance that starts at or below sequence 0 writes epoch 5.
    put_object_with_header(&io, chain_header(0, 5, None), &[]).await;
    let error = ObjectStoreLogStore::try_new(object_store, &eager(), 1, 2)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::CorruptedWalObject { reason, .. }
                if reason.contains("carries epoch 5, above the next sequence 1")),
        "unexpected error: {error:?}"
    );
    assert_eq!(vec![0], object_seqs(&io).await);
}

#[tokio::test]
async fn test_store_open_fails_when_its_start_object_lands_with_an_unknown_outcome() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let fixtures = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    put_fixture(&fixtures, 0, &[]).await;
    // The start object is stored, but its create reports an error.
    let (io, _) = RecordingIo::over(object_store.clone());
    io.fail_after_next_put.store(true, Ordering::Relaxed);
    let error = open_io(io, &eager()).await.unwrap_err();
    assert!(
        matches!(error, Error::WalObjectStore { .. }),
        "unexpected error: {error:?}"
    );
    // The open does not move to another sequence.
    assert_eq!(vec![0, 1], object_seqs(&fixtures).await);
    let stored = decode_header(&fixtures.get(1).await.unwrap()).unwrap();
    assert_eq!(2, stored.epoch);

    // The next open counts the stored start object and claims a later
    // epoch.
    open(object_store, &eager()).await.stop().await.unwrap();
    let start = decode_header(&fixtures.get(2).await.unwrap()).unwrap();
    assert_eq!(3, start.epoch);
    assert_eq!(
        Some(ChainLink {
            object_seq: 1,
            epoch: 2,
        }),
        start.prev
    );
}
