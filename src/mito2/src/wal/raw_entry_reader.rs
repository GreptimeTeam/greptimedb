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

use async_stream::try_stream;
use common_error::ext::BoxedError;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use snafu::ResultExt;
use store_api::logstore::LogStore;
use store_api::logstore::entry::Entry;
use store_api::logstore::provider::Provider;
use store_api::storage::RegionId;

use crate::error::{self, Result};
use crate::wal::EntryId;

/// A stream that yields [Entry].
pub type EntryStream<'a> = BoxStream<'a, Result<Entry>>;

/// A stream that yields the entries of several regions, see [LogStore::read_regions].
pub type RegionEntryStream<'a> = BoxStream<'a, (RegionId, Result<Vec<Entry>>)>;

/// [RawEntryReader] reads [Entry] from the underlying [LogStore] and lists the WAL of another
/// node for a bound.
pub(crate) trait RawEntryReader: Send + Sync {
    fn read(&self, provider: &Provider, start_id: EntryId) -> Result<EntryStream<'static>>;

    /// Reads several regions, see [LogStore::read_regions].
    fn read_regions(
        &self,
        _regions: Vec<(RegionId, Provider, EntryId)>,
    ) -> BoxFuture<'_, Result<RegionEntryStream<'static>>> {
        let reason = "the reader reads one provider at a time";
        Box::pin(async move { error::InvalidWalReadRequestSnafu { reason }.fail() })
    }

    /// Returns a bound at or above every entry, of any region, in the listed objects of the WAL
    /// of node `node_id`, see [LogStore::list_upper_bound], or None if the log store cannot list
    /// that WAL. `region_id` only names the request in errors.
    fn list_upper_bound(
        &self,
        _node_id: u64,
        _region_id: RegionId,
    ) -> BoxFuture<'_, std::result::Result<Option<EntryId>, BoxedError>> {
        Box::pin(async { Ok(None) })
    }
}

/// Implement the [RawEntryReader] for the [LogStore].
pub struct LogStoreRawEntryReader<S> {
    store: Arc<S>,
}

impl<S> LogStoreRawEntryReader<S> {
    pub fn new(store: Arc<S>) -> Self {
        Self { store }
    }
}

impl<S: LogStore> RawEntryReader for LogStoreRawEntryReader<S> {
    fn read_regions(
        &self,
        regions: Vec<(RegionId, Provider, EntryId)>,
    ) -> BoxFuture<'_, Result<RegionEntryStream<'static>>> {
        const CONTEXT: &str = "read the WAL of several regions";
        Box::pin(async move {
            let stream = self
                .store
                .read_regions(regions)
                .await
                .map_err(BoxedError::new)
                .context(error::ExternalSnafu { context: CONTEXT })?;
            Ok(stream
                .map(|(region_id, entries)| {
                    let entries = entries
                        .map_err(BoxedError::new)
                        .context(error::ExternalSnafu { context: CONTEXT });
                    (region_id, entries)
                })
                .boxed())
        })
    }

    fn list_upper_bound(
        &self,
        node_id: u64,
        region_id: RegionId,
    ) -> BoxFuture<'_, std::result::Result<Option<EntryId>, BoxedError>> {
        Box::pin(async move {
            self.store
                .list_upper_bound(node_id, region_id)
                .await
                .map_err(BoxedError::new)
        })
    }

    fn read(&self, provider: &Provider, start_id: EntryId) -> Result<EntryStream<'static>> {
        let store = self.store.clone();
        let provider = provider.clone();
        let stream = try_stream!({
            let mut stream = store
                .read(&provider, start_id)
                .await
                .map_err(BoxedError::new)
                .with_context(|_| error::ReadWalSnafu {
                    provider: provider.clone(),
                })?;

            while let Some(entries) = stream.next().await {
                let entries =
                    entries
                        .map_err(BoxedError::new)
                        .with_context(|_| error::ReadWalSnafu {
                            provider: provider.clone(),
                        })?;

                for entry in entries {
                    yield entry
                }
            }
        });

        Ok(Box::pin(stream))
    }
}

/// A [RawEntryReader] reads [RawEntry] belongs to a specific region.
pub struct RegionRawEntryReader<R> {
    reader: R,
    region_id: RegionId,
}

impl<R> RegionRawEntryReader<R>
where
    R: RawEntryReader,
{
    pub fn new(reader: R, region_id: RegionId) -> Self {
        Self { reader, region_id }
    }
}

impl<R> RawEntryReader for RegionRawEntryReader<R>
where
    R: RawEntryReader,
{
    fn read(&self, ctx: &Provider, start_id: EntryId) -> Result<EntryStream<'static>> {
        let mut stream = self.reader.read(ctx, start_id)?;
        let region_id = self.region_id;

        let stream = try_stream!({
            while let Some(entry) = stream.next().await {
                let entry = entry?;
                if entry.region_id() == region_id {
                    yield entry
                }
            }
        });

        Ok(Box::pin(stream))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::{TryStreamExt, stream};
    use store_api::logstore::entry::{Entry, NaiveEntry};
    use store_api::logstore::{AppendBatchResponse, EntryId, LogStore, SendableEntryStream};
    use store_api::storage::RegionId;

    use super::*;
    use crate::error;

    #[derive(Debug)]
    struct MockLogStore {
        entries: Vec<Entry>,
    }

    #[async_trait::async_trait]
    impl LogStore for MockLogStore {
        type Error = error::Error;

        async fn stop(&self) -> Result<(), Self::Error> {
            unreachable!()
        }

        async fn append_batch(
            &self,
            _entries: Vec<Entry>,
        ) -> Result<AppendBatchResponse, Self::Error> {
            unreachable!()
        }

        async fn read(
            &self,
            _provider: &Provider,
            _id: EntryId,
        ) -> Result<SendableEntryStream<'static, Entry, Self::Error>, Self::Error> {
            Ok(Box::pin(stream::iter(vec![Ok(self.entries.clone())])))
        }

        async fn create_namespace(&self, _ns: &Provider) -> Result<(), Self::Error> {
            unreachable!()
        }

        async fn delete_namespace(&self, _ns: &Provider) -> Result<(), Self::Error> {
            unreachable!()
        }

        async fn list_namespaces(&self) -> Result<Vec<Provider>, Self::Error> {
            unreachable!()
        }

        async fn obsolete(
            &self,
            _provider: &Provider,
            _region_id: RegionId,
            _entry_id: EntryId,
        ) -> Result<(), Self::Error> {
            unreachable!()
        }

        async fn obsolete_all(
            &self,
            _provider: &Provider,
            _region_id: RegionId,
        ) -> Result<(), Self::Error> {
            unreachable!()
        }

        fn entry(
            &self,
            _data: Vec<u8>,
            _entry_id: EntryId,
            _region_id: RegionId,
            _provider: &Provider,
        ) -> Result<Entry, Self::Error> {
            unreachable!()
        }

        fn latest_entry_id(&self, _provider: &Provider) -> Result<EntryId, Self::Error> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn test_read_regions_of_a_shared_log() {
        let provider = Provider::kafka_provider("topic".to_string());
        let regions = [RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let entry = |region_id| {
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id,
                entry_id: 1,
                data: vec![1],
            })
        };
        let entries = regions.map(entry).to_vec();
        let reader = LogStoreRawEntryReader::new(Arc::new(MockLogStore { entries }));
        let starts = regions.map(|id| (id, provider.clone(), 0)).to_vec();
        let stream = reader.read_regions(starts).await.unwrap();
        let read = stream.map(|(region_id, entries)| (region_id, entries.unwrap()));
        assert_eq!(
            regions.map(|id| (id, vec![entry(id)])).to_vec(),
            read.collect::<Vec<_>>().await
        );
    }

    #[tokio::test]
    async fn test_raw_entry_reader() {
        let provider = Provider::raft_engine_provider(RegionId::new(1024, 1).as_u64());
        let expected_entries = vec![Entry::Naive(NaiveEntry {
            provider: provider.clone(),
            region_id: RegionId::new(1024, 1),
            entry_id: 1,
            data: vec![1],
        })];
        let store = MockLogStore {
            entries: expected_entries.clone(),
        };

        let reader = LogStoreRawEntryReader::new(Arc::new(store));
        let entries = reader
            .read(&provider, 0)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(expected_entries, entries);
    }

    #[tokio::test]
    async fn test_raw_entry_reader_filter() {
        let provider = Provider::raft_engine_provider(RegionId::new(1024, 1).as_u64());
        let all_entries = vec![
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 1),
                entry_id: 1,
                data: vec![1],
            }),
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 2),
                entry_id: 2,
                data: vec![2],
            }),
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 3),
                entry_id: 3,
                data: vec![3],
            }),
        ];
        let store = MockLogStore {
            entries: all_entries.clone(),
        };

        let expected_region_id = RegionId::new(1024, 3);
        let reader = RegionRawEntryReader::new(
            LogStoreRawEntryReader::new(Arc::new(store)),
            expected_region_id,
        );
        let entries = reader
            .read(&provider, 0)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            all_entries
                .into_iter()
                .filter(|entry| entry.region_id() == expected_region_id)
                .collect::<Vec<_>>(),
            entries
        );
    }
}
