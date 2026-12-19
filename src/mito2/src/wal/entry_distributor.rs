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
use std::sync::Arc;
use std::time::Instant;

use async_stream::stream;
use common_telemetry::{debug, info, warn};
use futures::future::join_all;
use futures::{StreamExt, TryStreamExt};
use snafu::{OptionExt, ResultExt};
use store_api::logstore::entry::Entry;
use store_api::logstore::provider::Provider;
use store_api::storage::RegionId;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::error::{self, Error, Result};
use crate::wal::entry_reader::{WalEntryReader, decode_raw_entry};
use crate::wal::raw_entry_reader::RawEntryReader;
use crate::wal::{EntryId, WalEntryStream};

/// What [WalEntryDistributor] sends to a [WalEntryReceiver]. [WalDelivery::End] or
/// [WalDelivery::Failed] comes last, so a channel that closes without one of them was cut short.
#[derive(Debug)]
pub(crate) enum WalDelivery {
    /// An entry and its share of the distributor's budget, which the receiver gives back once the
    /// region has written the entry.
    Entry(Entry, OwnedSemaphorePermit),
    /// The receiver got every entry of its region.
    End,
    /// The rest of the entries can't be read.
    Failed(Arc<Error>),
}

/// Where a [WalEntryDistributor] reads the entries of its regions.
#[derive(Debug)]
pub(crate) enum WalSource {
    /// One log that all the regions share.
    Shared(Provider),
    /// The log of each region, all read with one [RawEntryReader::read_regions].
    PerRegion,
}

/// [WalEntryDistributor] distributes Wal entries to specific [WalEntryReceiver]s based on [RegionId].
pub(crate) struct WalEntryDistributor {
    raw_wal_reader: Arc<dyn RawEntryReader>,
    source: WalSource,
    /// Most bytes of entries sent and not yet written by the regions. A larger entry counts as
    /// this many.
    budget_bytes: usize,
    /// Sends [WalDelivery] to receivers based on [RegionId]
    senders: HashMap<RegionId, Sender<WalDelivery>>,
    /// Waits for the arg from the [WalEntryReader].
    arg_receivers: Vec<(RegionId, oneshot::Receiver<(Provider, EntryId)>)>,
    created_at: Instant,
}

impl WalEntryDistributor {
    /// Distributes entries to specific [WalEntryReceiver]s based on [RegionId], then tells each of
    /// them whether it got every entry.
    pub async fn distribute(mut self) {
        let arg_futures = self
            .arg_receivers
            .iter_mut()
            .map(|(region_id, receiver)| async { (*region_id, receiver.await.ok()) });
        let args = join_all(arg_futures)
            .await
            .into_iter()
            .filter_map(|(region_id, arg)| {
                arg.map(|(provider, start_id)| (region_id, provider, start_id))
            })
            .collect::<Vec<_>>();

        // No subscribers
        if args.is_empty() {
            return;
        }
        info!(
            "Start distributing WAL entries to {} regions, waited {:?} for them to ask, source: {:?}",
            args.len(),
            self.created_at.elapsed(),
            self.source
        );
        let mut receivers: HashMap<_, _> = args
            .iter()
            .map(|(region_id, _, start_id)| {
                (
                    *region_id,
                    EntryReceiver {
                        start_id: *start_id,
                        sender: self.senders[region_id].clone(),
                    },
                )
            })
            .collect();

        let senders = receivers.values().map(|receiver| receiver.sender.clone());
        let no_receivers = join_all(senders.map(|sender| async move { sender.closed().await }));
        let result = tokio::select! {
            biased;
            // The read may have no entry for a receiver any more, or yield nothing for long.
            _ = no_receivers => return,
            result = self.distribute_entries(args, &mut receivers) => result.map_err(Arc::new),
        };
        for receiver in receivers.into_values() {
            let end = match &result {
                Ok(()) => WalDelivery::End,
                Err(err) => WalDelivery::Failed(err.clone()),
            };
            // A dropped receiver needs no end.
            let _ = receiver.sender.send(end).await;
        }
    }

    /// Sends the entries to `receivers`, without the receivers dropped or failed meanwhile.
    async fn distribute_entries(
        &self,
        args: Vec<(RegionId, Provider, EntryId)>,
        receivers: &mut HashMap<RegionId, EntryReceiver>,
    ) -> Result<()> {
        let mut stream = match &self.source {
            WalSource::Shared(provider) => {
                // Safety: must exist
                let min_start_id = args.iter().map(|(_, _, start_id)| *start_id).min().unwrap();
                self.raw_wal_reader
                    .read(provider, min_start_id)?
                    .map_ok(|entry| (entry.region_id(), Ok(vec![entry])))
                    .boxed()
            }
            WalSource::PerRegion => self
                .raw_wal_reader
                .read_regions(args)
                .await?
                .map(Ok)
                .boxed(),
        };
        let budget = Arc::new(Semaphore::new(self.budget_bytes));
        while !receivers.is_empty()
            && let Some(item) = stream.next().await
        {
            // Lets `distribute` notice closed receivers while the read always has an item ready.
            tokio::task::consume_budget().await;
            let (region_id, entries) = item?;
            let Some(EntryReceiver { sender, start_id }) = receivers.get(&region_id) else {
                debug!("Subscriber not found, region_id: {}", region_id);
                continue;
            };
            let entries = match entries {
                Ok(entries) => entries,
                Err(err) => {
                    let _ = sender.send(WalDelivery::Failed(Arc::new(err))).await;
                    receivers.remove(&region_id);
                    continue;
                }
            };
            for entry in entries {
                if entry.entry_id() < *start_id {
                    continue;
                }
                let bytes = entry.estimated_size().min(self.budget_bytes) as u32;
                // Safety: the semaphore is never closed.
                let permit = budget.clone().acquire_many_owned(bytes).await.unwrap();
                if sender
                    .send(WalDelivery::Entry(entry, permit))
                    .await
                    .is_err()
                {
                    warn!(
                        "Stop distributing entries to region {region_id}, its receiver is dropped"
                    );
                    receivers.remove(&region_id);
                    break;
                }
            }
        }
        Ok(())
    }
}

/// Receives the Wal entries from [WalEntryDistributor].
#[derive(Debug)]
pub(crate) struct WalEntryReceiver {
    /// Receives the [WalDelivery] from the [WalEntryDistributor].
    entry_receiver: Option<Receiver<WalDelivery>>,
    /// Sends the provider of the region and the `start_id` to the [WalEntryDistributor].
    arg_sender: Option<oneshot::Sender<(Provider, EntryId)>>,
    /// Admits the open of the region until it calls `read`, or drops the receiver. The distributor
    /// sends nothing before every region has done either, so a region that kept its permit any
    /// longer would keep out the regions that still wait for one, for ever.
    pub(crate) open_permit: Option<OwnedSemaphorePermit>,
}

impl WalEntryReceiver {
    pub fn new(
        entry_receiver: Receiver<WalDelivery>,
        arg_sender: oneshot::Sender<(Provider, EntryId)>,
    ) -> Self {
        Self {
            entry_receiver: Some(entry_receiver),
            arg_sender: Some(arg_sender),
            open_permit: None,
        }
    }
}

impl WalEntryReader for WalEntryReceiver {
    fn read(&mut self, provider: &Provider, start_id: EntryId) -> Result<WalEntryStream<'static>> {
        let arg_sender =
            self.arg_sender
                .take()
                .with_context(|| error::InvalidWalReadRequestSnafu {
                    reason: format!("Call WalEntryReceiver multiple time, start_id: {start_id}"),
                })?;
        self.open_permit = None;
        // Safety: check via arg_sender
        let mut entry_receiver = self.entry_receiver.take().unwrap();

        if arg_sender.send((provider.clone(), start_id)).is_err() {
            return error::InvalidWalReadRequestSnafu {
                reason: format!(
                    "WalEntryDistributor is dropped, failed to send arg, start_id: {start_id}"
                ),
            }
            .fail();
        }

        let provider = provider.clone();
        let stream = stream! {
            loop {
                match entry_receiver.recv().await {
                    // The region asks for the next entry once it has written this one, which
                    // drops the permit.
                    Some(WalDelivery::Entry(entry, _permit)) if entry.is_complete() => {
                        yield decode_raw_entry(entry);
                    }
                    Some(WalDelivery::Entry(entry, _)) => {
                        warn!("Ignoring incomplete entry: {}", entry);
                    }
                    Some(WalDelivery::End) => break,
                    Some(WalDelivery::Failed(source)) => {
                        yield Err(source).context(error::DistributeWalSnafu { provider });
                        break;
                    }
                    None => {
                        yield error::WalDistributionStoppedSnafu { provider }.fail();
                        break;
                    }
                }
            }
        };

        Ok(Box::pin(stream))
    }
}

struct EntryReceiver {
    start_id: EntryId,
    sender: Sender<WalDelivery>,
}

/// Most bytes of entries a [WalEntryDistributor] has sent and the regions have not written.
const DISTRIBUTION_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// The default buffer size of the [WalDelivery] receiver.
pub const DEFAULT_ENTRY_RECEIVER_BUFFER_SIZE: usize = 2048;

/// Returns [WalEntryDistributor] and batch [WalEntryReceiver]s of distinct regions, whose entries
/// come from `source`.
///
/// ### Note:
/// Ensures `receiver.read` is called before the `distributor.distribute` in the same thread.
///
/// ```text
/// let (distributor, receivers) = build_wal_entry_distributor_and_receivers(..);
///  Thread 1                        |
///                                  |
/// // may deadlock                  |
/// distributor.distribute().await;  |
///                                  |  
///                                  |
/// receivers[0].read().await        |
/// ```
///
pub fn build_wal_entry_distributor_and_receivers(
    source: WalSource,
    raw_wal_reader: Arc<dyn RawEntryReader>,
    region_ids: &[RegionId],
    buffer_size: usize,
) -> (WalEntryDistributor, Vec<WalEntryReceiver>) {
    let mut senders = HashMap::with_capacity(region_ids.len());
    let mut readers = Vec::with_capacity(region_ids.len());
    let mut arg_receivers = Vec::with_capacity(region_ids.len());

    for &region_id in region_ids {
        let (entry_sender, entry_receiver) = mpsc::channel(buffer_size);
        let (arg_sender, arg_receiver) = oneshot::channel();

        let replaced = senders.insert(region_id, entry_sender);
        debug_assert!(replaced.is_none(), "duplicate region {region_id}");
        arg_receivers.push((region_id, arg_receiver));
        readers.push(WalEntryReceiver::new(entry_receiver, arg_sender));
    }

    (
        WalEntryDistributor {
            source,
            budget_bytes: DISTRIBUTION_BUDGET_BYTES,
            raw_wal_reader,
            senders,
            arg_receivers,
            created_at: Instant::now(),
        },
        readers,
    )
}

#[cfg(test)]
mod tests {

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use api::v1::{Mutation, OpType, WalEntry};
    use futures::{FutureExt, StreamExt, TryStreamExt, stream};
    use prost::Message;
    use rstest::rstest;
    use store_api::logstore::entry::{Entry, MultiplePartEntry, MultiplePartHeader, NaiveEntry};

    use super::*;
    use crate::test_util::wal_util::generate_tail_corrupted_stream;
    use crate::wal::EntryId;
    use crate::wal::raw_entry_reader::{EntryStream, RawEntryReader};

    struct MockRawEntryReader {
        entries: Vec<Entry>,
    }

    impl MockRawEntryReader {
        pub fn new(entries: Vec<Entry>) -> MockRawEntryReader {
            Self { entries }
        }
    }

    impl RawEntryReader for MockRawEntryReader {
        fn read(&self, _provider: &Provider, _start_id: EntryId) -> Result<EntryStream<'static>> {
            let stream = stream::iter(self.entries.clone().into_iter().map(Ok));
            Ok(Box::pin(stream))
        }
    }

    #[tokio::test]
    async fn test_delivers_complete_entry_while_channel_is_alive() {
        let provider = Provider::kafka_provider("my_topic".to_string());
        let region_id = RegionId::new(1024, 1);
        let wal_entry = WalEntry::default();
        let (sender, receiver) = mpsc::channel(1);
        let (arg_sender, arg_receiver) = oneshot::channel();
        let mut receiver = WalEntryReceiver::new(receiver, arg_sender);
        let mut stream = receiver.read(&provider, 0).unwrap();
        assert_eq!(arg_receiver.await.unwrap(), (provider.clone(), 0));
        sender
            .send(WalDelivery::Entry(
                Entry::Naive(NaiveEntry {
                    provider,
                    region_id,
                    entry_id: 1,
                    data: wal_entry.encode_to_vec(),
                }),
                Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
            ))
            .await
            .unwrap();

        let entry = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(entry, (1, wal_entry));
    }

    /// What a read yields after the entry of its only region.
    #[derive(Debug, Clone, Copy)]
    enum Rest {
        SameRegion,
        OtherRegion,
        Nothing,
    }

    /// Yields `entry`, then `rest`, and counts the entries it yields.
    struct LongRawEntryReader {
        entry: NaiveEntry,
        rest: Rest,
        yielded: Arc<AtomicUsize>,
    }

    impl LongRawEntryReader {
        const LEN: usize = 100_000;
    }

    impl RawEntryReader for LongRawEntryReader {
        fn read(&self, _provider: &Provider, _start_id: EntryId) -> Result<EntryStream<'static>> {
            let mut entry = self.entry.clone();
            let first = stream::iter([Entry::Naive(entry.clone())]);
            if let Rest::OtherRegion = self.rest {
                entry.region_id = RegionId::new(1024, 2);
            }
            let rest = match self.rest {
                Rest::Nothing => stream::pending().boxed(),
                _ => stream::repeat(Entry::Naive(entry)).take(Self::LEN).boxed(),
            };
            let yielded = self.yielded.clone();
            let entries = first.chain(rest).inspect(move |_| {
                yielded.fetch_add(1, Ordering::Relaxed);
            });
            Ok(entries.map(Ok).boxed())
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_distribution_ends_with_its_last_receiver(
        #[values(Rest::SameRegion, Rest::OtherRegion, Rest::Nothing)] rest: Rest,
    ) {
        let provider = Provider::kafka_provider("my_topic".to_string());
        let region_id = RegionId::new(1024, 1);
        let entry = NaiveEntry {
            provider: provider.clone(),
            region_id,
            entry_id: 1,
            data: WalEntry::default().encode_to_vec(),
        };
        let yielded = Arc::new(AtomicUsize::new(0));
        let (distributor, mut receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider.clone()),
            Arc::new(LongRawEntryReader {
                entry,
                rest,
                yielded: yielded.clone(),
            }),
            &[region_id],
            1,
        );
        let mut stream = receivers[0].read(&provider, 0).unwrap();
        let distribution = tokio::spawn(distributor.distribute());
        stream.next().await.unwrap().unwrap();

        drop(stream);
        tokio::time::timeout(Duration::from_secs(10), distribution)
            .await
            .unwrap()
            .unwrap();
        assert!(yielded.load(Ordering::Relaxed) < LongRawEntryReader::LEN);
    }

    async fn entry_ids(entries: WalEntryStream<'_>) -> Vec<EntryId> {
        entries.map_ok(|(id, _)| id).try_collect().await.unwrap()
    }

    #[tokio::test]
    async fn test_entries_over_the_budget_wait_for_the_region_to_write() {
        let provider = Provider::kafka_provider("my_topic".to_string());
        let regions = [RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let entry = |region_id| {
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id,
                entry_id: 1,
                data: vec![],
            })
        };
        let (mut distributor, mut receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider.clone()),
            Arc::new(MockRawEntryReader::new(regions.map(entry).to_vec())),
            &regions,
            8,
        );
        distributor.budget_bytes = 1;
        let mut slow = receivers[0].read(&provider, 0).unwrap();
        let mut other = receivers[1].read(&provider, 0).unwrap();
        let mut distribution = Box::pin(distributor.distribute());
        assert!(distribution.as_mut().now_or_never().is_none());
        slow.next().now_or_never().unwrap().unwrap().unwrap();
        // The slow region still writes its entry, so nothing more is sent.
        assert!(distribution.as_mut().now_or_never().is_none());
        assert!(other.next().now_or_never().is_none());

        let rest = async { tokio::join!(entry_ids(slow), entry_ids(other), distribution) };
        let rest = tokio::time::timeout(Duration::from_secs(10), rest).await;
        assert_eq!((vec![], vec![1], ()), rest.unwrap());
    }

    #[tokio::test]
    async fn test_entries_take_their_size_from_the_budget() {
        let provider = Provider::kafka_provider("my_topic".to_string());
        let regions = [RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let entry = |region_id, entry_id, entry: &WalEntry| {
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id,
                entry_id,
                data: entry.encode_to_vec(),
            })
        };
        let large = WalEntry {
            mutations: vec![Mutation::default(); 1024],
            bulk_entries: vec![],
        };
        let entries = vec![
            entry(regions[0], 1, &WalEntry::default()),
            entry(regions[1], 1, &WalEntry::default()),
            entry(regions[1], 2, &large),
        ];
        let budget = entries[2].estimated_size();
        assert!(budget > 2 * entries[0].estimated_size());
        let (mut distributor, mut receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider.clone()),
            Arc::new(MockRawEntryReader::new(entries)),
            &regions,
            8,
        );
        distributor.budget_bytes = budget;
        let mut slow = receivers[0].read(&provider, 0).unwrap();
        let mut other = receivers[1].read(&provider, 0).unwrap();
        let mut distribution = Box::pin(distributor.distribute());
        assert!(distribution.as_mut().now_or_never().is_none());
        // Both small entries are sent, and the large one waits for both to be written.
        slow.next().now_or_never().unwrap().unwrap().unwrap();
        other.next().now_or_never().unwrap().unwrap().unwrap();
        assert!(other.next().now_or_never().is_none());
        assert!(distribution.as_mut().now_or_never().is_none());
        assert!(other.next().now_or_never().is_none());

        let rest = async { tokio::join!(entry_ids(slow), entry_ids(other), distribution) };
        let rest = tokio::time::timeout(Duration::from_secs(10), rest).await;
        assert_eq!((vec![], vec![2], ()), rest.unwrap());
    }

    #[tokio::test]
    async fn test_wal_entry_distributor_without_receivers() {
        let provider = Provider::kafka_provider("my_topic".to_string());
        let reader = Arc::new(MockRawEntryReader::new(vec![Entry::Naive(NaiveEntry {
            region_id: RegionId::new(1024, 1),
            provider: provider.clone(),
            entry_id: 1,
            data: vec![1],
        })]));

        let (distributor, receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider),
            reader,
            &[RegionId::new(1024, 1), RegionId::new(1025, 1)],
            128,
        );

        // Drops all receivers
        drop(receivers);
        // Returns immediately
        distributor.distribute().await;
    }

    #[tokio::test]
    async fn test_wal_entry_distributor() {
        common_telemetry::init_default_ut_logging();
        let provider = Provider::kafka_provider("my_topic".to_string());
        let reader = Arc::new(MockRawEntryReader::new(vec![
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 1),
                entry_id: 1,
                data: WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 1u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
                .encode_to_vec(),
            }),
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 2),
                entry_id: 2,
                data: WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 2u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
                .encode_to_vec(),
            }),
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 3),
                entry_id: 3,
                data: WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 3u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
                .encode_to_vec(),
            }),
        ]));

        // Builds distributor and receivers
        let (distributor, mut receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider.clone()),
            reader,
            &[
                RegionId::new(1024, 1),
                RegionId::new(1024, 2),
                RegionId::new(1024, 3),
            ],
            128,
        );
        assert_eq!(receivers.len(), 3);

        // Should be okay if one of receiver is dropped.
        let last = receivers.pop().unwrap();
        drop(last);

        let mut streams = receivers
            .iter_mut()
            .map(|receiver| receiver.read(&provider, 0).unwrap())
            .collect::<Vec<_>>();
        distributor.distribute().await;
        let entries = streams
            .get_mut(0)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            entries,
            vec![(
                1,
                WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 1u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
            )]
        );
        let entries = streams
            .get_mut(1)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            entries,
            vec![(
                2,
                WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 2u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
            )]
        );
    }

    #[tokio::test]
    async fn test_tail_corrupted_stream() {
        common_telemetry::init_default_ut_logging();
        let mut entries = vec![];
        let region1 = RegionId::new(1, 1);
        let region1_expected_wal_entry = WalEntry {
            mutations: vec![Mutation {
                op_type: OpType::Put as i32,
                sequence: 1u64,
                rows: None,
                write_hint: None,
            }],
            bulk_entries: vec![],
        };
        let region2 = RegionId::new(1, 2);
        let region2_expected_wal_entry = WalEntry {
            mutations: vec![Mutation {
                op_type: OpType::Put as i32,
                sequence: 3u64,
                rows: None,
                write_hint: None,
            }],
            bulk_entries: vec![],
        };
        let region3 = RegionId::new(1, 3);
        let region3_expected_wal_entry = WalEntry {
            mutations: vec![Mutation {
                op_type: OpType::Put as i32,
                sequence: 3u64,
                rows: None,
                write_hint: None,
            }],
            bulk_entries: vec![],
        };
        let provider = Provider::kafka_provider("my_topic".to_string());
        entries.extend(generate_tail_corrupted_stream(
            provider.clone(),
            region1,
            &region1_expected_wal_entry,
            3,
        ));
        entries.extend(generate_tail_corrupted_stream(
            provider.clone(),
            region2,
            &region2_expected_wal_entry,
            2,
        ));
        entries.extend(generate_tail_corrupted_stream(
            provider.clone(),
            region3,
            &region3_expected_wal_entry,
            4,
        ));

        let corrupted_stream = MockRawEntryReader { entries };
        // Builds distributor and receivers
        let (distributor, mut receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider.clone()),
            Arc::new(corrupted_stream),
            &[region1, region2, region3],
            128,
        );
        assert_eq!(receivers.len(), 3);
        let mut streams = receivers
            .iter_mut()
            .map(|receiver| receiver.read(&provider, 0).unwrap())
            .collect::<Vec<_>>();
        distributor.distribute().await;

        assert_eq!(
            streams
                .get_mut(0)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![(0, region1_expected_wal_entry)]
        );

        assert_eq!(
            streams
                .get_mut(1)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![(0, region2_expected_wal_entry)]
        );

        assert_eq!(
            streams
                .get_mut(2)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![(0, region3_expected_wal_entry)]
        );
    }

    #[tokio::test]
    async fn test_part_corrupted_stream() {
        common_telemetry::init_default_ut_logging();
        let mut entries = vec![];
        let region1 = RegionId::new(1, 1);
        let region1_expected_wal_entry = WalEntry {
            mutations: vec![Mutation {
                op_type: OpType::Put as i32,
                sequence: 1u64,
                rows: None,
                write_hint: None,
            }],
            bulk_entries: vec![],
        };
        let region2 = RegionId::new(1, 2);
        let provider = Provider::kafka_provider("my_topic".to_string());
        entries.extend(generate_tail_corrupted_stream(
            provider.clone(),
            region1,
            &region1_expected_wal_entry,
            3,
        ));
        entries.extend(vec![
            // The incomplete entry.
            Entry::MultiplePart(MultiplePartEntry {
                provider: provider.clone(),
                region_id: region2,
                entry_id: 0,
                headers: vec![MultiplePartHeader::First],
                parts: vec![vec![1; 100]],
            }),
            // The incomplete entry.
            Entry::MultiplePart(MultiplePartEntry {
                provider: provider.clone(),
                region_id: region2,
                entry_id: 0,
                headers: vec![MultiplePartHeader::First],
                parts: vec![vec![1; 100]],
            }),
        ]);

        let corrupted_stream = MockRawEntryReader { entries };
        // Builds distributor and receivers
        let (distributor, mut receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider.clone()),
            Arc::new(corrupted_stream),
            &[region1, region2],
            128,
        );
        assert_eq!(receivers.len(), 2);
        let mut streams = receivers
            .iter_mut()
            .map(|receiver| receiver.read(&provider, 0).unwrap())
            .collect::<Vec<_>>();
        distributor.distribute().await;
        assert_eq!(
            streams
                .get_mut(0)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![(0, region1_expected_wal_entry)]
        );

        assert_eq!(
            streams
                .get_mut(1)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![]
        );
    }

    #[tokio::test]
    async fn test_wal_entry_receiver_start_id() {
        let provider = Provider::kafka_provider("my_topic".to_string());
        let reader = Arc::new(MockRawEntryReader::new(vec![
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 1),
                entry_id: 1,
                data: WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 1u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
                .encode_to_vec(),
            }),
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 2),
                entry_id: 2,
                data: WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 2u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
                .encode_to_vec(),
            }),
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 1),
                entry_id: 3,
                data: WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 3u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
                .encode_to_vec(),
            }),
            Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id: RegionId::new(1024, 2),
                entry_id: 4,
                data: WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 4u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
                .encode_to_vec(),
            }),
        ]));

        // Builds distributor and receivers
        let (distributor, mut receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider.clone()),
            reader,
            &[RegionId::new(1024, 1), RegionId::new(1024, 2)],
            128,
        );
        assert_eq!(receivers.len(), 2);
        let mut streams = receivers
            .iter_mut()
            .map(|receiver| receiver.read(&provider, 4).unwrap())
            .collect::<Vec<_>>();
        distributor.distribute().await;

        assert_eq!(
            streams
                .get_mut(1)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![(
                4,
                WalEntry {
                    mutations: vec![Mutation {
                        op_type: OpType::Put as i32,
                        sequence: 4u64,
                        rows: None,
                        write_hint: None,
                    }],
                    bulk_entries: vec![],
                }
            )]
        );
    }
}
