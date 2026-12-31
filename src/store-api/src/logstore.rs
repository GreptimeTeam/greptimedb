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

//! LogStore APIs.

pub mod entry;
pub mod provider;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;

use common_error::ext::ErrorExt;
use entry::Entry;
use futures::{Stream, StreamExt, stream};

pub type SendableEntryStream<'a, I, E> = Pin<Box<dyn Stream<Item = Result<Vec<I>, E>> + Send + 'a>>;

/// The entries of several regions, see [`LogStore::read_regions`].
pub type SendableRegionEntryStream<'a, I, E> =
    Pin<Box<dyn Stream<Item = (RegionId, Result<Vec<I>, E>)> + Send + 'a>>;

/// Completes with the outcome of a batch submitted through [`LogStore::submit_batch`].
/// It is `Sync` so that a task can keep pending tickets in its state and borrow
/// that state across an await while staying `Send`.
pub type AppendTicket<E> =
    Pin<Box<dyn Future<Output = Result<AppendBatchResponse, E>> + Send + Sync>>;

pub use crate::logstore::entry::Id as EntryId;
use crate::logstore::provider::Provider;
use crate::storage::RegionId;

/// Allows a log store to initiate object-store I/O.
///
/// A metasrv-controlled datanode supplies this from its node lease. The log
/// store deliberately does not know how the permission is renewed.
pub trait ObjectStoreWalIoPermit: Send + Sync + 'static {
    /// Returns whether a new object-store create or delete may start now.
    fn allows_object_store_io(&self) -> bool;
}

/// `LogStore` serves as a Write-Ahead-Log for storage engine.
#[async_trait::async_trait]
pub trait LogStore: Send + Sync + 'static + std::fmt::Debug {
    type Error: ErrorExt + Send + Sync + 'static;

    /// Returns regions whose retained WAL is under storage pressure and may be
    /// released by flushing. This is an advisory snapshot, not permission to
    /// flush or delete entries. The caller checks the current region state and
    /// uses [`Self::obsolete`] only after persisting its data.
    ///
    /// Implementations inspect local metadata without I/O. Backends without
    /// pressure-driven flushing return no candidates.
    fn flush_candidates(&self) -> Vec<RegionId> {
        Vec::new()
    }

    /// Returns about how many bytes of entries a caller puts into one batch
    /// before it starts the next, so that the store can persist several
    /// batches at a time. The caller compares it with its own estimate of the
    /// requests it has and starts a new batch at the request that would exceed
    /// it. A batch can still be larger, as the entries of one request are not
    /// split. The store accepts a batch of any size. The default asks for no
    /// split.
    ///
    /// Only a store that assigns entry ids itself may return a size, as the
    /// caller then submits the next batch before it applies the result of the
    /// previous one, see [`Self::submit_batch`].
    fn max_append_bytes(&self) -> Option<usize> {
        None
    }

    /// Resolves a metadata provider into the namespace used by this store.
    /// Backends with node-local namespaces validate the configured root here.
    /// Providers already naming a concrete namespace remain compatible.
    fn resolve_provider(&self, provider: Provider) -> Result<Provider, Self::Error> {
        Ok(provider)
    }

    /// Stops components of the logstore.
    async fn stop(&self) -> Result<(), Self::Error>;

    /// Appends a batch of entries and returns a response containing a map where the key is a region id
    /// while the value is the id of the last successfully written entry of the region.
    async fn append_batch(&self, entries: Vec<Entry>) -> Result<AppendBatchResponse, Self::Error>;

    /// Submits a batch of entries and returns a ticket, a handle to the
    /// outcome of its append, so that the caller can submit more batches
    /// before it awaits the ticket.
    ///
    /// A ticket completes with what [`Self::append_batch`] would return for
    /// the batch, which may be a refusal. An error returned here means the
    /// batch was refused before a ticket was issued.
    ///
    /// A caller that awaits each submission before it starts the next has its
    /// batches taken in that order; it may leave the tickets pending. The
    /// ticket of a batch with entries succeeds only after every earlier ticket
    /// of the caller has completed, while it may fail before earlier ones
    /// complete.
    ///
    /// The ticket of a batch without entries, once the store accepts the
    /// submission, completes at once even while earlier tickets are pending,
    /// so it is no barrier. A stopped store may still refuse such a batch.
    ///
    /// An implementation that returns a ticket before the append completes
    /// must assign entry ids itself: the caller may submit its next batch
    /// before the previous ticket completes, so ids the caller assigns could
    /// repeat those of the previous batch.
    ///
    /// The default appends the batch and returns a ticket completed with the
    /// outcome.
    async fn submit_batch(
        &self,
        entries: Vec<Entry>,
    ) -> Result<AppendTicket<Self::Error>, Self::Error> {
        let result = self.append_batch(entries).await;
        Ok(Box::pin(std::future::ready(result)))
    }

    /// Creates a new `EntryStream` to asynchronously generates `Entry` with ids
    /// starting from `id`.
    async fn read(
        &self,
        provider: &Provider,
        id: EntryId,
    ) -> Result<SendableEntryStream<'static, Entry, Self::Error>, Self::Error>;

    /// Reads distinct regions, each from its provider and the entry id next to it. An item holds
    /// entries of the region it names, and the entries of a region come in id order. An error
    /// concerns only the region it names. The region missed entries then, so the caller ignores
    /// its later items.
    ///
    /// The default starts a [`LogStore::read`] for every region, then yields their entries one
    /// region after another.
    async fn read_regions(
        &self,
        regions: Vec<(RegionId, Provider, EntryId)>,
    ) -> Result<SendableRegionEntryStream<'static, Entry, Self::Error>, Self::Error> {
        let mut reads = Vec::with_capacity(regions.len());
        for (region_id, provider, id) in regions {
            let entries = match self.read(&provider, id).await {
                Ok(entries) => entries,
                Err(error) => stream::iter([Err(error)]).boxed(),
            };
            reads.push(entries.map(move |entries| {
                // A log that regions share also yields the entries of the other regions.
                let entries = entries.map(|mut entries| {
                    entries.retain(|entry| entry.region_id() == region_id);
                    entries
                });
                (region_id, entries)
            }));
        }
        Ok(stream::iter(reads).flatten().boxed())
    }

    /// Creates a new `Namespace` from the given ref.
    async fn create_namespace(&self, ns: &Provider) -> Result<(), Self::Error>;

    /// Deletes an existing `Namespace` specified by the given ref.
    async fn delete_namespace(&self, ns: &Provider) -> Result<(), Self::Error>;

    /// Lists all existing namespaces.
    async fn list_namespaces(&self) -> Result<Vec<Provider>, Self::Error>;

    /// Marks all entries with ids `<=entry_id` of the given `namespace` as obsolete,
    /// so that the log store can safely delete those entries. This method does not guarantee
    /// that the obsolete entries are deleted immediately.
    async fn obsolete(
        &self,
        provider: &Provider,
        region_id: RegionId,
        entry_id: EntryId,
    ) -> Result<(), Self::Error>;

    /// Marks all entries of a region as obsolete and removes its dedicated namespace when
    /// supported by the backend.
    async fn obsolete_all(
        &self,
        provider: &Provider,
        region_id: RegionId,
    ) -> Result<(), Self::Error>;

    /// Makes an entry instance of the associated Entry type
    fn entry(
        &self,
        data: Vec<u8>,
        entry_id: EntryId,
        region_id: RegionId,
        provider: &Provider,
    ) -> Result<Entry, Self::Error>;

    /// Returns the latest entry id in the log store.
    fn latest_entry_id(&self, provider: &Provider) -> Result<EntryId, Self::Error>;

    /// Waits until every entry of the provider's region with an id at or below
    /// `entry_id` has the persistence this log store guarantees for an
    /// acknowledged append, so that a caller can persist `entry_id` as a
    /// replay watermark.
    ///
    /// The default returns at once and keeps each log store's own
    /// acknowledgement guarantee, whatever it is: Raft Engine with
    /// `sync_write = false`, for example, acknowledges an append before its
    /// periodic sync. A log store that acknowledges an append before its
    /// entries have that persistence overrides this method.
    async fn wait_durable(
        &self,
        _provider: &Provider,
        _entry_id: EntryId,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Releases every entry of a region the caller dropped, after `obsolete`
    /// marked them obsolete, so that the log store keeps none of them even
    /// across a restart, which never opens the region again to mark its
    /// entries obsolete.
    ///
    /// The default does nothing and keeps each log store's existing handling
    /// of a dropped region. A log store that keeps obsolete marks only in
    /// memory overrides this method and returns once the release is durable.
    async fn release_region(
        &self,
        _provider: &Provider,
        _region_id: RegionId,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Queues a persistent release of a region's entries through `entry_id`.
    ///
    /// The caller must ensure these entries are no longer needed for recovery.
    /// Success means the store accepted the release, not that it is durable.
    /// A stopped store may ignore the hint successfully, retaining extra history.
    /// Implementations may batch records and retry failed writes; a crash before
    /// persistence may retain extra history. Later entries remain readable.
    /// The default does nothing, preserving other stores' reclamation policies.
    async fn release_entries(
        &self,
        _provider: &Provider,
        _region_id: RegionId,
        _entry_id: EntryId,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Checks, before an existing region is replayed from its persisted
    /// state, that the log store holds the region's WAL history through
    /// `entry_id`, the largest replay watermark the region persisted, so that
    /// an open against a WAL that lost that history fails instead of
    /// silently replaying nothing.
    ///
    /// The default accepts, which keeps the behaviour of every log store that
    /// does not override it.
    async fn check_region_history(
        &self,
        _provider: &Provider,
        _entry_id: EntryId,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Records that the WAL history of the provider's region starts in this
    /// log store, as it does for a region created on it, so that
    /// [`check_region_history`](Self::check_region_history) accepts a later
    /// open of the region by the same log store.
    ///
    /// The default does nothing.
    fn start_region_history(&self, _provider: &Provider) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Hands the provider's region over to this log store before the region
    /// becomes writable on it, and returns the bound: an id at or above
    /// `entry_id` and every id of the region the log store still holds or
    /// assigned since it opened. Ids it assigned before and no longer holds
    /// need not be covered; they stay below every id it assigns later.
    ///
    /// Once it returns:
    /// - every id the log store assigns to the region is above the bound,
    ///   also after a restart;
    /// - no entry of the region is obsolete that was not before;
    /// - [`check_region_history`](Self::check_region_history) accepts the
    ///   region, as [`start_region_history`](Self::start_region_history)
    ///   makes it.
    ///
    /// The default does nothing and returns `entry_id`. It suits a log store
    /// that never assigns a region an id at or below one already used for the
    /// region, wherever it was used, and that accepts every history.
    async fn handoff(
        &self,
        _provider: &Provider,
        entry_id: EntryId,
    ) -> Result<EntryId, Self::Error> {
        Ok(entry_id)
    }

    /// Lists the WAL of node `node_id`, which shares this log store's storage, without reading
    /// any object, and returns a bound at or above every entry, of any region, in the listed
    /// objects; entries in objects written later may not be covered. A WAL that holds no object
    /// is an error. `region_id` only names the request in errors.
    ///
    /// The default returns `None`: the log store cannot list the WAL of another node.
    async fn list_upper_bound(
        &self,
        _node_id: u64,
        _region_id: RegionId,
    ) -> Result<Option<EntryId>, Self::Error> {
        Ok(None)
    }

    /// Streams the entries of `region_id` in `(after, upper]` from the WAL of node `node_id`,
    /// which shares this log store's storage, without writing to that WAL.
    ///
    /// The default returns `None`: the log store cannot read the WAL of another node.
    async fn read_node(
        &self,
        _node_id: u64,
        _region_id: RegionId,
        _after: EntryId,
        _upper: WalReadUpperBound,
    ) -> Result<Option<SendableEntryStream<'static, Entry, Self::Error>>, Self::Error> {
        Ok(None)
    }
}

/// Upper bound of a WAL range read through [`LogStore::read_node`]. A reported final entry
/// must be present, whereas a LIST boundary need not contain entries of the region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalReadUpperBound {
    /// The durable last entry reported by the source on downgrade.
    LastEntry(EntryId),
    /// A conservative bound obtained by listing the source prefix.
    Listed(EntryId),
}

impl WalReadUpperBound {
    /// Returns the bound.
    pub fn entry_id(self) -> EntryId {
        match self {
            Self::LastEntry(id) | Self::Listed(id) => id,
        }
    }
}

/// The response of an `append` operation.
#[derive(Debug, Default)]
pub struct AppendResponse {
    /// The id of the entry appended to the log store.
    pub last_entry_id: EntryId,
}

/// The response of an `append_batch` operation.
#[derive(Debug, Default)]
pub struct AppendBatchResponse {
    /// Key: region id (as u64). Value: the id of the last successfully written entry of the region.
    pub last_entry_ids: HashMap<RegionId, EntryId>,
}
