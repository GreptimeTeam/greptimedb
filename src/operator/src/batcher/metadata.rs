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

//! Table metadata shared by logical-table ingestion batches.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use ahash::AHashMap;
use bytes::Bytes;
use catalog::CatalogManager;
use catalog::kvbackend::KvBackendCatalogManager;
use common_meta::key::table_name::TableNameKey;
use futures::{StreamExt, stream};
use parking_lot::RwLock;
use prometheus::Histogram;
use session::context::QueryContext;
use table::metadata::{TableId, TableInfo, TableInfoRef};
use table::table_name::TableName;
use table::table_reference::TableReference;
use tokio::sync::{OnceCell, Semaphore};

use crate::batcher::logical_table::LogicalTableAlter;

/// Resolves logical tables within one catalog and schema. Snapshots are never
/// carried across DDL phases or from eligibility checks into alignment.
pub struct LogicalTableResolver<'a> {
    manager: &'a dyn CatalogManager,
    ctx: &'a QueryContext,
}

impl<'a> LogicalTableResolver<'a> {
    /// Uses the caller's catalog and visibility. Initial resolution takes an explicit
    /// schema, while DDL refreshes and ID checks use the context's current schema.
    pub fn new(manager: &'a dyn CatalogManager, ctx: &'a QueryContext) -> Self {
        Self { manager, ctx }
    }

    /// Keeps input order, including entries for missing tables.
    pub async fn resolve<'b>(
        &self,
        schema: &'b str,
        names: impl ExactSizeIterator<Item = &'b str>,
    ) -> catalog::error::Result<Vec<Option<TableInfoRef>>> {
        let catalog = self.ctx.current_catalog();
        let names = names.map(|name| TableReference::full(catalog, schema, name));
        lookup_tables(self.manager, names, Some(self.ctx)).await
    }

    /// DDL refreshes need only existing snapshots keyed by logical name.
    pub async fn refresh(
        &self,
        names: Vec<String>,
    ) -> catalog::error::Result<HashMap<String, TableInfoRef>> {
        let catalog = self.ctx.current_catalog();
        let schema = self.ctx.current_schema();
        if let [name] = names.as_slice() {
            let table = self
                .manager
                .table(catalog, &schema, name, Some(self.ctx))
                .await?;
            return Ok(names
                .into_iter()
                .zip(table.map(|t| t.table_info()))
                .collect());
        }
        // Move the owned names into the catalog query and reuse them as map keys.
        let names = names
            .into_iter()
            .map(|name| TableName::new(catalog, &schema, name))
            .collect::<Vec<_>>();
        let tables = self.manager.tables_by_names(&names, Some(self.ctx)).await?;
        Ok(names
            .into_iter()
            .zip(tables)
            .filter_map(|(name, table)| Some((name.table_name, table?.table_info())))
            .collect())
    }

    /// A failed ALTER can race a remote DROP before the name cache is invalidated.
    /// Catalogs without a direct metadata source cannot authorize a retry.
    pub async fn current_table_ids(
        &self,
        reader: &TableIdReader,
        tables: &[LogicalTableAlter],
    ) -> Option<Vec<Option<TableId>>> {
        let manager = self
            .manager
            .as_any()
            .downcast_ref::<KvBackendCatalogManager>()?;
        let catalog = self.ctx.current_catalog();
        let schema = self.ctx.current_schema();
        reader
            .read(tables, |chunk, _| {
                let keys = chunk
                    .iter()
                    .map(|table| TableNameKey::new(catalog, &schema, &table.name))
                    .collect();
                manager.uncached_table_ids(keys)
            })
            .await
            .ok()
    }
}

/// Resolves destinations in input order using the catalog's existing batch limits.
/// A single lookup borrows all three name components.
pub async fn lookup_tables<'a>(
    manager: &dyn CatalogManager,
    mut names: impl ExactSizeIterator<Item = TableReference<'a>>,
    ctx: Option<&QueryContext>,
) -> catalog::error::Result<Vec<Option<TableInfoRef>>> {
    if names.len() == 1
        && let Some(name) = names.next()
    {
        return Ok(vec![
            manager
                .table(name.catalog, name.schema, name.table, ctx)
                .await?
                .map(|table| table.table_info()),
        ]);
    }
    let names = names
        .map(|name| TableName::new(name.catalog, name.schema, name.table))
        .collect::<Vec<_>>();
    Ok(manager
        .tables_by_names(&names, ctx)
        .await?
        .into_iter()
        .map(|table| table.map(|table| table.table_info()))
        .collect())
}

/// Selects the current snapshot only if it still belongs to the requested
/// generation. An unbound CREATE follows the winner of the name race.
pub fn bound_table(
    current: Option<&TableInfoRef>,
    expected: Option<TableId>,
) -> Option<&TableInfoRef> {
    current.filter(|info| expected.is_none_or(|id| id == info.table_id()))
}

/// Bounds the total number of table ID reads across concurrent ingestion batches.
/// The caller chooses the catalog or authoritative source for each chunk.
#[derive(Clone)]
pub struct TableIdReader {
    slots: Arc<Semaphore>,
    concurrency: usize,
    batch_size: usize,
    timings: Option<(Histogram, Histogram)>,
}

impl TableIdReader {
    /// Normalizes both limits to at least one, matching serial single-key reads.
    pub fn new(concurrency: usize, batch_size: usize) -> Self {
        let concurrency = concurrency.clamp(1, Semaphore::MAX_PERMITS);
        Self {
            slots: Arc::new(Semaphore::new(concurrency)),
            concurrency,
            batch_size: batch_size.max(1),
            timings: None,
        }
    }

    /// Records time awaiting admission separately from time reading metadata.
    pub fn with_timings(mut self, wait: Histogram, read: Histogram) -> Self {
        self.timings = Some((wait, read));
        self
    }

    /// Maximum number of outstanding reads across all clones.
    pub fn concurrency(&self) -> usize {
        self.concurrency
    }

    /// Maximum keys per chunk for callers scheduling independent retries.
    pub fn batch_size(&self) -> usize {
        self.batch_size
    }

    /// Holds a permit from callback invocation until its future completes or is dropped.
    /// The future must cancel any outstanding work on drop. Dropping a bare
    /// [`tokio::task::JoinHandle`] detaches the task and releases the permit too early.
    pub async fn read_chunk<Fut: Future>(&self, read: impl FnOnce() -> Fut) -> Fut::Output {
        let wait = self.timings.as_ref().map(|(wait, _)| wait.start_timer());
        // Only this type owns the semaphore and it is never closed.
        let _permit = self.slots.acquire().await;
        drop(wait);
        let _timer = self.timings.as_ref().map(|(_, read)| read.start_timer());
        read().await
    }

    /// Resolves IDs in input order. The callback can offload independent chunks
    /// when parallelism is available. Single chunks stay on the caller's task.
    /// A failed chunk drops the other pending reads, so each callback must follow
    /// the cancellation contract of [`Self::read_chunk`].
    pub async fn read<'a, K, E, F, Fut>(
        &self,
        names: &'a [K],
        lookup: F,
    ) -> Result<Vec<Option<TableId>>, E>
    where
        F: Fn(&'a [K], bool) -> Fut,
        Fut: Future<Output = Result<Vec<Option<TableId>>, E>>,
    {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        if names.len() <= self.batch_size {
            return self.read_chunk(|| lookup(names, false)).await;
        }
        let mut reads = stream::iter((0..names.len()).step_by(self.batch_size))
            .map(|start| {
                let end = start.saturating_add(self.batch_size).min(names.len());
                let lookup = &lookup;
                self.read_chunk(move || lookup(&names[start..end], self.concurrency > 1))
            })
            .buffered(self.concurrency);
        let mut ids = Vec::with_capacity(names.len());
        while let Some(values) = reads.next().await {
            ids.extend(values?);
        }
        Ok(ids)
    }
}

/// Routes and column layouts shared only within one collection window.
#[derive(Default)]
pub struct LogicalTablePlans(RwLock<AHashMap<TableId, Arc<LogicalTablePlan>>>);

/// Routing and the first matching column layout for one exact catalog snapshot.
pub struct LogicalTablePlan {
    snapshot: Weak<TableInfo>,
    physical_table_id: OnceCell<Option<TableId>>,
    columns: OnceLock<Vec<Bytes>>,
}

impl LogicalTablePlans {
    /// Replaces stale plans even when ALTER retained the logical table ID.
    pub fn plan(&self, info: &TableInfoRef) -> Arc<LogicalTablePlan> {
        let id = info.table_id();
        if let Some(plan) = self.0.read().get(&id)
            && plan.snapshot.as_ptr() == Arc::as_ptr(info)
        {
            return plan.clone();
        }
        let mut plans = self.0.write();
        if let Some(plan) = plans.get(&id)
            && plan.snapshot.as_ptr() == Arc::as_ptr(info)
        {
            return plan.clone();
        }
        let plan = Arc::new(LogicalTablePlan {
            snapshot: Arc::downgrade(info),
            physical_table_id: OnceCell::new(),
            columns: OnceLock::new(),
        });
        plans.insert(id, plan.clone());
        plan
    }
}

impl LogicalTablePlan {
    /// Resolves the parent once per snapshot. A failed lookup can be retried.
    pub async fn physical_table_id<E, Fut>(
        &self,
        resolve: impl FnOnce() -> Fut,
    ) -> Result<Option<TableId>, E>
    where
        Fut: Future<Output = Result<Option<TableId>, E>>,
    {
        self.physical_table_id
            .get_or_try_init(resolve)
            .await
            .copied()
    }

    /// Checks whether every name exists in this exact schema snapshot.
    /// Fields and the time index also match. Callers using these names as tags
    /// must rule out collisions with non-tag columns separately.
    pub fn covers_columns<'a>(
        &self,
        info: &TableInfoRef,
        names: impl Iterator<Item = &'a [u8]> + Clone,
    ) -> bool {
        if self.snapshot.as_ptr() != Arc::as_ptr(info) {
            return false;
        }
        if self
            .columns
            .get()
            .is_some_and(|cached| cached.iter().map(Bytes::as_ref).eq(names.clone()))
        {
            return true;
        }
        if !names.clone().all(|name| {
            std::str::from_utf8(name).is_ok_and(|name| info.meta.schema.contains_column(name))
        }) {
            return false;
        }
        self.columns
            .get_or_init(|| names.map(Bytes::copy_from_slice).collect());
        true
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use table::test_util::table_info::test_table_info;

    use super::*;

    #[tokio::test]
    async fn test_table_id_reads_share_limits_and_preserve_order() {
        let reader = TableIdReader::new(2, 2);
        let other = reader.clone();
        let held = reader.slots.acquire_many(2).await.unwrap();
        let calls = Cell::new(0);
        let lookup = |keys: &[u32], parallel: bool| {
            calls.set(calls.get() + 1);
            assert!(parallel);
            let ids = keys
                .iter()
                .map(|&id| (id != 0).then_some(id))
                .collect::<Vec<_>>();
            async move {
                if ids[0] == Some(1) {
                    tokio::task::yield_now().await;
                }
                Ok::<_, ()>(ids)
            }
        };
        let mut wide = Box::pin(reader.read(&[1, 0, 3, 4, 5], lookup));
        let mut single = Box::pin(other.read(&[6], |keys, parallel| {
            assert!(!parallel);
            calls.set(calls.get() + 1);
            std::future::ready(Ok::<_, ()>(vec![Some(keys[0])]))
        }));
        assert!(futures::poll!(&mut wide).is_pending());
        assert!(futures::poll!(&mut single).is_pending());
        assert_eq!(calls.get(), 0);
        drop(held);
        let (wide, single) = tokio::join!(wide, single);
        assert_eq!(wide.unwrap(), [Some(1), None, Some(3), Some(4), Some(5)]);
        assert_eq!(single.unwrap(), [Some(6)]);
        assert_eq!(calls.get(), 4);
        assert_eq!(reader.slots.available_permits(), 2);
    }

    #[test]
    fn test_column_coverage_includes_non_tag_columns() {
        let schema = Schema::new(vec![ColumnSchema::new(
            "greptime_value",
            ConcreteDataType::float64_datatype(),
            true,
        )]);
        let info = Arc::new(test_table_info(
            1,
            "cpu",
            "public",
            "greptime",
            Arc::new(schema),
        ));
        let plan = LogicalTablePlans::default().plan(&info);
        assert!(plan.covers_columns(&info, [b"greptime_value".as_slice()].into_iter()));
    }

    #[tokio::test]
    async fn test_table_plan_scopes_layout_and_parent_to_snapshot() {
        let plans = LogicalTablePlans::default();
        let schema = Schema::new(vec![ColumnSchema::new(
            "host",
            ConcreteDataType::string_datatype(),
            true,
        )]);
        let info = Arc::new(test_table_info(
            1,
            "cpu",
            "public",
            "greptime",
            Arc::new(schema),
        ));
        let tags = [b"host".as_slice()];
        let plan = plans.plan(&info);
        assert!(plan.covers_columns(&info, tags.into_iter()));
        assert!(Arc::ptr_eq(&plan, &plans.plan(&info)));
        assert!(!plan.covers_columns(&info, [b"zone".as_slice()].into_iter()));
        assert_eq!(plan.physical_table_id(|| async { Err(()) }).await, Err(()));
        assert_eq!(
            plan.physical_table_id(|| async { Ok::<_, ()>(Some(42)) })
                .await,
            Ok(Some(42))
        );
        let changed = Arc::new((*info).clone());
        assert!(!plan.covers_columns(&changed, tags.into_iter()));
        let refreshed = plans.plan(&changed);
        assert!(refreshed.columns.get().is_none());
        assert!(refreshed.physical_table_id.get().is_none());
        assert!(!Arc::ptr_eq(
            &plan,
            &LogicalTablePlans::default().plan(&info)
        ));
    }
}
