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

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::sync::Arc;

use futures::TryStreamExt;
use serde::{Deserialize, Deserializer, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::storage::{MAX_REGION_SEQ, RegionId, RegionNumber};
use table::metadata::TableId;

use crate::error::{
    BatchRequestSnafu, Error, InvalidMetadataSnafu, MetadataCorruptionSnafu, Result,
    SerdeJsonSnafu, TableRouteNotFoundSnafu, UnexpectedLogicalRouteTableSnafu,
};
use crate::key::node_address::{NodeAddressKey, NodeAddressValue};
use crate::key::txn_helper::TxnOpGetResponseSet;
use crate::key::{
    DeserializedValueWithBytes, MetadataKey, MetadataValue, RegionDistribution,
    TABLE_ROUTE_KEY_PATTERN, TABLE_ROUTE_PREFIX,
};
use crate::kv_backend::KvBackendRef;
use crate::kv_backend::txn::Txn;
use crate::range_stream::{DEFAULT_PAGE_SIZE, PaginationStream};
use crate::rpc::router::{RegionRoute, region_distribution};
use crate::rpc::store::{BatchGetRequest, RangeRequest};

/// The key stores table routes
///
/// The layout: `__table_route/{table_id}`.
#[derive(Debug, PartialEq)]
pub struct TableRouteKey {
    pub table_id: TableId,
}

impl TableRouteKey {
    pub fn new(table_id: TableId) -> Self {
        Self { table_id }
    }

    /// Returns the range prefix of the table route key.
    pub fn range_prefix() -> Vec<u8> {
        format!("{}/", TABLE_ROUTE_PREFIX).into_bytes()
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TableRouteValue {
    Physical(PhysicalTableRouteValue),
    Logical(LogicalTableRouteValue),
}

/// A table route whose payload can be shared by multiple callers.
#[derive(Clone)]
pub enum TableRoute {
    Physical(Arc<PhysicalTableRouteValue>),
    Logical(Arc<LogicalTableRouteValue>),
}

impl From<TableRouteValue> for TableRoute {
    fn from(value: TableRouteValue) -> Self {
        match value {
            TableRouteValue::Physical(route) => Self::Physical(Arc::new(route)),
            TableRouteValue::Logical(route) => Self::Logical(Arc::new(route)),
        }
    }
}

impl From<Arc<TableRoute>> for TableRoute {
    fn from(route: Arc<TableRoute>) -> Self {
        Arc::unwrap_or_clone(route)
    }
}

impl TableRoute {
    /// Returns true if it's physical table.
    pub fn is_physical(&self) -> bool {
        matches!(self, TableRoute::Physical(_))
    }

    /// Returns [PhysicalTableRouteValue] reference if it's [TableRoute::Physical]; Otherwise it returns [None].
    pub fn as_physical_table_route_ref(&self) -> Option<&Arc<PhysicalTableRouteValue>> {
        match self {
            TableRoute::Physical(table_route) => Some(table_route),
            TableRoute::Logical(_) => None,
        }
    }
}

#[derive(Debug, PartialEq, Serialize, Clone, Default)]
pub struct PhysicalTableRouteValue {
    // The region routes of the table.
    pub region_routes: Vec<RegionRoute>,
    // Tracks the highest region number ever allocated for the table.
    // This value only increases: adding a region updates it if needed,
    // and dropping regions does not decrease it.
    pub max_region_number: RegionNumber,
    // The version of the table route.
    version: u64,
}

impl<'de> Deserialize<'de> for PhysicalTableRouteValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Helper {
            region_routes: Vec<RegionRoute>,
            #[serde(default)]
            max_region_number: Option<RegionNumber>,
            version: u64,
        }

        let mut helper = Helper::deserialize(deserializer)?;
        // If the max region number is not provided, we will calculate it from the region routes.
        if helper.max_region_number.is_none() {
            let max_region = helper
                .region_routes
                .iter()
                .map(|r| r.region.id.region_number())
                .max()
                .unwrap_or_default();
            helper.max_region_number = Some(max_region);
        }

        Ok(PhysicalTableRouteValue {
            region_routes: helper.region_routes,
            max_region_number: helper.max_region_number.unwrap_or_default(),
            version: helper.version,
        })
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Clone)]
pub struct LogicalTableRouteValue {
    physical_table_id: TableId,
}

impl TableRouteValue {
    fn physical_table_id(&self, table_id: TableId) -> TableId {
        match self {
            Self::Physical(_) => table_id,
            Self::Logical(route) => route.physical_table_id(),
        }
    }

    /// Returns a [TableRouteValue::Physical] if `table_id` equals `physical_table_id`.
    /// Otherwise returns a [TableRouteValue::Logical].
    pub(crate) fn new(
        table_id: TableId,
        physical_table_id: TableId,
        region_routes: Vec<RegionRoute>,
    ) -> Self {
        if table_id == physical_table_id {
            TableRouteValue::physical(region_routes)
        } else {
            TableRouteValue::logical(physical_table_id)
        }
    }

    pub fn physical(region_routes: Vec<RegionRoute>) -> Self {
        Self::Physical(PhysicalTableRouteValue::new(region_routes))
    }

    pub fn logical(physical_table_id: TableId) -> Self {
        Self::Logical(LogicalTableRouteValue::new(physical_table_id))
    }

    /// Returns a new version [TableRouteValue] with `region_routes`.
    pub fn update(&self, region_routes: Vec<RegionRoute>) -> Result<Self> {
        ensure!(
            self.is_physical(),
            UnexpectedLogicalRouteTableSnafu {
                err_msg: format!("{self:?} is a non-physical TableRouteValue."),
            }
        );
        let physical_table_route = self.as_physical_table_route_ref();
        let original_max_region_number = physical_table_route.max_region_number;
        let new_max_region_number = region_routes
            .iter()
            .map(|r| r.region.id.region_number())
            .max()
            .unwrap_or_default();
        let version = physical_table_route.version;
        Ok(Self::Physical(PhysicalTableRouteValue {
            region_routes,
            // If region routes are added, we will update the max region number.
            // If region routes are removed, we will keep the original max region number.
            max_region_number: original_max_region_number.max(new_max_region_number),
            version: version + 1,
        }))
    }

    /// Returns the version.
    ///
    /// For test purpose.
    #[cfg(any(test, feature = "testing"))]
    pub fn version(&self) -> Result<u64> {
        ensure!(
            self.is_physical(),
            UnexpectedLogicalRouteTableSnafu {
                err_msg: format!("{self:?} is a non-physical TableRouteValue."),
            }
        );
        Ok(self.as_physical_table_route_ref().version)
    }

    /// Returns the corresponding [RegionRoute], returns `None` if it's the specific region is not found.
    ///
    /// Note: It throws an error if it's a logical table
    pub fn region_route(&self, region_id: RegionId) -> Result<Option<RegionRoute>> {
        ensure!(
            self.is_physical(),
            UnexpectedLogicalRouteTableSnafu {
                err_msg: format!("{self:?} is a non-physical TableRouteValue."),
            }
        );
        Ok(self
            .as_physical_table_route_ref()
            .region_routes
            .iter()
            .find(|route| route.region.id == region_id)
            .cloned())
    }

    /// Returns true if it's [TableRouteValue::Physical].
    pub fn is_physical(&self) -> bool {
        matches!(self, TableRouteValue::Physical(_))
    }

    /// Gets the [RegionRoute]s of this [TableRouteValue::Physical].
    pub fn region_routes(&self) -> Result<&Vec<RegionRoute>> {
        ensure!(
            self.is_physical(),
            UnexpectedLogicalRouteTableSnafu {
                err_msg: format!("{self:?} is a non-physical TableRouteValue."),
            }
        );
        Ok(&self.as_physical_table_route_ref().region_routes)
    }

    /// Returns the max region number of this [TableRouteValue::Physical].
    ///
    /// # Panic
    /// If it is not the [`PhysicalTableRouteValue`].
    pub fn max_region_number(&self) -> Result<RegionNumber> {
        ensure!(
            self.is_physical(),
            UnexpectedLogicalRouteTableSnafu {
                err_msg: format!("{self:?} is a non-physical TableRouteValue."),
            }
        );
        Ok(self.as_physical_table_route_ref().max_region_number)
    }

    /// Returns the reference of [`PhysicalTableRouteValue`].
    ///
    /// # Panic
    /// If it is not the [`PhysicalTableRouteValue`].
    fn as_physical_table_route_ref(&self) -> &PhysicalTableRouteValue {
        match self {
            TableRouteValue::Physical(x) => x,
            _ => unreachable!("Mistakenly been treated as a Physical TableRoute: {self:?}"),
        }
    }

    /// Converts to [`PhysicalTableRouteValue`].
    ///
    /// # Panic
    /// If it is not the [`PhysicalTableRouteValue`].
    pub fn into_physical_table_route(self) -> PhysicalTableRouteValue {
        match self {
            TableRouteValue::Physical(x) => x,
            _ => unreachable!("Mistakenly been treated as a Physical TableRoute: {self:?}"),
        }
    }

    /// Converts to [`LogicalTableRouteValue`].
    ///
    /// # Panic
    /// If it is not the [`LogicalTableRouteValue`].
    pub fn into_logical_table_route(self) -> LogicalTableRouteValue {
        match self {
            TableRouteValue::Logical(x) => x,
            _ => unreachable!("Mistakenly been treated as a Logical TableRoute: {self:?}"),
        }
    }

    pub fn region_numbers(&self) -> Vec<RegionNumber> {
        match self {
            TableRouteValue::Physical(x) => x
                .region_routes
                .iter()
                .map(|region_route| region_route.region.id.region_number())
                .collect(),
            TableRouteValue::Logical(_) => {
                vec![]
            }
        }
    }
}

impl MetadataValue for TableRouteValue {
    fn try_from_raw_value(raw_value: &[u8]) -> Result<Self> {
        let r = serde_json::from_slice::<TableRouteValue>(raw_value);
        match r {
            // Compatible with old TableRouteValue.
            Err(e) if e.is_data() => Ok(Self::Physical(
                serde_json::from_slice::<PhysicalTableRouteValue>(raw_value)
                    .context(SerdeJsonSnafu)?,
            )),
            Ok(x) => Ok(x),
            Err(e) => Err(e).context(SerdeJsonSnafu),
        }
    }

    fn try_as_raw_value(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).context(SerdeJsonSnafu)
    }
}

impl PhysicalTableRouteValue {
    /// Returns the version of the table route.
    pub fn version(&self) -> u64 {
        self.version
    }
    pub fn new(region_routes: Vec<RegionRoute>) -> Self {
        let max_region_number = region_routes
            .iter()
            .map(|r| r.region.id.region_number())
            .max()
            .unwrap_or_default();
        Self {
            region_routes,
            max_region_number,
            version: 0,
        }
    }
}

impl LogicalTableRouteValue {
    pub fn new(physical_table_id: TableId) -> Self {
        Self { physical_table_id }
    }

    pub fn physical_table_id(&self) -> TableId {
        self.physical_table_id
    }
}

impl MetadataKey<'_, TableRouteKey> for TableRouteKey {
    fn to_bytes(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }

    fn from_bytes(bytes: &[u8]) -> Result<TableRouteKey> {
        let key = std::str::from_utf8(bytes).map_err(|e| {
            InvalidMetadataSnafu {
                err_msg: format!(
                    "TableRouteKey '{}' is not a valid UTF8 string: {e}",
                    String::from_utf8_lossy(bytes)
                ),
            }
            .build()
        })?;
        let captures = TABLE_ROUTE_KEY_PATTERN
            .captures(key)
            .context(InvalidMetadataSnafu {
                err_msg: format!("Invalid TableRouteKey '{key}'"),
            })?;
        // Safety: pass the regex check above
        let table_id = captures[1].parse::<TableId>().unwrap();
        Ok(TableRouteKey { table_id })
    }
}

impl Display for TableRouteKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", TABLE_ROUTE_PREFIX, self.table_id)
    }
}

pub type TableRouteManagerRef = Arc<TableRouteManager>;

pub struct TableRouteManager {
    storage: TableRouteStorage,
}

impl TableRouteManager {
    pub fn new(kv_backend: KvBackendRef) -> Self {
        Self {
            storage: TableRouteStorage::new(kv_backend),
        }
    }

    /// Returns the [TableId] recursively.
    ///
    /// Returns a [TableRouteNotFound](crate::error::Error::TableRouteNotFound) Error if:
    /// - the table(`logical_or_physical_table_id`) does not exist.
    pub async fn get_physical_table_id(
        &self,
        logical_or_physical_table_id: TableId,
    ) -> Result<TableId> {
        let table_route = self
            .storage
            .get_inner(logical_or_physical_table_id)
            .await?
            .context(TableRouteNotFoundSnafu {
                table_id: logical_or_physical_table_id,
            })?;

        Ok(table_route.physical_table_id(logical_or_physical_table_id))
    }

    /// Resolves physical IDs in input order without loading region peer addresses.
    /// Like [Self::get_physical_table_id], fails on the first missing route.
    pub async fn batch_get_physical_table_ids(
        &self,
        table_ids: &[TableId],
    ) -> Result<Vec<TableId>> {
        const BATCH_SIZE: usize = 128;
        let mut physical_ids = Vec::with_capacity(table_ids.len());
        for ids in table_ids.chunks(BATCH_SIZE) {
            let routes = self.storage.batch_get_inner(ids).await?;
            for (&table_id, route) in ids.iter().zip(routes) {
                let route = route.context(TableRouteNotFoundSnafu { table_id })?;
                physical_ids.push(route.physical_table_id(table_id));
            }
        }
        Ok(physical_ids)
    }

    /// Returns whether any logical table uses the physical table. Scans the routes of all tables.
    pub async fn has_logical_tables(&self, physical_table_id: TableId) -> Result<bool> {
        let request = RangeRequest::new().with_prefix(TableRouteKey::range_prefix());
        PaginationStream::new(
            self.storage.kv_backend.clone(),
            request,
            DEFAULT_PAGE_SIZE,
            |kv| TableRouteValue::try_from_raw_value(&kv.value),
        )
        .into_stream()
        .try_any(|route| async move {
            matches!(route, TableRouteValue::Logical(route)
                if route.physical_table_id == physical_table_id)
        })
        .await
    }

    /// Returns the [TableRouteValue::Physical] recursively.
    ///
    /// Returns a [TableRouteNotFound](error::Error::TableRouteNotFound) Error if:
    /// - the physical table(`logical_or_physical_table_id`) does not exist
    /// - the corresponding physical table of the logical table(`logical_or_physical_table_id`) does not exist.
    pub async fn get_physical_table_route(
        &self,
        logical_or_physical_table_id: TableId,
    ) -> Result<(TableId, PhysicalTableRouteValue)> {
        let table_route = self
            .storage
            .get(logical_or_physical_table_id)
            .await?
            .context(TableRouteNotFoundSnafu {
                table_id: logical_or_physical_table_id,
            })?;

        match table_route {
            TableRouteValue::Physical(x) => Ok((logical_or_physical_table_id, x)),
            TableRouteValue::Logical(x) => {
                let physical_table_id = x.physical_table_id();
                let physical_table_route = self.storage.get(physical_table_id).await?.context(
                    TableRouteNotFoundSnafu {
                        table_id: physical_table_id,
                    },
                )?;
                let physical_table_route = physical_table_route.into_physical_table_route();
                Ok((physical_table_id, physical_table_route))
            }
        }
    }

    /// Returns the [TableRouteValue::Physical] recursively.
    ///
    /// Returns a [TableRouteNotFound](crate::error::Error::TableRouteNotFound) Error if:
    /// - one of the logical tables corresponding to the physical table does not exist.
    ///
    /// **Notes**: it may return a subset of `logical_or_physical_table_ids`.
    pub async fn batch_get_physical_table_routes(
        &self,
        logical_or_physical_table_ids: &[TableId],
    ) -> Result<HashMap<TableId, PhysicalTableRouteValue>> {
        let routes =
            Self::resolve_physical_table_routes(logical_or_physical_table_ids, |ids| async move {
                self.storage.batch_get(&ids).await
            })
            .await?;
        Ok(routes
            .into_iter()
            .map(|(id, route)| (id, Arc::unwrap_or_clone(route)))
            .collect())
    }

    /// Resolves logical references using the caller's ordered route loader.
    /// Logical tables backed by the same physical table share its route.
    pub async fn resolve_physical_table_routes<R, Fut>(
        ids: &[TableId],
        load: impl Fn(Vec<TableId>) -> Fut,
    ) -> Result<HashMap<TableId, Arc<PhysicalTableRouteValue>>>
    where
        R: Into<TableRoute>,
        Fut: Future<Output = Result<Vec<Option<R>>>>,
    {
        let requested = Self::index_routes(ids, load(ids.to_vec()).await?);
        let missing_targets = requested
            .values()
            .filter_map(|route| match route {
                TableRoute::Logical(logical)
                    if !requested.contains_key(&logical.physical_table_id()) =>
                {
                    Some(logical.physical_table_id())
                }
                _ => None,
            })
            .collect::<HashSet<_>>();

        let targets = if missing_targets.is_empty() {
            HashMap::new()
        } else {
            let ids = missing_targets.into_iter().collect::<Vec<_>>();
            let routes = load(ids.clone()).await?;
            Self::index_routes(&ids, routes)
        };

        let mut resolved = HashMap::with_capacity(requested.len());
        for (&id, route) in &requested {
            let physical = match route {
                TableRoute::Physical(physical) => physical,
                TableRoute::Logical(logical) => {
                    let table_id = logical.physical_table_id();
                    let target = requested
                        .get(&table_id)
                        .or_else(|| targets.get(&table_id))
                        .context(TableRouteNotFoundSnafu { table_id })?;
                    target.as_physical_table_route_ref().with_context(|| {
                        MetadataCorruptionSnafu {
                            err_msg: format!(
                                "logical table {id} points to a logical route {table_id}."
                            ),
                        }
                    })?
                }
            };
            resolved.insert(id, physical.clone());
        }
        Ok(resolved)
    }

    fn index_routes<R: Into<TableRoute>>(
        ids: &[TableId],
        routes: Vec<Option<R>>,
    ) -> HashMap<TableId, TableRoute> {
        ids.iter()
            .copied()
            .zip(routes)
            .filter_map(|(id, route)| route.map(|route| (id, route.into())))
            .collect()
    }

    /// Returns [`RegionDistribution`] of the table(`table_id`).
    pub async fn get_region_distribution(
        &self,
        table_id: TableId,
    ) -> Result<Option<RegionDistribution>> {
        self.storage
            .get(table_id)
            .await?
            .map(|table_route| Ok(region_distribution(table_route.region_routes()?)))
            .transpose()
    }

    /// Reserves a positive number of consecutive region numbers without publishing their routes.
    /// On success, advances the high-water mark and route version and returns the first reserved number.
    /// If the table route changed, returns `None`. Reload the route before retrying.
    pub async fn try_reserve_region_numbers(
        &self,
        table_id: TableId,
        current: &DeserializedValueWithBytes<TableRouteValue>,
        count: usize,
    ) -> Result<Option<RegionNumber>> {
        // The read path remaps peer addresses. Preserve the stored routes verbatim.
        let TableRouteValue::Physical(mut route) =
            TableRouteValue::try_from_raw_value(&current.bytes)?
        else {
            return UnexpectedLogicalRouteTableSnafu {
                err_msg: format!("Cannot reserve region numbers for logical table {table_id}"),
            }
            .fail();
        };
        let previous = route.max_region_number;
        let last = RegionNumber::try_from(count)
            .ok()
            .and_then(|count| previous.checked_add(count))
            .filter(|last| previous < *last && *last <= MAX_REGION_SEQ)
            .with_context(|| InvalidMetadataSnafu {
                err_msg: format!(
                    "Cannot reserve {count} region numbers after {previous} for table {table_id}"
                ),
            })?;
        route.max_region_number = last;
        route.version += 1;
        let (txn, _) =
            self.storage
                .build_update_txn(table_id, current, &TableRouteValue::Physical(route))?;
        let response = self.storage.kv_backend.txn(txn).await?;
        Ok(response.succeeded.then_some(previous + 1))
    }

    /// Returns low-level APIs.
    pub fn table_route_storage(&self) -> &TableRouteStorage {
        &self.storage
    }
}

/// Low-level operations of [TableRouteValue].
pub struct TableRouteStorage {
    kv_backend: KvBackendRef,
}

pub type TableRouteValueDecodeResult = Result<Option<DeserializedValueWithBytes<TableRouteValue>>>;

impl TableRouteStorage {
    pub fn new(kv_backend: KvBackendRef) -> Self {
        Self { kv_backend }
    }

    /// Builds a create table route transaction,
    /// it expected the `__table_route/{table_id}` wasn't occupied.
    pub fn build_create_txn(
        &self,
        table_id: TableId,
        table_route_value: &TableRouteValue,
    ) -> Result<(
        Txn,
        impl FnOnce(&mut TxnOpGetResponseSet) -> TableRouteValueDecodeResult + use<>,
    )> {
        let key = TableRouteKey::new(table_id);
        let raw_key = key.to_bytes();

        let txn = Txn::put_if_not_exists(raw_key.clone(), table_route_value.try_as_raw_value()?);

        Ok((
            txn,
            TxnOpGetResponseSet::decode_with(TxnOpGetResponseSet::filter(raw_key)),
        ))
    }

    // TODO(LFC): restore its original visibility after some test utility codes are refined
    /// Builds a update table route transaction,
    /// it expected the remote value equals the `current_table_route_value`.
    /// It retrieves the latest value if the comparing failed.
    pub fn build_update_txn(
        &self,
        table_id: TableId,
        current_table_route_value: &DeserializedValueWithBytes<TableRouteValue>,
        new_table_route_value: &TableRouteValue,
    ) -> Result<(
        Txn,
        impl FnOnce(&mut TxnOpGetResponseSet) -> TableRouteValueDecodeResult + use<>,
    )> {
        let key = TableRouteKey::new(table_id);
        let raw_key = key.to_bytes();
        let raw_value = current_table_route_value.get_raw_bytes();
        let new_raw_value: Vec<u8> = new_table_route_value.try_as_raw_value()?;

        let txn = Txn::compare_and_put(raw_key.clone(), raw_value, new_raw_value);

        Ok((
            txn,
            TxnOpGetResponseSet::decode_with(TxnOpGetResponseSet::filter(raw_key)),
        ))
    }

    /// Returns the [`TableRouteValue`].
    pub async fn get(&self, table_id: TableId) -> Result<Option<TableRouteValue>> {
        let mut table_route = self.get_inner(table_id).await?;
        if let Some(table_route) = &mut table_route {
            self.remap_table_route(table_route).await?;
        };

        Ok(table_route)
    }

    async fn get_inner(&self, table_id: TableId) -> Result<Option<TableRouteValue>> {
        let key = TableRouteKey::new(table_id);
        self.kv_backend
            .get(&key.to_bytes())
            .await?
            .map(|kv| TableRouteValue::try_from_raw_value(&kv.value))
            .transpose()
    }

    /// Returns the [`TableRouteValue`] wrapped with [`DeserializedValueWithBytes`].
    pub async fn get_with_raw_bytes(
        &self,
        table_id: TableId,
    ) -> Result<Option<DeserializedValueWithBytes<TableRouteValue>>> {
        let mut table_route = self.get_with_raw_bytes_inner(table_id).await?;
        if let Some(table_route) = &mut table_route {
            self.remap_table_route(table_route).await?;
        };

        Ok(table_route)
    }

    async fn get_with_raw_bytes_inner(
        &self,
        table_id: TableId,
    ) -> Result<Option<DeserializedValueWithBytes<TableRouteValue>>> {
        let key = TableRouteKey::new(table_id);
        self.kv_backend
            .get(&key.to_bytes())
            .await?
            .map(|kv| DeserializedValueWithBytes::from_inner_slice(&kv.value))
            .transpose()
    }

    /// Returns batch of [`TableRouteValue`] that respects the order of `table_ids`.
    pub async fn batch_get(&self, table_ids: &[TableId]) -> Result<Vec<Option<TableRouteValue>>> {
        let raw_table_routes = self.batch_get_with_raw_bytes(table_ids).await?;

        Ok(raw_table_routes
            .into_iter()
            .map(|v| v.map(|x| x.inner))
            .collect())
    }

    /// Decodes routes independently and resolves shared peers in one more read.
    /// Address errors affect only routes that need the failed lookup.
    pub(crate) async fn batch_get_results(
        &self,
        ids: &[TableId],
    ) -> Result<impl Iterator<Item = Result<Option<TableRouteValue>>> + use<>> {
        let keys = ids
            .iter()
            .map(|id| TableRouteKey::new(*id).to_bytes())
            .collect();
        let routes = crate::key::batch_get_results::<TableRouteValue>(&self.kv_backend, keys)
            .await?
            .collect::<Vec<_>>();
        let keys = routes
            .iter()
            .flatten()
            .flatten()
            .flat_map(extract_address_keys)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let addresses = self
            .get_node_addresses(keys, AddressErrors::PerRoute)
            .await
            .map_err(Arc::new);
        Ok(routes.into_iter().map(move |result| {
            let mut route = result?;
            if let Some(value) = &mut route {
                match &addresses {
                    Ok(addresses) => set_addresses(addresses, value)?,
                    Err(source) if !extract_address_keys(value).is_empty() => {
                        return Err(Error::BatchRequest {
                            source: source.clone(),
                        });
                    }
                    Err(_) => {}
                }
            }
            Ok(route)
        }))
    }

    /// Returns batch of [`TableRouteValue`] wrapped with [`DeserializedValueWithBytes`].
    ///
    /// The return value is a vector of [`Option<DeserializedValueWithBytes<TableRouteValue>>`].
    /// Note: This method remaps the addresses of the table routes, but does not update their raw byte representations.
    pub async fn batch_get_with_raw_bytes(
        &self,
        table_ids: &[TableId],
    ) -> Result<Vec<Option<DeserializedValueWithBytes<TableRouteValue>>>> {
        let mut raw_table_routes = self.batch_get_inner(table_ids).await?;
        self.remap_routes_addresses(&mut raw_table_routes).await?;

        Ok(raw_table_routes)
    }

    async fn batch_get_inner(
        &self,
        table_ids: &[TableId],
    ) -> Result<Vec<Option<DeserializedValueWithBytes<TableRouteValue>>>> {
        let keys = table_ids
            .iter()
            .map(|id| TableRouteKey::new(*id).to_bytes())
            .collect::<Vec<_>>();
        let resp = self
            .kv_backend
            .batch_get(BatchGetRequest { keys: keys.clone() })
            .await?;

        let kvs = resp
            .kvs
            .into_iter()
            .map(|kv| (kv.key, kv.value))
            .collect::<HashMap<_, _>>();
        keys.into_iter()
            .map(|key| {
                if let Some(value) = kvs.get(&key) {
                    Ok(Some(DeserializedValueWithBytes::from_inner_slice(value)?))
                } else {
                    Ok(None)
                }
            })
            .collect()
    }

    async fn remap_routes_addresses(
        &self,
        table_routes: &mut [Option<DeserializedValueWithBytes<TableRouteValue>>],
    ) -> Result<()> {
        let keys = table_routes
            .iter()
            .flat_map(|table_route| {
                table_route
                    .as_ref()
                    .map(|x| extract_address_keys(&x.inner))
                    .unwrap_or_default()
            })
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let node_addrs = self
            .get_node_addresses(keys, AddressErrors::FailFast)
            .await?;
        for table_route in table_routes.iter_mut().flatten() {
            set_addresses(&node_addrs, table_route)?;
        }

        Ok(())
    }

    pub(crate) async fn remap_table_route(&self, table_route: &mut TableRouteValue) -> Result<()> {
        let keys = extract_address_keys(table_route).into_iter().collect();
        let node_addrs = self
            .get_node_addresses(keys, AddressErrors::FailFast)
            .await?;
        set_addresses(&node_addrs, table_route)?;

        Ok(())
    }

    pub(crate) async fn remap_region_routes(
        &self,
        region_routes: &mut [RegionRoute],
    ) -> Result<()> {
        let keys = extract_address_keys_from_region_routes(region_routes)
            .into_iter()
            .collect();
        let node_addrs = self
            .get_node_addresses(keys, AddressErrors::FailFast)
            .await?;
        set_addresses_for_region_routes(&node_addrs, region_routes)
    }

    async fn get_node_addresses(
        &self,
        keys: Vec<Vec<u8>>,
        errors: AddressErrors,
    ) -> Result<NodeAddresses> {
        if keys.is_empty() {
            return Ok(HashMap::default());
        }

        self.kv_backend
            .batch_get(BatchGetRequest { keys })
            .await?
            .kvs
            .into_iter()
            .map(|kv| {
                let node_id = NodeAddressKey::from_bytes(&kv.key)?.node_id;
                let node_addr = NodeAddressValue::try_from_raw_value(&kv.value);
                let node_addr = match errors {
                    AddressErrors::FailFast => Ok(node_addr?),
                    AddressErrors::PerRoute => node_addr.map_err(Arc::new),
                };
                Ok((node_id, node_addr))
            })
            .collect()
    }
}

type NodeAddresses = HashMap<u64, std::result::Result<NodeAddressValue, Arc<Error>>>;

enum AddressErrors {
    /// In-place remapping decodes all peers before changing caller-owned routes.
    FailFast,
    /// Independent cache callers share only the errors for their own peers.
    PerRoute,
}

fn set_addresses_for_region_routes(
    node_addrs: &NodeAddresses,
    region_routes: &mut [RegionRoute],
) -> Result<()> {
    for region_route in region_routes {
        for peer in region_route
            .leader_peer
            .iter_mut()
            .chain(&mut region_route.follower_peers)
        {
            if let Some(address) = node_addrs.get(&peer.id) {
                let address = address
                    .as_ref()
                    .map_err(Arc::clone)
                    .context(BatchRequestSnafu)?;
                peer.addr.clone_from(&address.peer.addr);
            }
        }
    }

    Ok(())
}

fn set_addresses(node_addrs: &NodeAddresses, table_route: &mut TableRouteValue) -> Result<()> {
    let TableRouteValue::Physical(physical_table_route) = table_route else {
        return Ok(());
    };
    set_addresses_for_region_routes(node_addrs, &mut physical_table_route.region_routes)
}

fn extract_address_keys_from_region_routes(region_routes: &[RegionRoute]) -> HashSet<Vec<u8>> {
    region_routes
        .iter()
        .flat_map(|region_route| {
            region_route
                .follower_peers
                .iter()
                .map(|peer| NodeAddressKey::with_datanode(peer.id).to_bytes())
                .chain(
                    region_route
                        .leader_peer
                        .as_ref()
                        .map(|leader| NodeAddressKey::with_datanode(leader.id).to_bytes()),
                )
        })
        .collect()
}

fn extract_address_keys(table_route: &TableRouteValue) -> HashSet<Vec<u8>> {
    let TableRouteValue::Physical(physical_table_route) = table_route else {
        return HashSet::default();
    };

    extract_address_keys_from_region_routes(&physical_table_route.region_routes)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::kv_backend::memory::MemoryKvBackend;
    use crate::kv_backend::{KvBackend, TxnService};
    use crate::peer::Peer;
    use crate::rpc::router::{Region, RegionOwnership};
    use crate::rpc::store::PutRequest;

    #[test]
    fn test_update_table_route_max_region_number() {
        let table_route = PhysicalTableRouteValue::new(vec![
            RegionRoute {
                region: Region {
                    id: RegionId::new(0, 1),
                    ..Default::default()
                },
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(0, 2),
                    ..Default::default()
                },
                ..Default::default()
            },
        ]);
        assert_eq!(table_route.max_region_number, 2);

        // Shouldn't change the max region number.
        let new_table_route = TableRouteValue::Physical(table_route)
            .update(vec![RegionRoute {
                region: Region {
                    id: RegionId::new(0, 1),
                    ..Default::default()
                },
                ..Default::default()
            }])
            .unwrap();
        assert_eq!(
            new_table_route
                .as_physical_table_route_ref()
                .max_region_number,
            2
        );

        // Should increase the max region number.
        let new_table_route = new_table_route
            .update(vec![RegionRoute {
                region: Region {
                    id: RegionId::new(0, 3),
                    ..Default::default()
                },
                ..Default::default()
            }])
            .unwrap()
            .into_physical_table_route();
        assert_eq!(new_table_route.max_region_number, 3);
    }

    #[tokio::test]
    async fn test_reserve_region_numbers() {
        let table_id = 1024;
        let kv = Arc::new(MemoryKvBackend::default());
        let manager = TableRouteManager::new(kv.clone());
        let storage = manager.table_route_storage();
        let routes = vec![RegionRoute {
            region: Region {
                id: RegionId::new(table_id, MAX_REGION_SEQ - 3),
                ..Default::default()
            },
            ..Default::default()
        }];
        let initial = TableRouteValue::physical(routes.clone());
        let (txn, _) = storage.build_create_txn(table_id, &initial).unwrap();
        assert!(kv.txn(txn).await.unwrap().succeeded);
        let current = storage.get_with_raw_bytes(table_id).await.unwrap().unwrap();
        assert!(
            manager
                .try_reserve_region_numbers(table_id, &current, 0)
                .await
                .is_err()
        );
        assert_eq!(
            manager
                .try_reserve_region_numbers(table_id, &current, 2)
                .await
                .unwrap(),
            Some(MAX_REGION_SEQ - 2)
        );
        // Another reservation based on the same snapshot must not claim this range.
        assert_eq!(
            manager
                .try_reserve_region_numbers(table_id, &current, 2)
                .await
                .unwrap(),
            None
        );
        let current = storage.get_with_raw_bytes(table_id).await.unwrap().unwrap();
        assert_eq!(current.region_routes().unwrap(), &routes);
        assert_eq!(current.max_region_number().unwrap(), MAX_REGION_SEQ - 1);
        assert_eq!(current.version().unwrap(), 1);
        assert!(
            manager
                .try_reserve_region_numbers(table_id, &current, 2)
                .await
                .is_err()
        );
        assert_eq!(
            manager
                .try_reserve_region_numbers(table_id, &current, 1)
                .await
                .unwrap(),
            Some(MAX_REGION_SEQ)
        );
        let current = storage.get_with_raw_bytes(table_id).await.unwrap().unwrap();
        assert!(
            manager
                .try_reserve_region_numbers(table_id, &current, 1)
                .await
                .is_err()
        );
    }

    #[test]
    fn test_table_route_compatibility() {
        let old_raw_v = r#"{"region_routes":[{"region":{"id":1,"name":"r1","partition":null,"attrs":{}},"leader_peer":{"id":2,"addr":"a2"},"follower_peers":[]},{"region":{"id":1,"name":"r1","partition":null,"attrs":{}},"leader_peer":{"id":2,"addr":"a2"},"follower_peers":[]}],"version":0}"#;
        let v = TableRouteValue::try_from_raw_value(old_raw_v.as_bytes()).unwrap();

        let expected_table_route = TableRouteValue::Physical(PhysicalTableRouteValue {
            region_routes: vec![
                RegionRoute {
                    region: Region {
                        id: RegionId::new(0, 1),
                        name: "r1".to_string(),
                        attrs: Default::default(),
                        partition_expr: Default::default(),
                    },
                    leader_peer: Some(Peer {
                        id: 2,
                        addr: "a2".to_string(),
                    }),
                    follower_peers: vec![],
                    leader_state: None,
                    leader_down_since: None,
                    write_route_policy: None,
                    ..Default::default()
                },
                RegionRoute {
                    region: Region {
                        id: RegionId::new(0, 1),
                        name: "r1".to_string(),
                        attrs: Default::default(),
                        partition_expr: Default::default(),
                    },
                    leader_peer: Some(Peer {
                        id: 2,
                        addr: "a2".to_string(),
                    }),
                    follower_peers: vec![],
                    leader_state: None,
                    leader_down_since: None,
                    write_route_policy: None,
                    ..Default::default()
                },
            ],
            max_region_number: 1,
            version: 0,
        });

        assert_eq!(v, expected_table_route);
    }

    #[test]
    fn test_key_serialization() {
        let key = TableRouteKey::new(42);
        let raw_key = key.to_bytes();
        assert_eq!(raw_key, b"__table_route/42");
    }

    #[test]
    fn test_key_deserialization() {
        let expected = TableRouteKey::new(42);
        let key = TableRouteKey::from_bytes(b"__table_route/42").unwrap();
        assert_eq!(key, expected);
    }

    #[tokio::test]
    async fn test_table_route_storage_get_with_raw_bytes_empty() {
        let kv = Arc::new(MemoryKvBackend::default());
        let table_route_storage = TableRouteStorage::new(kv);
        let table_route = table_route_storage.get_with_raw_bytes(1024).await.unwrap();
        assert!(table_route.is_none());
    }

    #[tokio::test]
    async fn test_table_route_storage_get_with_raw_bytes() {
        let kv = Arc::new(MemoryKvBackend::default());
        let table_route_storage = TableRouteStorage::new(kv.clone());
        let table_route = table_route_storage.get_with_raw_bytes(1024).await.unwrap();
        assert!(table_route.is_none());
        let table_route_manager = TableRouteManager::new(kv.clone());
        let table_route_value = TableRouteValue::Logical(LogicalTableRouteValue {
            physical_table_id: 1023,
        });
        let (txn, _) = table_route_manager
            .table_route_storage()
            .build_create_txn(1024, &table_route_value)
            .unwrap();
        let r = kv.txn(txn).await.unwrap();
        assert!(r.succeeded);
        let table_route = table_route_storage.get_with_raw_bytes(1024).await.unwrap();
        assert!(table_route.is_some());
        let got = table_route.unwrap().inner;
        assert_eq!(got, table_route_value);
    }

    #[tokio::test]
    async fn test_table_route_batch_get() {
        let kv = Arc::new(MemoryKvBackend::default());
        let table_route_storage = TableRouteStorage::new(kv.clone());
        let routes = table_route_storage
            .batch_get(&[1023, 1024, 1025])
            .await
            .unwrap();

        assert!(routes.iter().all(Option::is_none));
        let table_route_manager = TableRouteManager::new(kv.clone());
        let routes = [
            (
                1024,
                TableRouteValue::Logical(LogicalTableRouteValue {
                    physical_table_id: 1023,
                }),
            ),
            (
                1025,
                TableRouteValue::Logical(LogicalTableRouteValue {
                    physical_table_id: 1023,
                }),
            ),
        ];
        for (table_id, route) in &routes {
            let (txn, _) = table_route_manager
                .table_route_storage()
                .build_create_txn(*table_id, route)
                .unwrap();
            let r = kv.txn(txn).await.unwrap();
            assert!(r.succeeded);
        }

        let (txn, _) = table_route_storage
            .build_create_txn(1026, &TableRouteValue::physical(vec![]))
            .unwrap();
        assert!(kv.txn(txn).await.unwrap().succeeded);
        assert_eq!(
            table_route_manager
                .batch_get_physical_table_ids(&[1025, 1026, 1024, 1025])
                .await
                .unwrap(),
            [1023, 1026, 1023, 1023]
        );
        assert!(matches!(
            table_route_manager
                .batch_get_physical_table_ids(&[1025, 9999, 8888])
                .await,
            Err(crate::error::Error::TableRouteNotFound { table_id: 9999, .. })
        ));

        let results = table_route_storage
            .batch_get(&[9999, 1025, 8888, 1024])
            .await
            .unwrap();
        assert!(results[0].is_none());
        assert_eq!(results[1].as_ref().unwrap(), &routes[1].1);
        assert!(results[2].is_none());
        assert_eq!(results[3].as_ref().unwrap(), &routes[0].1);
    }

    #[tokio::test]
    async fn test_batch_resolve_logical_routes() {
        let routes = HashMap::from([
            (1, TableRouteValue::logical(3)),
            (2, TableRouteValue::logical(3)),
            (3, TableRouteValue::physical(vec![])),
            (4, TableRouteValue::logical(5)),
        ]);
        let load = |ids: Vec<TableId>| {
            std::future::ready(Ok(ids.iter().map(|id| routes.get(id).cloned()).collect()))
        };
        let resolved = TableRouteManager::resolve_physical_table_routes(&[1, 2, 3, 9], load)
            .await
            .unwrap();
        assert_eq!(
            resolved.keys().copied().collect::<HashSet<_>>(),
            HashSet::from([1, 2, 3])
        );
        assert!(Arc::ptr_eq(&resolved[&1], &resolved[&3]));
        assert!(Arc::ptr_eq(&resolved[&2], &resolved[&3]));
        let logical_only = TableRouteManager::resolve_physical_table_routes(&[1, 2], load)
            .await
            .unwrap();
        assert_eq!(logical_only.len(), 2);
        assert!(Arc::ptr_eq(&logical_only[&1], &logical_only[&2]));
        let missing = TableRouteManager::resolve_physical_table_routes(&[4], load)
            .await
            .unwrap_err();
        assert!(matches!(
            missing,
            crate::error::Error::TableRouteNotFound { table_id: 5, .. }
        ));
    }

    #[tokio::test]
    async fn test_table_route_cache_batches_backend_reads() {
        use crate::cache::new_table_route_cache;
        use crate::cache::test_util::assert_batch_cache_reads;

        assert_batch_cache_reads(new_table_route_cache, |id| {
            let value = TableRouteValue::logical(id + 100);
            (
                TableRouteKey::new(id).to_bytes(),
                value.try_as_raw_value().unwrap(),
            )
        })
        .await;
    }

    #[tokio::test]
    async fn test_batch_get_results_isolates_route_and_peer_errors() {
        let kv = Arc::new(MemoryKvBackend::default());
        let storage = TableRouteStorage::new(kv.clone());
        let route = |id| {
            TableRouteValue::physical(vec![RegionRoute {
                leader_peer: Some(Peer::empty(id)),
                ..Default::default()
            }])
        };
        let peer = Peer {
            id: 1,
            addr: "new-leader".into(),
        };
        for (key, value) in [
            (
                TableRouteKey::new(10).to_bytes(),
                route(1).try_as_raw_value().unwrap(),
            ),
            (
                TableRouteKey::new(11).to_bytes(),
                route(2).try_as_raw_value().unwrap(),
            ),
            (TableRouteKey::new(12).to_bytes(), vec![0xff]),
            (
                NodeAddressKey::with_datanode(1).to_bytes(),
                NodeAddressValue { peer: peer.clone() }
                    .try_as_raw_value()
                    .unwrap(),
            ),
            (NodeAddressKey::with_datanode(2).to_bytes(), vec![0xff]),
        ] {
            kv.put(PutRequest {
                key,
                value,
                ..Default::default()
            })
            .await
            .unwrap();
        }
        let mut results = storage.batch_get_results(&[12, 11, 13, 10]).await.unwrap();
        assert!(results.next().unwrap().is_err());
        assert!(results.next().unwrap().is_err());
        assert!(results.next().unwrap().unwrap().is_none());
        let healthy = results.next().unwrap().unwrap().unwrap();
        let TableRouteValue::Physical(physical) = healthy else {
            panic!("expected physical route")
        };
        assert_eq!(physical.region_routes[0].leader_peer, Some(peer));

        // DDL procedures retain the input across retries, even when remapping fails.
        let mut routes = [RegionRoute {
            leader_peer: Some(Peer::empty(1)),
            follower_peers: vec![Peer::empty(2)],
            ..Default::default()
        }];
        let original = routes.clone();
        let error = storage.remap_region_routes(&mut routes).await.unwrap_err();
        assert_eq!(routes, original);
        assert!(matches!(error, Error::SerdeJson { .. }));
    }

    #[tokio::test]
    async fn test_batch_get_results_isolates_address_read_failure() {
        use common_error::ext::ErrorExt;

        use crate::error::NoLeaderSnafu;
        use crate::kv_backend::test_util::MockKvBackendBuilder;
        use crate::rpc::KeyValue;
        use crate::rpc::store::BatchGetResponse;

        let key = |id| TableRouteKey::new(id).to_bytes();
        let backend = MockKvBackendBuilder::default()
            .batch_get_fn(Arc::new(move |request| {
                if request.keys == [NodeAddressKey::with_datanode(1).to_bytes()] {
                    return NoLeaderSnafu { table_id: 10_u32 }.fail();
                }
                assert_eq!(request.keys, [key(10), key(11), key(12), key(13), key(14)]);
                let physical = TableRouteValue::physical(vec![RegionRoute {
                    leader_peer: Some(Peer::empty(1)),
                    ..Default::default()
                }]);
                let kvs = [
                    (10, physical.try_as_raw_value()?),
                    (11, TableRouteValue::logical(10).try_as_raw_value()?),
                    (12, vec![0xff]),
                    (13, TableRouteValue::physical(vec![]).try_as_raw_value()?),
                ]
                .into_iter()
                .map(|(id, value)| KeyValue {
                    key: key(id),
                    value,
                })
                .collect();
                Ok(BatchGetResponse { kvs })
            }))
            .build()
            .unwrap();
        let storage = TableRouteStorage::new(Arc::new(backend));
        let mut results = storage
            .batch_get_results(&[10, 11, 12, 13, 14])
            .await
            .unwrap();
        let error = results.next().unwrap().unwrap_err();
        let expected = NoLeaderSnafu { table_id: 10_u32 }.build();
        assert!(matches!(error, Error::BatchRequest { .. }));
        assert_eq!(error.status_code(), expected.status_code());
        assert_eq!(error.retry_hint(), expected.retry_hint());
        assert_eq!(
            results.next().unwrap().unwrap(),
            Some(TableRouteValue::logical(10))
        );
        assert!(matches!(
            results.next().unwrap(),
            Err(Error::SerdeJson { .. })
        ));
        assert_eq!(
            results.next().unwrap().unwrap(),
            Some(TableRouteValue::physical(vec![]))
        );
        assert_eq!(results.next().unwrap().unwrap(), None);
    }

    #[tokio::test]
    async fn test_table_route_batch_get_remaps_addresses() {
        let kv = Arc::new(MemoryKvBackend::default());
        let table_route_storage = TableRouteStorage::new(kv.clone());
        let table_route_manager = TableRouteManager::new(kv.clone());
        let ownership = RegionOwnership {
            owner_term: 6,
            leader_start_term: 5,
        };
        let table_route_value = TableRouteValue::Physical(PhysicalTableRouteValue {
            region_routes: vec![RegionRoute {
                leader_peer: Some(Peer {
                    id: 1,
                    addr: "old-leader".to_string(),
                }),
                follower_peers: vec![Peer {
                    id: 2,
                    addr: "old-follower".to_string(),
                }],
                ownership: Some(ownership),
                ..Default::default()
            }],
            max_region_number: 0,
            version: 0,
        });
        let (txn, _) = table_route_manager
            .table_route_storage()
            .build_create_txn(1024, &table_route_value)
            .unwrap();
        let r = kv.txn(txn).await.unwrap();
        assert!(r.succeeded);

        // Information schema can warm the route cache before a peer changes its address.
        let cache = crate::cache::new_table_route_cache(
            "routes".into(),
            moka::future::Cache::new(8),
            kv.clone(),
        );
        let cached = cache.get_many(&[1024]).await.unwrap();
        let physical = cached[0]
            .as_ref()
            .unwrap()
            .as_physical_table_route_ref()
            .unwrap();
        assert_eq!(
            physical.region_routes[0].leader_peer.as_ref().unwrap().addr,
            "old-leader"
        );

        for (node_id, addr) in [(1, "new-leader"), (2, "new-follower")] {
            kv.put(PutRequest {
                key: NodeAddressKey::with_datanode(node_id).to_bytes(),
                value: NodeAddressValue {
                    peer: Peer {
                        id: node_id,
                        addr: addr.to_string(),
                    },
                }
                .try_as_raw_value()
                .unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        }

        let results = table_route_storage.batch_get(&[1024]).await.unwrap();
        let TableRouteValue::Physical(physical_table_route) = results[0].as_ref().unwrap() else {
            panic!("Expected PhysicalTableRouteValue");
        };

        let region_route = &physical_table_route.region_routes[0];
        assert_eq!(
            region_route.leader_peer.as_ref().unwrap().addr,
            "new-leader"
        );
        assert_eq!(region_route.follower_peers[0].addr, "new-follower");
        assert_eq!(region_route.ownership, Some(ownership));
    }

    #[tokio::test]
    async fn remap_route_address_updates_addresses() {
        let kv = Arc::new(MemoryKvBackend::default());
        let table_route_storage = TableRouteStorage::new(kv.clone());
        let mut table_route = TableRouteValue::Physical(PhysicalTableRouteValue {
            region_routes: vec![RegionRoute {
                leader_peer: Some(Peer {
                    id: 1,
                    ..Default::default()
                }),
                follower_peers: vec![Peer {
                    id: 2,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            max_region_number: 0,
            version: 0,
        });

        kv.put(PutRequest {
            key: NodeAddressKey::with_datanode(1).to_bytes(),
            value: NodeAddressValue {
                peer: Peer {
                    addr: "addr1".to_string(),
                    ..Default::default()
                },
            }
            .try_as_raw_value()
            .unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();

        table_route_storage
            .remap_table_route(&mut table_route)
            .await
            .unwrap();

        if let TableRouteValue::Physical(physical_table_route) = table_route {
            assert_eq!(
                physical_table_route.region_routes[0]
                    .leader_peer
                    .as_ref()
                    .unwrap()
                    .addr,
                "addr1"
            );
            assert_eq!(
                physical_table_route.region_routes[0].follower_peers[0].addr,
                ""
            );
        } else {
            panic!("Expected PhysicalTableRouteValue");
        }
    }
}
