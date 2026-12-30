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
use std::fmt::{Display, Formatter};
use std::time::Duration;

use base64::Engine;
use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use snafu::ResultExt as _;
use store_api::region_engine::{SplitPhase, SyncRegionFromRequest};
use store_api::region_request::{RegionFlushReason, RegionRequirements};
use store_api::storage::{FileId, FileRef, FileRefsManifest, GcReport, RegionId, RegionNumber};
use strum::Display;
use table::metadata::TableId;
use table::table_name::TableName;

use crate::error::{DecodePackedFileRefsSnafu, InvalidPackedFileRefsSnafu};
use crate::flow_name::FlowName;
use crate::key::schema_name::SchemaName;
use crate::key::{FlowId, FlowPartitionId};
use crate::peer::Peer;
use crate::wal_provider::{RegionWalOptions, region_wal_options_serde};
use crate::{DatanodeId, FlownodeId};

/// A structured error returned by instruction replies.
#[derive(Debug, Serialize, PartialEq, Eq, Clone)]
pub struct InstructionError {
    /// Numeric status code aligned with [`StatusCode`].
    #[serde(
        serialize_with = "StatusCode::serialize_as_u32",
        deserialize_with = "StatusCode::deserialize_from_u32"
    )]
    pub code: StatusCode,
    /// User-facing error message aligned with [`ErrorExt::output_msg`].
    pub message: String,
    /// Retry hint serialized as a string.
    #[serde(
        serialize_with = "InstructionError::serialize_retry_hint",
        deserialize_with = "RetryHint::deserialize_from_str"
    )]
    pub retry_hint: RetryHint,
}

impl<'de> Deserialize<'de> for InstructionError {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Compat {
            Structured {
                #[serde(deserialize_with = "StatusCode::deserialize_from_u32")]
                code: StatusCode,
                message: String,
                #[serde(deserialize_with = "RetryHint::deserialize_from_str")]
                retry_hint: RetryHint,
            },
            Legacy(String),
        }

        match Compat::deserialize(deserializer)? {
            Compat::Structured {
                code,
                message,
                retry_hint,
            } => Ok(Self {
                code,
                message,
                retry_hint,
            }),
            Compat::Legacy(message) => Ok(Self::legacy_internal_retryable(message)),
        }
    }
}

impl InstructionError {
    pub fn new(code: StatusCode, message: impl Into<String>, retry_hint: RetryHint) -> Self {
        Self {
            code,
            message: message.into(),
            retry_hint,
        }
    }

    pub fn legacy_internal_retryable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::Internal, message, RetryHint::Retryable)
    }

    pub fn from_error<E: ErrorExt>(error: &E) -> Self {
        Self {
            code: error.status_code(),
            message: error.output_msg(),
            retry_hint: error.retry_hint(),
        }
    }

    /// Keeps instruction replies readable by peers that only know the legacy hints.
    fn serialize_retry_hint<S>(hint: &RetryHint, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let hint = match hint {
            RetryHint::RetryAfterRouteRefresh => RetryHint::Retryable,
            hint => *hint,
        };
        RetryHint::serialize_as_str(&hint, serializer)
    }
}

impl Display for InstructionError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "InstructionError(code={}, retry_hint={}, message={})",
            self.code as u32,
            self.retry_hint.as_str(),
            self.message
        )
    }
}

pub type InstructionResult<T> = std::result::Result<T, InstructionError>;

#[derive(Eq, Hash, PartialEq, Clone, Debug, Serialize, Deserialize)]
pub struct RegionIdent {
    pub datanode_id: DatanodeId,
    pub table_id: TableId,
    pub region_number: RegionNumber,
    pub engine: String,
}

impl RegionIdent {
    pub fn get_region_id(&self) -> RegionId {
        RegionId::new(self.table_id, self.region_number)
    }
}

impl Display for RegionIdent {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RegionIdent(datanode_id='{}', table_id={}, region_number={}, engine = {})",
            self.datanode_id, self.table_id, self.region_number, self.engine
        )
    }
}

/// The result of downgrade leader region.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct DowngradeRegionReply {
    /// The [RegionId].
    /// For compatibility, it is defaulted to [RegionId::new(0, 0)].
    #[serde(default)]
    pub region_id: RegionId,
    /// Returns the `last_entry_id` if available.
    pub last_entry_id: Option<u64>,
    /// Returns the `metadata_last_entry_id` if available (Only available for metric engine).
    pub metadata_last_entry_id: Option<u64>,
    /// Indicates whether the region exists.
    pub exists: bool,
    /// Return error if any during the operation.
    pub error: Option<InstructionError>,
    /// Whether rows written without the WAL, which a takeover cannot recover, may remain on the
    /// region, so the migration rolls back instead; false from a datanode that sets the field means
    /// none remained when the reply was built. A datanode that predates the field never sets it,
    /// and a metasrv that predates it ignores it, so the rollback protects such rows only once
    /// both are upgraded. Omitted from the serialized form when false.
    #[serde(default, skip_serializing_if = "store_api::is_false")]
    pub has_skip_wal_writes: bool,
    /// Whether the role change that fences a leader's writes ended in an invalid transition or an
    /// error, so the datanode could not confirm that the region stopped accepting writes; the
    /// fence may be in place all the same. A datanode that predates the field never sets it, and a
    /// metasrv that predates it ignores it. Omitted from the serialized form when false.
    #[serde(default, skip_serializing_if = "store_api::is_false")]
    pub write_fence_unconfirmed: bool,
}

impl Display for DowngradeRegionReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "(last_entry_id={:?}, exists={}, error={:?})",
            self.last_entry_id, self.exists, self.error
        )
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct SimpleReply {
    pub result: bool,
    pub error: Option<InstructionError>,
}

/// Reply for flush region operations with support for batch results.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct FlushRegionReply {
    /// Results for each region that was attempted to be flushed.
    /// For single region flushes, this will contain one result.
    /// For batch flushes, this contains results for all attempted regions.
    pub results: Vec<(RegionId, InstructionResult<()>)>,
    /// Overall success: true if all regions were flushed successfully.
    pub overall_success: bool,
}

impl FlushRegionReply {
    /// Create a successful single region reply.
    pub fn success_single(region_id: RegionId) -> Self {
        Self {
            results: vec![(region_id, Ok(()))],
            overall_success: true,
        }
    }

    /// Create a failed single region reply.
    pub fn error_single(region_id: RegionId, error: InstructionError) -> Self {
        Self {
            results: vec![(region_id, Err(error))],
            overall_success: false,
        }
    }

    /// Create a batch reply from individual results.
    pub fn from_results(results: Vec<(RegionId, InstructionResult<()>)>) -> Self {
        let overall_success = results.iter().all(|(_, result)| result.is_ok());
        Self {
            results,
            overall_success,
        }
    }
}

impl Display for SimpleReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "(result={}, error={:?})", self.result, self.error)
    }
}

impl Display for FlushRegionReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let results_str = self
            .results
            .iter()
            .map(|(region_id, result)| match result {
                Ok(()) => format!("{}:OK", region_id),
                Err(err) => format!("{}:ERR({})", region_id, err),
            })
            .collect::<Vec<_>>()
            .join(", ");
        write!(
            f,
            "(overall_success={}, results=[{}])",
            self.overall_success, results_str
        )
    }
}

impl Display for OpenRegion {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "OpenRegion(region_ident={}, region_storage_path={}, reason={:?})",
            self.region_ident, self.region_storage_path, self.reason
        )
    }
}

/// The reason why an open region instruction is triggered.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum OpenRegionReason {
    /// Open triggered before region migration.
    RegionMigration,
    /// Open triggered by region failover.
    RegionFailover,
    /// Open triggered when adding a follower region.
    #[cfg(feature = "enterprise")]
    RegionFollower,
}

#[serde_with::serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OpenRegion {
    pub region_ident: RegionIdent,
    pub region_storage_path: String,
    pub region_options: HashMap<String, String>,
    #[serde(default)]
    #[serde(with = "region_wal_options_serde")]
    pub region_wal_options: RegionWalOptions,
    #[serde(default)]
    pub skip_wal_replay: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<OpenRegionReason>,
    #[serde(default)]
    pub requirements: RegionRequirements,
    /// The owner term in the region route when a migration builds the instruction. `None` when a
    /// follower is opened, or if the term is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_term: Option<u64>,
}

impl OpenRegion {
    pub fn new(
        region_ident: RegionIdent,
        path: &str,
        region_options: HashMap<String, String>,
        region_wal_options: RegionWalOptions,
        skip_wal_replay: bool,
        reason: Option<OpenRegionReason>,
        requirements: RegionRequirements,
    ) -> Self {
        Self {
            region_ident,
            region_storage_path: path.to_string(),
            region_options,
            region_wal_options,
            skip_wal_replay,
            reason,
            requirements,
            owner_term: None,
        }
    }
}

/// The instruction of closing a region. In JSON, the fields of `region_ident` and `owner_term` are
/// on the same level.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CloseRegion {
    #[serde(flatten)]
    pub region_ident: RegionIdent,
    /// The owner term that the migration issued to its candidate, when it closes the old leader.
    /// `None` when a follower is closed, or if the term is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_term: Option<u64>,
}

/// The instruction of downgrading leader region.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DowngradeRegion {
    /// The [RegionId].
    pub region_id: RegionId,
    /// The timeout of the whole downgrade: the flush and the change to follower.
    ///
    /// `None` stands for don't flush before downgrading the region, with no timeout.
    #[serde(default)]
    pub flush_timeout: Option<Duration>,
    /// The owner term that the migration issued to its candidate. `None` means that the
    /// term is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_term: Option<u64>,
}

impl Display for DowngradeRegion {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "DowngradeRegion(region_id={}, flush_timeout={:?})",
            self.region_id, self.flush_timeout,
        )
    }
}

/// Upgrades a follower region to leader region.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct UpgradeRegion {
    /// The [RegionId].
    pub region_id: RegionId,
    /// The `last_entry_id` of old leader region.
    pub last_entry_id: Option<u64>,
    /// The `last_entry_id` of old leader metadata region (Only used for metric engine).
    pub metadata_last_entry_id: Option<u64>,
    /// The timeout of waiting for a wal replay.
    ///
    /// `None` stands for no wait,
    /// it's helpful to verify whether the leader region is ready.
    #[serde(with = "humantime_serde")]
    pub replay_timeout: Duration,
    /// Id of the datanode that led the region before the migration. The datanode passes it to
    /// the catchup as the source of `last_entry_id`.
    #[serde(default)]
    pub location_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_entry_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata_replay_entry_id: Option<u64>,
    /// The candidate lease id of the migration's registration of this target region.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_lease_id: Option<u64>,
    /// The owner term that the migration issued to its candidate. `None` means that the
    /// term is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_term: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
/// The identifier of cache.
pub enum CacheIdent {
    FlowId(FlowId),
    /// Indicates a change of trigger metadata; invalidated by enterprise plugins.
    #[cfg(feature = "enterprise")]
    TriggerId(u64),
    /// Indicate change of address of flownode.
    FlowNodeAddressChange(u64),
    FlowName(FlowName),
    TableId(TableId),
    TableName(TableName),
    SchemaName(SchemaName),
    CreateFlow(CreateFlow),
    DropFlow(DropFlow),
    /// Indicate change of user metadata.
    User(UserCacheIdent),
}

impl CacheIdent {
    pub(crate) fn flow_id_key(&self) -> Option<&FlowId> {
        match self {
            Self::FlowId(id) => Some(id),
            _ => None,
        }
    }

    pub(crate) fn schema_name_key(&self) -> Option<&SchemaName> {
        match self {
            Self::SchemaName(name) => Some(name),
            _ => None,
        }
    }

    pub fn table_id_key(&self) -> Option<&TableId> {
        if let Self::TableId(id) = self {
            Some(id)
        } else {
            None
        }
    }

    pub fn table_name_key(&self) -> Option<&TableName> {
        if let Self::TableName(name) = self {
            Some(name)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UserCacheIdent {
    pub catalog: String,
    pub username: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreateFlow {
    /// The unique identifier for the flow.
    pub flow_id: FlowId,
    pub source_table_ids: Vec<TableId>,
    /// Mapping of flow partition to peer information
    pub partition_to_peer_mapping: Vec<(FlowPartitionId, Peer)>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DropFlow {
    pub flow_id: FlowId,
    pub source_table_ids: Vec<TableId>,
    /// Mapping of flow partition to flownode id
    pub flow_part2node_id: Vec<(FlowPartitionId, FlownodeId)>,
}

/// Strategy for executing flush operations.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum FlushStrategy {
    /// Synchronous operation that waits for completion and expects a reply
    #[default]
    Sync,
    /// Asynchronous hint operation (fire-and-forget, no reply expected)
    Async,
}

/// Error handling strategy for batch flush operations.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum FlushErrorStrategy {
    /// Abort on first error (fail-fast)
    #[default]
    FailFast,
    /// Attempt to flush all regions and collect all errors
    TryAll,
}

/// Unified flush instruction supporting both single and batch operations
/// with configurable execution strategies and error handling.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FlushRegions {
    /// List of region IDs to flush. Can contain a single region or multiple regions.
    pub region_ids: Vec<RegionId>,
    /// Execution strategy: Sync (expects reply) or Async (fire-and-forget hint).
    #[serde(default)]
    pub strategy: FlushStrategy,
    /// Error handling strategy for batch operations (only applies when multiple regions and sync strategy).
    #[serde(default)]
    pub error_strategy: FlushErrorStrategy,
    /// The source that triggered this flush.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<RegionFlushReason>,
}

impl Display for FlushRegions {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "FlushRegions(region_ids={:?}, strategy={:?}, error_strategy={:?}, reason={:?})",
            self.region_ids, self.strategy, self.error_strategy, self.reason
        )
    }
}

impl FlushRegions {
    /// Create synchronous single-region flush
    pub fn sync_single(region_id: RegionId) -> Self {
        Self {
            region_ids: vec![region_id],
            strategy: FlushStrategy::Sync,
            error_strategy: FlushErrorStrategy::FailFast,
            reason: None,
        }
    }

    /// Create asynchronous batch flush (fire-and-forget)
    pub fn async_batch(region_ids: Vec<RegionId>) -> Self {
        Self {
            region_ids,
            strategy: FlushStrategy::Async,
            error_strategy: FlushErrorStrategy::TryAll,
            reason: None,
        }
    }

    /// Create synchronous batch flush with error strategy
    pub fn sync_batch(region_ids: Vec<RegionId>, error_strategy: FlushErrorStrategy) -> Self {
        Self {
            region_ids,
            strategy: FlushStrategy::Sync,
            error_strategy,
            reason: None,
        }
    }

    pub fn with_reason(mut self, reason: RegionFlushReason) -> Self {
        self.reason = Some(reason);
        self
    }

    /// Check if this is a hint (asynchronous) operation.
    pub fn is_hint(&self) -> bool {
        matches!(self.strategy, FlushStrategy::Async)
    }

    /// Check if this is a synchronous operation.
    pub fn is_sync(&self) -> bool {
        matches!(self.strategy, FlushStrategy::Sync)
    }
}

impl From<RegionId> for FlushRegions {
    fn from(region_id: RegionId) -> Self {
        Self::sync_single(region_id)
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum SingleOrMultiple<T> {
    Single(T),
    Multiple(Vec<T>),
}

fn single_or_multiple_from<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    let helper = SingleOrMultiple::<T>::deserialize(deserializer)?;
    Ok(match helper {
        SingleOrMultiple::Single(x) => vec![x],
        SingleOrMultiple::Multiple(xs) => xs,
    })
}

/// Instruction to get file references for specified regions.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GetFileRefs {
    /// List of region IDs to get file references from active FileHandles (in-memory).
    pub query_regions: Vec<RegionId>,
    /// Mapping from the src region IDs (whose file references to look for) to
    /// the dst region IDs (where to read the manifests).
    /// Key: The source region IDs (where files originally came from).
    /// Value: The set of destination region IDs (whose manifests need to be read).
    pub related_regions: HashMap<RegionId, HashSet<RegionId>>,
}

impl Display for GetFileRefs {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "GetFileRefs(region_ids={:?})", self.query_regions)
    }
}

/// Instruction to get file references using the packed manifest format.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GetPackedFileRefs {
    /// List of region IDs to get file references from active FileHandles (in-memory).
    pub query_regions: Vec<RegionId>,
    /// Mapping from the src region IDs (whose file references to look for) to
    /// the dst region IDs (where to read the manifests).
    /// Key: The source region IDs (where files originally came from).
    /// Value: The set of destination region IDs (whose manifests need to be read).
    pub related_regions: HashMap<RegionId, HashSet<RegionId>>,
}

impl Display for GetPackedFileRefs {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "GetPackedFileRefs(region_ids={:?})", self.query_regions)
    }
}

/// Instruction to trigger garbage collection for a region.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcRegions {
    /// The region ID to perform GC on, only regions that are currently on the given datanode can be garbage collected, regions not on the datanode will report errors.
    pub regions: Vec<RegionId>,
    /// The file references manifest containing temporary file references.
    pub file_refs_manifest: FileRefsManifest,
    /// Whether to perform a full file listing to find orphan files.
    pub full_file_listing: bool,
}

/// Instruction to trigger garbage collection with a packed file-reference manifest.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PackedGcRegions {
    /// The region ID to perform GC on.
    pub regions: Vec<RegionId>,
    /// Packed manifest used by the packed-only GC protocol.
    pub packed_file_refs_manifest: PackedFileRefsManifest,
    /// Whether to perform a full file listing to find orphan files.
    pub full_file_listing: bool,
}

impl Display for PackedGcRegions {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let file_refs_count = self.packed_file_refs_manifest.file_refs.len();
        write!(
            f,
            "PackedGcRegions(regions={:?}, file_refs_count={}, full_file_listing={})",
            self.regions, file_refs_count, self.full_file_listing
        )
    }
}

/// A packed, JSON-compatible encoding of a file reference manifest.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct PackedFileRefsManifest {
    /// Required packed file references for each region.
    pub file_refs: HashMap<RegionId, PackedRegionFileRefs>,
    #[serde(default)]
    pub manifest_version: HashMap<RegionId, u64>,
    #[serde(default)]
    pub cross_region_refs: HashMap<RegionId, HashSet<RegionId>>,
}

/// Packed file references for one region, encoded with STANDARD Base64.
///
/// `files` is required and contains 16-byte UUID records for references whose
/// `index_version` is `None`. `indexed` is required and contains 24-byte records
/// for references whose `index_version` is `Some`: a 16-byte UUID followed by
/// an 8-byte big-endian `u64` version. Decoding fails when either field is not
/// valid STANDARD Base64 or its decoded bytes do not align to the corresponding
/// record width.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct PackedRegionFileRefs {
    /// Required STANDARD Base64-encoded 16-byte UUID records.
    pub files: String,
    /// Required STANDARD Base64-encoded 16-byte UUID and 8-byte version records.
    pub indexed: String,
}

impl PackedFileRefsManifest {
    /// Packs a file reference manifest using required [`PackedRegionFileRefs`]
    /// STANDARD Base64 fields.
    ///
    /// References whose `index_version` is `None` are encoded as 16-byte UUID
    /// `files` records; references whose `index_version` is `Some` are encoded
    /// as 24-byte `indexed` records: a 16-byte UUID followed by an 8-byte
    /// big-endian `u64` version.
    pub fn from_manifest(manifest: &FileRefsManifest) -> Self {
        Self {
            file_refs: manifest
                .file_refs
                .iter()
                .map(|(region, refs)| (*region, PackedRegionFileRefs::from_refs(refs)))
                .collect(),
            manifest_version: manifest.manifest_version.clone(),
            cross_region_refs: manifest.cross_region_refs.clone(),
        }
    }

    /// Decodes this packed representation into a file reference manifest.
    ///
    /// Returns a typed error for invalid STANDARD Base64 or malformed record
    /// framing without retaining encoded payloads.
    pub fn into_manifest(self) -> crate::error::Result<FileRefsManifest> {
        let mut file_refs = HashMap::new();
        for (region, encoded) in self.file_refs {
            file_refs.insert(region, encoded.into_refs(region)?);
        }
        Ok(FileRefsManifest {
            file_refs,
            manifest_version: self.manifest_version,
            cross_region_refs: self.cross_region_refs,
        })
    }
}

impl PackedRegionFileRefs {
    /// Packs file references as the documented STANDARD Base64 record streams.
    pub fn from_refs(refs: &HashSet<FileRef>) -> Self {
        let engine = base64::engine::general_purpose::STANDARD;
        let mut files = Vec::new();
        let mut indexed = Vec::new();
        for file_ref in refs {
            match file_ref.index_version {
                None => files.extend_from_slice(file_ref.file_id.as_bytes()),
                Some(version) => {
                    indexed.extend_from_slice(file_ref.file_id.as_bytes());
                    indexed.extend_from_slice(&version.to_be_bytes());
                }
            }
        }
        Self {
            files: engine.encode(files),
            indexed: engine.encode(indexed),
        }
    }

    /// Decodes the documented STANDARD Base64 record streams for `region`.
    fn into_refs(self, region: RegionId) -> crate::error::Result<HashSet<FileRef>> {
        let engine = base64::engine::general_purpose::STANDARD;
        let files = engine
            .decode(self.files)
            .context(DecodePackedFileRefsSnafu)?;
        let indexed = engine
            .decode(self.indexed)
            .context(DecodePackedFileRefsSnafu)?;
        if files.len() % 16 != 0 || indexed.len() % 24 != 0 {
            return InvalidPackedFileRefsSnafu.fail();
        }

        let mut refs = HashSet::new();
        for bytes in files.as_chunks::<16>().0 {
            let mut id = [0; 16];
            id.copy_from_slice(bytes);
            refs.insert(FileRef::new(region, FileId::from_bytes(id), None));
        }
        for bytes in indexed.as_chunks::<24>().0 {
            let mut id = [0; 16];
            id.copy_from_slice(&bytes[..16]);
            let mut version = [0; 8];
            version.copy_from_slice(&bytes[16..]);
            refs.insert(FileRef::new(
                region,
                FileId::from_bytes(id),
                Some(u64::from_be_bytes(version)),
            ));
        }
        Ok(refs)
    }
}

impl Display for GcRegions {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GcRegion(regions={:?}, file_refs_count={}, full_file_listing={})",
            self.regions,
            self.file_refs_manifest.file_refs.len(),
            self.full_file_listing
        )
    }
}

/// Reply for GetFileRefs instruction.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GetFileRefsReply {
    /// The file references manifest.
    pub file_refs_manifest: FileRefsManifest,
    /// Whether the operation was successful.
    pub success: bool,
    /// Error message if any.
    pub error: Option<InstructionError>,
}

impl Display for GetFileRefsReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GetFileRefsReply(success={}, file_refs_count={}, error={:?})",
            self.success,
            self.file_refs_manifest.file_refs.len(),
            self.error
        )
    }
}

/// Reply for GetPackedFileRefs instruction.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GetPackedFileRefsReply {
    pub packed_file_refs_manifest: PackedFileRefsManifest,
    pub success: bool,
    pub error: Option<InstructionError>,
}

impl Display for GetPackedFileRefsReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GetPackedFileRefsReply(success={}, file_refs_count={}, error={:?})",
            self.success,
            self.packed_file_refs_manifest.file_refs.len(),
            self.error
        )
    }
}

/// Reply for GC instruction.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcRegionsReply {
    pub result: InstructionResult<GcReport>,
}

impl Display for GcRegionsReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GcReply(result={})",
            match &self.result {
                Ok(report) => format!(
                    "GcReport(deleted_files_count={}, need_retry_regions_count={})",
                    report.deleted_files.len(),
                    report.need_retry_regions.len()
                ),
                Err(err) => format!("Err({})", err),
            }
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EnterStagingRegion {
    pub region_id: RegionId,
    #[serde(
        alias = "partition_expr",
        deserialize_with = "deserialize_enter_staging_partition_directive",
        serialize_with = "serialize_enter_staging_partition_directive"
    )]
    pub partition_directive: StagingPartitionDirective,
}

impl Display for EnterStagingRegion {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "EnterStagingRegion(region_id={}, partition_directive={})",
            self.region_id, self.partition_directive
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StagingPartitionDirective {
    UpdatePartitionExpr(String),
    RejectAllWrites,
}

impl StagingPartitionDirective {
    /// Returns the partition expression carried by this directive, if any.
    pub fn as_partition_expr(&self) -> Option<&str> {
        match self {
            Self::UpdatePartitionExpr(expr) => Some(expr),
            Self::RejectAllWrites => None,
        }
    }
}

impl Display for StagingPartitionDirective {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UpdatePartitionExpr(expr) => write!(f, "UpdatePartitionExpr({})", expr),
            Self::RejectAllWrites => write!(f, "RejectAllWrites"),
        }
    }
}

fn serialize_enter_staging_partition_directive<S>(
    rule: &StagingPartitionDirective,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match rule {
        StagingPartitionDirective::UpdatePartitionExpr(expr) => serializer.serialize_str(expr),
        StagingPartitionDirective::RejectAllWrites => {
            #[derive(Serialize)]
            struct RejectAllWritesSer<'a> {
                r#type: &'a str,
            }

            RejectAllWritesSer {
                r#type: "reject_all_writes",
            }
            .serialize(serializer)
        }
    }
}

fn deserialize_enter_staging_partition_directive<'de, D>(
    deserializer: D,
) -> std::result::Result<StagingPartitionDirective, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Compat {
        Legacy(String),
        TypeTagged { r#type: String },
    }

    match Compat::deserialize(deserializer)? {
        Compat::Legacy(expr) => Ok(StagingPartitionDirective::UpdatePartitionExpr(expr)),
        Compat::TypeTagged { r#type } if r#type == "reject_all_writes" => {
            Ok(StagingPartitionDirective::RejectAllWrites)
        }
        Compat::TypeTagged { r#type } => Err(serde::de::Error::custom(format!(
            "Unknown enter staging partition directive type: {}",
            r#type
        ))),
    }
}

/// Instruction payload for syncing a region from a manifest or another region.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SyncRegion {
    /// Region id to sync.
    pub region_id: RegionId,
    /// Request to sync the region.
    pub request: SyncRegionFromRequest,
}

impl Display for SyncRegion {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SyncRegion(region_id={}, request={:?})",
            self.region_id, self.request
        )
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RemapManifest {
    pub region_id: RegionId,
    /// Regions to remap manifests from.
    pub input_regions: Vec<RegionId>,
    /// For each old region, which new regions should receive its files
    pub region_mapping: HashMap<RegionId, Vec<RegionId>>,
    /// New partition expressions for the new regions.
    pub new_partition_exprs: HashMap<RegionId, String>,
    /// Only verify that the remap would be accepted instead of writing staging manifests.
    ///
    /// The repartition procedure sends such a request to each *source leader* before it publishes
    /// the new routes; the datanode then reads the region's persisted manifest and reports whether
    /// the region holds a file it did not create itself. Nothing is staged and nothing is written.
    ///
    /// An older datanode ignores this unknown field (it is `#[serde(default)]`, so it simply
    /// deserializes as `false`) and performs an ordinary remap. That is still safe: an ordinary
    /// remap requires the region to be in staging state, and these sources are not staged yet, so
    /// the datanode answers with the structured stage-required error
    /// (`mito2::worker::handle_remap` → `InvalidRequest` "region is not in staging state"). Metasrv
    /// therefore sees an error rather than a silent success, and aborts the group before the
    /// routes are published.
    #[serde(default)]
    pub validate_only: bool,
    /// Use `RemapStagingBlob` only when all staging peers advertised support.
    #[serde(default, skip_serializing_if = "store_api::is_false")]
    pub use_remap_staging_blob: bool,
    /// Exports the region to new regions that are not in the route yet.
    ///
    /// A datanode that predates this field ignores it. It fails `Base`, because the region is not
    /// staging, but answers `Delta` like an ordinary remap, with paths that lack
    /// [`SPLIT_DELTA_PREFIX`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_phase: Option<SplitPhase>,
}

impl Display for RemapManifest {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RemapManifest(region_id={}, input_regions={:?}, region_mapping={:?}, new_partition_exprs={:?}, validate_only={}, split_phase={:?})",
            self.region_id,
            self.input_regions,
            self.region_mapping,
            self.new_partition_exprs,
            self.validate_only,
            self.split_phase
        )
    }
}

/// Prefix of the manifest paths that a datanode returns for [`SplitPhase::Base`].
pub const SPLIT_BASE_PREFIX: &str = "split-base-";
/// Prefix of the manifest paths that a datanode returns for [`SplitPhase::Delta`].
pub const SPLIT_DELTA_PREFIX: &str = "split-delta-";

/// Returns the phase of the split manifest at `path`, or `None` for the manifest of another remap.
pub fn split_phase_of_manifest(path: &str) -> Option<SplitPhase> {
    if path.starts_with(SPLIT_BASE_PREFIX) {
        Some(SplitPhase::Base)
    } else if path.starts_with(SPLIT_DELTA_PREFIX) {
        Some(SplitPhase::Delta)
    } else {
        None
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ApplyStagingManifest {
    /// The region ID to apply the staging manifest to.
    pub region_id: RegionId,
    /// The partition expression of the staging region.
    pub partition_expr: String,
    /// The region that generated the manifest.
    pub central_region_id: RegionId,
    /// The path that the central region returned for `region_id`.
    pub manifest_path: String,
}

impl Display for ApplyStagingManifest {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ApplyStagingManifest(region_id={}, partition_expr={}, central_region_id={}, manifest_path={})",
            self.region_id, self.partition_expr, self.central_region_id, self.manifest_path
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum MetadataCompaction {
    /// Wait for compaction to drain, then hold the pause for the remaining sync budget.
    Pause {
        region_id: RegionId,
        remaining: Duration,
    },
    /// Resume compaction on the source metadata region.
    Release { region_id: RegionId },
}

#[derive(Debug, Clone, Serialize, Deserialize, Display, PartialEq)]
pub enum Instruction {
    /// Opens regions.
    #[serde(deserialize_with = "single_or_multiple_from", alias = "OpenRegion")]
    OpenRegions(Vec<OpenRegion>),
    /// Closes regions.
    #[serde(deserialize_with = "single_or_multiple_from", alias = "CloseRegion")]
    CloseRegions(Vec<CloseRegion>),
    /// Upgrades regions.
    #[serde(deserialize_with = "single_or_multiple_from", alias = "UpgradeRegion")]
    UpgradeRegions(Vec<UpgradeRegion>),
    #[serde(
        deserialize_with = "single_or_multiple_from",
        alias = "DowngradeRegion"
    )]
    /// Downgrades regions.
    DowngradeRegions(Vec<DowngradeRegion>),
    /// Invalidates batch cache.
    InvalidateCaches(Vec<CacheIdent>),
    /// Flushes regions.
    FlushRegions(FlushRegions),
    /// Gets file references for regions.
    GetFileRefs(GetFileRefs),
    /// Gets file references using the packed manifest format.
    GetPackedFileRefs(GetPackedFileRefs),
    /// Triggers garbage collection for a region.
    GcRegions(GcRegions),
    /// Triggers garbage collection with a packed file-reference manifest.
    PackedGcRegions(PackedGcRegions),
    /// Temporary suspend serving reads or writes
    Suspend,
    /// Makes regions enter staging state.
    EnterStagingRegions(Vec<EnterStagingRegion>),
    /// Controls source metadata compaction during repartition.
    MetadataCompaction(MetadataCompaction),
    /// Syncs regions.
    SyncRegions(Vec<SyncRegion>),
    /// Remaps manifests for a region.
    RemapManifest(RemapManifest),

    /// Applies staging manifests for a region.
    ApplyStagingManifests(Vec<ApplyStagingManifest>),
    /// Imports split manifests into the targets of a private split. An older datanode would answer
    /// [`Self::ApplyStagingManifests`] with success without importing anything, because the target
    /// already has the requested partition expression.
    ApplyPrivateSplitManifests(Vec<ApplyStagingManifest>),
}

/// The reply of [UpgradeRegion].
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct UpgradeRegionReply {
    /// The [RegionId].
    /// For compatibility, it is defaulted to [RegionId::new(0, 0)].
    #[serde(default)]
    pub region_id: RegionId,
    /// Returns true if `last_entry_id` has been replayed to the latest.
    pub ready: bool,
    /// Indicates whether the region exists.
    pub exists: bool,
    /// Returns error if any.
    pub error: Option<InstructionError>,
}

impl Display for UpgradeRegionReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "(ready={}, exists={}, error={:?})",
            self.ready, self.exists, self.error
        )
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct DowngradeRegionsReply {
    pub replies: Vec<DowngradeRegionReply>,
}

impl DowngradeRegionsReply {
    pub fn new(replies: Vec<DowngradeRegionReply>) -> Self {
        Self { replies }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum DowngradeRegionsCompat {
    Single(DowngradeRegionReply),
    Multiple(DowngradeRegionsReply),
}

fn downgrade_regions_compat_from<'de, D>(deserializer: D) -> Result<DowngradeRegionsReply, D::Error>
where
    D: Deserializer<'de>,
{
    let helper = DowngradeRegionsCompat::deserialize(deserializer)?;
    Ok(match helper {
        DowngradeRegionsCompat::Single(x) => DowngradeRegionsReply::new(vec![x]),
        DowngradeRegionsCompat::Multiple(reply) => reply,
    })
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct UpgradeRegionsReply {
    pub replies: Vec<UpgradeRegionReply>,
}

impl UpgradeRegionsReply {
    pub fn new(replies: Vec<UpgradeRegionReply>) -> Self {
        Self { replies }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum UpgradeRegionsCompat {
    Single(UpgradeRegionReply),
    Multiple(UpgradeRegionsReply),
}

fn upgrade_regions_compat_from<'de, D>(deserializer: D) -> Result<UpgradeRegionsReply, D::Error>
where
    D: Deserializer<'de>,
{
    let helper = UpgradeRegionsCompat::deserialize(deserializer)?;
    Ok(match helper {
        UpgradeRegionsCompat::Single(x) => UpgradeRegionsReply::new(vec![x]),
        UpgradeRegionsCompat::Multiple(reply) => reply,
    })
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct EnterStagingRegionReply {
    pub region_id: RegionId,
    /// Returns true if the region has entered staging with the target directive.
    pub ready: bool,
    /// Indicates whether the region exists.
    pub exists: bool,
    /// Return error if any during the operation.
    pub error: Option<InstructionError>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct EnterStagingRegionsReply {
    pub replies: Vec<EnterStagingRegionReply>,
    /// Older datanodes can only apply a standalone manifest per target.
    #[serde(default, skip_serializing_if = "store_api::is_false")]
    pub supports_remap_staging_blob: bool,
}

impl EnterStagingRegionsReply {
    pub fn new(replies: Vec<EnterStagingRegionReply>) -> Self {
        Self {
            replies,
            supports_remap_staging_blob: true,
        }
    }
}

/// Reply for a single region sync request.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct SyncRegionReply {
    /// Region id of the synced region.
    pub region_id: RegionId,
    /// Returns true if the region is successfully synced and ready.
    pub ready: bool,
    /// Indicates whether the region exists.
    pub exists: bool,
    /// Return error message if any during the operation.
    pub error: Option<InstructionError>,
}

/// Reply for a batch of region sync requests.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct SyncRegionsReply {
    pub replies: Vec<SyncRegionReply>,
}

impl SyncRegionsReply {
    pub fn new(replies: Vec<SyncRegionReply>) -> Self {
        Self { replies }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct RemapManifestReply {
    /// Returns false if the region does not exist.
    pub exists: bool,
    /// A map from region IDs to their corresponding remapped manifest paths.
    pub manifest_paths: HashMap<RegionId, String>,
    /// Return error if any during the operation.
    pub error: Option<InstructionError>,
}

impl Display for RemapManifestReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RemapManifestReply(manifest_paths={:?}, error={:?})",
            self.manifest_paths, self.error
        )
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct ApplyStagingManifestsReply {
    pub replies: Vec<ApplyStagingManifestReply>,
}

impl ApplyStagingManifestsReply {
    pub fn new(replies: Vec<ApplyStagingManifestReply>) -> Self {
        Self { replies }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct ApplyStagingManifestReply {
    pub region_id: RegionId,
    /// Returns true if the region needs no further request for this manifest. For a private split,
    /// the region imported it and still rejects writes, and the delta follows the base. Otherwise,
    /// the region applied the manifest, or it already had the partition expression and the manifest
    /// was not read.
    pub ready: bool,
    /// Indicates whether the region exists.
    pub exists: bool,
    /// Return error if any during the operation.
    pub error: Option<InstructionError>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InstructionReply {
    #[serde(alias = "open_region")]
    OpenRegions(SimpleReply),
    #[serde(alias = "close_region")]
    CloseRegions(SimpleReply),
    #[serde(
        deserialize_with = "upgrade_regions_compat_from",
        alias = "upgrade_region"
    )]
    UpgradeRegions(UpgradeRegionsReply),
    #[serde(
        alias = "downgrade_region",
        deserialize_with = "downgrade_regions_compat_from"
    )]
    DowngradeRegions(DowngradeRegionsReply),
    FlushRegions(FlushRegionReply),
    GetFileRefs(GetFileRefsReply),
    GetPackedFileRefs(GetPackedFileRefsReply),
    GcRegions(GcRegionsReply),
    EnterStagingRegions(EnterStagingRegionsReply),
    MetadataCompaction(SimpleReply),
    SyncRegions(SyncRegionsReply),
    RemapManifest(RemapManifestReply),
    ApplyStagingManifests(ApplyStagingManifestsReply),
    ApplyPrivateSplitManifests(ApplyStagingManifestsReply),
}

impl Display for InstructionReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OpenRegions(reply) => write!(f, "InstructionReply::OpenRegions({})", reply),
            Self::CloseRegions(reply) => write!(f, "InstructionReply::CloseRegions({})", reply),
            Self::UpgradeRegions(reply) => {
                write!(f, "InstructionReply::UpgradeRegions({:?})", reply.replies)
            }
            Self::DowngradeRegions(reply) => {
                write!(f, "InstructionReply::DowngradeRegions({:?})", reply.replies)
            }
            Self::FlushRegions(reply) => write!(f, "InstructionReply::FlushRegions({})", reply),
            Self::GetFileRefs(reply) => write!(f, "InstructionReply::GetFileRefs({})", reply),
            Self::GetPackedFileRefs(reply) => {
                write!(f, "InstructionReply::GetPackedFileRefs({})", reply)
            }
            Self::GcRegions(reply) => write!(f, "InstructionReply::GcRegion({})", reply),
            Self::EnterStagingRegions(reply) => {
                write!(
                    f,
                    "InstructionReply::EnterStagingRegions({:?})",
                    reply.replies
                )
            }
            Self::MetadataCompaction(reply) => {
                write!(f, "InstructionReply::MetadataCompaction({reply})")
            }
            Self::SyncRegions(reply) => {
                write!(f, "InstructionReply::SyncRegions({:?})", reply.replies)
            }
            Self::RemapManifest(reply) => write!(f, "InstructionReply::RemapManifest({})", reply),
            Self::ApplyStagingManifests(reply) => write!(
                f,
                "InstructionReply::ApplyStagingManifests({:?})",
                reply.replies
            ),
            Self::ApplyPrivateSplitManifests(reply) => write!(
                f,
                "InstructionReply::ApplyPrivateSplitManifests({:?})",
                reply.replies
            ),
        }
    }
}

impl Instruction {
    /// Converts the instruction into a vector of [OpenRegion].
    pub fn into_open_regions(self) -> Option<Vec<OpenRegion>> {
        match self {
            Self::OpenRegions(open_regions) => Some(open_regions),
            _ => None,
        }
    }
}

#[cfg(any(test, feature = "testing"))]
impl InstructionReply {
    pub fn expect_close_regions_reply(self) -> SimpleReply {
        match self {
            Self::CloseRegions(reply) => reply,
            _ => panic!("Expected CloseRegions reply"),
        }
    }

    pub fn expect_open_regions_reply(self) -> SimpleReply {
        match self {
            Self::OpenRegions(reply) => reply,
            _ => panic!("Expected OpenRegions reply"),
        }
    }

    pub fn expect_upgrade_regions_reply(self) -> Vec<UpgradeRegionReply> {
        match self {
            Self::UpgradeRegions(reply) => reply.replies,
            _ => panic!("Expected UpgradeRegion reply"),
        }
    }

    pub fn expect_downgrade_regions_reply(self) -> Vec<DowngradeRegionReply> {
        match self {
            Self::DowngradeRegions(reply) => reply.replies,
            _ => panic!("Expected DowngradeRegion reply"),
        }
    }

    pub fn expect_flush_regions_reply(self) -> FlushRegionReply {
        match self {
            Self::FlushRegions(reply) => reply,
            _ => panic!("Expected FlushRegions reply"),
        }
    }

    pub fn expect_enter_staging_regions_reply(self) -> Vec<EnterStagingRegionReply> {
        match self {
            Self::EnterStagingRegions(reply) => reply.replies,
            _ => panic!("Expected EnterStagingRegion reply"),
        }
    }

    pub fn expect_sync_regions_reply(self) -> Vec<SyncRegionReply> {
        match self {
            Self::SyncRegions(reply) => reply.replies,
            _ => panic!("Expected SyncRegion reply"),
        }
    }

    pub fn expect_remap_manifest_reply(self) -> RemapManifestReply {
        match self {
            Self::RemapManifest(reply) => reply,
            _ => panic!("Expected RemapManifest reply"),
        }
    }

    pub fn expect_apply_staging_manifests_reply(self) -> Vec<ApplyStagingManifestReply> {
        match self {
            Self::ApplyStagingManifests(reply) => reply.replies,
            _ => panic!("Expected ApplyStagingManifest reply"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::error::Error as _;

    use common_error::mock::MockError;
    use common_wal::options::WalOptions;
    use store_api::storage::{FileId, FileRef};

    use super::*;

    #[test]
    fn test_private_split_manifest_wire() {
        let legacy: &[u8] = include_bytes!(
            "../../../../tests/compatibility/wire/private_split/legacy_apply_reply.json"
        );
        let reply: InstructionReply = serde_json::from_slice(legacy).unwrap();
        assert_eq!(
            serde_json::to_value(&reply).unwrap(),
            serde_json::from_slice::<serde_json::Value>(legacy).unwrap()
        );
        let InstructionReply::ApplyStagingManifests(batch) = reply else {
            panic!("legacy success must not acknowledge a private import");
        };
        let private = InstructionReply::ApplyPrivateSplitManifests(batch);
        let encoded = serde_json::to_value(&private).unwrap();
        assert_eq!(encoded["type"], "apply_private_split_manifests");
        assert_eq!(
            serde_json::from_value::<InstructionReply>(encoded).unwrap(),
            private
        );

        // An older reader must reject the request rather than dispatch ordinary apply.
        #[derive(Deserialize)]
        enum LegacyInstruction {
            ApplyStagingManifests(Vec<ApplyStagingManifest>),
        }

        let requests = vec![ApplyStagingManifest {
            region_id: RegionId::new(1024, 1),
            central_region_id: RegionId::new(1024, 0),
            partition_expr: "x < 10".into(),
            manifest_path: "split-base-1".into(),
        }];
        let legacy = Instruction::ApplyStagingManifests(requests.clone());
        let LegacyInstruction::ApplyStagingManifests(decoded) =
            serde_json::from_value(serde_json::to_value(legacy).unwrap()).unwrap();
        assert_eq!(decoded, requests);
        let private = Instruction::ApplyPrivateSplitManifests(requests);
        let encoded = serde_json::to_value(&private).unwrap();
        assert!(serde_json::from_value::<LegacyInstruction>(encoded.clone()).is_err());
        assert_eq!(
            serde_json::from_value::<Instruction>(encoded).unwrap(),
            private
        );
    }

    #[test]
    fn test_metadata_compaction_mailbox_wire() {
        let wire = serde_json::json!([
            {"MetadataCompaction": {"Pause": {
                "region_id": 4294967298_u64,
                "remaining": {"secs": 19, "nanos": 500000000}
            }}},
            {"MetadataCompaction": {"Release": {
                "region_id": 4294967298_u64
            }}}
        ]);
        let region_id = RegionId::new(1, 2);
        let expected = vec![
            Instruction::MetadataCompaction(MetadataCompaction::Pause {
                region_id,
                remaining: Duration::from_millis(19_500),
            }),
            Instruction::MetadataCompaction(MetadataCompaction::Release { region_id }),
        ];
        assert_eq!(
            expected,
            serde_json::from_value::<Vec<Instruction>>(wire.clone()).unwrap()
        );
        assert_eq!(wire, serde_json::to_value(expected).unwrap());
    }

    #[test]
    fn test_instruction_error_serde() {
        let error = InstructionError::new(
            StatusCode::RegionNotFound,
            "region not found",
            RetryHint::Retryable,
        );

        let serialized = serde_json::to_string(&error).unwrap();
        assert_eq!(
            r#"{"code":4005,"message":"region not found","retry_hint":"retryable"}"#,
            serialized
        );

        let deserialized: InstructionError = serde_json::from_str(&serialized).unwrap();
        assert_eq!(error, deserialized);

        assert!(
            serde_json::from_str::<InstructionError>(
                r#"{"code":999999,"message":"unknown","retry_hint":"retryable"}"#
            )
            .is_err()
        );
        assert!(
            serde_json::from_str::<InstructionError>(
                r#"{"code":4005,"message":"unknown","retry_hint":"unknown"}"#
            )
            .is_err()
        );
    }

    #[test]
    fn test_instruction_error_route_refresh_compatibility() {
        let error = InstructionError::new(
            StatusCode::RegionNotFound,
            "region not found",
            RetryHint::RetryAfterRouteRefresh,
        );
        let serialized = serde_json::to_string(&error).unwrap();
        assert_eq!(
            r#"{"code":4005,"message":"region not found","retry_hint":"retryable"}"#,
            serialized
        );
        let decoded: InstructionError = serde_json::from_str(&serialized).unwrap();
        assert_eq!(decoded.code, error.code);
        assert_eq!(decoded.message, error.message);
        assert_eq!(decoded.retry_hint, RetryHint::Retryable);
        assert_eq!(error.retry_hint, RetryHint::RetryAfterRouteRefresh);
        assert_eq!(error.retry_hint.as_str(), "retry_after_route_refresh");
    }

    #[test]
    fn test_remap_staging_blob_wire_compatibility() {
        let legacy = concat!(
            r#"{"type":"enter_staging_regions","replies":["#,
            r#"{"region_id":4398046511105,"ready":true,"exists":true,"error":null}]}"#,
        );
        let reply: InstructionReply = serde_json::from_str(legacy).unwrap();
        assert_eq!(serde_json::to_string(&reply).unwrap(), legacy);
        let InstructionReply::EnterStagingRegions(reply) = reply else {
            panic!("expected staging reply");
        };
        assert!(!reply.supports_remap_staging_blob);

        let legacy = concat!(
            r#"{"RemapManifest":{"region_id":4398046511105,"input_regions":[4398046511105],"#,
            r#""region_mapping":{"4398046511105":[4398046511105,4398046511106]},"#,
            r#""new_partition_exprs":{},"validate_only":false}}"#,
        );
        let remap: Instruction = serde_json::from_str(legacy).unwrap();
        assert_eq!(serde_json::to_string(&remap).unwrap(), legacy);
        let Instruction::RemapManifest(remap) = remap else {
            panic!("expected remap request");
        };
        assert!(!remap.use_remap_staging_blob);
        assert_eq!(remap.split_phase, None);
    }

    #[test]
    fn test_remap_manifest_split_phase_wire() {
        /// The layout before `split_phase`.
        #[derive(Deserialize)]
        struct LegacyRemapManifest {
            region_id: RegionId,
            input_regions: Vec<RegionId>,
            region_mapping: HashMap<RegionId, Vec<RegionId>>,
            new_partition_exprs: HashMap<RegionId, String>,
            #[serde(default)]
            validate_only: bool,
            #[serde(default)]
            use_remap_staging_blob: bool,
        }

        let wire: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/compatibility/wire/remap_manifest_split_phase/requests.json"
        ))
        .unwrap();
        let requests: Vec<Instruction> = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&requests).unwrap(), wire);
        let phases = [None, Some(SplitPhase::Base), Some(SplitPhase::Delta)];
        assert_eq!(requests.len(), phases.len());
        for (i, (request, phase)) in requests.into_iter().zip(phases).enumerate() {
            let Instruction::RemapManifest(request) = request else {
                panic!("expected remap manifest instruction");
            };
            assert_eq!(request.split_phase, phase);
            let legacy: LegacyRemapManifest =
                serde_json::from_value(wire[i]["RemapManifest"].clone()).unwrap();
            // An older datanode reads every other field and takes the request for a plain remap.
            let plain = RemapManifest {
                region_id: legacy.region_id,
                input_regions: legacy.input_regions,
                region_mapping: legacy.region_mapping,
                new_partition_exprs: legacy.new_partition_exprs,
                validate_only: legacy.validate_only,
                use_remap_staging_blob: legacy.use_remap_staging_blob,
                split_phase: None,
            };
            assert_eq!(
                plain,
                RemapManifest {
                    split_phase: None,
                    ..request
                }
            );
        }
    }

    #[test]
    fn test_remap_manifest_wire_accepts_a_metasrv_without_validate_only() {
        // A metasrv that predates the pre-publication check sends no `validate_only` key. A new
        // datanode has to read that as an ordinary remap - the old behaviour - so a mixed
        // cluster keeps working: nothing is staged yet, and the remap is refused.
        let region_id = RegionId::new(1, 2);
        let new_region_id = RegionId::new(1, 3);
        let mut wire = serde_json::to_value(Instruction::RemapManifest(RemapManifest {
            region_id,
            input_regions: vec![region_id],
            region_mapping: HashMap::from([(region_id, vec![new_region_id])]),
            new_partition_exprs: HashMap::from([(
                new_region_id,
                "col(x) >= 0 AND col(x) < 100".to_string(),
            )]),
            validate_only: true,
            use_remap_staging_blob: false,
            split_phase: None,
        }))
        .unwrap();
        wire["RemapManifest"]
            .as_object_mut()
            .unwrap()
            .remove("validate_only");

        let instruction: Instruction = serde_json::from_value(wire).unwrap();
        let Instruction::RemapManifest(remap) = instruction else {
            panic!("expected a remap manifest instruction");
        };
        assert!(!remap.validate_only);
        assert_eq!(remap.region_id, region_id);

        // A validate-only instruction is told apart by the key alone, and an old datanode that
        // drops it performs an ordinary remap, which fails because nothing is staged: metasrv
        // never mistakes it for a successful check.
        let wire = serde_json::to_value(Instruction::RemapManifest(RemapManifest {
            region_id,
            input_regions: vec![region_id],
            region_mapping: HashMap::from([(region_id, vec![new_region_id])]),
            new_partition_exprs: HashMap::new(),
            validate_only: true,
            use_remap_staging_blob: false,
            split_phase: None,
        }))
        .unwrap();
        assert_eq!(
            wire["RemapManifest"]["validate_only"],
            serde_json::json!(true)
        );
        let decoded: Instruction = serde_json::from_value(wire).unwrap();
        let Instruction::RemapManifest(decoded) = decoded else {
            panic!("expected a remap manifest instruction");
        };
        assert!(decoded.validate_only);
    }

    #[test]
    fn test_instruction_error_from_error() {
        let error = MockError::new(StatusCode::RegionNotFound);

        let instruction_error = InstructionError::from_error(&error);

        assert_eq!(StatusCode::RegionNotFound, instruction_error.code);
        assert_eq!("RegionNotFound", instruction_error.message);
        assert_eq!(RetryHint::NonRetryable, instruction_error.retry_hint);
    }

    #[test]
    fn test_instruction_result_serde() {
        let success: InstructionResult<bool> = Ok(true);
        let serialized = serde_json::to_string(&success).unwrap();
        assert_eq!(r#"{"Ok":true}"#, serialized);
        let deserialized: InstructionResult<bool> = serde_json::from_str(&serialized).unwrap();
        assert_eq!(success, deserialized);

        let failure: InstructionResult<bool> = Err(InstructionError::new(
            StatusCode::RegionBusy,
            "region busy",
            RetryHint::Retryable,
        ));
        let serialized = serde_json::to_string(&failure).unwrap();
        assert_eq!(
            r#"{"Err":{"code":4009,"message":"region busy","retry_hint":"retryable"}}"#,
            serialized
        );
        let deserialized: InstructionResult<bool> = serde_json::from_str(&serialized).unwrap();
        assert_eq!(failure, deserialized);
    }

    #[test]
    fn test_serialize_instruction() {
        let open_region = Instruction::OpenRegions(vec![OpenRegion::new(
            RegionIdent {
                datanode_id: 2,
                table_id: 1024,
                region_number: 1,
                engine: "mito2".to_string(),
            },
            "test/foo",
            HashMap::new(),
            HashMap::new(),
            false,
            None,
            RegionRequirements::empty(),
        )]);

        let serialized = serde_json::to_string(&open_region).unwrap();
        assert_eq!(
            r#"{"OpenRegions":[{"region_ident":{"datanode_id":2,"table_id":1024,"region_number":1,"engine":"mito2"},"region_storage_path":"test/foo","region_options":{},"region_wal_options":{},"skip_wal_replay":false,"requirements":{"object_storage":false}}]}"#,
            serialized
        );

        let close_region = Instruction::CloseRegions(vec![CloseRegion {
            region_ident: RegionIdent {
                datanode_id: 2,
                table_id: 1024,
                region_number: 1,
                engine: "mito2".to_string(),
            },
            owner_term: None,
        }]);

        let serialized = serde_json::to_string(&close_region).unwrap();
        assert_eq!(
            r#"{"CloseRegions":[{"datanode_id":2,"table_id":1024,"region_number":1,"engine":"mito2"}]}"#,
            serialized
        );

        let upgrade_region = Instruction::UpgradeRegions(vec![UpgradeRegion {
            region_id: RegionId::new(1024, 1),
            last_entry_id: None,
            metadata_last_entry_id: None,
            replay_timeout: Duration::from_millis(1000),
            location_id: None,
            replay_entry_id: None,
            metadata_replay_entry_id: None,
            candidate_lease_id: None,
            owner_term: None,
        }]);

        let serialized = serde_json::to_string(&upgrade_region).unwrap();
        assert_eq!(
            r#"{"UpgradeRegions":[{"region_id":4398046511105,"last_entry_id":null,"metadata_last_entry_id":null,"replay_timeout":"1s","location_id":null}]}"#,
            serialized
        );
    }

    #[test]
    fn test_serialize_instruction_reply() {
        let downgrade_region_reply =
            InstructionReply::DowngradeRegions(DowngradeRegionsReply::new(vec![
                DowngradeRegionReply {
                    region_id: RegionId::new(1024, 1),
                    last_entry_id: None,
                    metadata_last_entry_id: None,
                    exists: true,
                    error: None,
                    has_skip_wal_writes: false,
                    write_fence_unconfirmed: false,
                },
            ]));

        let serialized = serde_json::to_string(&downgrade_region_reply).unwrap();
        assert_eq!(
            r#"{"type":"downgrade_regions","replies":[{"region_id":4398046511105,"last_entry_id":null,"metadata_last_entry_id":null,"exists":true,"error":null}]}"#,
            serialized
        );

        let upgrade_region_reply =
            InstructionReply::UpgradeRegions(UpgradeRegionsReply::new(vec![UpgradeRegionReply {
                region_id: RegionId::new(1024, 1),
                ready: true,
                exists: true,
                error: None,
            }]));
        let serialized = serde_json::to_string(&upgrade_region_reply).unwrap();
        assert_eq!(
            r#"{"type":"upgrade_regions","replies":[{"region_id":4398046511105,"ready":true,"exists":true,"error":null}]}"#,
            serialized
        );
    }

    #[test]
    fn test_downgrade_region_reply_flags_wire() {
        // A generated encoding in the layout before the field (see the fixture's README), not a
        // capture from a release.
        let legacy: &[u8] = include_bytes!(
            "../../../../tests/compatibility/wire/downgrade_region_skip_wal_writes/legacy_downgrade_regions_reply.json"
        );
        let reply: InstructionReply = serde_json::from_slice(legacy).unwrap();
        assert_eq!(serde_json::to_vec(&reply).unwrap(), legacy);
        let replies = reply.expect_downgrade_regions_reply();
        assert!(!replies[0].has_skip_wal_writes);
        assert!(!replies[0].write_fence_unconfirmed);

        let flagged = DowngradeRegionReply {
            has_skip_wal_writes: true,
            write_fence_unconfirmed: true,
            ..replies[0].clone()
        };
        let encoded = serde_json::to_value(&flagged).unwrap();
        assert_eq!(
            encoded["has_skip_wal_writes"],
            serde_json::Value::Bool(true)
        );
        assert_eq!(
            encoded["write_fence_unconfirmed"],
            serde_json::Value::Bool(true)
        );
        #[allow(dead_code)]
        #[derive(Deserialize)]
        struct LegacyDowngradeRegionReply {
            #[serde(default)]
            region_id: RegionId,
            last_entry_id: Option<u64>,
            metadata_last_entry_id: Option<u64>,
            exists: bool,
            error: Option<InstructionError>,
        }
        serde_json::from_value::<LegacyDowngradeRegionReply>(encoded).unwrap();
    }

    #[test]
    fn test_deserialize_instruction() {
        // legacy open region instruction
        let open_region_instruction = r#"{"OpenRegion":{"region_ident":{"datanode_id":2,"table_id":1024,"region_number":1,"engine":"mito2"},"region_storage_path":"test/foo","region_options":{},"region_wal_options":{},"skip_wal_replay":false}}"#;
        let open_region_instruction: Instruction =
            serde_json::from_str(open_region_instruction).unwrap();
        let open_region = Instruction::OpenRegions(vec![OpenRegion::new(
            RegionIdent {
                datanode_id: 2,
                table_id: 1024,
                region_number: 1,
                engine: "mito2".to_string(),
            },
            "test/foo",
            HashMap::new(),
            HashMap::new(),
            false,
            None,
            RegionRequirements::empty(),
        )]);
        assert_eq!(open_region_instruction, open_region);

        // legacy close region instruction
        let close_region_instruction = r#"{"CloseRegion":{"datanode_id":2,"table_id":1024,"region_number":1,"engine":"mito2"}}"#;
        let close_region_instruction: Instruction =
            serde_json::from_str(close_region_instruction).unwrap();
        let close_region = Instruction::CloseRegions(vec![CloseRegion {
            region_ident: RegionIdent {
                datanode_id: 2,
                table_id: 1024,
                region_number: 1,
                engine: "mito2".to_string(),
            },
            owner_term: None,
        }]);
        assert_eq!(close_region_instruction, close_region);

        // legacy downgrade region instruction
        let downgrade_region_instruction = r#"{"DowngradeRegions":{"region_id":4398046511105,"flush_timeout":{"secs":1,"nanos":0}}}"#;
        let downgrade_region_instruction: Instruction =
            serde_json::from_str(downgrade_region_instruction).unwrap();
        let downgrade_region = Instruction::DowngradeRegions(vec![DowngradeRegion {
            region_id: RegionId::new(1024, 1),
            flush_timeout: Some(Duration::from_millis(1000)),
            owner_term: None,
        }]);
        assert_eq!(downgrade_region_instruction, downgrade_region);

        // legacy upgrade region instruction
        let upgrade_region_instruction = r#"{"UpgradeRegion":{"region_id":4398046511105,"last_entry_id":null,"metadata_last_entry_id":null,"replay_timeout":"1s","location_id":null,"replay_entry_id":null,"metadata_replay_entry_id":null}}"#;
        let upgrade_region_instruction: Instruction =
            serde_json::from_str(upgrade_region_instruction).unwrap();
        let upgrade_region = Instruction::UpgradeRegions(vec![UpgradeRegion {
            region_id: RegionId::new(1024, 1),
            last_entry_id: None,
            metadata_last_entry_id: None,
            replay_timeout: Duration::from_millis(1000),
            location_id: None,
            replay_entry_id: None,
            metadata_replay_entry_id: None,
            candidate_lease_id: None,
            owner_term: None,
        }]);
        assert_eq!(upgrade_region_instruction, upgrade_region);
    }

    #[test]
    fn test_upgrade_region_candidate_lease_id_json() {
        let upgrade_region = UpgradeRegion {
            region_id: RegionId::new(1024, 1),
            replay_timeout: Duration::from_millis(1000),
            candidate_lease_id: Some(7),
            ..Default::default()
        };
        let json = serde_json::to_value(&upgrade_region).unwrap();
        assert_eq!(json["candidate_lease_id"], 7);
        assert_eq!(
            serde_json::from_value::<UpgradeRegion>(json).unwrap(),
            upgrade_region
        );
    }

    #[test]
    fn test_instruction_owner_term_wire() {
        let legacy: &[u8] = include_bytes!(
            "../../../../tests/compatibility/wire/owner_term/legacy_instructions.json"
        );
        let mut instructions: Vec<Instruction> = serde_json::from_slice(legacy).unwrap();
        assert_eq!(serde_json::to_vec(&instructions).unwrap(), legacy);

        for instruction in &mut instructions {
            let owner_term = match instruction {
                Instruction::OpenRegions(regions) => &mut regions[0].owner_term,
                Instruction::CloseRegions(regions) => &mut regions[0].owner_term,
                Instruction::DowngradeRegions(regions) => &mut regions[0].owner_term,
                Instruction::UpgradeRegions(regions) => &mut regions[0].owner_term,
                _ => unreachable!(),
            };
            assert_eq!(*owner_term, None);
            *owner_term = Some(1766880000000);
        }
        let encoded = serde_json::to_value(&instructions).unwrap();
        assert_eq!(
            serde_json::from_value::<Vec<Instruction>>(encoded.clone()).unwrap(),
            instructions
        );

        // The term only adds its own key to each region.
        let mut expected: serde_json::Value = serde_json::from_slice(legacy).unwrap();
        for instruction in expected.as_array_mut().unwrap() {
            for regions in instruction.as_object_mut().unwrap().values_mut() {
                regions[0]["owner_term"] = 1766880000000u64.into();
            }
        }
        assert_eq!(encoded, expected);
        // A close instruction carried bare idents before it had a term.
        serde_json::from_value::<Vec<RegionIdent>>(encoded[1]["CloseRegions"].clone()).unwrap();
    }

    #[test]
    fn test_deserialize_instruction_reply() {
        // legacy close region reply
        let close_region_instruction_reply =
            r#"{"result":true,"error":null,"type":"close_region"}"#;
        let close_region_instruction_reply: InstructionReply =
            serde_json::from_str(close_region_instruction_reply).unwrap();
        let close_region_reply = InstructionReply::CloseRegions(SimpleReply {
            result: true,
            error: None,
        });
        assert_eq!(close_region_instruction_reply, close_region_reply);

        // legacy open region reply
        let open_region_instruction_reply = r#"{"result":true,"error":null,"type":"open_region"}"#;
        let open_region_instruction_reply: InstructionReply =
            serde_json::from_str(open_region_instruction_reply).unwrap();
        let open_region_reply = InstructionReply::OpenRegions(SimpleReply {
            result: true,
            error: None,
        });
        assert_eq!(open_region_instruction_reply, open_region_reply);

        // legacy downgrade region reply
        let downgrade_region_instruction_reply = r#"{"region_id":4398046511105,"last_entry_id":null,"metadata_last_entry_id":null,"exists":true,"error":null,"type":"downgrade_region"}"#;
        let downgrade_region_instruction_reply: InstructionReply =
            serde_json::from_str(downgrade_region_instruction_reply).unwrap();
        let downgrade_region_reply =
            InstructionReply::DowngradeRegions(DowngradeRegionsReply::new(vec![
                DowngradeRegionReply {
                    region_id: RegionId::new(1024, 1),
                    last_entry_id: None,
                    metadata_last_entry_id: None,
                    exists: true,
                    error: None,
                    has_skip_wal_writes: false,
                    write_fence_unconfirmed: false,
                },
            ]));
        assert_eq!(downgrade_region_instruction_reply, downgrade_region_reply);

        // legacy upgrade region reply
        let upgrade_region_instruction_reply = r#"{"region_id":4398046511105,"ready":true,"exists":true,"error":null,"type":"upgrade_region"}"#;
        let upgrade_region_instruction_reply: InstructionReply =
            serde_json::from_str(upgrade_region_instruction_reply).unwrap();
        let upgrade_region_reply =
            InstructionReply::UpgradeRegions(UpgradeRegionsReply::new(vec![UpgradeRegionReply {
                region_id: RegionId::new(1024, 1),
                ready: true,
                exists: true,
                error: None,
            }]));
        assert_eq!(upgrade_region_instruction_reply, upgrade_region_reply);
    }

    #[test]
    fn test_enter_staging_partition_rule_compatibility() {
        let legacy = r#"{"region_id":4398046511105,"partition_expr":"{\"Expr\":{\"lhs\":{\"Column\":\"x\"},\"op\":\"GtEq\",\"rhs\":{\"Value\":{\"Int32\":0}}}}"}"#;
        let enter: EnterStagingRegion = serde_json::from_str(legacy).unwrap();
        assert_eq!(enter.region_id, RegionId::new(1024, 1));
        assert_eq!(
            enter.partition_directive,
            StagingPartitionDirective::UpdatePartitionExpr(
                "{\"Expr\":{\"lhs\":{\"Column\":\"x\"},\"op\":\"GtEq\",\"rhs\":{\"Value\":{\"Int32\":0}}}}"
                    .to_string()
            )
        );

        let serialized = serde_json::to_string(&enter).unwrap();
        assert!(serialized.contains("\"partition_directive\":\""));
        assert!(!serialized.contains("partition_expr"));

        let reject = r#"{"region_id":4398046511105,"partition_expr":{"type":"reject_all_writes"}}"#;
        let enter: EnterStagingRegion = serde_json::from_str(reject).unwrap();
        assert_eq!(
            enter.partition_directive,
            StagingPartitionDirective::RejectAllWrites
        );
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct LegacyOpenRegion {
        region_ident: RegionIdent,
        region_storage_path: String,
        region_options: HashMap<String, String>,
    }

    #[test]
    fn test_compatible_serialize_open_region() {
        let region_ident = RegionIdent {
            datanode_id: 2,
            table_id: 1024,
            region_number: 1,
            engine: "mito2".to_string(),
        };
        let region_storage_path = "test/foo".to_string();
        let region_options = HashMap::from([
            ("a".to_string(), "aa".to_string()),
            ("b".to_string(), "bb".to_string()),
        ]);

        // Serialize a legacy OpenRegion.
        let legacy_open_region = LegacyOpenRegion {
            region_ident: region_ident.clone(),
            region_storage_path: region_storage_path.clone(),
            region_options: region_options.clone(),
        };
        let serialized = serde_json::to_string(&legacy_open_region).unwrap();

        // Deserialize to OpenRegion.
        let deserialized = serde_json::from_str(&serialized).unwrap();
        let expected = OpenRegion {
            region_ident,
            region_storage_path,
            region_options,
            region_wal_options: HashMap::new(),
            skip_wal_replay: false,
            reason: None,
            requirements: RegionRequirements::empty(),
            owner_term: None,
        };
        assert_eq!(expected, deserialized);
    }

    #[test]
    fn test_deserialize_open_region_with_legacy_region_wal_options() {
        let open_region = r#"{"region_ident":{"datanode_id":2,"table_id":1024,"region_number":1,"engine":"mito2"},"region_storage_path":"test/foo","region_options":{},"region_wal_options":{"1":"{\"wal.provider\":\"raft_engine\"}"},"skip_wal_replay":false}"#;

        let open_region: OpenRegion = serde_json::from_str(open_region).unwrap();

        assert_eq!(
            open_region.region_wal_options,
            HashMap::from([(1, WalOptions::RaftEngine)])
        );
    }

    #[test]
    fn test_serialize_open_region_with_reason_and_requirements() {
        let open_region = OpenRegion::new(
            RegionIdent {
                datanode_id: 2,
                table_id: 1024,
                region_number: 1,
                engine: "mito2".to_string(),
            },
            "test/foo",
            HashMap::new(),
            HashMap::new(),
            false,
            Some(OpenRegionReason::RegionMigration),
            RegionRequirements::object_storage(),
        );

        let serialized = serde_json::to_string(&open_region).unwrap();
        assert!(serialized.contains(r#""reason":"RegionMigration""#));
        assert!(serialized.contains(r#""object_storage":true"#));

        let deserialized: OpenRegion = serde_json::from_str(&serialized).unwrap();
        assert_eq!(Some(OpenRegionReason::RegionMigration), deserialized.reason);
        assert_eq!(
            RegionRequirements::object_storage(),
            deserialized.requirements
        );
    }

    #[test]
    fn test_flush_regions_creation() {
        let region_id = RegionId::new(1024, 1);

        // Single region sync flush
        let single_sync = FlushRegions::sync_single(region_id);
        assert_eq!(single_sync.region_ids, vec![region_id]);
        assert_eq!(single_sync.strategy, FlushStrategy::Sync);
        assert!(!single_sync.is_hint());
        assert!(single_sync.is_sync());
        assert_eq!(single_sync.error_strategy, FlushErrorStrategy::FailFast);
        assert_eq!(single_sync.reason, None);

        // Batch async flush (hint)
        let region_ids = vec![RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let batch_async = FlushRegions::async_batch(region_ids.clone());
        assert_eq!(batch_async.region_ids, region_ids);
        assert_eq!(batch_async.strategy, FlushStrategy::Async);
        assert!(batch_async.is_hint());
        assert!(!batch_async.is_sync());
        assert_eq!(batch_async.error_strategy, FlushErrorStrategy::TryAll);
        assert_eq!(batch_async.reason, None);

        // Batch sync flush
        let batch_sync = FlushRegions::sync_batch(region_ids.clone(), FlushErrorStrategy::FailFast);
        assert_eq!(batch_sync.region_ids, region_ids);
        assert_eq!(batch_sync.strategy, FlushStrategy::Sync);
        assert!(!batch_sync.is_hint());
        assert!(batch_sync.is_sync());
        assert_eq!(batch_sync.error_strategy, FlushErrorStrategy::FailFast);
        assert_eq!(batch_sync.reason, None);

        let with_reason = batch_sync.with_reason(RegionFlushReason::RemoteWalPrune);
        assert_eq!(with_reason.reason, Some(RegionFlushReason::RemoteWalPrune));
    }

    #[test]
    fn test_flush_regions_conversion() {
        let region_id = RegionId::new(1024, 1);

        let from_region_id: FlushRegions = region_id.into();
        assert_eq!(from_region_id.region_ids, vec![region_id]);
        assert_eq!(from_region_id.strategy, FlushStrategy::Sync);
        assert!(!from_region_id.is_hint());
        assert!(from_region_id.is_sync());

        // Test default construction
        let flush_regions = FlushRegions {
            region_ids: vec![region_id],
            strategy: FlushStrategy::Async,
            error_strategy: FlushErrorStrategy::TryAll,
            reason: None,
        };
        assert_eq!(flush_regions.region_ids, vec![region_id]);
        assert_eq!(flush_regions.strategy, FlushStrategy::Async);
        assert!(flush_regions.is_hint());
        assert!(!flush_regions.is_sync());
    }

    #[test]
    fn test_flush_region_reply() {
        let region_id = RegionId::new(1024, 1);

        // Successful single region reply
        let success_reply = FlushRegionReply::success_single(region_id);
        assert!(success_reply.overall_success);
        assert_eq!(success_reply.results.len(), 1);
        assert_eq!(success_reply.results[0].0, region_id);
        assert!(success_reply.results[0].1.is_ok());

        // Failed single region reply
        let error_reply = FlushRegionReply::error_single(
            region_id,
            InstructionError::legacy_internal_retryable("test error"),
        );
        assert!(!error_reply.overall_success);
        assert_eq!(error_reply.results.len(), 1);
        assert_eq!(error_reply.results[0].0, region_id);
        assert!(error_reply.results[0].1.is_err());

        // Batch reply
        let region_id2 = RegionId::new(1024, 2);
        let results = vec![
            (region_id, Ok(())),
            (
                region_id2,
                Err(InstructionError::legacy_internal_retryable("flush failed")),
            ),
        ];
        let batch_reply = FlushRegionReply::from_results(results);
        assert!(!batch_reply.overall_success);
        assert_eq!(batch_reply.results.len(), 2);
    }

    #[test]
    fn test_serialize_flush_regions_instruction() {
        let region_id = RegionId::new(1024, 1);
        let flush_regions = FlushRegions::sync_single(region_id);
        let instruction = Instruction::FlushRegions(flush_regions.clone());

        let serialized = serde_json::to_string(&instruction).unwrap();
        assert!(!serialized.contains("reason"));
        let deserialized: Instruction = serde_json::from_str(&serialized).unwrap();

        match deserialized {
            Instruction::FlushRegions(fr) => {
                assert_eq!(fr.region_ids, vec![region_id]);
                assert_eq!(fr.strategy, FlushStrategy::Sync);
                assert_eq!(fr.error_strategy, FlushErrorStrategy::FailFast);
                assert_eq!(fr.reason, None);
            }
            _ => panic!("Expected FlushRegions instruction"),
        }

        let legacy = r#"{"FlushRegions":{"region_ids":[4398046511105],"strategy":"Sync","error_strategy":"FailFast"}}"#;
        let deserialized: Instruction = serde_json::from_str(legacy).unwrap();
        match deserialized {
            Instruction::FlushRegions(fr) => {
                assert_eq!(fr.region_ids, vec![region_id]);
                assert_eq!(fr.strategy, FlushStrategy::Sync);
                assert_eq!(fr.error_strategy, FlushErrorStrategy::FailFast);
                assert_eq!(fr.reason, None);
            }
            _ => panic!("Expected FlushRegions instruction"),
        }

        let flush_regions = FlushRegions::async_batch(vec![region_id])
            .with_reason(RegionFlushReason::RemoteWalPrune);
        let instruction = Instruction::FlushRegions(flush_regions);
        let serialized = serde_json::to_string(&instruction).unwrap();
        assert!(serialized.contains(r#""reason":"RemoteWalPrune""#));
        let deserialized: Instruction = serde_json::from_str(&serialized).unwrap();
        match deserialized {
            Instruction::FlushRegions(fr) => {
                assert_eq!(fr.reason, Some(RegionFlushReason::RemoteWalPrune));
            }
            _ => panic!("Expected FlushRegions instruction"),
        }
    }

    #[test]
    fn test_serialize_flush_regions_batch_instruction() {
        let region_ids = vec![RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let flush_regions =
            FlushRegions::sync_batch(region_ids.clone(), FlushErrorStrategy::TryAll);
        let instruction = Instruction::FlushRegions(flush_regions);

        let serialized = serde_json::to_string(&instruction).unwrap();
        let deserialized: Instruction = serde_json::from_str(&serialized).unwrap();

        match deserialized {
            Instruction::FlushRegions(fr) => {
                assert_eq!(fr.region_ids, region_ids);
                assert_eq!(fr.strategy, FlushStrategy::Sync);
                assert!(!fr.is_hint());
                assert!(fr.is_sync());
                assert_eq!(fr.error_strategy, FlushErrorStrategy::TryAll);
                assert_eq!(fr.reason, None);
            }
            _ => panic!("Expected FlushRegions instruction"),
        }
    }

    #[test]
    fn test_legacy_gc_file_refs_compatibility() {
        #[derive(Debug, Deserialize)]
        struct LegacyGetFileRefs {
            query_regions: Vec<RegionId>,
            related_regions: HashMap<RegionId, HashSet<RegionId>>,
        }

        #[derive(Debug, Deserialize)]
        struct LegacyGetFileRefsReply {
            file_refs_manifest: FileRefsManifest,
            success: bool,
            error: Option<InstructionError>,
        }

        #[derive(Debug, Deserialize)]
        enum LegacyInstruction {
            GetFileRefs(LegacyGetFileRefs),
        }

        let get_file_refs = Instruction::GetFileRefs(GetFileRefs {
            query_regions: vec![RegionId::new(7, 3)],
            related_regions: HashMap::new(),
        });
        let get_file_refs_json = serde_json::to_string(&get_file_refs).unwrap();
        let legacy_get_file_refs: LegacyInstruction =
            serde_json::from_str(&get_file_refs_json).unwrap();
        let LegacyInstruction::GetFileRefs(legacy_get_file_refs) = legacy_get_file_refs;
        assert_eq!(legacy_get_file_refs.query_regions.len(), 1);
        assert!(legacy_get_file_refs.related_regions.is_empty());

        let reply = GetFileRefsReply {
            file_refs_manifest: FileRefsManifest::default(),
            success: true,
            error: None,
        };
        let reply_json = serde_json::to_string(&reply).unwrap();
        let legacy_reply: LegacyGetFileRefsReply = serde_json::from_str(&reply_json).unwrap();
        let current_reply: GetFileRefsReply = serde_json::from_str(&reply_json).unwrap();
        assert!(legacy_reply.success);
        assert!(legacy_reply.error.is_none());
        assert!(legacy_reply.file_refs_manifest.file_refs.is_empty());
        assert_eq!(current_reply, reply);

        let packed = Instruction::PackedGcRegions(PackedGcRegions {
            regions: vec![],
            packed_file_refs_manifest: PackedFileRefsManifest::default(),
            full_file_listing: false,
        });
        let packed_json = serde_json::to_string(&packed).unwrap();
        assert!(serde_json::from_str::<LegacyInstruction>(&packed_json).is_err());
    }

    #[test]
    fn test_packed_gc_regions_round_trip_is_distinct() {
        let instruction = Instruction::PackedGcRegions(PackedGcRegions {
            regions: vec![RegionId::new(7, 3)],
            packed_file_refs_manifest: PackedFileRefsManifest::default(),
            full_file_listing: true,
        });
        let serialized = serde_json::to_string(&instruction).unwrap();
        assert!(serialized.contains("PackedGcRegions"));
        assert_eq!(
            serde_json::from_str::<Instruction>(&serialized).unwrap(),
            instruction
        );
    }

    #[test]
    fn test_packed_file_refs_manifest_round_trip_and_validation() {
        let region = RegionId::new(7, 3);
        let file_id = FileId::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let mut manifest = FileRefsManifest::default();
        manifest.file_refs.insert(
            region,
            HashSet::from([
                FileRef::new(region, file_id, None),
                FileRef::new(region, file_id, Some(0)),
                FileRef::new(region, file_id, Some(u64::MAX)),
            ]),
        );
        manifest.manifest_version.insert(region, 42);
        manifest
            .cross_region_refs
            .insert(region, HashSet::from([RegionId::new(7, 4)]));
        let packed = PackedFileRefsManifest::from_manifest(&manifest);
        assert_eq!(packed.clone().into_manifest().unwrap(), manifest);
        let mut missing_files = serde_json::to_value(&packed).unwrap();
        missing_files
            .get_mut("file_refs")
            .and_then(serde_json::Value::as_object_mut)
            .and_then(|file_refs| file_refs.values_mut().next())
            .and_then(serde_json::Value::as_object_mut)
            .unwrap()
            .remove("files");
        assert!(serde_json::from_value::<PackedFileRefsManifest>(missing_files).is_err());

        let mut missing_indexed = serde_json::to_value(&packed).unwrap();
        missing_indexed
            .get_mut("file_refs")
            .and_then(serde_json::Value::as_object_mut)
            .and_then(|file_refs| file_refs.values_mut().next())
            .and_then(serde_json::Value::as_object_mut)
            .unwrap()
            .remove("indexed");
        assert!(serde_json::from_value::<PackedFileRefsManifest>(missing_indexed).is_err());

        let mut malformed = packed.clone();
        malformed.file_refs.get_mut(&region).unwrap().indexed = "!".to_string();
        let err = malformed.into_manifest().unwrap_err();
        assert!(matches!(
            &err,
            crate::error::Error::DecodePackedFileRefs { .. }
        ));
        assert!(
            err.source()
                .is_some_and(|source| source.is::<base64::DecodeError>())
        );
        assert_eq!(err.status_code(), StatusCode::Unexpected);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);

        let mut malformed = packed;
        malformed.file_refs.get_mut(&region).unwrap().indexed =
            base64::engine::general_purpose::STANDARD.encode([0; 1]);
        let err = malformed.into_manifest().unwrap_err();
        assert!(matches!(
            &err,
            crate::error::Error::InvalidPackedFileRefs { .. }
        ));
        assert!(err.source().is_none());
        assert_eq!(err.status_code(), StatusCode::Unexpected);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);
    }

    #[test]
    fn test_packed_file_refs_is_smaller_than_legacy() {
        let region = RegionId::new(7, 3);
        let mut manifest = FileRefsManifest::default();
        manifest.file_refs.insert(
            region,
            (0..500)
                .map(|i| {
                    let id =
                        FileId::parse_str(&format!("00000000-0000-0000-0000-{i:012}")).unwrap();
                    FileRef::new(region, id, None)
                })
                .collect(),
        );
        let legacy = serde_json::to_vec(&manifest).unwrap().len();
        let packed = serde_json::to_vec(&PackedFileRefsManifest::from_manifest(&manifest))
            .unwrap()
            .len();
        assert!(packed * 2 < legacy, "packed={packed}, legacy={legacy}");
    }

    #[test]
    fn test_serialize_get_file_refs_instruction_reply() {
        let mut manifest = FileRefsManifest::default();
        let r0 = RegionId::new(1024, 1);
        let r1 = RegionId::new(1024, 2);
        manifest.file_refs.insert(
            r0,
            HashSet::from([FileRef::new(r0, FileId::random(), None)]),
        );
        manifest.file_refs.insert(
            r1,
            HashSet::from([FileRef::new(r1, FileId::random(), None)]),
        );
        manifest.manifest_version.insert(r0, 10);
        manifest.manifest_version.insert(r1, 20);

        let instruction_reply = InstructionReply::GetFileRefs(GetFileRefsReply {
            file_refs_manifest: manifest,
            success: true,
            error: None,
        });

        let serialized = serde_json::to_string(&instruction_reply).unwrap();
        let deserialized = serde_json::from_str(&serialized).unwrap();

        assert_eq!(instruction_reply, deserialized);
    }
}
