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

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use common_base::memory_limit::MemoryLimit;
use common_base::readable_size::ReadableSize;
use datafusion::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use partition::expr::PartitionExpr;
use serde::{Deserialize, Serialize};
use session::context::QueryContextRef;
use store_api::storage::{CursorShard, RegionId, SequenceNumber};
use table::metadata::TableId;

use crate::error::{Error, InvalidQueryContextExtensionSnafu, Result};

pub const FLOW_INCREMENTAL_AFTER_SEQS: &str = "flow.incremental_after_seqs";
pub const FLOW_INCREMENTAL_MODE: &str = "flow.incremental_mode";
/// Opts an incremental read into comparing a row's physical sequence against the
/// [`FlowQueryExtensions::incremental_after_pieces`] cursors, which is what lets a scan split a
/// file it adopted from another region into consumed and unconsumed rows. Only Flow's
/// `sequence_range` delta sets it.
pub const FLOW_READ_ROW_SEQUENCE: &str = "flow.read_row_sequence";
pub const FLOW_RETURN_REGION_SEQ: &str = "flow.return_region_seq";
pub const FLOW_SINK_TABLE_ID: &str = "flow.sink_table_id";
/// Memory budget a Flow declares for a query it is about to run, as a decimal
/// byte count.
///
/// The process that executes the query turns this into a process-local memory
/// pool (see `query::datafusion::DatafusionQueryEngine::flow_memory_scope` for
/// the payload format and the trust boundary). The pool is nested under the
/// node-wide `query.memory_pool_size` pool, so a Flow can only use memory the
/// process could have reserved anyway, and a single over-budget Flow fails its
/// own query instead of taking the process down.
///
/// An absent key means "no budget declared" and the query runs against the
/// engine memory pool. A present key must be a positive decimal byte count
/// (optionally quoted-free, whitespace allowed): a caller that declares a bound
/// has its query refused when the value cannot be enforced, instead of running
/// unbounded and looking limited.
pub const FLOW_MAX_MEMORY_BYTES: &str = "flow.max_memory_bytes";
/// Id of the Flow that issued the query, used to tie memory-pool logs (and
/// therefore exhaustion errors) to the Flow that caused them.
pub const FLOW_ID: &str = "flow.flow_id";
/// Flow scheduler binding for the logical time of one scheduled attempt.
/// Query planning, SQL/TQL parsing, range-select rewrite and DataFusion
/// execution read this extension so `now()` is stable for the whole attempt.
pub const FLOW_SCHEDULED_TIME_MILLIS: &str = "flow.scheduled_time_millis";
/// Enable by default, set to false to explicitly disable.
pub const QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN: &str =
    "query.enable_remote_dynamic_filter_pushdown";

pub const FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY: &str = "memtable_only";
pub const FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE: &str = "sequence_range";

/// Query spill mode controlling disk manager behavior.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QuerySpillMode {
    /// Preserve DataFusion default disk manager behavior (OS temp directory).
    Default,
    /// Explicitly configure spill path, quota, and compression.
    Custom,
    /// Explicitly disable disk spilling; temporary file creation will error.
    Disabled,
}

/// Compression for spilled data files.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QuerySpillCompression {
    /// No compression (default, matches DataFusion default).
    Uncompressed,
    /// LZ4 frame compression.
    Lz4Frame,
    /// Zstandard compression.
    Zstd,
}

/// Memory pool allocation policy.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QueryMemoryPoolPolicy {
    /// Greedy first-come-first-served (default).
    Greedy,
    /// Fair divides memory available after unspillable reservations evenly among
    /// spillable reservations and may trigger earlier spills.
    Fair,
}

#[derive(Debug, Clone, Default)]
pub struct FactorizedJoinAggOptions {
    pub enabled: bool,
}

impl ConfigExtension for FactorizedJoinAggOptions {
    const PREFIX: &'static str = "factorized_join_agg";
}

impl ExtensionOptions for FactorizedJoinAggOptions {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }
    fn set(&mut self, key: &str, value: &str) -> datafusion::error::Result<()> {
        Err(datafusion::common::DataFusionError::NotImplemented(
            format!("FactorizedJoinAggOptions does not support set key: {key} with value: {value}"),
        ))
    }
    fn entries(&self) -> Vec<ConfigEntry> {
        vec![ConfigEntry {
            key: "enabled".to_string(),
            value: Some(self.enabled.to_string()),
            description: "Enable experimental factorized join aggregation",
        }]
    }
}

/// Query engine configuration options.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct QueryOptions {
    /// Parallelism of query engine. Default to 0, which implies the number of logical CPUs.
    pub parallelism: usize,
    /// Whether to allow query fallback when push down fails.
    pub allow_query_fallback: bool,
    /// Experimental: enable shape-based factorized AVG/SUM join aggregation. Default false.
    pub experimental_enable_factorized_join_agg: bool,
    /// Memory pool size for query execution. Setting it to 0 disables the limit (unbounded).
    /// Supports absolute size (e.g., "2GB") or percentage (e.g., "50%").
    /// When this limit is reached, queries will fail with ResourceExhausted error.
    pub memory_pool_size: MemoryLimit,
    /// Whether to expose per-region query load metrics.
    #[serde(skip)]
    pub enable_per_region_metrics: bool,
    /// Experimental: spill-to-disk mode.
    /// - `default`: preserve DataFusion built-in OS temp directory behavior.
    /// - `custom`: explicitly configure spill path, max directory size, and compression.
    /// - `disabled`: explicitly disable disk spilling.
    pub experimental_spill_mode: QuerySpillMode,
    /// Experimental: spill directory path. Ignored unless `experimental_spill_mode` is
    /// `"custom"`. When set, spill files are written into this directory.
    pub experimental_spill_path: Option<PathBuf>,
    /// Experimental: maximum total size of the spill directory (data written to spill files).
    /// Ignored unless `experimental_spill_mode` is `"custom"`. Default: `1GiB`.
    pub experimental_spill_max_temp_directory_size: ReadableSize,
    /// Experimental: compression algorithm applied to spilled data.
    /// Ignored unless `experimental_spill_mode` is `"custom"`. Default: `uncompressed`.
    pub experimental_spill_compression: QuerySpillCompression,
    /// Experimental: memory pool allocation policy.
    /// - `greedy`: Greedy first-come-first-served (default).
    /// - `fair`: Fair divides memory available after unspillable reservations
    ///   evenly among spillable reservations and may trigger earlier spills.
    pub experimental_memory_pool_policy: QueryMemoryPoolPolicy,
    /// Enables the experimental native PromQL execution path for compatible queries. This
    /// path currently applies only to standalone queries using in-process region transport.
    ///
    /// This is the engine-wide default. A session `SET query.experimental_native_promql = true`
    /// or a per-request `query.experimental_native_promql` option overrides it, in that order, so
    /// a `true` default routes every query natively and a `false` one still lets one query or one
    /// session ask for it. Default: `false`.
    pub experimental_native_promql: bool,
    /// Hosts that object stores built from SQL statements (`COPY`, `COPY DATABASE`,
    /// `EXPORT/IMPORT DATABASE` and external tables) may connect to. Empty means no restriction.
    pub remote_allowed_hosts: Vec<String>,
    /// Whether such an object store without credentials in its connection options may use the
    /// server's own credentials.
    pub allow_server_credentials: bool,
}

#[allow(clippy::derivable_impls)]
impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            parallelism: 0,
            allow_query_fallback: false,
            experimental_enable_factorized_join_agg: false,
            memory_pool_size: MemoryLimit::default(),
            enable_per_region_metrics: false,
            experimental_spill_mode: QuerySpillMode::Default,
            experimental_spill_path: None,
            experimental_spill_max_temp_directory_size: ReadableSize::gb(1),
            experimental_spill_compression: QuerySpillCompression::Uncompressed,
            experimental_memory_pool_policy: QueryMemoryPoolPolicy::Greedy,
            experimental_native_promql: false,
            remote_allowed_hosts: Vec::new(),
            allow_server_credentials: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowIncrementalMode {
    MemtableOnly,
    SequenceRange,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FlowQueryExtensions {
    /// Maps region id -> the number the region-keyed form of [`FLOW_INCREMENTAL_AFTER_SEQS`]
    /// states for it: the region consumed its own complete value domain.
    ///
    /// Set only for a payload that states every region as one number. A payload that states any
    /// region's cursors piece by piece is carried in [`Self::incremental_after_pieces`] instead,
    /// so a region-level number is never derived from piece cursors and no stated bound is
    /// dropped.
    pub incremental_after_seqs: Option<HashMap<u64, u64>>,
    /// Maps a region that executes a read (the holder) -> every cursor piece that read owes, each
    /// stating the region that allocated its numbers in [`CursorShard::creator`].
    ///
    /// A piece bounds the rows of the value domain [`CursorShard::partition_expr`] selects with
    /// `seq < row sequence <= until`. Set for a payload that states any holder's cursors piece by
    /// piece; a region that payload states as one number contributes its single whole-domain piece
    /// of its own ([`CursorShard::whole_domain`]). Only a physical piece read can enforce these
    /// bounds.
    pub incremental_after_pieces: Option<HashMap<u64, Vec<CursorShard>>>,
    /// Incremental read mode requested by the caller.
    pub incremental_mode: Option<FlowIncrementalMode>,
    /// Whether the read bounds rows with [`Self::incremental_after_pieces`] instead of the
    /// handle's admission barrier ([`FLOW_READ_ROW_SEQUENCE`]).
    pub read_row_sequence: bool,
    /// Whether the caller expects per-region watermark metadata in terminal metrics.
    pub return_region_seq: bool,
    /// Optional sink table id used to distinguish source scans from sink reads.
    pub sink_table_id: Option<TableId>,
}

impl FlowQueryExtensions {
    /// Parses flow-specific query extensions when any flow key is present.
    ///
    /// Returns `Ok(None)` for ordinary queries with no flow-related extensions,
    /// `Ok(Some(_))` when flow context is present and valid, and `Err(_)` when a
    /// flow-related extension is present but malformed or incomplete.
    pub fn parse_flow_extensions(extensions: &HashMap<String, String>) -> Result<Option<Self>> {
        let has_flow_context = extensions.contains_key(FLOW_INCREMENTAL_AFTER_SEQS)
            || extensions.contains_key(FLOW_INCREMENTAL_MODE)
            || extensions.contains_key(FLOW_READ_ROW_SEQUENCE)
            || extensions.contains_key(FLOW_RETURN_REGION_SEQ)
            || extensions.contains_key(FLOW_SINK_TABLE_ID);

        if !has_flow_context {
            return Ok(None);
        }

        let incremental_mode = extensions
            .get(FLOW_INCREMENTAL_MODE)
            .map(|value| match value.as_str() {
                v if v.eq_ignore_ascii_case(FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY) => {
                    Ok(FlowIncrementalMode::MemtableOnly)
                }
                v if v.eq_ignore_ascii_case(FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE) => {
                    Ok(FlowIncrementalMode::SequenceRange)
                }
                _ => Err(invalid_query_context_extension(format!(
                    "Invalid value for {}: {}",
                    FLOW_INCREMENTAL_MODE, value
                ))),
            })
            .transpose()?;

        let (incremental_after_seqs, incremental_after_pieces) = match extensions
            .get(FLOW_INCREMENTAL_AFTER_SEQS)
            .map(|value| parse_incremental_after_seqs(value.as_str()))
            .transpose()?
        {
            Some(ParsedCursors::Scalars(scalars)) => (Some(scalars), None),
            Some(ParsedCursors::Pieces(pieces)) => (None, Some(pieces)),
            None => (None, None),
        };

        let read_row_sequence = extensions
            .get(FLOW_READ_ROW_SEQUENCE)
            .map(|value| parse_bool(FLOW_READ_ROW_SEQUENCE, value.as_str()))
            .transpose()?
            .unwrap_or(false);

        let return_region_seq = extensions
            .get(FLOW_RETURN_REGION_SEQ)
            .map(|value| parse_bool(FLOW_RETURN_REGION_SEQ, value.as_str()))
            .transpose()?
            .unwrap_or(false);

        let sink_table_id = extensions
            .get(FLOW_SINK_TABLE_ID)
            .map(|value| {
                value.parse::<TableId>().map_err(|_| {
                    invalid_query_context_extension(format!(
                        "Invalid value for {}: {}",
                        FLOW_SINK_TABLE_ID, value
                    ))
                })
            })
            .transpose()?;

        if matches!(
            incremental_mode,
            Some(FlowIncrementalMode::MemtableOnly | FlowIncrementalMode::SequenceRange)
        ) {
            let mode = if incremental_mode == Some(FlowIncrementalMode::MemtableOnly) {
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY
            } else {
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE
            };
            if incremental_after_seqs.is_none() && incremental_after_pieces.is_none() {
                return Err(invalid_query_context_extension(format!(
                    "{} is required when {}={}.",
                    FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, mode
                )));
            }
            let states_a_cursor = incremental_after_seqs
                .as_ref()
                .is_some_and(|cursors| !cursors.is_empty())
                || incremental_after_pieces
                    .as_ref()
                    .is_some_and(|pieces| !pieces.is_empty());
            if !states_a_cursor {
                return Err(invalid_query_context_extension(format!(
                    "{} must not be empty when {}={}.",
                    FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, mode
                )));
            }
        }

        Ok(Some(Self {
            incremental_after_seqs,
            incremental_after_pieces,
            incremental_mode,
            read_row_sequence,
            return_region_seq,
            sink_table_id,
        }))
    }

    pub fn validate_for_scan(&self, source_region_id: RegionId) -> Result<bool> {
        if self.sink_table_id.is_some() && self.sink_table_id == Some(source_region_id.table_id()) {
            return Ok(false);
        }

        if matches!(
            self.incremental_mode,
            Some(FlowIncrementalMode::MemtableOnly | FlowIncrementalMode::SequenceRange)
        ) {
            let mode = if self.incremental_mode == Some(FlowIncrementalMode::MemtableOnly) {
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY
            } else {
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE
            };
            if !self.states_cursors() {
                return Err(invalid_query_context_extension(format!(
                    "{} is required when {}={}.",
                    FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, mode
                )));
            }

            // The region-keyed form states one number per region it read, so a region it does
            // not name has no cursor at all. The holder-keyed form states the pieces of each
            // holder that reads them, and a holder it does not name still reads: routing decides
            // which regions take part, not the payload, so that holder is lowered to an empty
            // piece map the engine refuses on the layout it holds.
            if !self.states_piece_cursors()
                && !self
                    .incremental_after_seqs
                    .as_ref()
                    .is_some_and(|cursors| cursors.contains_key(&source_region_id.as_u64()))
            {
                return Err(invalid_query_context_extension(format!(
                    "Missing region {} in {} when {}={}.",
                    source_region_id, FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, mode
                )));
            }
        }

        Ok(self.states_cursors())
    }

    /// Whether the payload states a holder's cursors piece by piece instead of as one
    /// region-level number.
    ///
    /// Such a payload states the expressions, creators and upper bounds a piece read filters
    /// rows with, and none of them survive in a request built from region-level numbers alone.
    pub fn states_piece_cursors(&self) -> bool {
        self.incremental_after_pieces.is_some()
    }

    /// Whether the payload states a cursor for any region, in either form.
    fn states_cursors(&self) -> bool {
        self.incremental_after_seqs.is_some() || self.incremental_after_pieces.is_some()
    }

    pub fn should_collect_region_watermark(&self) -> bool {
        should_collect_region_watermark(self.return_region_seq, self.states_cursors())
    }

    /// The cursor of the least advanced piece `holder` owes for the rows it allocated itself.
    ///
    /// A read of the holder's own memtables and files cannot tell which piece a row belongs to,
    /// so it has to start after the least advanced one: the highest bound would drop the rows of
    /// a piece that has not been consumed yet. The result is a lower pruning bound for the whole
    /// read, not the cursor of any row, and it is never written back as a cursor.
    ///
    /// Only the holder's own pieces state anything about those rows. Another creator's numbers
    /// were allocated in a domain the holder does not own, so they are no floor for its
    /// memtables, and a holder that states no piece of its own has no floor at all.
    pub fn own_cursor(&self, holder: RegionId) -> Option<SequenceNumber> {
        match &self.incremental_after_pieces {
            Some(holders) => holders
                .get(&holder.as_u64())?
                .iter()
                .filter(|piece| piece.creator == holder.as_u64())
                .map(|piece| piece.seq)
                .min(),
            None => self
                .incremental_after_seqs
                .as_ref()?
                .get(&holder.as_u64())
                .copied(),
        }
    }

    /// The cursor pieces `holder` reads, keyed by the region that allocated their numbers, as a
    /// scan request carries them.
    ///
    /// Only a physical piece read of an adopted file needs them: it is the only read that
    /// compares a row's number against the domain the number was allocated in. The pieces are
    /// carried as stated: the snapshot upper bound of the scanned region says nothing about the
    /// numbers another region allocated, so it must not cap their bounds. A region-keyed payload
    /// contributes one whole-domain piece of the region itself
    /// ([`CursorShard::whole_domain`]).
    ///
    /// A holder the payload does not name reads no piece. The map is then empty rather than
    /// absent: the holder still takes part in the read, and stating no piece is a claim the
    /// engine refuses on the layout it holds instead of reading the rows as already consumed.
    pub fn holder_cursor_shards(
        &self,
        holder: RegionId,
    ) -> Option<Arc<BTreeMap<u64, Vec<CursorShard>>>> {
        let holder_id = holder.as_u64();
        if let Some(holders) = &self.incremental_after_pieces {
            let mut by_creator: BTreeMap<u64, Vec<CursorShard>> = BTreeMap::new();
            for piece in holders.get(&holder_id).map(Vec::as_slice).unwrap_or(&[]) {
                by_creator
                    .entry(piece.creator)
                    .or_default()
                    .push(piece.clone());
            }
            return Some(Arc::new(by_creator));
        }
        let cursor = self
            .incremental_after_seqs
            .as_ref()?
            .get(&holder_id)
            .copied()?;
        Some(Arc::new(BTreeMap::from([(
            holder_id,
            vec![CursorShard::whole_domain(holder_id, cursor)],
        )])))
    }
}

/// Returns whether query-level remote dynamic filter propagation is enabled.
///
/// The option defaults to enabled to preserve existing behavior. Callers may set
/// `query.enable_remote_dynamic_filter_pushdown=false` in query context
/// extensions to disable FE->DN remote dynamic filter propagation for a single
/// query.
pub fn remote_dyn_filter_pushdown_enabled_from_extensions(
    extensions: &HashMap<String, String>,
) -> Result<bool> {
    extensions
        .get(QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN)
        .map(|value| parse_bool(QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN, value.as_str()))
        .transpose()
        .map(|value| value.unwrap_or(true))
}

/// Returns whether raw Flow query extensions request terminal region watermark collection.
///
/// This is only an intent/presence check for transport/scan plumbing; callers that need
/// validated Flow options must still use [`FlowQueryExtensions::parse_flow_extensions`].
pub fn should_collect_region_watermark_from_extensions(
    extensions: &HashMap<String, String>,
) -> bool {
    let return_region_seq = extensions
        .get(FLOW_RETURN_REGION_SEQ)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    let has_incremental_after_seqs = extensions.contains_key(FLOW_INCREMENTAL_AFTER_SEQS);

    should_collect_region_watermark(return_region_seq, has_incremental_after_seqs)
}

fn should_collect_region_watermark(
    return_region_seq: bool,
    has_incremental_after_seqs: bool,
) -> bool {
    return_region_seq || has_incremental_after_seqs
}

/// Version marker of the holder-keyed cursor form. A reader refuses a version it does not know,
/// and names the one it replaced: version 2 keyed its pieces by the region that allocated the
/// numbers, which is a different statement from the region that reads them.
const CURSOR_SHARD_VERSION: u64 = 3;

/// The two shapes [`FLOW_INCREMENTAL_AFTER_SEQS`] has taken, kept apart so that a region-level
/// number is never mistaken for a holder's pieces (or the reverse).
enum ParsedCursors {
    /// Region-keyed: one number per region, the region's complete value domain.
    Scalars(HashMap<u64, SequenceNumber>),
    /// Holder-keyed: at least one holder stated its cursors piece by piece.
    Pieces(HashMap<u64, Vec<CursorShard>>),
}

/// Parses [`FLOW_INCREMENTAL_AFTER_SEQS`] in every shape it has taken.
///
/// * region-keyed: `{"<region_id>": seq}` — the region consumed its own complete value domain
///   ([`CursorShard::whole_domain`]). This is what a producer that only knows a region-level
///   cursor states, and it means exactly what it always meant;
/// * holder-keyed: `{"<holder_region_id>": {"version": 3, "pieces": [{"creator": <region id>,
///   "expr": "<partition expr json>" | null, "seq": seq, "until": seq?}, ...]}}` — every cursor
///   piece the read of that holder owes, each stating the region that allocated its numbers,
///   `null` selecting that creator's complete value domain. `until` is optional, and an absent
///   key and an explicit `null` both state no upper bound.
///
/// A payload that states any holder piece by piece is read as piece cursors for all of them, so
/// no stated creator, expression or bound can be dropped on the way to a scan.
///
/// A missing or unknown `version`, an unknown or repeated field, a repeated holder or piece, a
/// piece without a creator, a non-expression `expr`, and a bound below its own cursor are
/// refused: each would otherwise silently change which rows the read delivers. A key that spells
/// an id already stated is a repeated holder, not a new one.
fn parse_incremental_after_seqs(value: &str) -> Result<ParsedCursors> {
    let wire = serde_json::from_str::<UniqueHolders>(value).map_err(|e| {
        invalid_query_context_extension(format!(
            "Invalid JSON for {}: {} ({})",
            FLOW_INCREMENTAL_AFTER_SEQS, value, e
        ))
    })?;

    let mut scalars = HashMap::with_capacity(wire.0.len());
    let mut pieces = HashMap::with_capacity(wire.0.len());
    let mut states_pieces = false;

    for (raw_holder_id, cursor) in wire.0 {
        let holder_id = raw_holder_id.parse::<u64>().map_err(|_| {
            invalid_query_context_extension(format!(
                "Invalid holder region id in {}: {}",
                FLOW_INCREMENTAL_AFTER_SEQS, raw_holder_id
            ))
        })?;

        // Both cursor forms land in `pieces`, so it remembers the ids already stated.
        if pieces.contains_key(&holder_id) {
            return Err(invalid_query_context_extension(format!(
                "Duplicate holder region id {} in {}",
                raw_holder_id, FLOW_INCREMENTAL_AFTER_SEQS
            )));
        }

        match cursor {
            WireCursor::Seq(seq) => {
                scalars.insert(holder_id, seq);
                pieces.insert(holder_id, vec![CursorShard::whole_domain(holder_id, seq)]);
            }
            WireCursor::Pieces(wire) => {
                states_pieces = true;
                pieces.insert(holder_id, holder_pieces(holder_id, wire)?);
            }
        }
    }

    Ok(if states_pieces {
        ParsedCursors::Pieces(pieces)
    } else {
        ParsedCursors::Scalars(scalars)
    })
}

/// `flow.incremental_after_seqs` as the entries it states.
///
/// A repeated holder region id has to be refused: a map keeps one of the two cursors without a
/// word, and the rows the dropped one no longer bounds are delivered again.
struct UniqueHolders(Vec<(String, WireCursor)>);

impl<'de> serde::Deserialize<'de> for UniqueHolders {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct HoldersVisitor;

        impl<'de> serde::de::Visitor<'de> for HoldersVisitor {
            type Value = UniqueHolders;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object of region id to its incremental cursor")
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                use serde::de::Error as _;

                let mut holders: Vec<(String, WireCursor)> = Vec::new();
                while let Some((holder_id, cursor)) = map.next_entry::<String, WireCursor>()? {
                    if holders.iter().any(|(seen, _)| *seen == holder_id) {
                        return Err(A::Error::custom(format!(
                            "Duplicate holder region id {} in {}",
                            holder_id, FLOW_INCREMENTAL_AFTER_SEQS
                        )));
                    }
                    holders.push((holder_id, cursor));
                }
                Ok(UniqueHolders(holders))
            }
        }

        deserializer.deserialize_map(HoldersVisitor)
    }
}

/// One holder's cursor as the extension states it: a single number for the region's complete
/// value domain, or the versioned object that names each piece.
enum WireCursor {
    Seq(SequenceNumber),
    Pieces(WireHolderPieces),
}

impl<'de> serde::Deserialize<'de> for WireCursor {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct CursorVisitor;

        impl<'de> serde::de::Visitor<'de> for CursorVisitor {
            type Value = WireCursor;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a region cursor: a sequence number or a versioned cursor object")
            }

            fn visit_u64<E>(self, seq: u64) -> std::result::Result<WireCursor, E> {
                Ok(WireCursor::Seq(seq))
            }

            fn visit_str<E>(self, seq: &str) -> std::result::Result<WireCursor, E>
            where
                E: serde::de::Error,
            {
                seq.parse::<SequenceNumber>()
                    .map(WireCursor::Seq)
                    .map_err(|_| E::custom(format!("Invalid sequence string: {seq}")))
            }

            fn visit_map<A>(self, map: A) -> std::result::Result<WireCursor, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                WireHolderPieces::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(WireCursor::Pieces)
            }
        }

        deserializer.deserialize_any(CursorVisitor)
    }
}

/// The versioned object form of one holder's cursor pieces.
struct WireHolderPieces {
    pieces: Vec<WireCursorPiece>,
}

impl<'de> serde::Deserialize<'de> for WireHolderPieces {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct HolderVisitor;

        impl<'de> serde::de::Visitor<'de> for HolderVisitor {
            type Value = WireHolderPieces;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a versioned object of the cursor pieces one region reads")
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                use serde::de::Error as _;

                let mut version = None;
                let mut pieces = None;
                while let Some(field) = map.next_key::<String>()? {
                    match field.as_str() {
                        // Read before the pieces so a payload stating the version this build
                        // replaced is named as such instead of failing on a field it does not
                        // have.
                        "version" => {
                            let stated = map.next_value::<u64>()?;
                            if version.replace(stated).is_some() {
                                return Err(A::Error::custom(
                                    "duplicate field `version` in a holder cursor object",
                                ));
                            }
                            if stated != CURSOR_SHARD_VERSION {
                                return Err(A::Error::custom(unsupported_cursor_version(stated)));
                            }
                        }
                        "pieces" => {
                            if pieces.is_some() {
                                return Err(A::Error::custom(
                                    "duplicate field `pieces` in a holder cursor object",
                                ));
                            }
                            pieces = Some(map.next_value::<Vec<WireCursorPiece>>()?);
                        }
                        other => {
                            return Err(A::Error::custom(format!(
                                "unknown field `{other}` in a holder cursor object, expected \
                                 `version` and `pieces`"
                            )));
                        }
                    }
                }

                let Some(pieces) = pieces else {
                    return Err(A::Error::custom(
                        "missing field `pieces` in a holder cursor object",
                    ));
                };
                if version.is_none() {
                    return Err(A::Error::custom(
                        "missing field `version` in a holder cursor object",
                    ));
                }
                Ok(WireHolderPieces { pieces })
            }
        }

        deserializer.deserialize_map(HolderVisitor)
    }
}

/// Names the cursor version a payload states when this build cannot read it.
fn unsupported_cursor_version(stated: u64) -> String {
    if stated == 2 {
        format!(
            "Unsupported cursor version 2 in {}: a version 2 payload keys its pieces by the \
             region that allocated the numbers, not by the region that reads them; this build \
             reads version {}, which states the creator region inside each piece",
            FLOW_INCREMENTAL_AFTER_SEQS, CURSOR_SHARD_VERSION
        )
    } else {
        format!(
            "Unsupported cursor version {} in {}: this build reads version {}",
            stated, FLOW_INCREMENTAL_AFTER_SEQS, CURSOR_SHARD_VERSION
        )
    }
}

/// One cursor piece as the extension states it.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WireCursorPiece {
    /// Region that allocated the numbers this piece bounds. Required: one holder reads pieces of
    /// several creators, so a piece cannot be attributed from the key it sits under.
    creator: RegionId,
    /// Identity of the value domain this piece selects.
    expr: WireExpr,
    seq: WireSeq,
    /// Inclusive upper bound of the piece's delta. An absent key and an explicit `null` both
    /// state no bound.
    #[serde(default)]
    until: Option<WireSeq>,
}

/// The identity of the value domain a piece selects, `null` for the region's complete value
/// domain.
///
/// The key is required and its absence is refused: it is a different statement from an explicit
/// whole-domain `null`, so it cannot be guessed.
struct WireExpr(Option<String>);

impl<'de> serde::Deserialize<'de> for WireExpr {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ExprVisitor;

        impl<'de> serde::de::Visitor<'de> for ExprVisitor {
            type Value = WireExpr;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a partition expression identity, or null for the whole value domain")
            }

            fn visit_unit<E>(self) -> std::result::Result<WireExpr, E> {
                Ok(WireExpr(None))
            }

            fn visit_str<E>(self, expr: &str) -> std::result::Result<WireExpr, E> {
                Ok(WireExpr(Some(expr.to_string())))
            }

            fn visit_string<E>(self, expr: String) -> std::result::Result<WireExpr, E> {
                Ok(WireExpr(Some(expr)))
            }
        }

        deserializer.deserialize_any(ExprVisitor)
    }
}

/// A sequence number as the extension states it: a number or its decimal string.
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum WireSeq {
    Number(u64),
    Text(String),
}

impl WireSeq {
    fn value(&self, region_id: u64) -> Result<SequenceNumber> {
        match self {
            WireSeq::Number(seq) => Ok(*seq),
            WireSeq::Text(text) => text.parse::<SequenceNumber>().map_err(|_| {
                invalid_query_context_extension(format!(
                    "Invalid sequence string in {} for region {}: {}",
                    FLOW_INCREMENTAL_AFTER_SEQS, region_id, text
                ))
            }),
        }
    }
}

/// Turns the pieces one holder's value states into the cursor pieces its read owes.
fn holder_pieces(holder_id: u64, wire: WireHolderPieces) -> Result<Vec<CursorShard>> {
    if wire.pieces.is_empty() {
        return Err(invalid_query_context_extension(format!(
            "Holder region {} states no cursor piece in {}",
            holder_id, FLOW_INCREMENTAL_AFTER_SEQS
        )));
    }

    let mut pieces = Vec::with_capacity(wire.pieces.len());
    for piece in wire.pieces {
        let creator = piece.creator;
        let creator_id = creator.as_u64();
        let seq = piece.seq.value(creator_id)?;
        let until = match piece.until {
            Some(until) => {
                let until = until.value(creator_id)?;
                if until < seq {
                    return Err(invalid_query_context_extension(format!(
                        "Invalid cursor piece in {} for region {}: upper bound {} sits below its \
                         own cursor {}, which owes no row at all",
                        FLOW_INCREMENTAL_AFTER_SEQS, creator_id, until, seq
                    )));
                }
                Some(until)
            }
            None => None,
        };
        let partition_expr = match piece.expr.0 {
            Some(expr) => Some(validate_partition_expr(creator_id, &expr)?),
            None => None,
        };
        pieces.push(match until {
            Some(until) => CursorShard::new(creator_id, partition_expr, seq).with_until(until),
            None => CursorShard::new(creator_id, partition_expr, seq),
        });
    }

    reject_repeated_pieces(holder_id, &pieces)?;
    Ok(pieces)
}

/// Two pieces of one holder that name the same creator and expression state two different
/// cursors for the same value domain, and nothing in the payload says which of them bounds a row.
fn reject_repeated_pieces(holder_id: u64, pieces: &[CursorShard]) -> Result<()> {
    let mut identities = pieces
        .iter()
        .map(|piece| (piece.creator, piece.partition_expr.as_deref()))
        .collect::<Vec<_>>();
    identities.sort_unstable();
    if let Some(repeated) = identities.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(invalid_query_context_extension(format!(
            "Holder region {} states more than one cursor of region {} for the partition \
             expression {} in {}: which of them bounds a row is ambiguous",
            holder_id,
            repeated[0].0,
            repeated[0].1.unwrap_or("null"),
            FLOW_INCREMENTAL_AFTER_SEQS
        )));
    }
    Ok(())
}

/// Checks that `expr` is a partition expression this build can read back, and returns the
/// identity to store. `store-api` cannot depend on `partition`, so this is the last place a
/// malformed expression is rejected.
fn validate_partition_expr(region_id: u64, expr: &str) -> Result<String> {
    match PartitionExpr::from_json_str(expr) {
        Ok(Some(parsed)) => Ok(parsed.as_json_str().map_err(|e| {
            invalid_query_context_extension(format!(
                "Cannot re-serialize the partition expression of region {} in {}: {}",
                region_id, FLOW_INCREMENTAL_AFTER_SEQS, e
            ))
        })?),
        Ok(None) => Err(invalid_query_context_extension(format!(
            "Invalid partition expression of region {} in {}: {} is not a partition expression",
            region_id, FLOW_INCREMENTAL_AFTER_SEQS, expr
        ))),
        Err(e) => Err(invalid_query_context_extension(format!(
            "Invalid partition expression of region {} in {}: {} ({})",
            region_id, FLOW_INCREMENTAL_AFTER_SEQS, expr, e
        ))),
    }
}

fn parse_bool(option_name: &str, value: &str) -> Result<bool> {
    match value {
        v if v.eq_ignore_ascii_case("true") => Ok(true),
        v if v.eq_ignore_ascii_case("false") => Ok(false),
        _ => Err(invalid_query_context_extension(format!(
            "Invalid value for {}: {}",
            option_name, value
        ))),
    }
}

/// Parse the scheduled time (in milliseconds since Unix epoch) from extensions.
///
/// Returns `Ok(None)` if the extension key is absent, `Ok(Some(millis))` on success,
/// or `Err` if the value is malformed.
pub fn parse_scheduled_time_millis(extensions: &HashMap<String, String>) -> Result<Option<i64>> {
    match extensions.get(FLOW_SCHEDULED_TIME_MILLIS) {
        Some(val) => val.parse::<i64>().map(Some).map_err(|_| {
            invalid_query_context_extension(format!(
                "Invalid value for {}: {}",
                FLOW_SCHEDULED_TIME_MILLIS, val
            ))
        }),
        None => Ok(None),
    }
}

/// Parse the scheduled time from extensions into a [`DateTime<Utc>`].
///
/// Returns `Ok(None)` if the extension key is absent, `Ok(Some(datetime))` on success,
/// or `Err` if the value is malformed.  Millis that produce an out-of-range timestamp are
/// also rejected.
pub fn parse_scheduled_time_datetime(
    extensions: &HashMap<String, String>,
) -> Result<Option<DateTime<Utc>>> {
    match parse_scheduled_time_millis(extensions)? {
        Some(millis) => DateTime::from_timestamp_millis(millis)
            .map(Some)
            .ok_or_else(|| {
                invalid_query_context_extension(format!(
                    "Out-of-range timestamp for {}: {} ms",
                    FLOW_SCHEDULED_TIME_MILLIS, millis
                ))
            }),
        None => Ok(None),
    }
}

/// Best-effort helper: extract scheduled time from a [`QueryContextRef`] as a [`DateTime<Utc>`].
///
/// Errors are silently swallowed, returning `None`; use [`parse_scheduled_time_datetime`]
/// at call sites that need to reject malformed scheduled time.
pub fn scheduled_time_from_ctx(query_ctx: &QueryContextRef) -> Option<DateTime<Utc>> {
    let extensions = query_ctx.extensions();
    parse_scheduled_time_datetime(&extensions).ok().flatten()
}

/// Carries the scheduled logical "now" through [`ConfigOptions::extensions`] so
/// that the distributed plan analyzer can apply it during expression
/// simplification (preventing wall-clock constant-folding of `now()`).
#[derive(Debug, Clone)]
pub(crate) struct ScheduledTimeExtension {
    pub(crate) scheduled_time: Option<DateTime<Utc>>,
}

impl ConfigExtension for ScheduledTimeExtension {
    const PREFIX: &'static str = "flow_scheduled_time";
}

impl ExtensionOptions for ScheduledTimeExtension {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> datafusion::error::Result<()> {
        Err(datafusion_common::DataFusionError::NotImplemented(format!(
            "ScheduledTimeExtension does not support set key: {key} with value: {value}"
        )))
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        vec![]
    }
}

/// Carries the native PromQL route switch a query asked for through
/// [`ConfigOptions::extensions`].
///
/// The value is resolved once per query, where the query options snapshot is applied to the
/// planning state: the request extension
/// [`NATIVE_PROMQL_EXTENSION_KEY`](crate::promql::planner::NATIVE_PROMQL_EXTENSION_KEY) over a
/// session `SET` of the same option over the engine-wide
/// [`QueryOptions::experimental_native_promql`] default. Planning and `SHOW` both read it back from
/// there, so a query that states nothing routes as the engine default says.
///
/// What it records is the *request*, not the plan the query got: planning still applies the
/// conditions that decide whether the route can be taken at all (a statement that allows query
/// fallback or one planned inside a CTE keeps the existing plan whatever this says), so `SHOW
/// query.experimental_native_promql` answers what the query asked for.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NativePromqlExtension {
    pub(crate) requested: bool,
}

impl ConfigExtension for NativePromqlExtension {
    const PREFIX: &'static str = "native_promql";
}

impl ExtensionOptions for NativePromqlExtension {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(*self)
    }

    fn set(&mut self, key: &str, value: &str) -> datafusion::error::Result<()> {
        Err(datafusion_common::DataFusionError::NotImplemented(format!(
            "NativePromqlExtension does not support set key: {key} with value: {value}"
        )))
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        vec![ConfigEntry {
            key: "requested".to_string(),
            value: Some(self.requested.to_string()),
            description: "Whether the query requests the native fused-series PromQL route",
        }]
    }
}

fn invalid_query_context_extension(reason: String) -> Error {
    InvalidQueryContextExtensionSnafu { reason }.build()
}

#[cfg(test)]
mod flow_extension_tests {
    use datatypes::value::Value;
    use partition::expr::{Operand, col as partition_col};

    use super::*;

    /// The identity of one half-open expression slice `k0 >= lo AND k0 < hi`, in the form the
    /// extension carries it.
    fn slice_expr(lo: u64, hi: u64) -> String {
        partition_col("k0")
            .gt_eq(Operand::Value(Value::UInt64(lo)))
            .and(partition_col("k0").lt(Operand::Value(Value::UInt64(hi))))
            .as_json_str()
            .unwrap()
    }

    fn parse_after_seqs(value: &str) -> Result<FlowQueryExtensions> {
        let exts = HashMap::from([(FLOW_INCREMENTAL_AFTER_SEQS.to_string(), value.to_string())]);
        Ok(FlowQueryExtensions::parse_flow_extensions(&exts)?
            .expect("the extension alone states flow context"))
    }

    fn assert_refused(value: &str) -> String {
        let err = parse_after_seqs(value).unwrap_err();
        let message = format!("{err}");
        assert!(
            message.contains(FLOW_INCREMENTAL_AFTER_SEQS),
            "{value}: {message}"
        );
        message
    }

    #[test]
    fn test_parse_flow_extensions_returns_none_for_non_flow_query() {
        let exts = HashMap::new();
        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap();

        assert_eq!(parsed, None);
    }

    #[test]
    fn test_remote_dyn_filter_pushdown_enabled_from_extensions_defaults_true() {
        assert!(remote_dyn_filter_pushdown_enabled_from_extensions(&HashMap::new()).unwrap());
    }

    #[test]
    fn test_remote_dyn_filter_pushdown_enabled_from_extensions_parses_bool() {
        let exts = HashMap::from([(
            QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN.to_string(),
            "false".to_string(),
        )]);
        assert!(!remote_dyn_filter_pushdown_enabled_from_extensions(&exts).unwrap());

        let exts = HashMap::from([(
            QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN.to_string(),
            "true".to_string(),
        )]);
        assert!(remote_dyn_filter_pushdown_enabled_from_extensions(&exts).unwrap());
    }

    #[test]
    fn test_remote_dyn_filter_pushdown_enabled_from_extensions_rejects_invalid_bool() {
        let exts = HashMap::from([(
            QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN.to_string(),
            "invalid".to_string(),
        )]);

        let err = remote_dyn_filter_pushdown_enabled_from_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN));
    }

    #[test]
    fn test_parse_flow_extensions_memtable_only_success() {
        let exts = HashMap::from([
            (
                FLOW_INCREMENTAL_MODE.to_string(),
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                r#"{"1":10,"2":20}"#.to_string(),
            ),
            (FLOW_RETURN_REGION_SEQ.to_string(), "true".to_string()),
            (FLOW_SINK_TABLE_ID.to_string(), "1024".to_string()),
        ]);

        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();
        assert_eq!(
            parsed.incremental_mode,
            Some(FlowIncrementalMode::MemtableOnly)
        );
        assert_eq!(
            parsed.incremental_after_seqs.unwrap(),
            HashMap::from([(1, 10), (2, 20)])
        );
        assert!(parsed.return_region_seq);
        assert_eq!(parsed.sink_table_id, Some(1024));
    }

    #[test]
    fn test_parse_flow_extensions_sequence_range_success() {
        let exts = HashMap::from([
            (
                FLOW_INCREMENTAL_MODE.to_string(),
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                r#"{"1":10}"#.to_string(),
            ),
        ]);

        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();
        assert_eq!(
            parsed.incremental_mode,
            Some(FlowIncrementalMode::SequenceRange)
        );
        assert_eq!(
            parsed.incremental_after_seqs,
            Some(HashMap::from([(1, 10)]))
        );
    }

    #[test]
    fn test_parse_flow_extensions_sequence_range_rejects_empty_after_seqs() {
        let exts = HashMap::from([
            (
                FLOW_INCREMENTAL_MODE.to_string(),
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
            ),
            (FLOW_INCREMENTAL_AFTER_SEQS.to_string(), "{}".to_string()),
        ]);

        let err = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_INCREMENTAL_AFTER_SEQS));
    }

    #[test]
    fn test_parse_flow_extensions_sequence_range_requires_after_seqs() {
        let exts = HashMap::from([(
            FLOW_INCREMENTAL_MODE.to_string(),
            FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
        )]);

        let err = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_INCREMENTAL_AFTER_SEQS));
    }

    #[test]
    fn test_parse_flow_extensions_mode_requires_after_seqs() {
        let exts = HashMap::from([(
            FLOW_INCREMENTAL_MODE.to_string(),
            FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string(),
        )]);

        let err = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_INCREMENTAL_AFTER_SEQS));
    }

    #[test]
    fn test_parse_flow_extensions_invalid_mode() {
        let exts = HashMap::from([(FLOW_INCREMENTAL_MODE.to_string(), "foo".to_string())]);

        let err = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_INCREMENTAL_MODE));
    }

    #[test]
    fn test_parse_flow_extensions_invalid_after_seqs_json() {
        let exts = HashMap::from([
            (
                FLOW_INCREMENTAL_MODE.to_string(),
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                "not-json".to_string(),
            ),
        ]);

        let err = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_INCREMENTAL_AFTER_SEQS));
    }

    #[test]
    fn test_parse_flow_extensions_after_seqs_string_values() {
        let exts = HashMap::from([(
            FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
            r#"{"1":"10","2":"20"}"#.to_string(),
        )]);

        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();
        assert_eq!(
            parsed.incremental_after_seqs.unwrap(),
            HashMap::from([(1, 10), (2, 20)])
        );
    }

    #[test]
    fn test_parse_flow_extensions_after_seqs_invalid_value_type() {
        let exts = HashMap::from([(
            FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
            r#"{"1":true}"#.to_string(),
        )]);

        let err = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_INCREMENTAL_AFTER_SEQS));
    }

    /// The payload a producer of holder pieces writes: the same holder map this build reads back.
    fn encode_holder_pieces(holders: &HashMap<u64, Vec<CursorShard>>) -> String {
        let encoded = holders
            .iter()
            .map(|(holder, pieces)| {
                let pieces = pieces
                    .iter()
                    .map(|piece| {
                        let mut encoded = serde_json::Map::from_iter([
                            ("creator".to_string(), serde_json::json!(piece.creator)),
                            ("expr".to_string(), serde_json::json!(piece.partition_expr)),
                            ("seq".to_string(), serde_json::json!(piece.seq)),
                        ]);
                        if let Some(until) = piece.until {
                            encoded.insert("until".to_string(), serde_json::json!(until));
                        }
                        serde_json::Value::Object(encoded)
                    })
                    .collect::<Vec<_>>();
                (
                    holder.to_string(),
                    serde_json::json!({"version": CURSOR_SHARD_VERSION, "pieces": pieces}),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        serde_json::Value::Object(encoded).to_string()
    }

    /// The payload a producer writes and the map this build reads back are one holder map:
    /// encoding these pieces and parsing them returns the same holders, creators, expressions,
    /// cursors and bounds.
    #[test]
    fn test_parse_flow_extensions_after_seqs_round_trips_the_holder_map() {
        let holders = HashMap::from([
            (
                7,
                vec![
                    CursorShard::new(7, Some(slice_expr(0, 50)), 10).with_until(20),
                    CursorShard::whole_domain(8, 3).with_until(9),
                ],
            ),
            (9, vec![CursorShard::whole_domain(8, 5)]),
        ]);

        let parsed = parse_after_seqs(&encode_holder_pieces(&holders)).unwrap();

        assert!(parsed.states_piece_cursors());
        assert_eq!(parsed.incremental_after_pieces, Some(holders));
    }

    /// The region-keyed form states a region's own complete value domain, so it decodes as the
    /// single whole-domain piece of that region it always meant.
    #[test]
    fn test_parse_flow_extensions_after_seqs_region_form_is_the_whole_domain_piece() {
        let parsed = parse_after_seqs(r#"{"7":10,"8":"20"}"#).unwrap();

        assert_eq!(
            parsed.incremental_after_seqs,
            Some(HashMap::from([(7, 10), (8, 20)]))
        );
        assert_eq!(
            parsed.incremental_after_pieces, None,
            "a region-level number is not a piece cursor"
        );
        assert!(!parsed.states_piece_cursors());
        assert_eq!(
            parsed.holder_cursor_shards(RegionId::from_u64(7)),
            Some(Arc::new(BTreeMap::from([(
                7,
                vec![CursorShard::whole_domain(7, 10)]
            )])))
        );
        assert_eq!(
            parsed.holder_cursor_shards(RegionId::from_u64(8)),
            Some(Arc::new(BTreeMap::from([(
                8,
                vec![CursorShard::whole_domain(8, 20)]
            )])))
        );
        assert_eq!(Some(10), parsed.own_cursor(RegionId::from_u64(7)));
        assert_eq!(None, parsed.own_cursor(RegionId::from_u64(9)));
        assert!(!parsed.read_row_sequence);
    }

    /// Every piece a holder states reaches its read with its own creator, expression, cursor and
    /// bound: a read that received one bound for the holder instead would deliver the rows of the
    /// pieces it dropped.
    #[test]
    fn test_parse_flow_extensions_after_seqs_keeps_every_piece() {
        let low = slice_expr(0, 50);
        let high = slice_expr(50, 100);
        let value = format!(
            r#"{{"7":{{"version":3,"pieces":[{{"creator":7,"expr":{},"seq":10,"until":20}},{{"creator":8,"expr":{},"seq":30,"until":45}},{{"creator":7,"expr":null,"seq":4}}]}}}}"#,
            serde_json::to_string(&low).unwrap(),
            serde_json::to_string(&high).unwrap()
        );

        let parsed = parse_after_seqs(&value).unwrap();

        assert_eq!(
            parsed.incremental_after_pieces,
            Some(HashMap::from([(
                7,
                vec![
                    CursorShard::new(7, Some(low), 10).with_until(20),
                    CursorShard::new(8, Some(high), 30).with_until(45),
                    CursorShard::whole_domain(7, 4),
                ]
            )]))
        );
        assert!(parsed.states_piece_cursors());
        // The holder's floor is the least advanced of its own pieces, a pruning bound only: it is
        // not the cursor of any row and not another creator's bound.
        assert_eq!(Some(4), parsed.own_cursor(RegionId::from_u64(7)));
        assert_eq!(parsed.incremental_after_seqs, None);
        assert_eq!(
            parsed.holder_cursor_shards(RegionId::from_u64(7)),
            Some(Arc::new(BTreeMap::from([
                (
                    7,
                    vec![
                        CursorShard::new(7, Some(slice_expr(0, 50)), 10).with_until(20),
                        CursorShard::whole_domain(7, 4),
                    ]
                ),
                (
                    8,
                    vec![CursorShard::new(8, Some(slice_expr(50, 100)), 30).with_until(45)]
                ),
            ])))
        );
        assert_eq!(
            parsed.holder_cursor_shards(RegionId::from_u64(9)),
            Some(Arc::new(BTreeMap::new())),
            "a holder the payload does not name reads no piece"
        );
    }

    /// A piece that states no `until` is unbounded above, and an explicit `null` states the same.
    #[test]
    fn test_parse_flow_extensions_after_seqs_piece_without_a_bound_still_reads() {
        let low = slice_expr(0, 50);
        let expected = Some(HashMap::from([(
            7,
            vec![
                CursorShard::new(7, Some(low.clone()), 10),
                CursorShard::whole_domain(8, 4),
            ],
        )]));

        for (case, until) in [("absent", ""), ("null", r#","until":null"#)] {
            let value = format!(
                r#"{{"7":{{"version":3,"pieces":[{{"creator":7,"expr":{},"seq":10{until}}},{{"creator":8,"expr":null,"seq":4}}]}}}}"#,
                serde_json::to_string(&low).unwrap()
            );

            assert_eq!(
                parse_after_seqs(&value).unwrap().incremental_after_pieces,
                expected,
                "{case}: {value}"
            );
        }
    }

    /// A bound below its own cursor owes no row at all, so the payload is a mistake rather than
    /// the empty delta it would otherwise be read as.
    #[test]
    fn test_parse_flow_extensions_after_seqs_rejects_a_bound_below_its_cursor() {
        let message = assert_refused(
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":10,"until":9}]}}"#,
        );
        assert!(message.contains("below its own cursor"), "{message}");

        // An empty delta is not inverted.
        assert!(
            parse_after_seqs(
                r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":10,"until":10}]}}"#
            )
            .is_ok()
        );
    }

    /// Two pieces of one holder that name the same creator and expression state two different
    /// cursors for the same value domain; nothing in the payload says which one bounds a row.
    #[test]
    fn test_parse_flow_extensions_after_seqs_rejects_two_cursors_for_one_expression() {
        let expr = slice_expr(0, 50);
        let value = format!(
            r#"{{"7":{{"version":3,"pieces":[{{"creator":8,"expr":{},"seq":10}},{{"creator":8,"expr":{},"seq":4}}]}}}}"#,
            serde_json::to_string(&expr).unwrap(),
            serde_json::to_string(&expr).unwrap()
        );
        let message = assert_refused(&value);
        assert!(message.contains("more than one cursor"), "{message}");

        // A whole-domain piece and an expression piece select different domains.
        assert!(
            parse_after_seqs(&format!(
                r#"{{"7":{{"version":3,"pieces":[{{"creator":8,"expr":null,"seq":10}},{{"creator":8,"expr":{},"seq":4}}]}}}}"#,
                serde_json::to_string(&slice_expr(0, 50)).unwrap()
            ))
            .is_ok()
        );
        // The same expression of two creators is two domains too: their cursors are never
        // compared, because a row's number belongs to the domain of the region that allocated it.
        assert!(
            parse_after_seqs(&format!(
                r#"{{"7":{{"version":3,"pieces":[{{"creator":8,"expr":{},"seq":10}},{{"creator":9,"expr":{},"seq":4}}]}}}}"#,
                serde_json::to_string(&slice_expr(0, 50)).unwrap(),
                serde_json::to_string(&slice_expr(0, 50)).unwrap()
            ))
            .is_ok()
        );
    }

    /// A field this build does not read may state a bound, so dropping it is refused instead of
    /// widening the read.
    #[test]
    fn test_parse_flow_extensions_after_seqs_rejects_a_field_this_build_does_not_read() {
        for value in [
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":10,"upper":20}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":10}],"until":20}}"#,
        ] {
            let message = assert_refused(value);
            assert!(message.contains("unknown field"), "{value}: {message}");
        }
    }

    /// A repeated holder region id would silently drop one of the two cursors.
    #[test]
    fn test_parse_flow_extensions_after_seqs_rejects_a_repeated_holder() {
        let message = assert_refused(r#"{"7":10,"7":20}"#);
        assert!(message.contains("Duplicate holder region id"), "{message}");
    }

    /// Two spellings of one holder region id are two entries for one holder, so the map keeps one
    /// of the two cursors: a whole-domain scalar would replace a bounded piece and deliver the
    /// rows the bound excludes.
    #[test]
    fn test_parse_flow_extensions_after_seqs_rejects_an_aliased_holder() {
        for value in [
            r#"{"7":5,"8":{"version":3,"pieces":[{"creator":8,"expr":null,"seq":2,"until":9}]},"08":2}"#,
            r#"{"7":5,"08":2,"8":{"version":3,"pieces":[{"creator":8,"expr":null,"seq":2,"until":9}]}}"#,
            r#"{"7":5,"007":2}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":2,"until":9}]},"07":5}"#,
        ] {
            let message = assert_refused(value);
            assert!(
                message.contains("Duplicate holder region id"),
                "{value}: {message}"
            );
        }

        // A padded spelling of an id no other key states stays a holder of its own, and a
        // well-formed piece cursor is still read as the bound it states.
        assert_eq!(
            parse_after_seqs(r#"{"7":5,"8":2,"09":3}"#)
                .unwrap()
                .incremental_after_seqs,
            Some(HashMap::from([(7, 5), (8, 2), (9, 3)]))
        );
        assert_eq!(
            parse_after_seqs(
                r#"{"8":{"version":3,"pieces":[{"creator":8,"expr":null,"seq":2,"until":9}]}}"#
            )
            .unwrap()
            .holder_cursor_shards(RegionId::from_u64(8)),
            Some(Arc::new(BTreeMap::from([(
                8,
                vec![CursorShard::whole_domain(8, 2).with_until(9)],
            )])))
        );
    }

    /// A repeated field is the same hazard one level down, and a map that keeps the last value
    /// would read the widest bound in the payload. Raw JSON is required to state it: an object
    /// builder would normalize the duplicate away.
    #[test]
    fn test_parse_flow_extensions_after_seqs_rejects_a_repeated_field() {
        for value in [
            // The last `until` wins in a map: 60 would widen the read past 20.
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":10,"until":20,"until":60}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":10,"seq":40}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"expr":null,"seq":10}]}}"#,
            // The last `creator` wins in a map: the piece would be attributed to the wrong
            // region and its cursor compared in the wrong domain.
            r#"{"7":{"version":3,"pieces":[{"creator":7,"creator":8,"expr":null,"seq":10}]}}"#,
            r#"{"7":{"version":3,"version":3,"pieces":[{"creator":7,"expr":null,"seq":10}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":10}],"pieces":[]}}"#,
        ] {
            let message = assert_refused(value);
            assert!(message.contains("duplicate field"), "{value}: {message}");
        }
    }

    /// A payload that states any holder piece by piece is read as piece cursors for all of them,
    /// so no stated bound is dropped and the whole request needs a piece read. A region-level
    /// number is that holder's own whole domain, not a piece of another region.
    #[test]
    fn test_parse_flow_extensions_after_seqs_mixes_forms_as_pieces() {
        let parsed = parse_after_seqs(
            r#"{"7":10,"8":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":5,"until":6}]}}"#,
        )
        .unwrap();

        assert!(parsed.states_piece_cursors());
        assert_eq!(parsed.incremental_after_seqs, None);
        assert_eq!(
            parsed.incremental_after_pieces,
            Some(HashMap::from([
                (7, vec![CursorShard::whole_domain(7, 10)]),
                (8, vec![CursorShard::whole_domain(7, 5).with_until(6)]),
            ]))
        );
        assert_eq!(Some(10), parsed.own_cursor(RegionId::from_u64(7)));
        // Holder 8 states pieces of region 7 only, so nothing bounds the rows it allocated.
        assert_eq!(None, parsed.own_cursor(RegionId::from_u64(8)));
    }

    /// Old bytes must not be reinterpreted as new semantics. A version 2 payload keyed its pieces
    /// by the region that allocated the numbers, so reading that key as the region that reads the
    /// pieces would attribute every piece to the wrong region: it is named as such. Any other
    /// version, and every shape this build cannot decode, is refused too.
    #[test]
    fn test_parse_flow_extensions_after_seqs_rejects_unknown_versions_and_shapes() {
        for value in [
            r#"{"7":{"version":2,"shards":[{"expr":null,"seq":1}]}}"#,
            r#"{"7":{"version":2,"pieces":[{"creator":7,"expr":null,"seq":1}]}}"#,
        ] {
            let message = assert_refused(value);
            assert!(message.contains("version 2"), "{value}: {message}");
            assert!(
                message.contains("keys its pieces by the region that allocated"),
                "{value}: {message}"
            );
        }

        for value in [
            r#"{"7":{"version":4,"pieces":[{"creator":7,"expr":null,"seq":1}]}}"#,
            r#"{"7":{"version":"3","pieces":[{"creator":7,"expr":null,"seq":1}]}}"#,
            r#"{"7":{"pieces":[{"creator":7,"expr":null,"seq":1}]}}"#,
            r#"{"7":{"version":3}}"#,
            r#"{"7":{"version":3,"pieces":[]}}"#,
            r#"{"7":[10]}"#,
            r#"{"7":{"version":3,"pieces":[{"seq":1}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"seq":1}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":7,"seq":1}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":"x","expr":null,"seq":1}]}}"#,
            r#"{"7":{"version":3,"pieces":["not-a-piece"]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":"not-json","seq":1}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":"","seq":1}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":1,"until":"nope"}]}}"#,
            r#"{"7":{"version":3,"pieces":[{"creator":7,"expr":null,"seq":1,"until":-1}]}}"#,
        ] {
            assert_refused(value);
        }
    }

    #[test]
    fn test_parse_flow_extensions_read_row_sequence_is_off_unless_stated() {
        assert!(!parse_after_seqs(r#"{"7":10}"#).unwrap().read_row_sequence);

        let exts = HashMap::from([
            (
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                r#"{"7":10}"#.to_string(),
            ),
            (FLOW_READ_ROW_SEQUENCE.to_string(), "TRUE".to_string()),
        ]);
        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();
        assert!(parsed.read_row_sequence);
        assert!(!parsed.states_piece_cursors());
        assert_eq!(
            parsed.holder_cursor_shards(RegionId::from_u64(7)),
            Some(Arc::new(BTreeMap::from([(
                7,
                vec![CursorShard::whole_domain(7, 10)]
            )])))
        );
    }

    #[test]
    fn test_parse_flow_extensions_rejects_an_unreadable_read_row_sequence() {
        let exts = HashMap::from([(FLOW_READ_ROW_SEQUENCE.to_string(), "maybe".to_string())]);

        let err = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_READ_ROW_SEQUENCE));
    }

    #[test]
    fn test_parse_flow_extensions_invalid_sink_table_id() {
        let exts = HashMap::from([(FLOW_SINK_TABLE_ID.to_string(), "x".to_string())]);

        let err = FlowQueryExtensions::parse_flow_extensions(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_SINK_TABLE_ID));
    }

    #[test]
    fn test_validate_for_scan_missing_source_region() {
        let source_region_id = RegionId::new(100, 2);
        let existing_region_id = RegionId::new(100, 1);
        let exts = HashMap::from([
            (
                FLOW_INCREMENTAL_MODE.to_string(),
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                format!(r#"{{"{}":10}}"#, existing_region_id.as_u64()),
            ),
        ]);

        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();
        let err = parsed.validate_for_scan(source_region_id).unwrap_err();
        assert!(format!("{err}").contains("Missing region"));
    }

    #[test]
    fn test_validate_for_scan_sink_table_excluded() {
        let source_region_id = RegionId::new(1024, 1);
        let exts = HashMap::from([
            (
                FLOW_INCREMENTAL_MODE.to_string(),
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                format!(r#"{{"{}":10}}"#, source_region_id.as_u64()),
            ),
            (FLOW_SINK_TABLE_ID.to_string(), "1024".to_string()),
        ]);

        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();
        let apply_incremental = parsed.validate_for_scan(source_region_id).unwrap();
        assert!(!apply_incremental);
    }

    #[test]
    fn test_should_collect_region_watermark_defaults_false() {
        let parsed = FlowQueryExtensions::default();
        assert!(!parsed.should_collect_region_watermark());
    }

    #[test]
    fn test_should_collect_region_watermark_true_for_return_region_seq() {
        let parsed = FlowQueryExtensions {
            return_region_seq: true,
            ..Default::default()
        };
        assert!(parsed.should_collect_region_watermark());
    }

    #[test]
    fn test_should_collect_region_watermark_true_for_incremental_query() {
        let parsed = FlowQueryExtensions {
            incremental_after_seqs: Some(HashMap::from([(1, 10)])),
            ..Default::default()
        };
        assert!(parsed.should_collect_region_watermark());
    }

    #[test]
    fn test_should_collect_region_watermark_true_for_piece_cursors() {
        let parsed = FlowQueryExtensions {
            incremental_after_pieces: Some(HashMap::from([(
                1,
                vec![CursorShard::whole_domain(1, 10)],
            )])),
            ..Default::default()
        };
        assert!(parsed.should_collect_region_watermark());
    }

    /// The holder-keyed form states the pieces of the holders that read them, and routing decides
    /// which regions take part: a region it does not name still reads, so validating it is not an
    /// error. The region-keyed form does state every region it reads, and it is refused there.
    #[test]
    fn test_validate_for_scan_reads_the_holder_form() {
        let source_region_id = RegionId::new(100, 1);
        let other_region_id = RegionId::new(100, 2);
        let exts = HashMap::from([
            (
                FLOW_INCREMENTAL_MODE.to_string(),
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                format!(
                    r#"{{"{}":{{"version":3,"pieces":[{{"creator":{},"expr":null,"seq":10,"until":20}}]}}}}"#,
                    source_region_id.as_u64(),
                    source_region_id.as_u64()
                ),
            ),
        ]);
        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();

        assert!(parsed.states_piece_cursors());
        assert_eq!(parsed.incremental_after_seqs, None);
        assert!(parsed.validate_for_scan(source_region_id).unwrap());
        assert!(
            parsed.validate_for_scan(other_region_id).unwrap(),
            "a region the holder-keyed form does not name still reads"
        );

        let scalar_exts = HashMap::from([
            (
                FLOW_INCREMENTAL_MODE.to_string(),
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                format!(r#"{{"{}":10}}"#, source_region_id.as_u64()),
            ),
        ]);
        let scalar = FlowQueryExtensions::parse_flow_extensions(&scalar_exts)
            .unwrap()
            .unwrap();
        let err = scalar.validate_for_scan(other_region_id).unwrap_err();
        assert!(format!("{err}").contains("Missing region"));
    }

    #[test]
    fn test_should_collect_region_watermark_from_extensions() {
        let exts = HashMap::from([(FLOW_RETURN_REGION_SEQ.to_string(), "true".to_string())]);
        assert!(should_collect_region_watermark_from_extensions(&exts));

        let exts = HashMap::from([(
            FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
            r#"{"1":10}"#.to_string(),
        )]);
        assert!(should_collect_region_watermark_from_extensions(&exts));

        let exts = HashMap::from([(FLOW_RETURN_REGION_SEQ.to_string(), "false".to_string())]);
        assert!(!should_collect_region_watermark_from_extensions(&exts));
        assert!(!should_collect_region_watermark_from_extensions(
            &HashMap::new()
        ));
    }

    #[test]
    fn test_parse_flow_extensions_return_region_seq_only_returns_some() {
        let exts = HashMap::from([(FLOW_RETURN_REGION_SEQ.to_string(), "true".to_string())]);

        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();

        assert!(parsed.return_region_seq);
    }

    #[test]
    fn test_parse_flow_extensions_sink_table_only_returns_some() {
        let exts = HashMap::from([(FLOW_SINK_TABLE_ID.to_string(), "1024".to_string())]);

        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();

        assert_eq!(parsed.sink_table_id, Some(1024));
    }

    #[test]
    fn test_parse_flow_extensions_incremental_after_seqs_only_returns_some() {
        let exts = HashMap::from([(
            FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
            r#"{"1":10}"#.to_string(),
        )]);

        let parsed = FlowQueryExtensions::parse_flow_extensions(&exts)
            .unwrap()
            .unwrap();

        assert_eq!(
            parsed.incremental_after_seqs,
            Some(HashMap::from([(1, 10)]))
        );
    }

    // --- scheduled time helper tests ---

    #[test]
    fn test_parse_scheduled_time_millis_absent() {
        let exts = HashMap::new();
        assert_eq!(parse_scheduled_time_millis(&exts).unwrap(), None);
    }

    #[test]
    fn test_parse_scheduled_time_millis_valid() {
        let exts = HashMap::from([(
            FLOW_SCHEDULED_TIME_MILLIS.to_string(),
            "1700000000000".to_string(),
        )]);
        assert_eq!(
            parse_scheduled_time_millis(&exts).unwrap(),
            Some(1700000000000)
        );
    }

    #[test]
    fn test_parse_scheduled_time_millis_malformed() {
        let exts = HashMap::from([(
            FLOW_SCHEDULED_TIME_MILLIS.to_string(),
            "not-a-number".to_string(),
        )]);
        let err = parse_scheduled_time_millis(&exts).unwrap_err();
        assert!(format!("{err}").contains(FLOW_SCHEDULED_TIME_MILLIS));
    }

    #[test]
    fn test_parse_scheduled_time_datetime_valid() {
        let exts = HashMap::from([(
            FLOW_SCHEDULED_TIME_MILLIS.to_string(),
            "1700000000000".to_string(),
        )]);
        let dt = parse_scheduled_time_datetime(&exts).unwrap().unwrap();
        assert_eq!(dt.timestamp_millis(), 1700000000000);
    }

    #[test]
    fn test_parse_scheduled_time_datetime_negative_millis() {
        let exts = HashMap::from([(FLOW_SCHEDULED_TIME_MILLIS.to_string(), "-1".to_string())]);
        let dt = parse_scheduled_time_datetime(&exts).unwrap().unwrap();
        assert_eq!(dt.timestamp_millis(), -1);
    }

    #[test]
    fn test_parse_scheduled_time_datetime_out_of_range() {
        // i64::MAX millis is well beyond representable chrono::DateTime range
        let exts = HashMap::from([(FLOW_SCHEDULED_TIME_MILLIS.to_string(), i64::MAX.to_string())]);
        let err = parse_scheduled_time_datetime(&exts).unwrap_err();
        assert!(format!("{err}").contains("Out-of-range"));
    }
}

#[cfg(test)]
mod query_options_tests {
    use super::*;

    #[test]
    fn test_parse_spill_options_from_toml() {
        let toml_str = r#"
experimental_spill_mode = "custom"
experimental_spill_path = "/tmp/spill"
experimental_spill_max_temp_directory_size = "50GiB"
experimental_spill_compression = "zstd"
experimental_memory_pool_policy = "fair"
"#;
        let opts: QueryOptions = toml::from_str(toml_str).unwrap();
        assert_eq!(opts.experimental_spill_mode, QuerySpillMode::Custom);
        assert_eq!(
            opts.experimental_spill_path,
            Some(PathBuf::from("/tmp/spill"))
        );
        assert_eq!(
            opts.experimental_spill_max_temp_directory_size,
            ReadableSize::gb(50)
        );
        assert_eq!(
            opts.experimental_spill_compression,
            QuerySpillCompression::Zstd
        );
        assert_eq!(
            opts.experimental_memory_pool_policy,
            QueryMemoryPoolPolicy::Fair
        );
    }

    /// The native PromQL route is opt-in: a query that states nothing keeps the plan the
    /// existing planner builds.
    ///
    /// The per-request `query.experimental_native_promql` extension is read by
    /// `query::promql::planner::native::native_promql_requested`; this default is the other
    /// half of that gate today, and it becomes the only gate for a query that states nothing
    /// once #10262 lands. Flipping it would expose the native route to every query that sets
    /// the extension.
    #[test]
    fn test_native_promql_is_off_by_default() {
        assert!(!QueryOptions::default().experimental_native_promql);
    }

    #[test]
    fn test_parse_invalid_spill_option_values() {
        for toml_str in [
            r#"experimental_spill_mode = "invalid""#,
            r#"experimental_spill_compression = "gzip""#,
            r#"experimental_memory_pool_policy = "none""#,
        ] {
            assert!(
                toml::from_str::<QueryOptions>(toml_str).is_err(),
                "{toml_str}"
            );
        }
    }
}
