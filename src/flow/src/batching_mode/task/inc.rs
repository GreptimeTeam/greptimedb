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

use std::collections::BTreeMap;
use std::sync::Arc;

use common_error::ext::BoxedError;
use common_telemetry::debug;
use common_telemetry::tracing::warn;
use datafusion_expr::{DmlStatement, LogicalPlan};
use query::QueryEngineRef;
use query::options::{
    FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY,
    FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE, FLOW_READ_ROW_SEQUENCE, FLOW_RETURN_REGION_SEQ,
    FLOW_SINK_TABLE_ID,
};
use snafu::ResultExt;
use store_api::mito_engine_options::PRESERVE_ROW_SEQUENCE;
use store_api::storage::CursorShard;
use table::metadata::TableId;

use crate::Error;
use crate::batching_mode::state::CheckpointMode;
use crate::batching_mode::table_creator::QueryType;
use crate::batching_mode::task::{BatchingTask, FencedShard};
use crate::batching_mode::utils::{
    analyze_incremental_aggregate_plan, get_table_info_df_schema,
    rewrite_incremental_aggregate_with_sink_merge,
};
use crate::error::{ExternalSnafu, InvalidQuerySnafu, UnexpectedSnafu};

impl BatchingTask {
    async fn sink_table_id(&self) -> Result<TableId, Error> {
        let table = self
            .config
            .catalog_manager
            .table(
                &self.config.sink_table_name[0],
                &self.config.sink_table_name[1],
                &self.config.sink_table_name[2],
                None,
            )
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?
            .ok_or_else(|| {
                UnexpectedSnafu {
                    reason: format!(
                        "Flow {} cannot build incremental extensions because sink table {:?} was not found",
                        self.config.flow_id, self.config.sink_table_name
                    ),
                }
                .build()
            })?;
        Ok(table.table_info().table_id())
    }

    /// Whether every source table provably supports exact sequence-range
    /// scans: it must be the canonical mito engine and declare the
    /// `preserve_row_sequence` capability (a mito region option enforced to
    /// require append-only mode). When the capability is unknown — a source
    /// table that cannot be resolved, is not the mito engine, or lacks the
    /// option — this returns `false` so the caller keeps the historical
    /// `memtable_only` mode instead of upgrading.
    pub async fn sequence_range_capable(&self) -> Result<bool, Error> {
        for name in &self.config.source_table_names {
            let table = match self
                .config
                .catalog_manager
                .table(&name[0], &name[1], &name[2], None)
                .await
            {
                Ok(Some(table)) => table,
                Ok(None) => {
                    return Err(UnexpectedSnafu {
                        reason: format!(
                            "Flow {} source table {} not found for sequence_range capability check",
                            self.config.flow_id,
                            name.join(".")
                        ),
                    }
                    .build());
                }
                Err(err) => Err(BoxedError::new(err)).context(ExternalSnafu)?,
            };

            let info = table.table_info();
            let preserves = info.meta.engine == "mito"
                && info
                    .meta
                    .options
                    .extra_options
                    .get(PRESERVE_ROW_SEQUENCE)
                    .is_some_and(|value| value.eq_ignore_ascii_case("true"));
            if !preserves {
                return Ok(false);
            }
        }
        Ok(!self.config.source_table_names.is_empty())
    }

    /// For incremental-mode SQL queries, attempt to prepare an executable plan
    /// that is safe for incremental scan extensions.
    ///
    /// Returns `Some(plan)` when incremental extensions are safe. For an
    /// incremental-delta query, `None` means the caller must not execute the
    /// original plan without incremental extensions, because that would become
    /// an unfiltered full snapshot; the caller should restore the dirty signal
    /// and skip the current round instead. The returned plan may be either a
    /// rewritten delta-LEFT-JOIN-sink merge plan or the original plan. In
    /// particular, plain GROUP BY queries with no aggregate merge columns are
    /// incremental safe without a rewrite, so they return `Some(original_plan)`.
    pub(super) async fn prepare_plan_for_incremental(
        &self,
        engine: &QueryEngineRef,
        plan: &LogicalPlan,
    ) -> Result<Option<LogicalPlan>, Error> {
        let is_incremental_sql = {
            let state = self.state.read().unwrap();
            if state.is_incremental_disabled() {
                return Ok(None);
            }
            state.checkpoint_mode() == CheckpointMode::Incremental
                && matches!(self.config.query_type, QueryType::Sql)
        };

        if !is_incremental_sql {
            return Ok(None);
        }

        // Extract inner query plan from the DML wrapper.
        // Non-DML or non-SQL plans bypass the rewrite and keep checkpoint mode;
        // non-aggregate TQL or non-INSERT plans do not need incremental scan extensions.
        let inner_plan = match plan {
            LogicalPlan::Dml(dml) => dml.input.as_ref().clone(),
            _ => return Ok(None),
        };

        // Analyze the plan for incremental rewritability.
        // Incremental reads currently require aggregate / group-by plans that
        // can be rewritten into a delta-left-join-sink merge. Non-aggregate SQL
        // (projection, filter, or other non-aggregate shapes) stays full-snapshot
        // until separately supported, and incremental mode is permanently
        // disabled for this flow.
        let Some(analysis) = analyze_incremental_aggregate_plan(&inner_plan)? else {
            warn!(
                "Flow {} incremental mode but plan is not an aggregate query; \
                 permanently disabling incremental for this flow",
                self.config.flow_id
            );
            if self.config.exact_sequence_range_required {
                return Err(UnexpectedSnafu {
                    reason: format!(
                        "Flow {} requires exact sequence-range reads, but its incremental plan is unsupported",
                        self.config.flow_id
                    ),
                }
                .build());
            }
            self.state.write().unwrap().disable_incremental();
            return Ok(None);
        };

        if !analysis.unsupported_exprs.is_empty() {
            warn!(
                "Flow {} incremental aggregate contains unsupported expressions {:?}; \
                 permanently disabling incremental for this flow",
                self.config.flow_id, analysis.unsupported_exprs
            );
            if self.config.exact_sequence_range_required {
                return Err(UnexpectedSnafu {
                    reason: format!(
                        "Flow {} requires exact sequence-range reads, but its incremental aggregate is unsupported: {:?}",
                        self.config.flow_id, analysis.unsupported_exprs
                    ),
                }
                .build());
            }
            self.state.write().unwrap().disable_incremental();
            return Ok(None);
        }

        // Plain GROUP BY without aggregate expressions has no values to
        // merge between delta and sink. The incremental delta scan emits
        // changed groups, and sink primary-key write semantics make this
        // idempotent; no explicit left-join rewrite is needed.
        if analysis.merge_columns.is_empty() {
            return Ok(Some(plan.clone()));
        }

        // Fetch sink table for the merge rewrite.
        // Transient errors (catalog, schema, filter, or rewrite) should not
        // permanently disable incremental mode. They also must not execute the
        // original plan without incremental extensions, because that would be an
        // unfiltered full snapshot. The caller will restore the dirty signal and
        // skip this round while keeping incremental retryable.
        let sink_table = match get_table_info_df_schema(
            self.config.catalog_manager.clone(),
            self.config.sink_table_name.clone(),
        )
        .await
        {
            Ok((table, _)) => table,
            Err(err) => {
                warn!(
                    "Flow {} failed to fetch sink table for incremental rewrite; \
                     skipping this round to avoid unfiltered full snapshot: {:?}",
                    self.config.flow_id, err
                );
                return Ok(None);
            }
        };
        let rewritten_inner = match rewrite_incremental_aggregate_with_sink_merge(
            &inner_plan,
            &analysis,
            engine,
            sink_table,
            &self.config.sink_table_name,
            None,
        )
        .await
        {
            Ok(plan) => plan,
            Err(err) => {
                warn!(
                    "Flow {} failed to rewrite incremental aggregate with sink merge; \
                     skipping this round to avoid unfiltered full snapshot: {:?}",
                    self.config.flow_id, err
                );
                return Ok(None);
            }
        };

        // Reconstruct DML plan with the rewritten inner plan
        let rewritten = match plan {
            LogicalPlan::Dml(dml) => LogicalPlan::Dml(DmlStatement::new(
                dml.table_name.clone(),
                dml.target.clone(),
                dml.op.clone(),
                Arc::new(rewritten_inner),
            )),
            _ => unreachable!("already matched Dml above"),
        };

        debug!(
            "Flow {} rewrote incremental SQL aggregate query with sink merge",
            self.config.flow_id
        );

        Ok(Some(rewritten))
    }

    pub(super) async fn build_flow_query_extensions(
        &self,
        incremental_safe: bool,
        can_advance_checkpoints: bool,
    ) -> Result<Vec<(&'static str, String)>, Error> {
        let mut extensions = vec![("flow.return_region_seq", "true".to_string())];

        let incremental_checkpoints_json = {
            let state = self.state.read().unwrap();
            if incremental_safe
                && can_advance_checkpoints
                && !state.is_incremental_disabled()
                && state.checkpoint_mode() == CheckpointMode::Incremental
                && !state.checkpoints().is_empty()
            {
                Some(serde_json::to_string(state.checkpoints()).map_err(|err| {
                    UnexpectedSnafu {
                        reason: format!("Failed to serialize checkpoint map: {err}"),
                    }
                    .build()
                })?)
            } else {
                None
            }
        };

        if let Some(checkpoints_json) = incremental_checkpoints_json {
            // Select `sequence_range` only when every append-only source table
            // proves the `preserve_row_sequence` capability; otherwise retain
            // the historical `memtable_only` mode. The `sequence_range` scan
            // keeps SSTs and reads the exact (checkpoint, scan-open snapshot]
            // row-level delta; the engine fails closed when the capability
            // does not hold at scan time.
            let capable = match self.sequence_range_capable().await {
                Ok(capable) => capable,
                Err(err) => {
                    if self.config.exact_sequence_range_required {
                        return Err(err);
                    }
                    false
                }
            };
            if self.config.exact_sequence_range_required && !capable {
                return Err(UnexpectedSnafu {
                    reason: format!(
                        "Flow {} requires exact sequence-range reads, but source capability was revoked",
                        self.config.flow_id
                    ),
                }
                .build());
            }
            let sink_table_id = self.sink_table_id().await?;
            let incremental_mode = if capable {
                debug!(
                    "Flow {} selected sequence_range incremental mode",
                    self.config.flow_id
                );
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE
            } else {
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY
            };
            extensions.push((FLOW_SINK_TABLE_ID, sink_table_id.to_string()));
            extensions.push((FLOW_INCREMENTAL_MODE, incremental_mode.to_string()));
            extensions.push((FLOW_INCREMENTAL_AFTER_SEQS, checkpoints_json));
            return Ok(extensions);
        }

        // A full or bootstrap round reads every row its windows select, so it states no cursor of its
        // own. It is still read by its row sequences when the source proves them: that is what makes
        // the round report the boundaries each holder covered instead of bounding them, so a round
        // with no cursor to state — a bootstrap, or a task restored with no map — still reports the
        // ones the engine derives from the rows it delivers.
        if self.proves_physical_sequence_read().await? {
            extensions.push((FLOW_READ_ROW_SEQUENCE, "true".to_string()));
        }

        Ok(extensions)
    }

    /// Whether every source table proves the physical-sequence read this task would state.
    ///
    /// A flow that requires an exact read fails instead of reading approximately.
    async fn proves_physical_sequence_read(&self) -> Result<bool, Error> {
        match self.sequence_range_capable().await {
            Ok(capable) => Ok(capable),
            Err(err) => {
                if self.config.exact_sequence_range_required {
                    return Err(err);
                }
                Ok(false)
            }
        }
    }

    /// The extensions of a caller-fenced incremental delta over exactly `shards`.
    ///
    /// The caller states the fence itself, so nothing here is read from the task's checkpoints or
    /// from the previous round's deliveries: a shard is neither supplemented from a watermark nor
    /// replaced by a region-level cursor. A flow whose source tables cannot prove an exact
    /// sequence-range read yields `None`, which means the round is not dispatched at all.
    pub(super) async fn build_shard_fenced_extensions(
        &self,
        shards: &[FencedShard],
    ) -> Result<Option<Vec<(&'static str, String)>>, Error> {
        if shards.is_empty() {
            return Ok(None);
        }

        // The physical row sequence is the only form that decides a row against the shard its
        // creator numbered; without the capability the round cannot be read exactly, and reading
        // it approximately would state a delivery the caller never fenced.
        let capable = match self.sequence_range_capable().await {
            Ok(capable) => capable,
            Err(err) => {
                if self.config.exact_sequence_range_required {
                    return Err(err);
                }
                false
            }
        };
        if !capable {
            return Ok(None);
        }

        // The fence states one range per `(creator, expression)`: a shard fenced at two ranges in
        // one round is two statements about the same rows with nothing to fold them by, and a
        // whole-domain shard beside a finer one of the same creator leaves no row the finer shard
        // decides alone. Both are refused before anything is dispatched.
        let mut by_creator: BTreeMap<u64, BTreeMap<Option<String>, (u64, u64)>> = BTreeMap::new();
        for shard in shards {
            if shard.until < shard.after {
                return InvalidQuerySnafu {
                    reason: format!(
                        "Flow {} fenced shard of region {} creator {} states an upper bound {} below its own cursor {}",
                        self.config.flow_id,
                        shard.scanned_region,
                        shard.creator,
                        shard.until,
                        shard.after
                    ),
                }
                .fail();
            }
            let stated = by_creator
                .entry(shard.creator)
                .or_default()
                .entry(shard.partition_expr.clone())
                .or_insert((shard.after, shard.until));
            if *stated != (shard.after, shard.until) {
                return InvalidQuerySnafu {
                    reason: format!(
                        "Flow {} fences two different ranges of creator {} expression {}: ({}, {}] and ({}, {}]",
                        self.config.flow_id,
                        shard.creator,
                        shard.partition_expr.as_deref().unwrap_or("whole domain"),
                        stated.0,
                        stated.1,
                        shard.after,
                        shard.until
                    ),
                }
                .fail();
            }
        }
        for (creator, stated) in &by_creator {
            if stated.len() > 1 && stated.contains_key(&None) {
                return InvalidQuerySnafu {
                    reason: format!(
                        "Flow {} fences both the whole domain and a finer shard of creator {}; a whole-domain shard selects every row, so the finer one decides nothing alone",
                        self.config.flow_id, creator
                    ),
                }
                .fail();
            }
        }

        // The payload is filed under each holder that reads the shard, and each entry names the
        // region that allocated the numbers it bounds: one creator's fence stated for two
        // holders reaches both of them, and neither has to know about the other's copy.
        let mut cursor_shards: BTreeMap<u64, Vec<CursorShard>> = BTreeMap::new();
        for shard in shards {
            let held = cursor_shards.entry(shard.scanned_region).or_default();
            if !held.iter().any(|stated| {
                stated.creator == shard.creator && stated.partition_expr == shard.partition_expr
            }) {
                held.push(
                    CursorShard::new(shard.creator, shard.partition_expr.clone(), shard.after)
                        .with_until(shard.until),
                );
            }
        }
        let after_seqs = incremental_after_shards_payload(&cursor_shards).map_err(|err| {
            UnexpectedSnafu {
                reason: format!(
                    "Flow {} failed to serialize its fenced shard cursors: {err}",
                    self.config.flow_id
                ),
            }
            .build()
        })?;
        let sink_table_id = self.sink_table_id().await?;

        Ok(Some(vec![
            (FLOW_RETURN_REGION_SEQ, "true".to_string()),
            (FLOW_SINK_TABLE_ID, sink_table_id.to_string()),
            // The exact mode, not a shard-specific one, is what states that these cursors bound
            // rows: a reader that does not know a private mode value fails the whole request,
            // while a fence it cannot enforce would silently be read as a plain delta.
            (
                FLOW_INCREMENTAL_MODE,
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
            ),
            (FLOW_READ_ROW_SEQUENCE, "true".to_string()),
            (FLOW_INCREMENTAL_AFTER_SEQS, after_seqs),
        ]))
    }
}

/// The cursor version [`incremental_after_shards_payload`] writes. It mirrors the private
/// `CURSOR_SHARD_VERSION` of `query::options`, whose parser refuses a version it does not know.
const CURSOR_SHARD_VERSION: u64 = 3;

/// Writes [`FLOW_INCREMENTAL_AFTER_SEQS`]: per holder region, the cursor shards the read of that
/// holder owes, each naming the region that allocated the numbers it bounds.
fn incremental_after_shards_payload(
    shards: &BTreeMap<u64, Vec<CursorShard>>,
) -> serde_json::Result<String> {
    #[derive(serde::Serialize)]
    struct Payload<'a> {
        version: u64,
        shards: Vec<Shard<'a>>,
    }

    #[derive(serde::Serialize)]
    struct Shard<'a> {
        creator: u64,
        expr: Option<&'a str>,
        seq: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        until: Option<u64>,
    }

    let payload = shards
        .iter()
        .map(|(holder_id, shards)| {
            let payload = Payload {
                version: CURSOR_SHARD_VERSION,
                shards: shards
                    .iter()
                    .map(|shard| Shard {
                        creator: shard.creator,
                        expr: shard.partition_expr.as_deref(),
                        seq: shard.seq,
                        until: shard.until,
                    })
                    .collect(),
            };
            (*holder_id, payload)
        })
        .collect::<BTreeMap<_, _>>();

    serde_json::to_string(&payload)
}
