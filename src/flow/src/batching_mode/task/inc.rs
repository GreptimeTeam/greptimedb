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
use common_recordbatch::adapter::PieceWatermark;
use common_telemetry::debug;
use common_telemetry::tracing::warn;
use datafusion_expr::{DmlStatement, LogicalPlan};
use query::QueryEngineRef;
use query::options::{
    FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY,
    FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE, FLOW_READ_ROW_SEQUENCE, FLOW_SINK_TABLE_ID,
    incremental_after_shards_payload,
};
use snafu::ResultExt;
use store_api::mito_engine_options::PRESERVE_ROW_SEQUENCE;
use store_api::storage::CursorShard;
use table::metadata::TableId;

use crate::Error;
use crate::batching_mode::state::CheckpointMode;
use crate::batching_mode::table_creator::QueryType;
use crate::batching_mode::task::BatchingTask;
use crate::batching_mode::utils::{
    analyze_incremental_aggregate_plan, get_table_info_df_schema,
    rewrite_incremental_aggregate_with_sink_merge,
};
use crate::error::{ExternalSnafu, UnexpectedSnafu};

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

        let incremental_checkpoints = {
            let state = self.state.read().unwrap();
            if incremental_safe
                && can_advance_checkpoints
                && !state.is_incremental_disabled()
                && state.checkpoint_mode() == CheckpointMode::Incremental
                && !state.checkpoints().is_empty()
            {
                Some(state.checkpoints().clone())
            } else {
                None
            }
        };

        if let Some(checkpoints) = incremental_checkpoints {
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
            let piece_payload = if capable {
                // A physical piece read is the only read that bounds a file another region
                // adopted by the pieces its holders state; a region-level number cannot.
                self.piece_cursor_payload(&checkpoints)?
            } else {
                None
            };
            let after_seqs = match piece_payload {
                Some(payload) => {
                    extensions.push((FLOW_READ_ROW_SEQUENCE, "true".to_string()));
                    payload
                }
                None => serde_json::to_string(&checkpoints).map_err(|err| {
                    UnexpectedSnafu {
                        reason: format!("Failed to serialize checkpoint map: {err}"),
                    }
                    .build()
                })?,
            };
            extensions.push((FLOW_INCREMENTAL_AFTER_SEQS, after_seqs));
        }

        Ok(extensions)
    }

    /// The piece payload of the next delta, when the execution that ran the previous one stated
    /// what it delivered piece by piece.
    fn piece_cursor_payload(
        &self,
        checkpoints: &BTreeMap<u64, u64>,
    ) -> Result<Option<String>, Error> {
        let Some(watermarks) = self
            .execution
            .as_ref()
            .and_then(|execution| execution.piece_watermarks(self))
        else {
            return Ok(None);
        };
        match piece_cursor_shards(checkpoints, &watermarks) {
            Some(shards) => {
                let payload = incremental_after_shards_payload(&shards).map_err(|err| {
                    UnexpectedSnafu {
                        reason: format!("Failed to serialize piece cursors: {err}"),
                    }
                    .build()
                })?;
                Ok(Some(payload))
            }
            None => Ok(None),
        }
    }
}

/// The cursor pieces a delta reads with, grouped by the region that allocated the rows'
/// sequences.
///
/// A piece is filed under its creator because that is the region a scan compares a row's number
/// against, whichever holder it reads the row from, and under the holder-side expression the
/// rows were held in. Two holders stating different cursors of one `(creator, expression)` piece
/// keep the least advanced one: a row above it is a row no holder proved consumed, and skipping
/// it is the only way to lose it. A checkpointed region the watermarks never name as a creator
/// keeps the whole-domain piece its region-keyed checkpoint stated.
fn piece_cursor_shards(
    checkpoints: &BTreeMap<u64, u64>,
    watermarks: &[PieceWatermark],
) -> Option<BTreeMap<u64, Vec<CursorShard>>> {
    let mut pieces: BTreeMap<u64, BTreeMap<Option<String>, u64>> = BTreeMap::new();
    for watermark in watermarks {
        pieces
            .entry(watermark.creator)
            .or_default()
            .entry(watermark.partition_expr.clone())
            .and_modify(|seq| *seq = (*seq).min(watermark.seq_h))
            .or_insert(watermark.seq_h);
    }
    if pieces.is_empty() {
        return None;
    }

    for (region_id, seq) in checkpoints {
        pieces
            .entry(*region_id)
            .or_insert_with(|| BTreeMap::from([(None, *seq)]));
    }

    Some(
        pieces
            .into_iter()
            .map(|(region_id, pieces)| {
                let shards = pieces
                    .into_iter()
                    .map(|(partition_expr, seq)| CursorShard::new(partition_expr, seq))
                    .collect();
                (region_id, shards)
            })
            .collect(),
    )
}
