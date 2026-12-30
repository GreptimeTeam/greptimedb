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

//! Options for a region.
//!
//! If we add options in this mod, we also need to modify [store_api::mito_engine_options].

use std::collections::HashMap;
use std::time::Duration;

use api::v1::SemanticType;
use common_base::readable_size::ReadableSize;
use common_telemetry::info;
use common_time::TimeToLive;
use common_wal::options::{WAL_OPTIONS_KEY, WalOptions};
use datatypes::schema::COMPRESSION_KEY;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use serde_with::{DisplayFromStr, NoneAsEmptyString, serde_as, with_prefix};
use snafu::{ResultExt, ensure};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::RegionMetadata;
use store_api::metric_engine_consts::{
    MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING, PRIMARY_KEY_ENCODING,
};
use store_api::mito_engine_options::{
    COMPACTION_OVERRIDE, COMPACTION_TWCS_PREFIX, FloatFieldEncoding, MAX_ROW_GROUP_ROW_COUNT_LIMIT,
};
use store_api::storage::{ColumnId, RegionId};
use strum::EnumString;

use crate::error::{InvalidRegionOptionsSnafu, JsonOptionsSnafu, Result};
use crate::memtable::bulk::BulkMemtableConfig;
use crate::sst::FormatType;
use crate::sst::index::kind::ExtensionIndexKind;
use crate::sst::parquet::DEFAULT_ROW_GROUP_SIZE;

const DEFAULT_INDEX_SEGMENT_ROW_COUNT: usize = 1024;
const MEMTABLE_PARTITION_TREE_PREFIX: &str = "memtable.partition_tree.";
const MEMTABLE_BULK_PREFIX: &str = "memtable.bulk.";
const MEMTABLE_BULK_ENCODE_BYTES_THRESHOLD: &str = "memtable.bulk.encode_bytes_threshold";

/// Legacy memtable type identifier accepted for backward compatibility.
/// The partition tree memtable has been removed; parsing this value falls
/// back to the default (bulk) memtable at runtime.
const LEGACY_PARTITION_TREE_MEMTABLE_TYPE: &str = "partition_tree";

pub(crate) fn parse_wal_options(
    options_map: &HashMap<String, String>,
) -> std::result::Result<WalOptions, serde_json::Error> {
    options_map
        .get(WAL_OPTIONS_KEY)
        .map_or(Ok(WalOptions::default()), |encoded_wal_options| {
            serde_json::from_str(encoded_wal_options)
        })
}

/// Mode to handle duplicate rows while merging.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum MergeMode {
    /// Keeps the last row.
    #[default]
    LastRow,
    /// Keeps the last non-null field for each row.
    LastNonNull,
}

// Note: We need to update [store_api::mito_engine_options::is_mito_engine_option_key()]
// if we want expose the option to table options.
/// Options that affect the entire region.
///
/// Users need to specify the options while creating/opening a region.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RegionOptions {
    /// Region SST files TTL.
    pub ttl: Option<TimeToLive>,
    /// Per-region auto flush interval override. Falls back to the global
    /// `auto_flush_interval` engine config when unset.
    #[serde(with = "humantime_serde")]
    pub auto_flush_interval: Option<Duration>,
    /// Compaction options.
    pub compaction: CompactionOptions,
    pub compaction_override: bool,
    /// Per-output decode and encode parallelism. Falls back to the engine config
    /// when unset; 1 disables parallelism without disabling the merge pipeline.
    /// Independent of TWCS options and their database-level inheritance.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compaction_output_parallelism: Option<usize>,
    /// Custom storage. Uses default storage if it is `None`.
    pub storage: Option<String>,
    /// If append mode is enabled, the region keeps duplicate rows.
    pub append_mode: bool,
    /// Whether to skip writing new WAL entries.
    pub skip_wal: bool,
    /// Wal options.
    pub wal_options: WalOptions,
    /// Index options.
    pub index_options: IndexOptions,
    /// Memtable options.
    pub memtable: Option<MemtableOptions>,
    /// The mode to merge duplicate rows.
    /// Only takes effect when `append_mode` is `false`.
    pub merge_mode: Option<MergeMode>,
    /// SST format type.
    pub sst_format: Option<FormatType>,
    /// Max number of rows in a parquet row group. Uses [DEFAULT_ROW_GROUP_SIZE] if `None`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_row_group_row_count: Option<usize>,
    /// Primary key encoding. Sparse regions require reserved table ID and TSID columns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary_key_encoding: Option<PrimaryKeyEncoding>,
    /// Per-region write buffer size. A positive size flushes/stalls this region
    /// independently of the global write buffer limit and rejects writes at twice
    /// the configured size; zero disables both limits.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_buffer_size: Option<ReadableSize>,
    /// Whether to preserve original per-row sequence numbers when flushing.
    /// Compaction always retains effective input sequences, regardless of this option.
    ///
    /// Only meaningful for append-only tables (`append_mode = true`): when enabled,
    /// every row keeps its exact sequence number in memtables, flushed SSTs and
    /// compacted SSTs, and scans with an exact `(checkpoint, upper_bound]` sequence
    /// range can filter SST rows row-level instead of falling back to file-level
    /// sequence metadata.
    #[serde(default, skip_serializing_if = "is_false")]
    pub preserve_row_sequence: bool,
    /// Encoding for direct floating-point field columns in Parquet SSTs.
    #[serde(default)]
    pub float_field_encoding: FloatFieldEncoding,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_one(value: &usize) -> bool {
    *value == 1
}

impl RegionOptions {
    /// Validates options.
    pub fn validate(&self) -> Result<()> {
        if self.append_mode {
            ensure!(
                self.merge_mode
                    .is_none_or(|mode| mode == MergeMode::LastRow),
                InvalidRegionOptionsSnafu {
                    reason: "only last_row merge_mode is allowed when append_mode is enabled",
                }
            );
        }
        if let Some(auto_flush_interval) = self.auto_flush_interval {
            ensure!(
                auto_flush_interval > Duration::ZERO,
                InvalidRegionOptionsSnafu {
                    reason: "auto_flush_interval must be greater than 0",
                }
            );
        }
        if let Some(parallelism) = self.compaction_output_parallelism {
            ensure!(
                parallelism > 0,
                InvalidRegionOptionsSnafu {
                    reason: "compaction.experimental_output_parallelism must be greater than 0",
                }
            );
        }
        if let Some(row_count) = self.max_row_group_row_count {
            ensure!(
                row_count > 0 && row_count <= MAX_ROW_GROUP_ROW_COUNT_LIMIT,
                InvalidRegionOptionsSnafu {
                    reason: format!(
                        "max_row_group_row_count must be in (0, {MAX_ROW_GROUP_ROW_COUNT_LIMIT}], got {row_count}",
                    ),
                }
            );
        }
        if self.preserve_row_sequence {
            ensure!(
                self.append_mode,
                InvalidRegionOptionsSnafu {
                    reason: "preserve_row_sequence is only supported for append-only tables (append_mode must be true)",
                }
            );
        }
        let CompactionOptions::Twcs(options) = &self.compaction;
        ensure!(
            options.experimental_max_groups_per_window > 0,
            InvalidRegionOptionsSnafu {
                reason: "compaction.twcs.experimental_max_groups_per_window must be greater than 0",
            }
        );
        ensure!(
            options.active_window_l1_merge_trigger >= 2,
            InvalidRegionOptionsSnafu {
                reason: "active_window.l1_merge_trigger must be at least 2",
            }
        );
        ensure!(
            options.inactive_window_l1_merge_trigger >= 2,
            InvalidRegionOptionsSnafu {
                reason: "inactive_window.l1_merge_trigger must be at least 2",
            }
        );
        Ok(())
    }

    /// Validates external files before admitting them into this region.
    /// Parquet layouts may differ, but the storage family is fixed at creation.
    pub(crate) fn validate_file_formats<'a>(
        &self,
        region_id: RegionId,
        files: impl IntoIterator<Item = &'a crate::sst::file::FileMeta>,
        series_indexes: impl IntoIterator<Item = &'a crate::sst::file::FileMeta>,
    ) -> Result<()> {
        use crate::sst::file::FileFormat;

        let narthex = self.sst_format == Some(FormatType::Narthex);
        for file in files {
            ensure!(
                matches!(
                    (&file.format, narthex),
                    (FileFormat::Parquet, false) | (FileFormat::NarthexSamples(_), true)
                ),
                crate::error::InvalidRequestSnafu {
                    region_id,
                    reason: "Imported file format does not match the region storage format",
                }
            );
        }
        for index in series_indexes {
            ensure!(
                narthex && matches!(index.format, FileFormat::NarthexSeriesIndex(_)),
                crate::error::InvalidRequestSnafu {
                    region_id,
                    reason: "Series indexes require Narthex region storage",
                }
            );
        }
        Ok(())
    }

    /// Validates narthex schema support and format-specific column compression.
    /// The caller must resolve the SST format before validation.
    pub(crate) fn validate_schema(&self, metadata: &RegionMetadata) -> Result<()> {
        if self.sst_format == Some(FormatType::Narthex) {
            // Authoritative Narthex storage currently targets Prometheus metrics with one
            // value field. Supporting multiple fields also requires schema compatibility
            // for older artifacts during reads, compaction and import, including filling
            // added fields with their declared defaults. Keep this restriction here so
            // the shared samples codec can still handle multi-field sidecars.
            crate::series_index::columnar::require(
                metadata.field_columns().count() == 1,
                "Narthex storage requires exactly one value field",
            )?;
            crate::series_index::samples::validate_narthex_metadata(metadata)?;
            // A samples file stores no labels, so compaction can only rebuild a sketch from
            // the sparse identity and the timestamps. Only the two reserved identity columns
            // are available for a sketch target.
            for column in &metadata.column_metadatas {
                let reserved_identity = column.column_id
                    == store_api::storage::consts::ReservedColumnId::table_id()
                    || column.column_id == store_api::storage::consts::ReservedColumnId::tsid();
                let identity_column =
                    column.semantic_type == SemanticType::Tag && reserved_identity;
                for kind in ExtensionIndexKind::ALL {
                    ensure!(
                        identity_column
                            || !column
                                .column_schema
                                .metadata()
                                .contains_key(kind.required_metadata_key()),
                        InvalidRegionOptionsSnafu {
                            reason: format!(
                                "Narthex sketch {} requires column {} to be __table_id or __tsid",
                                kind.as_str(),
                                column.column_schema.name
                            ),
                        }
                    );
                }
            }
        }
        if self.sst_format == Some(FormatType::Flat)
            && metadata.primary_key_encoding == PrimaryKeyEncoding::Dense
        {
            return Ok(());
        }
        for column in &metadata.column_metadatas {
            ensure!(
                column.semantic_type != SemanticType::Tag
                    || !column
                        .column_schema
                        .metadata()
                        .contains_key(COMPRESSION_KEY),
                InvalidRegionOptionsSnafu {
                    reason: format!(
                        "COMPRESSION on tag column {} requires flat SST format and dense primary key encoding",
                        column.column_schema.name
                    ),
                }
            );
        }
        Ok(())
    }

    /// Returns the configured row group size, falling back to [DEFAULT_ROW_GROUP_SIZE].
    pub fn row_group_size(&self) -> usize {
        self.max_row_group_row_count
            .unwrap_or(DEFAULT_ROW_GROUP_SIZE)
    }

    /// Returns `true` if deduplication is needed.
    pub fn need_dedup(&self) -> bool {
        !self.append_mode
    }

    /// Returns the `merge_mode` if it is set, otherwise returns the default [`MergeMode`].
    pub fn merge_mode(&self) -> MergeMode {
        self.merge_mode.unwrap_or_default()
    }

    /// Returns the `auto_flush_interval` if it is set, otherwise returns `default`.
    pub fn auto_flush_interval_or(&self, default: Duration) -> Duration {
        self.auto_flush_interval.unwrap_or(default)
    }

    /// Returns the per-output compaction parallelism, falling back to the engine default.
    pub fn compaction_output_parallelism_or(&self, default: usize) -> usize {
        self.compaction_output_parallelism.unwrap_or(default)
    }

    /// Returns the `primary_key_encoding` if it is set, otherwise returns the default [`PrimaryKeyEncoding`].
    pub fn primary_key_encoding(&self) -> PrimaryKeyEncoding {
        self.primary_key_encoding.unwrap_or_default()
    }

    /// Returns whether the manifest of this region is published conditionally, which it is when
    /// the region's writes require a lease and its WAL is the object store WAL.
    pub(crate) fn requires_conditional_manifest_publication(&self, lease_enabled: bool) -> bool {
        lease_enabled && matches!(self.wal_options, WalOptions::ObjectStore(_))
    }
}

impl RegionOptions {
    /// Parses [RegionOptions] from the raw `options_map`.
    pub fn try_from_options(
        region_id: RegionId,
        options_map: &HashMap<String, String>,
    ) -> Result<Self> {
        let value = options_map_to_value(options_map);
        let json = serde_json::to_string(&value).context(JsonOptionsSnafu)?;

        // #[serde(flatten)] doesn't work with #[serde(default)] so we need to parse
        // each field manually instead of using #[serde(flatten)] for `compaction`.
        // See https://github.com/serde-rs/serde/issues/1626
        let options: RegionOptionsWithoutEnum =
            serde_json::from_str(&json).context(JsonOptionsSnafu)?;
        let has_compaction_type =
            validate_enum_options(options_map, "compaction.type", &[COMPACTION_TWCS_PREFIX])?;
        let compaction = if has_compaction_type {
            serde_json::from_str(&json).context(JsonOptionsSnafu)?
        } else {
            CompactionOptions::default()
        };

        let wal_options = parse_wal_options(options_map).context(JsonOptionsSnafu)?;

        let index_options: IndexOptions = serde_json::from_str(&json).context(JsonOptionsSnafu)?;
        let is_legacy_partition_tree = options_map
            .get("memtable.type")
            .map(|s| s.eq_ignore_ascii_case(LEGACY_PARTITION_TREE_MEMTABLE_TYPE))
            .unwrap_or(false);
        let memtable = if validate_enum_options(
            options_map,
            "memtable.type",
            &[MEMTABLE_PARTITION_TREE_PREFIX, MEMTABLE_BULK_PREFIX],
        )? {
            if is_legacy_partition_tree {
                // The partition tree memtable has been removed. Fall back to the
                // default memtable; the primary key encoding (if any) is still
                // read separately below from the legacy nested key.
                None
            } else {
                Some(serde_json::from_str(&json).context(JsonOptionsSnafu)?)
            }
        } else {
            None
        };

        let primary_key_encoding = options_map
            .get(PRIMARY_KEY_ENCODING)
            .or_else(|| options_map.get(MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING))
            .map(|v| match v.to_lowercase().as_str() {
                "dense" => Ok(PrimaryKeyEncoding::Dense),
                "sparse" => Ok(PrimaryKeyEncoding::Sparse),
                _ => Err(InvalidRegionOptionsSnafu {
                    reason: format!("Invalid primary key encoding: {v}"),
                }
                .build()),
            })
            .transpose()?;

        // The partition tree memtable has been removed. Besides falling back to
        // the default memtable, also override the SST format to flat.
        let mut sst_format = options.sst_format;
        if is_legacy_partition_tree {
            info!(
                "Region {} specified the removed partition_tree memtable; \
                 overriding memtable to the default and SST format to flat",
                region_id
            );
            sst_format = Some(FormatType::Flat);
        }

        // Bulk memtable produces flat-encoded ranges and flushes them through
        // `put_sst()`, so the SST format must be flat to match.
        if (matches!(memtable, Some(MemtableOptions::Bulk(_)))
            || primary_key_encoding == Some(PrimaryKeyEncoding::Sparse))
            && sst_format != Some(FormatType::Narthex)
        {
            if let Some(format) = sst_format
                && format != FormatType::Flat
            {
                info!(
                    "Region {} uses bulk memtable; overriding sst_format from {:?} to flat",
                    region_id, format
                );
            }
            sst_format = Some(FormatType::Flat);
        }

        let float_field_encoding = options.float_field_encoding.unwrap_or_default();

        let compaction_override_flag = options_map
            .get(COMPACTION_OVERRIDE)
            .map(|v| matches!(v.to_lowercase().as_str(), "true" | "1"))
            .unwrap_or(false);
        let compaction_override = has_compaction_type || compaction_override_flag;

        let opts = RegionOptions {
            ttl: options.ttl,
            auto_flush_interval: options.auto_flush_interval,
            compaction,
            compaction_override,
            compaction_output_parallelism: options.compaction_output_parallelism,
            storage: options.storage,
            append_mode: options.append_mode,
            skip_wal: options.skip_wal,
            wal_options,
            index_options,
            memtable,
            merge_mode: options.merge_mode,
            sst_format,
            max_row_group_row_count: options.max_row_group_row_count,
            primary_key_encoding,
            write_buffer_size: options.write_buffer_size,
            preserve_row_sequence: options.preserve_row_sequence,
            float_field_encoding,
        };
        opts.validate()?;

        Ok(opts)
    }

    /// Parses region options using `default_bulk_config` for an implicit bulk threshold.
    pub(crate) fn try_from_options_with_bulk_config(
        region_id: RegionId,
        options_map: &HashMap<String, String>,
        default_bulk_config: &BulkMemtableConfig,
    ) -> Result<Self> {
        let mut options = Self::try_from_options(region_id, options_map)?;
        if !options_map.contains_key(MEMTABLE_BULK_ENCODE_BYTES_THRESHOLD)
            && let Some(MemtableOptions::Bulk(config)) = &mut options.memtable
        {
            config.encode_bytes_threshold = default_bulk_config.encode_bytes_threshold;
        }
        Ok(options)
    }
}

/// Options for compactions
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "compaction.type")]
#[serde(rename_all = "snake_case")]
pub enum CompactionOptions {
    /// Time window compaction strategy.
    #[serde(with = "prefix_twcs")]
    Twcs(TwcsOptions),
}

impl CompactionOptions {
    pub(crate) fn time_window(&self) -> Option<Duration> {
        match self {
            CompactionOptions::Twcs(opts) => opts.time_window,
        }
    }

    pub(crate) fn remote_compaction(&self) -> bool {
        match self {
            CompactionOptions::Twcs(opts) => opts.remote_compaction,
        }
    }

    pub(crate) fn fallback_to_local(&self) -> bool {
        match self {
            CompactionOptions::Twcs(opts) => opts.fallback_to_local,
        }
    }
}

impl Default for CompactionOptions {
    fn default() -> Self {
        Self::Twcs(TwcsOptions::default())
    }
}

/// Time window compaction options.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TwcsOptions {
    /// Minimum file num in the active time window to trigger a compaction.
    #[serde_as(as = "DisplayFromStr")]
    #[serde(rename = "active_window.trigger_file_num", alias = "trigger_file_num")]
    pub active_window_trigger_file_num: usize,
    /// Minimum L1 file num in the active window to allow a safety compaction.
    #[serde_as(as = "DisplayFromStr")]
    #[serde(rename = "active_window.l1_merge_trigger")]
    pub active_window_l1_merge_trigger: usize,
    /// Minimum file num in an inactive time window to trigger a compaction.
    #[serde_as(as = "DisplayFromStr")]
    #[serde(rename = "inactive_window.trigger_file_num")]
    pub inactive_window_trigger_file_num: usize,
    /// Minimum L1 file num to trigger a compaction in an inactive window.
    /// Narthex regions merge files of similar size below this number, except in
    /// the window right before the active one.
    #[serde_as(as = "DisplayFromStr")]
    #[serde(rename = "inactive_window.l1_merge_trigger")]
    pub inactive_window_l1_merge_trigger: usize,
    /// Maximum independent input groups picked per window in one regular TWCS plan.
    /// Defaults to one. Additional groups use spare output slots, never split a
    /// LastNonNull closure, and do not apply to strict-window compaction.
    #[serde_as(as = "DisplayFromStr")]
    #[serde(skip_serializing_if = "is_one")]
    pub experimental_max_groups_per_window: usize,
    /// Compaction time window defined when creating tables.
    #[serde(with = "humantime_serde")]
    pub time_window: Option<Duration>,
    /// Soft output SST size threshold for TWCS and strict-window compaction.
    /// `None` or zero disables size-based splitting. With a primary key, files
    /// split at series boundaries, so a single series may exceed the threshold.
    /// Narthex writes one SST per merge and never splits it.
    pub max_output_file_size: Option<ReadableSize>,
    /// Whether to use remote compaction.
    #[serde_as(as = "DisplayFromStr")]
    pub remote_compaction: bool,
    /// Whether to fall back to local compaction if remote compaction fails.
    #[serde_as(as = "DisplayFromStr")]
    pub fallback_to_local: bool,
}

with_prefix!(prefix_twcs "compaction.twcs.");

/// Memtables split writes into partitions of whole seconds of this window.
pub(crate) fn is_valid_compaction_time_window(window: Duration) -> bool {
    window >= Duration::from_secs(1)
}

impl TwcsOptions {
    /// Returns time window in second resolution.
    pub fn time_window_seconds(&self) -> Option<i64> {
        self.time_window.and_then(|window| {
            let window_secs = window.as_secs();
            if window_secs == 0 {
                None
            } else {
                window_secs.try_into().ok()
            }
        })
    }
}

impl Default for TwcsOptions {
    fn default() -> Self {
        Self {
            active_window_trigger_file_num: 4,
            active_window_l1_merge_trigger: 16,
            inactive_window_trigger_file_num: 2,
            inactive_window_l1_merge_trigger: 8,
            experimental_max_groups_per_window: 1,
            time_window: None,
            max_output_file_size: Some(ReadableSize::mb(512)),
            remote_compaction: false,
            fallback_to_local: true,
        }
    }
}

/// We need to define a new struct without enum fields as `#[serde(default)]` does not
/// support external tagging.
#[serde_as]
#[derive(Debug, Deserialize)]
#[serde(default)]
struct RegionOptionsWithoutEnum {
    write_buffer_size: Option<ReadableSize>,
    /// Region SST files TTL.
    ttl: Option<TimeToLive>,
    #[serde(with = "humantime_serde")]
    auto_flush_interval: Option<Duration>,
    #[serde(rename = "compaction.experimental_output_parallelism")]
    #[serde_as(as = "NoneAsEmptyString")]
    compaction_output_parallelism: Option<usize>,
    storage: Option<String>,
    #[serde_as(as = "DisplayFromStr")]
    append_mode: bool,
    #[serde_as(as = "DisplayFromStr")]
    skip_wal: bool,
    #[serde_as(as = "NoneAsEmptyString")]
    merge_mode: Option<MergeMode>,
    #[serde_as(as = "NoneAsEmptyString")]
    sst_format: Option<FormatType>,
    #[serde_as(as = "NoneAsEmptyString")]
    max_row_group_row_count: Option<usize>,
    #[serde_as(as = "DisplayFromStr")]
    preserve_row_sequence: bool,
    #[serde(rename = "experimental_sst_float_field_encoding")]
    #[serde_as(as = "NoneAsEmptyString")]
    float_field_encoding: Option<FloatFieldEncoding>,
}

impl Default for RegionOptionsWithoutEnum {
    fn default() -> Self {
        let options = RegionOptions::default();
        RegionOptionsWithoutEnum {
            write_buffer_size: options.write_buffer_size,
            ttl: options.ttl,
            auto_flush_interval: options.auto_flush_interval,
            compaction_output_parallelism: options.compaction_output_parallelism,
            storage: options.storage,
            append_mode: options.append_mode,
            skip_wal: options.skip_wal,
            merge_mode: options.merge_mode,
            sst_format: options.sst_format,
            max_row_group_row_count: options.max_row_group_row_count,
            preserve_row_sequence: options.preserve_row_sequence,
            float_field_encoding: Some(options.float_field_encoding),
        }
    }
}

with_prefix!(prefix_inverted_index "index.inverted_index.");

/// Options for index.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct IndexOptions {
    /// Options for the inverted index.
    #[serde(flatten, with = "prefix_inverted_index")]
    pub inverted_index: InvertedIndexOptions,
}

/// Options for the inverted index.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct InvertedIndexOptions {
    /// The column ids that should be ignored when building the inverted index.
    /// The column ids are separated by commas. For example, "1,2,3".
    #[serde(deserialize_with = "deserialize_ignore_column_ids")]
    #[serde(serialize_with = "serialize_ignore_column_ids")]
    pub ignore_column_ids: Vec<ColumnId>,

    /// The number of rows in a segment.
    #[serde_as(as = "DisplayFromStr")]
    pub segment_row_count: usize,
}

impl Default for InvertedIndexOptions {
    fn default() -> Self {
        Self {
            ignore_column_ids: Vec::new(),
            segment_row_count: DEFAULT_INDEX_SEGMENT_ROW_COUNT,
        }
    }
}

/// Options for region level memtable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "memtable.type", rename_all = "snake_case")]
pub enum MemtableOptions {
    TimeSeries,
    #[serde(with = "prefix_bulk")]
    Bulk(BulkMemtableConfig),
}

with_prefix!(prefix_bulk "memtable.bulk.");

fn deserialize_ignore_column_ids<'de, D>(deserializer: D) -> Result<Vec<ColumnId>, D::Error>
where
    D: Deserializer<'de>,
{
    let s: String = Deserialize::deserialize(deserializer)?;
    let mut column_ids = Vec::new();
    if s.is_empty() {
        return Ok(column_ids);
    }
    for item in s.split(',') {
        let column_id = item.parse().map_err(D::Error::custom)?;
        column_ids.push(column_id);
    }
    Ok(column_ids)
}

fn serialize_ignore_column_ids<S>(column_ids: &[ColumnId], serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    let s = column_ids
        .iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(",");
    serializer.serialize_str(&s)
}

/// Converts the `options` map to a json object.
///
/// Replaces "null" strings by `null` json values.
fn options_map_to_value(options: &HashMap<String, String>) -> Value {
    let map = options
        .iter()
        .map(|(key, value)| {
            // Only convert the key to lowercase.
            if value.eq_ignore_ascii_case("null") {
                (key.clone(), Value::Null)
            } else {
                (key.clone(), Value::from(value.clone()))
            }
        })
        .collect();
    Value::Object(map)
}

// `#[serde(default)]` doesn't support enum (https://github.com/serde-rs/serde/issues/1799) so we
// check the type key first.
/// Validates whether the `options_map` has valid options for specific `enum_tag_key`
/// and returns `true` if the map contains the enum tag.
///
/// Variant options must start with one of `enum_option_prefixes`. If variant options
/// are provided, the tagged enum type key must also be provided.
fn validate_enum_options(
    options_map: &HashMap<String, String>,
    enum_tag_key: &str,
    enum_option_prefixes: &[&str],
) -> Result<bool> {
    let mut has_enum_options = false;
    let mut has_tag = false;
    for key in options_map.keys() {
        if key == enum_tag_key {
            has_tag = true;
        } else if !has_enum_options
            && enum_option_prefixes
                .iter()
                .any(|prefix| key.starts_with(prefix))
        {
            has_enum_options = true;
        }

        if has_tag && has_enum_options {
            break;
        }
    }

    // If tag is not provided, then other options for the enum should not exist.
    ensure!(
        has_tag || !has_enum_options,
        InvalidRegionOptionsSnafu {
            reason: format!("missing key {} in options", enum_tag_key),
        }
    );

    Ok(has_tag)
}

#[cfg(test)]
mod tests {
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_wal::options::{KafkaWalOptions, ObjectStoreWalOptions};
    use store_api::mito_engine_options::{
        EXPERIMENTAL_SST_FLOAT_FIELD_ENCODING, SKIP_WAL_KEY, WRITE_BUFFER_SIZE_KEY,
    };

    use super::*;

    fn make_map(options: &[(&str, &str)]) -> HashMap<String, String> {
        options
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    /// A samples file keeps no labels, so only the sparse identity can be summarized.
    #[test]
    fn test_narthex_sketch_target_must_be_an_identity_column() {
        use datatypes::prelude::ConcreteDataType;

        use crate::test_util::sst_util::sst_region_metadata_with_encoding;

        let options = RegionOptions {
            sst_format: Some(FormatType::Narthex),
            ..Default::default()
        };
        for kind in ExtensionIndexKind::ALL {
            for (column_name, accepted) in
                [("tag_0", false), ("__table_id", true), ("__tsid", true)]
            {
                let mut metadata = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
                // Narthex storage takes one nullable Float64 field.
                metadata
                    .column_metadatas
                    .iter_mut()
                    .find(|column| column.column_schema.name == "field_0")
                    .unwrap()
                    .column_schema
                    .data_type = ConcreteDataType::float64_datatype();
                metadata
                    .column_metadatas
                    .iter_mut()
                    .find(|column| column.column_schema.name == column_name)
                    .unwrap()
                    .column_schema
                    .mut_metadata()
                    .insert(kind.required_metadata_key().into(), "{}".into());

                let result = options.validate_schema(&metadata);
                assert_eq!(
                    result.is_ok(),
                    accepted,
                    "{} on {column_name}: {:?}",
                    kind.as_str(),
                    result.err()
                );
            }
        }
    }

    #[test]
    fn test_empty_region_options() {
        let map = make_map(&[]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(RegionOptions::default(), options);
    }

    #[test]
    fn test_conditional_manifest_requires_lease_and_object_store_wal() {
        let options = |wal_options| RegionOptions {
            wal_options,
            ..Default::default()
        };
        let object_store_wal = options(WalOptions::ObjectStore(ObjectStoreWalOptions::new(
            "wal".to_string(),
        )));

        assert!(object_store_wal.requires_conditional_manifest_publication(true));
        assert!(!object_store_wal.requires_conditional_manifest_publication(false));
        assert!(!options(WalOptions::RaftEngine).requires_conditional_manifest_publication(true));
    }

    #[test]
    fn test_float_field_encoding_defaults_and_parses() {
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &make_map(&[])).unwrap();
        assert_eq!(FloatFieldEncoding::Default, options.float_field_encoding);

        let map = make_map(&[(EXPERIMENTAL_SST_FLOAT_FIELD_ENCODING, "default")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(FloatFieldEncoding::Default, options.float_field_encoding);

        let map = make_map(&[(EXPERIMENTAL_SST_FLOAT_FIELD_ENCODING, "byte_stream_split")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(
            FloatFieldEncoding::ByteStreamSplit,
            options.float_field_encoding
        );

        let map = make_map(&[(EXPERIMENTAL_SST_FLOAT_FIELD_ENCODING, "invalid")]);
        assert!(RegionOptions::try_from_options(RegionId::new(0, 0), &map).is_err());
    }

    #[test]
    fn test_with_ttl() {
        let map = make_map(&[("ttl", "7d")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            ttl: Some(Duration::from_secs(3600 * 24 * 7).into()),
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_with_skip_wal() {
        let map = make_map(&[(SKIP_WAL_KEY, "true")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert!(options.skip_wal);
    }

    #[test]
    fn test_with_auto_flush_interval() {
        let map = make_map(&[("auto_flush_interval", "5m")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            auto_flush_interval: Some(Duration::from_secs(5 * 60)),
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_with_zero_auto_flush_interval() {
        let map = make_map(&[("auto_flush_interval", "0s")]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert!(
            err.to_string().contains("auto_flush_interval"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_with_write_buffer_size() {
        let map = make_map(&[(WRITE_BUFFER_SIZE_KEY, "128MiB")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            write_buffer_size: Some(ReadableSize::mb(128)),
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_with_zero_write_buffer_size() {
        let map = make_map(&[(WRITE_BUFFER_SIZE_KEY, "0")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            write_buffer_size: Some(ReadableSize::mb(0)),
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_with_storage() {
        let map = make_map(&[("storage", "S3")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            storage: Some("S3".to_string()),
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_without_compaction_type() {
        let map = make_map(&[
            ("compaction.twcs.trigger_file_num", "8"),
            ("compaction.twcs.time_window", "2h"),
        ]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    #[test]
    fn test_with_compaction_type() {
        let map = make_map(&[
            ("compaction.twcs.active_window.trigger_file_num", "8"),
            ("compaction.twcs.active_window.l1_merge_trigger", "16"),
            ("compaction.twcs.inactive_window.trigger_file_num", "2"),
            ("compaction.twcs.inactive_window.l1_merge_trigger", "12"),
            ("compaction.twcs.experimental_max_groups_per_window", "3"),
            ("compaction.twcs.time_window", "2h"),
            ("compaction.type", "twcs"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            compaction: CompactionOptions::Twcs(TwcsOptions {
                active_window_trigger_file_num: 8,
                active_window_l1_merge_trigger: 16,
                inactive_window_trigger_file_num: 2,
                inactive_window_l1_merge_trigger: 12,
                experimental_max_groups_per_window: 3,
                time_window: Some(Duration::from_secs(3600 * 2)),
                ..Default::default()
            }),
            compaction_override: true,
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_twcs_window_trigger_below_two_is_accepted_for_compatibility() {
        // Tables created before the >= 2 ALTER-time check may have persisted
        // trigger values of 1; region open must still accept them.
        let map = make_map(&[
            ("compaction.twcs.active_window.trigger_file_num", "1"),
            ("compaction.type", "twcs"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let CompactionOptions::Twcs(twcs) = &options.compaction;
        assert_eq!(1, twcs.active_window_trigger_file_num);

        let map = make_map(&[
            ("compaction.twcs.inactive_window.trigger_file_num", "1"),
            ("compaction.type", "twcs"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let CompactionOptions::Twcs(twcs) = &options.compaction;
        assert_eq!(1, twcs.inactive_window_trigger_file_num);
    }

    #[test]
    fn test_legacy_twcs_options_default_to_one_group() {
        let legacy: Value = serde_json::from_str(include_str!(
            "../../../../tests/compatibility/meta/twcs_options/compaction.json"
        ))
        .unwrap();
        let options: CompactionOptions = serde_json::from_value(legacy.clone()).unwrap();
        let CompactionOptions::Twcs(twcs) = &options;
        assert_eq!(1, twcs.experimental_max_groups_per_window);
        assert_eq!(legacy, serde_json::to_value(&options).unwrap());
    }

    #[test]
    fn test_twcs_max_groups_per_window_requires_positive_integer() {
        for value in ["0", "-1", "1.5", "not a number", "18446744073709551616"] {
            let map = make_map(&[
                ("compaction.type", "twcs"),
                ("compaction.twcs.experimental_max_groups_per_window", value),
            ]);
            let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
            assert_eq!(StatusCode::InvalidArguments, err.status_code(), "{value}");
        }
    }

    #[test]
    fn test_active_window_l1_merge_trigger_below_two_is_rejected() {
        let map = make_map(&[
            ("compaction.twcs.active_window.l1_merge_trigger", "1"),
            ("compaction.type", "twcs"),
        ]);

        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    #[test]
    fn test_inactive_window_l1_merge_trigger_defaults_to_eight() {
        let value = serde_json::to_value(TwcsOptions::default()).unwrap();
        assert_eq!(
            Some("8"),
            value
                .get("inactive_window.l1_merge_trigger")
                .and_then(|value| value.as_str())
        );
    }

    #[test]
    fn test_inactive_window_l1_merge_trigger_below_two_is_rejected() {
        let map = make_map(&[
            ("compaction.twcs.inactive_window.l1_merge_trigger", "1"),
            ("compaction.type", "twcs"),
        ]);

        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    #[test]
    fn test_with_compaction_override_true_without_compaction_type() {
        let map = make_map(&[(COMPACTION_OVERRIDE, "true")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            compaction_override: true,
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_with_compaction_override_false_without_compaction_type() {
        let map = make_map(&[(COMPACTION_OVERRIDE, "false")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(RegionOptions::default(), options);
    }

    #[test]
    fn test_compaction_twcs_options_still_require_compaction_type_with_override() {
        let map = make_map(&[
            (COMPACTION_OVERRIDE, "true"),
            ("compaction.twcs.time_window", "2h"),
        ]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    fn test_with_wal_options(wal_options: &WalOptions) -> bool {
        let encoded_wal_options = serde_json::to_string(&wal_options).unwrap();
        let map = make_map(&[(WAL_OPTIONS_KEY, &encoded_wal_options)]);
        let got = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            wal_options: wal_options.clone(),
            ..Default::default()
        };
        expect == got
    }

    #[test]
    fn test_with_index() {
        let map = make_map(&[
            ("index.inverted_index.ignore_column_ids", "1,2,3"),
            ("index.inverted_index.segment_row_count", "512"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            index_options: IndexOptions {
                inverted_index: InvertedIndexOptions {
                    ignore_column_ids: vec![1, 2, 3],
                    segment_row_count: 512,
                },
            },
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    // No need to add compatible tests for RegionOptions since the above tests already check for compatibility.
    #[test]
    fn test_with_any_wal_options() {
        let all_wal_options = [
            WalOptions::RaftEngine,
            WalOptions::Kafka(KafkaWalOptions::new("test_topic".to_string())),
        ];
        all_wal_options.iter().all(test_with_wal_options);
    }

    #[test]
    fn test_with_memtable() {
        let map = make_map(&[("memtable.type", "time_series")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            memtable: Some(MemtableOptions::TimeSeries),
            ..Default::default()
        };
        assert_eq!(expect, options);

        let map = make_map(&[("memtable.type", "bulk")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            memtable: Some(MemtableOptions::Bulk(BulkMemtableConfig::default())),
            sst_format: Some(FormatType::Flat),
            ..Default::default()
        };
        assert_eq!(expect, options);

        let map = make_map(&[
            ("memtable.type", "bulk"),
            ("memtable.bulk.merge_threshold", "7"),
            ("memtable.bulk.encode_row_threshold", "11"),
            ("memtable.bulk.encode_bytes_threshold", "13"),
            ("memtable.bulk.max_merge_groups", "17"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            memtable: Some(MemtableOptions::Bulk(BulkMemtableConfig {
                merge_threshold: 7,
                encode_row_threshold: 11,
                encode_bytes_threshold: 13,
                max_merge_groups: 17,
            })),
            sst_format: Some(FormatType::Flat),
            ..Default::default()
        };
        assert_eq!(expect, options);

        // Legacy partition_tree memtable falls back to the default memtable and
        // overrides the SST format to flat.
        let map = make_map(&[("memtable.type", "partition_tree")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            memtable: None,
            sst_format: Some(FormatType::Flat),
            ..Default::default()
        };
        assert_eq!(expect, options);

        // Legacy partition_tree options are tolerated alongside the type tag.
        let map = make_map(&[
            ("memtable.type", "partition_tree"),
            ("memtable.partition_tree.index_max_keys_per_shard", "2048"),
            ("memtable.partition_tree.fork_dictionary_bytes", "128M"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            memtable: None,
            sst_format: Some(FormatType::Flat),
            ..Default::default()
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_sparse_forces_flat_sst() {
        for format in [None, Some("primary_key"), Some("flat")] {
            let mut map = make_map(&[("primary_key_encoding", "sparse")]);
            if let Some(format) = format {
                map.insert("sst_format".into(), format.into());
            }
            let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
            assert_eq!(options.primary_key_encoding(), PrimaryKeyEncoding::Sparse);
            assert_eq!(options.sst_format, Some(FormatType::Flat));
        }
    }

    #[test]
    fn test_primary_key_encoding() {
        // New top-level key.
        let map = make_map(&[("primary_key_encoding", "sparse")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(options.primary_key_encoding(), PrimaryKeyEncoding::Sparse);
        assert_eq!(
            options.primary_key_encoding,
            Some(PrimaryKeyEncoding::Sparse)
        );

        // Legacy memtable.type=partition_tree + legacy encoding.
        let map = make_map(&[
            ("memtable.type", "partition_tree"),
            ("memtable.partition_tree.primary_key_encoding", "sparse"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(options.memtable, None);
        assert_eq!(options.sst_format, Some(FormatType::Flat));
        assert_eq!(options.primary_key_encoding(), PrimaryKeyEncoding::Sparse);

        // Invalid value rejected.
        let map = make_map(&[("primary_key_encoding", "bogus")]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    #[test]
    fn test_legacy_partition_tree_overrides_sst_format() {
        // Legacy partition_tree memtable falls back to the default memtable and
        // overrides the SST format to flat, even when a different format was set.
        let map = make_map(&[
            ("memtable.type", "partition_tree"),
            ("sst_format", "primary_key"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(1, 1), &map).unwrap();
        assert_eq!(options.memtable, None);
        assert_eq!(options.sst_format, Some(FormatType::Flat));
    }

    #[test]
    fn test_bulk_memtable_overrides_sst_format() {
        // Bulk memtable produces flat-encoded ranges, so an explicit
        // `sst_format=primary_key` must be overridden to flat to keep the
        // in-memory and on-disk encodings in sync.
        let map = make_map(&[("memtable.type", "bulk"), ("sst_format", "primary_key")]);
        let options = RegionOptions::try_from_options(RegionId::new(1, 1), &map).unwrap();
        assert_eq!(
            options.memtable,
            Some(MemtableOptions::Bulk(BulkMemtableConfig::default()))
        );
        assert_eq!(options.sst_format, Some(FormatType::Flat));
    }

    #[test]
    fn test_unknown_memtable_type() {
        let map = make_map(&[("memtable.type", "no_such_memtable")]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    #[test]
    fn test_without_memtable_type() {
        let map = make_map(&[("memtable.partition_tree.index_max_keys_per_shard", "2048")]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());

        let map = make_map(&[("memtable.bulk.merge_threshold", "7")]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    #[test]
    fn test_with_merge_mode() {
        let map = make_map(&[("merge_mode", "last_row")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(MergeMode::LastRow, options.merge_mode());

        let map = make_map(&[("merge_mode", "last_non_null")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(MergeMode::LastNonNull, options.merge_mode());

        let map = make_map(&[("merge_mode", "unknown")]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    #[test]
    fn test_append_mode_allows_last_row_merge_mode() {
        let map = make_map(&[("append_mode", "true"), ("merge_mode", "last_row")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert!(options.append_mode);
        assert_eq!(MergeMode::LastRow, options.merge_mode());

        let map = make_map(&[("append_mode", "true"), ("merge_mode", "last_non_null")]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
    }

    #[test]
    fn test_with_all() {
        let wal_options = WalOptions::Kafka(KafkaWalOptions::new("test_topic".to_string()));
        let map = make_map(&[
            ("ttl", "7d"),
            ("compaction.twcs.trigger_file_num", "8"),
            ("compaction.twcs.max_output_file_size", "1GB"),
            ("compaction.twcs.time_window", "2h"),
            ("compaction.type", "twcs"),
            ("compaction.twcs.remote_compaction", "false"),
            ("compaction.twcs.fallback_to_local", "true"),
            ("storage", "S3"),
            ("append_mode", "false"),
            ("index.inverted_index.ignore_column_ids", "1,2,3"),
            ("index.inverted_index.segment_row_count", "512"),
            (
                WAL_OPTIONS_KEY,
                &serde_json::to_string(&wal_options).unwrap(),
            ),
            ("memtable.type", "bulk"),
            ("memtable.bulk.merge_threshold", "7"),
            ("memtable.bulk.encode_row_threshold", "11"),
            ("memtable.bulk.encode_bytes_threshold", "13"),
            ("memtable.bulk.max_merge_groups", "17"),
            ("merge_mode", "last_non_null"),
        ]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        let expect = RegionOptions {
            ttl: Some(Duration::from_secs(3600 * 24 * 7).into()),
            auto_flush_interval: None,
            compaction: CompactionOptions::Twcs(TwcsOptions {
                active_window_trigger_file_num: 8,
                active_window_l1_merge_trigger: 16,
                inactive_window_trigger_file_num: 2,
                inactive_window_l1_merge_trigger: 8,
                experimental_max_groups_per_window: 1,
                time_window: Some(Duration::from_secs(3600 * 2)),
                max_output_file_size: Some(ReadableSize::gb(1)),
                remote_compaction: false,
                fallback_to_local: true,
            }),
            compaction_override: true,
            compaction_output_parallelism: None,
            storage: Some("S3".to_string()),
            append_mode: false,
            skip_wal: false,
            wal_options,
            index_options: IndexOptions {
                inverted_index: InvertedIndexOptions {
                    ignore_column_ids: vec![1, 2, 3],
                    segment_row_count: 512,
                },
            },
            memtable: Some(MemtableOptions::Bulk(BulkMemtableConfig {
                merge_threshold: 7,
                encode_row_threshold: 11,
                encode_bytes_threshold: 13,
                max_merge_groups: 17,
            })),
            merge_mode: Some(MergeMode::LastNonNull),
            sst_format: Some(FormatType::Flat),
            max_row_group_row_count: None,
            primary_key_encoding: None,
            write_buffer_size: None,
            preserve_row_sequence: false,
            float_field_encoding: FloatFieldEncoding::default(),
        };
        assert_eq!(expect, options);
    }

    #[test]
    fn test_with_preserve_row_sequence() {
        let map = make_map(&[("append_mode", "false"), ("preserve_row_sequence", "true")]);
        let err = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
        assert!(err.to_string().contains("preserve_row_sequence"));

        let map = make_map(&[("append_mode", "true"), ("preserve_row_sequence", "true")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert!(options.append_mode);
        assert!(options.preserve_row_sequence);

        let map = make_map(&[("append_mode", "true")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert!(!options.preserve_row_sequence);

        let map = make_map(&[]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(RegionOptions::default(), options);
    }

    #[test]
    fn test_region_options_serde() {
        let options = RegionOptions {
            ttl: Some(Duration::from_secs(3600 * 24 * 7).into()),
            auto_flush_interval: None,
            compaction: CompactionOptions::Twcs(TwcsOptions {
                active_window_trigger_file_num: 8,
                active_window_l1_merge_trigger: 8,
                inactive_window_trigger_file_num: 2,
                inactive_window_l1_merge_trigger: 8,
                experimental_max_groups_per_window: 3,
                time_window: Some(Duration::from_secs(3600 * 2)),
                max_output_file_size: None,
                remote_compaction: false,
                fallback_to_local: true,
            }),
            compaction_override: false,
            storage: Some("S3".to_string()),
            append_mode: false,
            skip_wal: false,
            wal_options: WalOptions::Kafka(KafkaWalOptions::new("test_topic".to_string())),
            index_options: IndexOptions {
                inverted_index: InvertedIndexOptions {
                    ignore_column_ids: vec![1, 2, 3],
                    segment_row_count: 512,
                },
            },
            memtable: Some(MemtableOptions::Bulk(BulkMemtableConfig::default())),
            merge_mode: Some(MergeMode::LastNonNull),
            sst_format: None,
            max_row_group_row_count: None,
            primary_key_encoding: None,
            write_buffer_size: Some(ReadableSize::mb(128)),
            compaction_output_parallelism: Some(4),
            preserve_row_sequence: true,
            float_field_encoding: FloatFieldEncoding::default(),
        };
        let region_options_json_str = serde_json::to_string(&options).unwrap();
        assert!(region_options_json_str.contains("preserve_row_sequence"));
        let got: RegionOptions = serde_json::from_str(&region_options_json_str).unwrap();
        assert_eq!(options, got);

        // Old manifests without the key default to false.
        let old_region_options_json_str = r#"{"ttl":null}"#;
        let got: RegionOptions = serde_json::from_str(old_region_options_json_str).unwrap();
        assert_eq!(None, got.write_buffer_size);
        assert_eq!(None, got.compaction_output_parallelism);
        assert_eq!(4, got.compaction_output_parallelism_or(4));
        assert!(!got.preserve_row_sequence);
        assert_eq!(FloatFieldEncoding::Default, got.float_field_encoding);
        let CompactionOptions::Twcs(twcs) = got.compaction;
        assert_eq!(16, twcs.active_window_l1_merge_trigger);
        assert_eq!(8, twcs.inactive_window_l1_merge_trigger);

        let default_json = serde_json::to_value(RegionOptions::default()).unwrap();
        assert!(default_json.get(WRITE_BUFFER_SIZE_KEY).is_none());
    }

    #[test]
    fn test_region_options_str_serde() {
        // Notes: use empty string for `ignore_column_ids` to test the empty string case.
        let region_options_json_str = r#"{
  "ttl": "7days",
  "compaction": {
    "compaction.type": "twcs",
    "compaction.twcs.trigger_file_num": "8",
    "compaction.twcs.max_output_file_size": "7MB",
    "compaction.twcs.time_window": "2h"
  },
  "storage": "S3",
  "append_mode": false,
  "wal_options": {
    "wal.provider": "kafka",
    "wal.kafka.topic": "test_topic"
  },
  "index_options": {
    "index.inverted_index.ignore_column_ids": "",
    "index.inverted_index.segment_row_count": "512"
  },
  "memtable": {
    "memtable.type": "bulk"
  },
  "merge_mode": "last_non_null"
}"#;
        let got: RegionOptions = serde_json::from_str(region_options_json_str).unwrap();
        let options = RegionOptions {
            ttl: Some(Duration::from_secs(3600 * 24 * 7).into()),
            auto_flush_interval: None,
            compaction: CompactionOptions::Twcs(TwcsOptions {
                active_window_trigger_file_num: 8,
                active_window_l1_merge_trigger: 16,
                inactive_window_trigger_file_num: 2,
                inactive_window_l1_merge_trigger: 8,
                experimental_max_groups_per_window: 1,
                time_window: Some(Duration::from_secs(3600 * 2)),
                max_output_file_size: Some(ReadableSize::mb(7)),
                remote_compaction: false,
                fallback_to_local: true,
            }),
            compaction_override: false,
            storage: Some("S3".to_string()),
            append_mode: false,
            skip_wal: false,
            wal_options: WalOptions::Kafka(KafkaWalOptions::new("test_topic".to_string())),
            index_options: IndexOptions {
                inverted_index: InvertedIndexOptions {
                    ignore_column_ids: vec![],
                    segment_row_count: 512,
                },
            },
            memtable: Some(MemtableOptions::Bulk(BulkMemtableConfig::default())),
            merge_mode: Some(MergeMode::LastNonNull),
            sst_format: None,
            max_row_group_row_count: None,
            primary_key_encoding: None,
            write_buffer_size: None,
            compaction_output_parallelism: None,
            preserve_row_sequence: false,
            float_field_encoding: FloatFieldEncoding::default(),
        };
        assert_eq!(options, got);
    }

    #[test]
    fn test_compaction_output_parallelism_preserves_strategy_inheritance() {
        for parallelism in [None, Some(1), Some(4)] {
            let mut map = make_map(&[]);
            if let Some(parallelism) = parallelism {
                map.insert(
                    "compaction.experimental_output_parallelism".to_string(),
                    parallelism.to_string(),
                );
            }
            let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
            assert_eq!(parallelism, options.compaction_output_parallelism);
            assert_eq!(
                parallelism.unwrap_or(8),
                options.compaction_output_parallelism_or(8)
            );
            assert!(!options.compaction_override);

            map.insert("compaction.type".to_string(), "twcs".to_string());
            map.insert("compaction.twcs.time_window".to_string(), "2h".to_string());
            let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
            assert_eq!(parallelism, options.compaction_output_parallelism);
            assert_eq!(
                Some(Duration::from_secs(7200)),
                options.compaction.time_window()
            );
        }
    }

    #[test]
    fn test_invalid_compaction_output_parallelism() {
        for parallelism in ["0", "-1", "1.5", "invalid", "18446744073709551616"] {
            let map = make_map(&[("compaction.experimental_output_parallelism", parallelism)]);
            assert!(RegionOptions::try_from_options(RegionId::new(0, 0), &map).is_err());
        }
    }

    #[test]
    fn test_max_row_group_row_count() {
        // Default falls back to DEFAULT_ROW_GROUP_SIZE.
        assert_eq!(None, RegionOptions::default().max_row_group_row_count);
        assert_eq!(
            DEFAULT_ROW_GROUP_SIZE,
            RegionOptions::default().row_group_size()
        );

        // A configured value is parsed and used as the row group size.
        let map = make_map(&[("max_row_group_row_count", "51200")]);
        let options = RegionOptions::try_from_options(RegionId::new(0, 0), &map).unwrap();
        assert_eq!(Some(51200), options.max_row_group_row_count);
        assert_eq!(51200, options.row_group_size());

        // Zero is rejected.
        let map = make_map(&[("max_row_group_row_count", "0")]);
        assert!(RegionOptions::try_from_options(RegionId::new(0, 0), &map).is_err());
    }
}
