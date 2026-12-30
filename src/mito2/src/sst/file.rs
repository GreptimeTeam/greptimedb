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

//! Structures to describe metadata of files.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::hash::{Hash, Hasher};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use arrow_schema::extension::ExtensionType;
use base64::prelude::{BASE64_STANDARD, Engine};
use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_telemetry::{debug, error, warn};
use common_time::{TimeToLive, Timestamp};
use datatypes::extension::json::Json2ExtensionType;
use datatypes::schema::{FulltextBackend, FulltextOptions};
use partition::expr::PartitionExpr;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use store_api::metadata::ColumnMetadata;
use store_api::region_request::PathType;
use store_api::storage::{ColumnId, FileId, IndexVersion, RegionId, SequenceNumber};

use crate::access_layer::{AccessLayerRef, TempFileCleaner};
use crate::cache::CacheManagerRef;
use crate::cache::file_cache::{FileType, IndexKey};
use crate::region::options::IndexOptions;
use crate::series_index::samples::NarthexFlushOutputsHandle;
use crate::sst::file_metadata::MetadataRef;
use crate::sst::file_purger::FilePurgerRef;
use crate::sst::file_ref::{FileReferenceManager, FileReferenceManagerRef};
use crate::sst::index::fulltext_index::{FULLTEXT_BLOOM_VERSION, FULLTEXT_NATIVE_VERSION};
use crate::sst::location;
use crate::sst::parquet::SstInfo;
use crate::sst::parquet::writer::SstWriteGuard;
use crate::sst::primary_key::PrimaryKeyRangeMapper;

/// Custom serde functions for Bytes fields serialized as base64 strings.
fn serialize_bytes_option<S>(bytes: &Option<Bytes>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match bytes {
        None => serializer.serialize_none(),
        Some(b) => serializer.serialize_some(&BASE64_STANDARD.encode(b)),
    }
}

fn deserialize_bytes_option<'de, D>(deserializer: D) -> Result<Option<Bytes>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<String> = Option::deserialize(deserializer)?;
    match opt {
        None => Ok(None),
        Some(s) => {
            let decoded = BASE64_STANDARD
                .decode(&s)
                .map_err(serde::de::Error::custom)?;
            Ok(Some(Bytes::from(decoded)))
        }
    }
}

/// Custom serde functions for partition_expr field in FileMeta
fn serialize_partition_expr<S>(
    partition_expr: &Option<PartitionExprRef>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    use serde::ser::Error;

    match partition_expr {
        None => serializer.serialize_none(),
        Some(expr) => {
            let json_str = expr.as_json_str().map_err(S::Error::custom)?;
            serializer.serialize_some(&json_str)
        }
    }
}

fn deserialize_partition_expr<'de, D>(deserializer: D) -> Result<Option<PartitionExprRef>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;

    let opt_json_str: Option<String> = Option::deserialize(deserializer)?;
    match opt_json_str {
        None => Ok(None),
        Some(json_str) => {
            if json_str.is_empty() {
                // Empty string represents explicit "single-region/no-partition" designation
                Ok(None)
            } else {
                // Parse the JSON string to PartitionExpr
                PartitionExpr::from_json_str(&json_str)
                    .map(|expr| expr.map(PartitionExprRef::from))
                    .map_err(D::Error::custom)
            }
        }
    }
}

/// Type to store SST level.
pub type Level = u8;
/// Maximum level of SSTs.
pub const MAX_LEVEL: Level = 2;

pub(crate) const fn is_supported_level(level: Level) -> bool {
    level < MAX_LEVEL
}

fn deserialize_level<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Level, D::Error> {
    let level = Level::deserialize(deserializer)?;
    if !is_supported_level(level) {
        return Err(serde::de::Error::custom(format!(
            "Unsupported SST level {level}"
        )));
    }
    Ok(level)
}

/// Type to store index types for a column.
pub type IndexTypes = SmallVec<[IndexType; 6]>;

/// Cross-region file id.
///
/// It contains a region id and a file id. The string representation is `{region_id}/{file_id}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RegionFileId {
    /// The region that creates the file.
    region_id: RegionId,
    /// The id of the file.
    file_id: FileId,
}

impl RegionFileId {
    /// Creates a new [RegionFileId] from `region_id` and `file_id`.
    pub fn new(region_id: RegionId, file_id: FileId) -> Self {
        Self { region_id, file_id }
    }

    /// Gets the region id.
    pub fn region_id(&self) -> RegionId {
        self.region_id
    }

    /// Gets the file id.
    pub fn file_id(&self) -> FileId {
        self.file_id
    }
}

impl fmt::Display for RegionFileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.region_id, self.file_id)
    }
}

/// Unique identifier for an index file, combining the SST file ID and the index version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RegionIndexId {
    pub file_id: RegionFileId,
    pub version: IndexVersion,
}

impl RegionIndexId {
    pub fn new(file_id: RegionFileId, version: IndexVersion) -> Self {
        Self { file_id, version }
    }

    pub fn region_id(&self) -> RegionId {
        self.file_id.region_id
    }

    pub fn file_id(&self) -> FileId {
        self.file_id.file_id
    }
}

impl fmt::Display for RegionIndexId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.version == 0 {
            write!(f, "{}/{}", self.file_id.region_id, self.file_id.file_id)
        } else {
            write!(
                f,
                "{}/{}.{}",
                self.file_id.region_id, self.file_id.file_id, self.version
            )
        }
    }
}

/// Time range (min and max timestamps) of a SST file.
/// Both min and max are inclusive.
pub type FileTimeRange = (Timestamp, Timestamp);

/// Checks if two inclusive timestamp ranges overlap with each other.
pub(crate) fn overlaps(l: &FileTimeRange, r: &FileTimeRange) -> bool {
    let (l, r) = if l.0 <= r.0 { (l, r) } else { (r, l) };
    let (_, l_end) = l;
    let (r_start, _) = r;

    r_start <= l_end
}

/// Shared immutable metadata of an SST file.
pub type FileMetaRef = MetadataRef<FileMeta>;

/// Shared immutable partition expression.
pub type PartitionExprRef = MetadataRef<PartitionExpr>;

/// Physical encoding of an immutable SST. Legacy manifests contain Parquet files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FileFormat {
    #[default]
    Parquet,
    NarthexSamples(Box<NarthexSamplesMeta>),
    NarthexSeriesIndex(Box<NarthexSeriesIndexMeta>),
}

impl FileFormat {
    pub(crate) fn is_parquet(&self) -> bool {
        matches!(self, Self::Parquet)
    }
}

/// Region-manifest metadata for one immutable Narthex part.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NarthexPartMeta {
    /// Encoded size of the part in bytes.
    pub file_size: u64,
}

/// Sizes used to open a samples part and read its inline metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NarthexSamplePartMeta {
    /// Total encoded size of the part.
    pub file_size: u64,
    /// Encoded size of the metadata range at the end of the part.
    pub tail_size: u64,
}

/// Narthex samples objects owned by one immutable file ID.
/// Common bounds, statistics and sequence semantics remain in [`FileMeta`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NarthexSamplesMeta {
    /// Parts in part-ID order, starting at zero.
    pub parts: SmallVec<[NarthexSamplePartMeta; 1]>,
}

/// Immutable Narthex series file, stored independently of sample SSTs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NarthexSeriesIndexMeta {
    /// Bytes from the start of the final part catalog to EOF.
    pub catalog_tail_size: u64,
    /// Parts in part-ID order, starting at zero.
    pub parts: SmallVec<[NarthexPartMeta; 1]>,
}

/// Provenance of the physical `__sequence` column of an immutable SST.
///
/// A statement about the encoded bytes, not a read guarantee. Absence means
/// unproved, never "not original": a missing value states nothing.
/// `FileMeta::has_original_row_sequences` is the predicate for [`Self::Original`],
/// and [`FileMeta::preserve_row_sequence`] is the unrelated target-effective marker.
///
/// The statement is metadata of the file that carries it: admission keeps it for an object
/// the region already shows, and an external caller states nothing about an unseen object,
/// so relabelled bytes never carry one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowSequenceProvenance {
    /// Every encoded row keeps the sequence number that its region's allocator
    /// assigned to it, so the file's numbers form one allocator domain.
    Original,
    /// Numbers above `cut` are the allocator's own; `cut` and below may be substituted:
    /// a compaction may rewrite the column with one stamped number instead of the rows' own.
    /// `cut == 0` is the widest bound.
    SubstitutedUpTo {
        /// Highest physical number a writer may have substituted.
        cut: SequenceNumber,
    },
}

/// Metadata of a SST file.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct FileMeta {
    /// Region that created the file. The region id may not be the id of the current region.
    pub region_id: RegionId,
    /// Compared to normal file names, FileId ignore the extension
    pub file_id: FileId,
    /// Timestamp range of file. The timestamps have the same time unit as the
    /// data in the SST.
    pub time_range: FileTimeRange,
    /// SST level of the file.
    #[serde(deserialize_with = "deserialize_level")]
    pub level: Level,
    /// Size of the file.
    pub file_size: u64,
    /// Maximum uncompressed row group size of the file. 0 means unknown.
    pub max_row_group_uncompressed_size: u64,
    /// Maximum row group size of the file with string and binary values counted at their decoded
    /// size, which dictionary encoding hides from `max_row_group_uncompressed_size`. 0 means
    /// unknown (files written before this field), which is omitted from manifests.
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub max_row_group_decoded_size: u64,
    /// Available indexes of the file.
    pub available_indexes: IndexTypes,
    /// Created indexes for each column or JSON path in the file.
    ///
    /// This is essentially a more granular, column-level version of `available_indexes`,
    /// primarily used for manual index building in the asynchronous index construction mode.
    ///
    /// For backward compatibility, older `FileMeta` versions might only contain `available_indexes`.
    /// In such cases, we cannot deduce specific column index information from `available_indexes` alone.
    /// Therefore, defaulting this `indexes` field to an empty list during deserialization is a
    /// reasonable and necessary step to ensure column information consistency.
    pub indexes: Vec<ColumnIndexMetadata>,
    /// JSON path indexes known to be unsupported by this SST.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub json_path_index_skips: Vec<JsonPathIndexSkip>,
    /// Size of the index file.
    pub index_file_size: u64,
    /// Version of the index file.
    /// Used to generate the index file name: "{file_id}.{index_version}.puffin".
    /// Default is 0 (which maps to "{file_id}.puffin" for compatibility).
    pub index_version: u64,
    /// Number of rows in the file.
    ///
    /// For historical reasons, this field might be missing in old files. Thus
    /// the default value `0` doesn't means the file doesn't contains any rows,
    /// but instead means the number of rows is unknown.
    pub num_rows: u64,
    /// Number of row groups in the file.
    ///
    /// For historical reasons, this field might be missing in old files. Thus
    /// the default value `0` doesn't means the file doesn't contains any rows,
    /// but instead means the number of rows is unknown.
    pub num_row_groups: u64,
    /// File-level sequence bound or admission marker in the target region.
    ///
    /// Flush records the maximum input row sequence. Compaction outputs inherit
    /// the maximum input bound, or remain unknown if any input bound is unknown,
    /// independently of per-row sequence trust. This does not imply that every
    /// physical row has this sequence.
    /// Readers also use it to normalize foreign and legacy all-zero files.
    pub sequence: Option<NonZeroU64>,
    /// Partition expression from the region metadata when the file is created.
    ///
    /// Immutable expressions are shared by table and content where canonicalized,
    /// but serialized as JSON string for manifest compatibility.
    /// Compatibility behavior:
    /// - None: no partition expr was set when the file was created (legacy files).
    /// - Some(expr): partition expression from region metadata.
    #[serde(
        serialize_with = "serialize_partition_expr",
        deserialize_with = "deserialize_partition_expr"
    )]
    pub partition_expr: Option<PartitionExprRef>,
    /// Number of series in the file.
    ///
    /// The number is 0 if the series number is not available.
    pub num_series: u64,
    /// Minimum primary key value in the file, encoded as bytes.
    /// `None` if the primary key range is not available (e.g., legacy files).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_bytes_option",
        deserialize_with = "deserialize_bytes_option"
    )]
    pub primary_key_min: Option<Bytes>,
    /// Maximum primary key value in the file, encoded as bytes.
    /// `None` if the primary key range is not available (e.g., legacy files).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_bytes_option",
        deserialize_with = "deserialize_bytes_option"
    )]
    pub primary_key_max: Option<Bytes>,
    /// Whether the file preserves per-row sequence numbers usable for exact
    /// row-level sequence filtering.
    /// Merely retaining physical input sequences during compaction does not
    /// restore this capability for untrusted inputs.
    #[serde(default, skip_serializing_if = "is_false")]
    pub preserve_row_sequence: bool,
    /// Whether `greptimedb.deduped` in this file's Parquet footer was emitted
    /// by an engine writer that folded row versions. Defaults to `false` so
    /// legacy manifests and checkpoints rewritten across a downgrade fail closed.
    #[serde(default, skip_serializing_if = "is_false")]
    pub dedup_marker_trusted: bool,
    /// Provenance of the physical `__sequence` column, present only when a producer
    /// proved it and omitted otherwise.
    ///
    /// Independent of [`Self::preserve_row_sequence`], which is a target-effective
    /// read guarantee rather than a statement about the encoded bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_sequence_provenance: Option<RowSequenceProvenance>,
    /// Sequence that every row of a copied Narthex file had in the source region, if it was
    /// not the encoded one. It only orders row versions: unlike [`Self::sequence`], it says
    /// nothing about when this region admitted the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copied_row_sequence: Option<NonZeroU64>,
    /// Physical encoding, omitted for legacy Parquet files.
    #[serde(default, skip_serializing_if = "FileFormat::is_parquet")]
    pub format: FileFormat,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// Formats a debug field with a custom closure, as a stable replacement for
/// the unstable `DebugStruct::field_with`.
struct DebugFmt<F: Fn(&mut Formatter<'_>) -> fmt::Result>(F);

impl<F: Fn(&mut Formatter<'_>) -> fmt::Result> std::fmt::Debug for DebugFmt<F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        (self.0)(f)
    }
}

// Hashing file identity avoids traversing indexes and expressions on every lookup.
// Full equality still distinguishes metadata versions of the same physical file.
impl Hash for FileMeta {
    fn hash<H: Hasher>(&self, state: &mut H) {
        RegionFileId::new(self.region_id, self.file_id).hash(state);
    }
}

impl Debug for FileMeta {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut debug_struct = f.debug_struct("FileMeta");
        debug_struct
            .field("format", &self.format)
            .field("region_id", &self.region_id)
            .field("file_id", &DebugFmt(|f| write!(f, "{} ", self.file_id)))
            .field(
                "time_range",
                &DebugFmt(|f| {
                    write!(
                        f,
                        "({}, {}) ",
                        self.time_range.0.to_iso8601_string(),
                        self.time_range.1.to_iso8601_string()
                    )
                }),
            )
            .field("level", &self.level)
            .field("file_size", &ReadableSize(self.file_size))
            .field(
                "max_row_group_uncompressed_size",
                &ReadableSize(self.max_row_group_uncompressed_size),
            )
            .field(
                "max_row_group_decoded_size",
                &ReadableSize(self.max_row_group_decoded_size),
            );
        if self.exists_index() {
            debug_struct
                .field("available_indexes", &self.available_indexes)
                .field("indexes", &self.indexes)
                .field("index_file_size", &ReadableSize(self.index_file_size));
        }
        debug_struct
            .field("num_rows", &self.num_rows)
            .field("num_row_groups", &self.num_row_groups)
            .field(
                "sequence",
                &DebugFmt(|f| match self.sequence {
                    None => {
                        write!(f, "None")
                    }
                    Some(seq) => {
                        write!(f, "{}", seq)
                    }
                }),
            )
            .field("partition_expr", &self.partition_expr)
            .field("num_series", &self.num_series);
        if self.dedup_marker_trusted {
            debug_struct.field("dedup_marker_trusted", &self.dedup_marker_trusted);
        }
        if let Some(provenance) = &self.row_sequence_provenance {
            debug_struct.field("row_sequence_provenance", provenance);
        }
        if let Some(sequence) = &self.copied_row_sequence {
            debug_struct.field("copied_row_sequence", sequence);
        }
        if self.primary_key_min.is_some() || self.primary_key_max.is_some() {
            debug_struct
                .field(
                    "primary_key_min",
                    &self.primary_key_min.as_ref().map(|b| b.len()),
                )
                .field(
                    "primary_key_max",
                    &self.primary_key_max.as_ref().map(|b| b.len()),
                );
        }
        debug_struct.finish()
    }
}

/// Type of index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum IndexType {
    /// Inverted index.
    InvertedIndex,
    /// Full-text index.
    FulltextIndex,
    /// Bloom Filter index
    BloomFilterIndex,
    /// Retained for manifests written with the removed experimental vector index.
    VectorIndex,
    /// HyperLogLog distinct-value estimate.
    HllIndex,
    /// KLL rank estimate.
    KllIndex,
    /// Misra–Gries frequency estimate.
    MgIndex,
}

/// Metadata of indexes created for a column or one of its JSON paths in an SST file.
///
/// This structure tracks which index types have been successfully created for a column.
/// It provides more granular, column-level index information compared to the file-level
/// `available_indexes` field in [`FileMeta`].
///
/// This is primarily used for:
/// - Manual index building in asynchronous index construction mode
/// - Verifying index consistency between files and region metadata
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ColumnIndexMetadata {
    /// The column ID this index metadata applies to.
    pub column_id: ColumnId,
    /// Path segments within the column, or `None` for a whole-column index.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub json_path: Option<Vec<String>>,
    /// Index types successfully created for this target.
    pub created_indexes: IndexTypes,
    /// Format version of the column's fulltext index: [`FULLTEXT_NATIVE_VERSION`] for
    /// native postings, [`FULLTEXT_BLOOM_VERSION`] or above for Bloom. `0` means not
    /// recorded: the column has no fulltext index, or its index is a Tantivy or legacy
    /// Bloom index, which `ssts_index_meta` reports as Bloom version 1.
    #[serde(skip_serializing_if = "is_zero")]
    pub fulltext_bloom_version: u8,
    /// Whether the column's native fulltext index records term positions.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub fulltext_positions: bool,
}

/// A configured JSON path index that could not be built for this SST.
///
/// An empty `path` marks a whole-column native full-text index skipped because the
/// SST's data exceeded the native index limits in effect when it was indexed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JsonPathIndexSkip {
    pub column_id: ColumnId,
    pub path: Vec<String>,
    pub index_type: IndexType,
}

fn is_zero(version: &u8) -> bool {
    *version == 0
}

impl FileMeta {
    /// Checks whether two manifest entries describe the same compaction input.
    /// Index generations may change after a unit picks its samples.
    pub(crate) fn same_compaction_data(&self, other: &Self) -> bool {
        let mut picked = self.clone();
        let mut current = other.clone();
        for meta in [&mut picked, &mut current] {
            meta.available_indexes = Default::default();
            meta.indexes = Default::default();
            meta.json_path_index_skips.clear();
            meta.index_file_size = 0;
            meta.index_version = 0;
        }
        picked == current
    }

    /// Returns the authoritative object path, using the first part for Narthex files.
    pub fn file_path(&self, table_dir: &str, path_type: PathType) -> String {
        let region_dir =
            || location::region_dir_from_table_dir(table_dir, self.region_id, path_type);
        match &self.format {
            FileFormat::NarthexSamples(_) => {
                let dir = location::narthex_samples_dir(&region_dir(), self.file_id);
                location::narthex_part_path(&dir, 0, "samples")
            }
            FileFormat::NarthexSeriesIndex(_) => {
                let dir = location::narthex_series_index_dir(&region_dir(), self.file_id);
                location::narthex_part_path(&dir, 0, "series")
            }
            FileFormat::Parquet => location::sst_file_path(table_dir, self.file_id(), path_type),
        }
    }

    /// Returns the Narthex artifact kind and finalized part count, or `None` for Parquet.
    pub(crate) fn narthex_kind_and_parts(&self) -> Option<(NarthexFileKind, usize)> {
        match &self.format {
            FileFormat::Parquet => None,
            FileFormat::NarthexSamples(meta) => Some((NarthexFileKind::Samples, meta.parts.len())),
            FileFormat::NarthexSeriesIndex(meta) => {
                Some((NarthexFileKind::SeriesIndex, meta.parts.len()))
            }
        }
    }

    /// Resolves a Narthex artifact directory against the physical owner's region.
    pub(crate) fn narthex_dir(&self, region_dir: &str) -> Option<String> {
        self.narthex_kind_and_parts()
            .map(|(kind, _)| kind.dir(region_dir, self.file_id))
    }

    /// Returns part paths and sizes in part-ID order for the physical owner's directory.
    pub(crate) fn narthex_objects(&self, region_dir: &str) -> Option<Vec<(String, u64)>> {
        let dir = self.narthex_dir(region_dir)?;
        let part_object = |extension, id, file_size| {
            (location::narthex_part_path(&dir, id, extension), file_size)
        };
        match &self.format {
            FileFormat::Parquet => None,
            FileFormat::NarthexSamples(meta) => Some(
                meta.parts
                    .iter()
                    .enumerate()
                    .map(|(id, part)| part_object("samples", id, part.file_size))
                    .collect(),
            ),
            FileFormat::NarthexSeriesIndex(meta) => Some(
                meta.parts
                    .iter()
                    .enumerate()
                    .map(|(id, part)| part_object("series", id, part.file_size))
                    .collect(),
            ),
        }
    }

    /// Checks that a Narthex inventory describes one complete immutable artifact.
    pub(crate) fn valid_inventory(&self) -> bool {
        let size = match &self.format {
            FileFormat::Parquet => return true,
            FileFormat::NarthexSamples(meta) => {
                if meta.parts.is_empty() {
                    return false;
                }
                meta.parts.iter().try_fold(0u64, |total, part| {
                    if part.tail_size == 0 || part.tail_size >= part.file_size {
                        return None;
                    }
                    total.checked_add(part.file_size)
                })
            }
            FileFormat::NarthexSeriesIndex(meta) => {
                use crate::series_index::columnar::{SERIES_HEADER_SIZE, SERIES_TRAILER_SIZE};
                let Some(final_part) = meta.parts.last() else {
                    return false;
                };
                if meta.catalog_tail_size <= SERIES_TRAILER_SIZE
                    || final_part
                        .file_size
                        .checked_sub(meta.catalog_tail_size)
                        .is_none_or(|start| start < SERIES_HEADER_SIZE)
                    || meta.parts.len() > u32::MAX as usize
                {
                    return false;
                }
                meta.parts.iter().try_fold(0u64, |total, part| {
                    if part.file_size <= SERIES_HEADER_SIZE + SERIES_TRAILER_SIZE {
                        return None;
                    }
                    total.checked_add(part.file_size)
                })
            }
        };
        size == Some(self.file_size)
    }

    /// Returns whether this file's row sequences are trusted in the target region.
    ///
    /// Foreign files use their target-local sequence barrier; local files require
    /// the preserve marker because their physical sequences belong to this region.
    pub(crate) fn is_effective_target_sequence_trusted(&self, target_region_id: RegionId) -> bool {
        if self.region_id != target_region_id {
            self.sequence.is_some()
        } else {
            self.preserve_row_sequence
        }
    }

    /// Returns whether this file's encoded rows carry the sequence numbers its own
    /// region's allocator assigned to them.
    ///
    /// True only for an affirmative producer statement on a Parquet encoding. It is not
    /// [`Self::preserve_row_sequence`] and must not be derived from the target
    /// barrier, dedup markers, or footer statistics.
    pub(crate) fn has_original_row_sequences(&self) -> bool {
        matches!(self.format, FileFormat::Parquet)
            && matches!(
                self.row_sequence_provenance,
                Some(RowSequenceProvenance::Original)
            )
    }

    /// Returns the primary key range if both min and max are present.
    pub fn primary_key_range(&self) -> Option<(Bytes, Bytes)> {
        match (&self.primary_key_min, &self.primary_key_max) {
            (Some(min), Some(max)) => Some((min.clone(), max.clone())),
            _ => None,
        }
    }

    pub fn exists_index(&self) -> bool {
        !self.available_indexes.is_empty()
            || self
                .indexes
                .iter()
                .any(|index| !index.created_indexes.is_empty())
    }

    /// Returns whether the index has a known readable length for cache downloads.
    /// A zero size does not remove the descriptor or its cleanup obligations.
    pub fn has_downloadable_index(&self) -> bool {
        self.exists_index() && self.index_file_size > 0
    }

    pub fn index_version(&self) -> Option<IndexVersion> {
        if self.exists_index() {
            Some(self.index_version)
        } else {
            None
        }
    }

    /// Whether the index file is up-to-date comparing to another file meta.
    pub fn is_index_up_to_date(&self, other: &FileMeta) -> bool {
        self.exists_index() && other.exists_index() && self.index_version >= other.index_version
    }

    /// Returns true if the file has an inverted index
    pub fn inverted_index_available(&self) -> bool {
        self.available_indexes.contains(&IndexType::InvertedIndex)
    }

    /// Returns true if the file has a fulltext index
    pub fn fulltext_index_available(&self) -> bool {
        self.available_indexes.contains(&IndexType::FulltextIndex)
    }

    /// Returns true if the file has a bloom filter index.
    pub fn bloom_filter_index_available(&self) -> bool {
        self.available_indexes
            .contains(&IndexType::BloomFilterIndex)
    }

    pub fn index_file_size(&self) -> u64 {
        self.index_file_size
    }

    /// Returns whether this SST's recorded built-in indexes satisfy the region's index configuration.
    ///
    /// - Each required whole-column index must be present. Extra whole-column indexes are allowed.
    /// - Each configured JSON path index must be present or have a matching [`JsonPathIndexSkip`]
    ///   for the same column, path, and index type.
    /// - A built full-text index must meet the minimum Bloom format version, or be native
    ///   postings for other backends, even if the SST also records a skip for that target.
    ///   Native postings of a target configured with positions must record them.
    /// - A whole-column skip satisfies only a native full-text index.
    /// - A built JSON path index whose configuration was removed makes the SST inconsistent.
    ///   A skip left over from a removed configuration is harmless.
    pub fn is_index_consistent_with_region(
        &self,
        metadata: &[ColumnMetadata],
        index_options: &IndexOptions,
    ) -> bool {
        let mut columns = HashMap::new();
        let mut paths: HashMap<_, HashMap<&[String], &ColumnIndexMetadata>> = HashMap::new();
        for index in &self.indexes {
            if let Some(path) = &index.json_path {
                for &kind in &index.created_indexes {
                    paths
                        .entry((index.column_id, kind))
                        .or_default()
                        .insert(path, index);
                }
            } else {
                columns.insert(index.column_id, index);
            }
        }

        let skipped: HashSet<_> = self
            .json_path_index_skips
            .iter()
            .map(|skip| (skip.column_id, skip.path.as_slice(), skip.index_type))
            .collect();
        for column in metadata {
            let id = column.column_id;
            let schema = &column.column_schema;
            let mut has_indexes = |path: Option<&[String]>,
                                   inverted: bool,
                                   fulltext: Option<&FulltextOptions>,
                                   skipping: bool| {
                let native = fulltext
                    .is_some_and(|opts| opts.enable && opts.backend != FulltextBackend::Bloom);
                let positions = native && fulltext.is_some_and(|opts| opts.positions);
                let fulltext_version = fulltext.filter(|opts| opts.enable).map(|opts| {
                    if opts.backend == FulltextBackend::Bloom {
                        FULLTEXT_BLOOM_VERSION
                    } else {
                        FULLTEXT_NATIVE_VERSION
                    }
                });
                for (kind, required) in [
                    (IndexType::InvertedIndex, inverted.then_some(0)),
                    (IndexType::FulltextIndex, fulltext_version),
                    (IndexType::BloomFilterIndex, skipping.then_some(0)),
                ] {
                    let Some(required) = required else { continue };
                    let built = match path {
                        Some(path) => paths
                            .get_mut(&(id, kind))
                            .and_then(|built| built.remove(path)),
                        None => columns
                            .get(&id)
                            .filter(|index| index.created_indexes.contains(&kind))
                            .copied(),
                    };
                    // Native and Bloom versions share one field, and every Bloom
                    // version is above the native one.
                    let exact = native && kind == IndexType::FulltextIndex;
                    // An index with positions also serves a column without them.
                    let missing_positions = positions
                        && kind == IndexType::FulltextIndex
                        && built.is_some_and(|index| !index.fulltext_positions);
                    match built.map(|index| index.fulltext_bloom_version) {
                        Some(version)
                            if !missing_positions
                                && (version == required || (!exact && version > required)) =>
                        {
                            continue;
                        }
                        None if path.is_some_and(|path| skipped.contains(&(id, path, kind))) => {
                            continue;
                        }
                        None if path.is_none()
                            && native
                            && kind == IndexType::FulltextIndex
                            && skipped.contains(&(id, &[], kind)) =>
                        {
                            continue;
                        }
                        _ => {}
                    }
                    debug!(
                        "Missing or outdated index, region_id: {}, file_id: {}, column_id: {id}, path: {path:?}, index_type: {kind:?}",
                        self.region_id, self.file_id
                    );
                    return false;
                }
                true
            };

            let inverted = &index_options.inverted_index;
            let inverted_enabled = inverted.segment_row_count > 0;
            if !has_indexes(
                None,
                inverted_enabled
                    && schema.is_inverted_indexed()
                    && !inverted.ignore_column_ids.contains(&id),
                schema.fulltext_options().ok().flatten().as_ref(),
                schema.is_skipping_indexed(),
            ) {
                return false;
            }
            if !schema.data_type.is_json2() {
                continue;
            }
            let extension = match schema.extension_type::<Json2ExtensionType>() {
                Ok(Some(extension)) => extension,
                Ok(None) => continue,
                Err(_) => return false,
            };
            for hint in extension.metadata().json_settings().type_hints() {
                if !has_indexes(
                    Some(&hint.path),
                    inverted_enabled && hint.inverted_index,
                    hint.fulltext_index
                        .as_ref()
                        .filter(|_| column.semantic_type != api::v1::SemanticType::Tag),
                    hint.skipping_index.is_some(),
                ) {
                    return false;
                }
            }
        }
        // Each configured path index was removed above. Any remaining one is obsolete.
        paths.values().all(HashMap::is_empty)
    }

    /// Returns the cross-region file id.
    pub fn file_id(&self) -> RegionFileId {
        RegionFileId::new(self.region_id, self.file_id)
    }

    /// Returns the RegionIndexId for this file.
    pub fn index_id(&self) -> RegionIndexId {
        RegionIndexId::new(self.file_id(), self.index_version)
    }
}

/// Handle to a SST file.
#[derive(Clone)]
pub struct FileHandle {
    inner: Arc<FileHandleInner>,
}

impl fmt::Debug for FileHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileHandle")
            .field("meta", self.meta_ref())
            .field("compacting", &self.compacting())
            .field("deleted", &self.is_deleted())
            .finish()
    }
}

/// Folds file-level sequence bounds into the output sequence bound of a merge.
///
/// A bound can be a row maximum or an admission marker; compaction must
/// preserve both for sequence-based pruning. Unknown bounds must remain
/// unknown rather than being replaced with a partial maximum.
pub(crate) fn known_max_input_sequence<'a>(
    inputs: impl IntoIterator<Item = &'a FileMeta>,
) -> Option<NonZeroU64> {
    let mut max: Option<NonZeroU64> = None;
    for input in inputs {
        let sequence = input.sequence?;
        max = Some(max.map_or(sequence, |current| current.max(sequence)));
    }
    max
}

impl FileHandle {
    /// Creates a new logical SST reference. Index replacements must reuse its lifetime.
    pub fn new(meta: impl Into<FileMetaRef>, file_purger: FilePurgerRef) -> FileHandle {
        let meta = meta.into();
        let pk_range = meta.primary_key_range();
        FileHandle {
            inner: Arc::new(FileHandleInner::new(meta, file_purger, pk_range)),
        }
    }

    #[cfg(test)]
    pub fn new_with_primary_key_range(
        meta: FileMeta,
        file_purger: FilePurgerRef,
        primary_key_range: Option<(Bytes, Bytes)>,
    ) -> FileHandle {
        FileHandle {
            inner: Arc::new(FileHandleInner::new(
                meta.into(),
                file_purger,
                primary_key_range,
            )),
        }
    }

    /// Replaces an index metadata view without splitting the underlying SST lifetime.
    pub(crate) fn with_updated_index(&self, meta: impl Into<FileMetaRef>) -> Self {
        let meta = meta.into();
        debug_assert_eq!(self.file_id(), meta.file_id());
        let primary_key_range = meta
            .primary_key_range()
            .or_else(|| self.raw_primary_key_range());
        let lifetime = self.inner.lifetime.clone();
        Self {
            inner: Arc::new(FileHandleInner::with_lifetime(
                meta,
                lifetime,
                primary_key_range,
            )),
        }
    }

    /// Advances the metadata used for final purge without changing this view.
    ///
    /// A removed file can be recorded with index metadata newer than this handle's
    /// view, for example when an async index build republished it after a compaction
    /// pick. Final purge must include that index generation; older metadata never
    /// replaces newer metadata.
    pub(crate) fn advance_cleanup_metadata(&self, meta: &FileMeta) {
        self.inner.lifetime.advance(meta);
    }

    /// Returns the region id of the file.
    pub fn region_id(&self) -> RegionId {
        self.inner.meta.region_id
    }

    /// Returns whether this file's row sequences are trusted in the target region.
    ///
    /// Foreign files use their target-local sequence barrier; local files require
    /// the preserve marker because their physical sequences belong to this region.
    pub(crate) fn is_effective_target_sequence_trusted(&self, target_region_id: RegionId) -> bool {
        self.meta_ref()
            .is_effective_target_sequence_trusted(target_region_id)
    }

    /// Returns the cross-region file id.
    pub fn file_id(&self) -> RegionFileId {
        RegionFileId::new(self.inner.meta.region_id, self.inner.meta.file_id)
    }

    /// Returns the RegionIndexId for this file.
    pub fn index_id(&self) -> RegionIndexId {
        RegionIndexId::new(self.file_id(), self.inner.meta.index_version)
    }

    /// Returns the complete file path of the file.
    pub fn file_path(&self, table_dir: &str, path_type: PathType) -> String {
        self.meta_ref().file_path(table_dir, path_type)
    }

    /// Returns the time range of the file.
    pub fn time_range(&self) -> FileTimeRange {
        self.inner.meta.time_range
    }

    /// Mark the file as deleted and will delete it on drop asynchronously
    pub fn mark_deleted(&self) {
        if !self.inner.lifetime.deleted.swap(true, Ordering::Relaxed) {
            self.inner
                .lifetime
                .file_purger
                .invalidate_file(&self.inner.meta);
        }
    }

    pub fn compacting(&self) -> bool {
        self.inner.compacting.load(Ordering::Relaxed)
    }

    pub fn set_compacting(&self, compacting: bool) {
        self.inner.compacting.store(compacting, Ordering::Relaxed);
    }

    pub(crate) fn mark_metadata_miss(&self) {
        self.inner
            .lifetime
            .metadata_miss
            .store(true, Ordering::Relaxed);
    }

    /// Returns whether the metadata missed the cache since the last call.
    pub(crate) fn take_metadata_miss(&self) -> bool {
        self.inner
            .lifetime
            .metadata_miss
            .swap(false, Ordering::Relaxed)
    }

    /// Atomically marks this file as compacting if it is currently available.
    pub fn try_set_compacting(&self) -> bool {
        self.inner
            .compacting
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    /// Returns a reference to the [FileMeta].
    pub fn meta_ref(&self) -> &FileMeta {
        &self.inner.meta
    }

    pub fn file_purger(&self) -> FilePurgerRef {
        self.inner.lifetime.file_purger.clone()
    }

    pub fn size(&self) -> u64 {
        self.inner.meta.file_size
    }

    /// Checks whether the whole file is expired.
    pub(crate) fn is_expired(&self, now: &Timestamp, ttl: &TimeToLive) -> bool {
        match ttl.is_expired(&self.time_range().1, now) {
            Ok(expired) => expired,
            Err(error) => {
                common_telemetry::error!(error; "Failed to calculate region TTL expire time");
                false
            }
        }
    }

    pub fn index_size(&self) -> u64 {
        self.inner.meta.index_file_size
    }

    pub fn num_rows(&self) -> usize {
        self.inner.meta.num_rows as usize
    }

    pub fn dedup_marker_trusted(&self) -> bool {
        self.inner.meta.dedup_marker_trusted
    }

    pub fn level(&self) -> Level {
        self.inner.meta.level
    }

    pub fn is_deleted(&self) -> bool {
        self.inner.lifetime.deleted.load(Ordering::Relaxed)
    }

    /// Returns bounds aligned to the caller's pinned schema, before any comparison
    /// or aggregation. Unknown and invalid statistics cannot exclude possible data.
    pub(crate) fn primary_key_range(
        &self,
        mapper: &PrimaryKeyRangeMapper,
    ) -> Option<(Bytes, Bytes)> {
        debug_assert_eq!(self.region_id().table_id(), mapper.region_id().table_id());
        if let Some(range) = self
            .inner
            .primary_key_range
            .read()
            .unwrap()
            .as_deref()
            .and_then(|range| range.aligned(mapper.schema_version()))
        {
            return range.clone();
        }
        // Recheck under the write lock: another snapshot may have replaced the cached schema.
        let mut cached_range = self.inner.primary_key_range.write().unwrap();
        if cached_range.is_none() {
            let raw = self.inner.meta.primary_key_range()?;
            *cached_range = Some(Box::new(PrimaryKeyRange::Raw(raw)));
        }
        let aligned = cached_range.as_deref_mut()?.align(mapper);
        match aligned {
            Ok(range) => range,
            Err(err) => {
                warn!(err; "Invalid SST primary key range; using unknown bounds, region: {}, file: {}, schema version: {}",
                    self.region_id(), self.file_id(), mapper.schema_version());
                None
            }
        }
    }

    /// Returns original statistics for metadata hydration, never schema-aligned bounds.
    pub fn raw_primary_key_range(&self) -> Option<(Bytes, Bytes)> {
        self.inner
            .primary_key_range
            .read()
            .unwrap()
            .as_deref()
            .map(PrimaryKeyRange::raw)
            .cloned()
            .or_else(|| self.inner.meta.primary_key_range())
    }

    pub(crate) fn set_primary_key_range(&self, primary_key_range: (Bytes, Bytes)) {
        // SST contents are immutable. Hydrate missing raw statistics without
        // replacing the source of already cached schema views.
        let mut range = self.inner.primary_key_range.write().unwrap();
        if range.is_none() && self.inner.meta.primary_key_range().is_none() {
            *range = Some(Box::new(PrimaryKeyRange::Raw(primary_key_range)));
        }
    }
}

type PrimaryKeyBounds = (Bytes, Bytes);

/// A single-slot cache shared by file handles. Always retain the source bounds so
/// older snapshots and changed defaults can realign without interpreting padded values as stored.
enum PrimaryKeyRange {
    Raw(PrimaryKeyBounds),
    Aligned {
        raw: PrimaryKeyBounds,
        schema_version: u64,
        bounds: Option<PrimaryKeyBounds>,
    },
}

impl PrimaryKeyRange {
    fn raw(&self) -> &PrimaryKeyBounds {
        match self {
            Self::Raw(raw) | Self::Aligned { raw, .. } => raw,
        }
    }

    fn aligned(&self, target_version: u64) -> Option<&Option<PrimaryKeyBounds>> {
        match self {
            Self::Aligned {
                schema_version,
                bounds,
                ..
            } if *schema_version == target_version => Some(bounds),
            _ => None,
        }
    }

    fn align(
        &mut self,
        mapper: &PrimaryKeyRangeMapper,
    ) -> crate::error::Result<Option<PrimaryKeyBounds>> {
        if let Some(bounds) = self.aligned(mapper.schema_version()) {
            return Ok(bounds.clone());
        }
        let raw = self.raw().clone();
        let aligned = mapper.map(raw.clone());
        // Failed mappings also occupy the cache, so repeated hits don't repeat the warning.
        *self = Self::Aligned {
            raw,
            schema_version: mapper.schema_version(),
            bounds: aligned.as_ref().ok().cloned().flatten(),
        };
        aligned
    }
}

/// Inner data of [FileHandle].
///
/// Contains meta of the file, and other mutable info like whether the file is compacting.
struct FileHandleInner {
    meta: FileMetaRef,
    compacting: AtomicBool,
    /// Allocated only for derived bounds; boxing keeps handles without a cache small.
    primary_key_range: RwLock<Option<Box<PrimaryKeyRange>>>,
    lifetime: Arc<SstLifetime>,
}

impl Drop for FileHandleInner {
    fn drop(&mut self) {
        if let Some(manager) = &self.lifetime.file_ref_manager {
            manager.remove_file(&self.meta);
        }
    }
}

impl FileHandleInner {
    fn new(
        meta: FileMetaRef,
        file_purger: FilePurgerRef,
        primary_key_range: Option<(Bytes, Bytes)>,
    ) -> Self {
        let file_ref_manager = file_purger.file_ref_manager();
        // Normalize expressions while metadata is still exclusively owned.
        let meta = Self::register_metadata(meta, file_ref_manager.as_deref());
        let lifetime = Arc::new(SstLifetime {
            meta: Mutex::new(meta.clone()),
            deleted: AtomicBool::new(false),
            metadata_miss: AtomicBool::new(false),
            file_purger,
            file_ref_manager,
        });
        Self::from_registered_metadata(meta, lifetime, primary_key_range)
    }

    fn with_lifetime(
        meta: FileMetaRef,
        lifetime: Arc<SstLifetime>,
        primary_key_range: Option<(Bytes, Bytes)>,
    ) -> Self {
        let meta = Self::register_metadata(meta, lifetime.file_ref_manager.as_deref());
        *lifetime.meta.lock().unwrap() = meta.clone();
        Self::from_registered_metadata(meta, lifetime, primary_key_range)
    }

    /// Every runtime view is interned before it enters the reference registry.
    fn register_metadata(meta: FileMetaRef, manager: Option<&FileReferenceManager>) -> FileMetaRef {
        if let Some(manager) = manager {
            let meta = manager.file_metadata_interner.intern(meta);
            manager.register_file(&meta);
            meta
        } else {
            meta
        }
    }

    fn from_registered_metadata(
        meta: FileMetaRef,
        lifetime: Arc<SstLifetime>,
        primary_key_range: Option<(Bytes, Bytes)>,
    ) -> Self {
        // Raw bounds already in metadata need no per-handle cache until alignment.
        let primary_key_range = primary_key_range
            .filter(|range| meta.primary_key_range().as_ref() != Some(range))
            .map(|range| Box::new(PrimaryKeyRange::Raw(range)));
        Self {
            meta,
            compacting: AtomicBool::new(false),
            primary_key_range: RwLock::new(primary_key_range),
            lifetime,
        }
    }
}

/// Physical deletion must wait for readers of every index metadata version.
/// Independent logical references (for example, copied regions) do not share this guard.
struct SstLifetime {
    /// Latest metadata ensures final purge includes indexes newer than the last reader's view.
    meta: Mutex<FileMetaRef>,
    deleted: AtomicBool,
    /// Whether a read of the file's metadata missed the cache since a read of
    /// its data last took the flag to download the file into the write cache.
    /// Kept here so handles with a newer index version share it.
    metadata_miss: AtomicBool,
    file_purger: FilePurgerRef,
    /// Tracks each metadata view's readers independently for object-store index GC.
    file_ref_manager: Option<FileReferenceManagerRef>,
}

impl SstLifetime {
    /// Keeps the metadata used for final purge at least as new as `meta`.
    fn advance(&self, meta: &FileMeta) {
        let mut current = self.meta.lock().unwrap();
        if meta.index_version >= current.index_version {
            *current = meta.clone().into();
        }
    }
}

impl Drop for SstLifetime {
    fn drop(&mut self) {
        if self.deleted.load(Ordering::Acquire) {
            self.file_purger
                .purge_file(self.meta.get_mut().unwrap().as_ref().clone());
        }
    }
}

/// Delete files for a region.
/// - `region_id`: Region id.
/// - `file_ids`: List of (file id, index version) tuples to delete.
/// - `delete_index`: Whether to delete the index file from the cache.
/// - `access_layer`: Access layer to delete files.
/// - `cache_manager`: Cache manager to remove files from cache.
pub async fn delete_files(
    region_id: RegionId,
    file_ids: &[(FileId, u64)],
    delete_index: bool,
    access_layer: &AccessLayerRef,
    cache_manager: &Option<CacheManagerRef>,
) -> crate::error::Result<()> {
    // Remove cached metadata for these immutable files.
    if let Some(cache) = &cache_manager {
        for (file_id, _) in file_ids {
            cache.invalidate_range_results(*file_id);
            cache
                .remove_parquet_meta_data(RegionFileId::new(region_id, *file_id))
                .await;
        }
    }
    let mut attempted_files = Vec::with_capacity(file_ids.len());
    let mut index_ids = Vec::new();

    for (file_id, index_version) in file_ids {
        let region_file_id = RegionFileId::new(region_id, *file_id);
        attempted_files.push(*file_id);
        index_ids.extend(
            (0..=*index_version).map(|version| RegionIndexId::new(region_file_id, version)),
        );
    }

    access_layer
        .delete_ssts(region_id, &attempted_files)
        .await?;
    access_layer.delete_indexes(&index_ids).await?;

    debug!(
        "Attempted to delete {} files for region {}: {:?}",
        attempted_files.len(),
        region_id,
        attempted_files
    );

    for (file_id, index_version) in file_ids {
        purge_index_cache_stager(
            region_id,
            delete_index,
            access_layer,
            cache_manager,
            *file_id,
            *index_version,
        )
        .await;
    }
    Ok(())
}

/// Removes an exclusively owned Narthex artifact from the write cache and object storage.
///
/// Evicts numbered write-cache entries when `part_count` is known, then recursively deletes the
/// artifact directory for `kind`. Partial uploads without finalized metadata pass `None` and
/// still remove the directory from object storage.
pub(crate) async fn purge_narthex_artifact(
    region_id: RegionId,
    file_id: FileId,
    kind: NarthexFileKind,
    part_count: Option<usize>,
    access_layer: &AccessLayerRef,
    cache_manager: &Option<CacheManagerRef>,
) -> crate::error::Result<()> {
    if let Some(parts) = part_count
        && let Some(write_cache) = cache_manager.as_ref().and_then(|c| c.write_cache())
    {
        for part in 0..u32::try_from(parts).unwrap_or(u32::MAX) {
            write_cache
                .remove(IndexKey::new(region_id, file_id, kind.part_file_type(part)))
                .await;
        }
    }
    let region_dir = access_layer.build_region_dir(region_id);
    let dir = kind.dir(&region_dir, file_id);
    access_layer.delete_narthex_dir(&dir).await
}

#[derive(Clone, Copy)]
enum UncommittedFile {
    Parquet {
        index_version: u64,
        has_index: bool,
    },
    Narthex {
        kind: NarthexFileKind,
        parts: Option<usize>,
    },
}

/// The type of Narthex output registered before its manifest metadata is available.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NarthexFileKind {
    Samples,
    SeriesIndex,
}

impl NarthexFileKind {
    /// Resolves the artifact directory for `file_id` under `region_dir`.
    pub(crate) fn dir(self, region_dir: &str, file_id: FileId) -> String {
        match self {
            Self::Samples => location::narthex_samples_dir(region_dir, file_id),
            Self::SeriesIndex => location::narthex_series_index_dir(region_dir, file_id),
        }
    }

    /// Returns the write-cache [`FileType`] for numbered part `part`.
    pub(crate) fn part_file_type(self, part: u32) -> FileType {
        match self {
            Self::Samples => FileType::Samples(part),
            Self::SeriesIndex => FileType::Series(part),
        }
    }
}

/// Tracks SSTs from creation until their manifest edit is committed.
///
/// Flush and local compaction jobs use this to remove files that were written successfully but
/// abandoned by cancellation or a later failure.
#[derive(Clone)]
pub(crate) struct UncommittedSsts {
    region_id: RegionId,
    files: Arc<Mutex<HashMap<FileId, UncommittedFile>>>,
    /// Reuse records of the encoded parts this job wrote, keyed by every file they name.
    ///
    /// A record is dropped when one of its files is deleted and when the edit that references
    /// them is published, so it never outlives what it names.
    series_index_records: Arc<Mutex<HashMap<FileId, NarthexFlushOutputsHandle>>>,
    access_layer: AccessLayerRef,
    cache_manager: Option<CacheManagerRef>,
}

#[async_trait::async_trait]
impl SstWriteGuard for UncommittedSsts {
    async fn before_create_narthex(
        &self,
        file_id: RegionFileId,
        kind: NarthexFileKind,
    ) -> crate::error::Result<()> {
        self.files.lock().unwrap().insert(
            file_id.file_id(),
            UncommittedFile::Narthex { kind, parts: None },
        );
        Ok(())
    }

    fn narthex_samples_written(&self, info: &SstInfo) {
        self.track(std::slice::from_ref(info));
    }

    async fn before_create(&self, file_id: RegionFileId) -> crate::error::Result<()> {
        // An index can be created before its final metadata is available.
        self.track_before_upload(file_id.file_id(), true);
        Ok(())
    }
}

impl UncommittedSsts {
    pub(crate) fn new(
        region_id: RegionId,
        access_layer: AccessLayerRef,
        cache_manager: Option<CacheManagerRef>,
    ) -> Self {
        Self {
            region_id,
            files: Arc::new(Mutex::new(HashMap::new())),
            series_index_records: Arc::new(Mutex::new(HashMap::new())),
            access_layer,
            cache_manager,
        }
    }

    /// Tracks newly finalized SSTs before they become visible in the manifest.
    pub(crate) fn track(&self, ssts: &[SstInfo]) {
        let mut files = self.files.lock().unwrap();
        for sst in ssts {
            files.insert(
                sst.file_id,
                match &sst.format {
                    FileFormat::Parquet => UncommittedFile::Parquet {
                        index_version: sst.index_metadata.version,
                        has_index: sst.index_metadata.file_size > 0,
                    },
                    FileFormat::NarthexSamples(samples) => UncommittedFile::Narthex {
                        kind: NarthexFileKind::Samples,
                        parts: Some(samples.parts.len()),
                    },
                    FileFormat::NarthexSeriesIndex(index) => UncommittedFile::Narthex {
                        kind: NarthexFileKind::SeriesIndex,
                        parts: Some(index.parts.len()),
                    },
                },
            );
        }
    }

    /// Records the parts of a finalized series index before publication.
    pub(crate) fn track_series_index(&self, file: &FileMeta) {
        if let FileFormat::NarthexSeriesIndex(index) = &file.format {
            self.files.lock().unwrap().insert(
                file.file_id,
                UncommittedFile::Narthex {
                    parts: Some(index.parts.len()),
                    kind: NarthexFileKind::SeriesIndex,
                },
            );
        }
    }

    /// Ties the retry record of `file` to the file itself.
    pub(crate) fn track_series_index_record(
        &self,
        file_id: FileId,
        record: NarthexFlushOutputsHandle,
    ) {
        self.series_index_records
            .lock()
            .unwrap()
            .insert(file_id, record);
    }

    /// Tracks an SST before it is uploaded, so a cancelled upload is still removed.
    pub(crate) fn track_before_upload(&self, file_id: FileId, with_index: bool) {
        self.files.lock().unwrap().insert(
            file_id,
            UncommittedFile::Parquet {
                index_version: 0,
                has_index: with_index,
            },
        );
    }

    /// Disarms cleanup after the manifest edit has committed or may have committed.
    ///
    /// A manifest update error does not guarantee that the edit was not persisted. Once an edit
    /// may become visible, its SSTs must be retained to avoid deleting referenced files.
    pub(crate) fn disarm_cleanup(&self) {
        self.files.lock().unwrap().clear();
    }

    /// Drops the retry records of the series indexes a published edit references.
    ///
    /// A published index is committed and applied, so no retry reuses it. Dropping the record
    /// also releases the rows it kept and the reservation they still held.
    pub(crate) fn release_series_index_records(&self) {
        let records = std::mem::take(&mut *self.series_index_records.lock().unwrap());
        for record in records.into_values() {
            record.clear();
        }
    }

    #[cfg(test)]
    pub(crate) fn num_tracked_files(&self) -> usize {
        self.files.lock().unwrap().len()
    }

    /// Removes all finalized SSTs still owned by this job.
    pub(crate) async fn cleanup(&self) {
        if let Err(err) = self.try_cleanup().await {
            error!(err; "Failed to clean uncommitted SSTs for region {}", self.region_id);
        }
    }

    /// Performs best-effort cleanup, draining tracked files without retaining failed deletions for retry.
    async fn try_cleanup(&self) -> crate::error::Result<()> {
        let files = std::mem::take(&mut *self.files.lock().unwrap());
        if files.is_empty() {
            return Ok(());
        }

        let mut delete_index = false;
        let mut file_ids = Vec::new();
        let mut failure = None;
        for (id, file) in files {
            match file {
                UncommittedFile::Parquet {
                    index_version,
                    has_index,
                } => {
                    file_ids.push((id, index_version));
                    delete_index |= has_index;
                }
                UncommittedFile::Narthex { kind, parts } => {
                    if matches!(kind, NarthexFileKind::SeriesIndex)
                        && let Some(record) = self.series_index_records.lock().unwrap().remove(&id)
                    {
                        // A record that outlived the file it names would let a retry publish
                        // a missing object.
                        record.clear();
                    }
                    // Cancellation can leave the initial Puffin sidecar before its metadata
                    // reaches the caller, so cleanup always covers version 0.
                    let index_id = RegionIndexId::new(RegionFileId::new(self.region_id, id), 0);
                    if let Err(error) = self.access_layer.delete_index(index_id).await {
                        failure = Some(error);
                    }
                    if let Err(error) = purge_narthex_artifact(
                        self.region_id,
                        id,
                        kind,
                        parts,
                        &self.access_layer,
                        &self.cache_manager,
                    )
                    .await
                    {
                        debug!(
                            "Failed to clean uncommitted Narthex artifact {id} for region {}: {error}",
                            self.region_id
                        );
                        failure = Some(error);
                    }
                }
            }
        }
        if !file_ids.is_empty() {
            // An aborted write leaves its temporary file behind.
            let store = self
                .cache_manager
                .as_ref()
                .and_then(|c| c.write_cache())
                .map(|c| c.file_cache().local_store())
                .unwrap_or_else(|| self.access_layer.object_store().clone());
            TempFileCleaner::new(self.region_id, store)
                .clean_uncommitted(file_ids.iter().map(|(id, _)| *id))
                .await;
        }
        delete_files(
            self.region_id,
            &file_ids,
            delete_index,
            &self.access_layer,
            &self.cache_manager,
        )
        .await?;
        failure.map_or(Ok(()), Err)
    }

    #[cfg(test)]
    pub(crate) async fn cleanup_for_test(&self) -> crate::error::Result<()> {
        self.try_cleanup().await
    }
}

pub async fn delete_indexes(
    index_ids: &[RegionIndexId],
    access_layer: &AccessLayerRef,
    cache_manager: &Option<CacheManagerRef>,
) -> crate::error::Result<()> {
    if index_ids.is_empty() {
        return Ok(());
    }

    if let Err(e) = access_layer.delete_indexes(index_ids).await {
        error!(e; "Failed to batch delete index files");

        for index_id in index_ids {
            delete_index_and_purge(*index_id, access_layer, cache_manager).await?;
        }

        return Ok(());
    }

    purge_indexes(index_ids, access_layer, cache_manager).await;

    Ok(())
}

async fn delete_index_and_purge(
    index_id: RegionIndexId,
    access_layer: &AccessLayerRef,
    cache_manager: &Option<CacheManagerRef>,
) -> crate::error::Result<()> {
    access_layer.delete_index(index_id).await?;
    purge_index_cache_stager(
        index_id.region_id(),
        true,
        access_layer,
        cache_manager,
        index_id.file_id(),
        index_id.version,
    )
    .await;
    Ok(())
}

async fn purge_indexes(
    index_ids: &[RegionIndexId],
    access_layer: &AccessLayerRef,
    cache_manager: &Option<CacheManagerRef>,
) {
    for index_id in index_ids {
        purge_index_cache_stager(
            index_id.region_id(),
            true,
            access_layer,
            cache_manager,
            index_id.file_id(),
            index_id.version,
        )
        .await;
    }
}

async fn purge_index_cache_stager(
    region_id: RegionId,
    delete_index: bool,
    access_layer: &AccessLayerRef,
    cache_manager: &Option<CacheManagerRef>,
    file_id: FileId,
    index_version: u64,
) {
    if let Some(write_cache) = cache_manager.as_ref().and_then(|cache| cache.write_cache()) {
        // Removes index file from the cache.
        if delete_index {
            write_cache
                .remove(IndexKey::new(
                    region_id,
                    file_id,
                    FileType::Puffin(index_version),
                ))
                .await;
        }

        // Remove the SST file from the cache.
        write_cache
            .remove(IndexKey::new(region_id, file_id, FileType::Parquet))
            .await;
    }

    // Purges index content in the stager.
    if let Err(e) = access_layer
        .puffin_manager_factory()
        .purge_stager(RegionIndexId::new(
            RegionFileId::new(region_id, file_id),
            index_version,
        ))
        .await
    {
        error!(e; "Failed to purge stager with index file, file_id: {}, index_version: {}, region: {}",
                file_id, index_version, region_id);
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{
        ColumnSchema, FulltextAnalyzer, FulltextBackend, FulltextOptions, SkippingIndexOptions,
    };
    use datatypes::value::Value;
    use partition::expr::{PartitionExpr, col};

    use super::*;

    #[test]
    fn test_narthex_part_paths_follow_inventory_order() {
        let samples = FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
            parts: smallvec::smallvec![
                NarthexSamplePartMeta {
                    file_size: 11,
                    tail_size: 5
                },
                NarthexSamplePartMeta {
                    file_size: 7,
                    tail_size: 3
                },
            ],
        }));
        let series = FileFormat::NarthexSeriesIndex(Box::new(NarthexSeriesIndexMeta {
            catalog_tail_size: 150,
            parts: smallvec::smallvec![
                NarthexPartMeta { file_size: 200 },
                NarthexPartMeta { file_size: 250 }
            ],
        }));
        for (format, extension, sizes) in [
            (samples, "samples", [11, 7]),
            (series, "series", [200, 250]),
        ] {
            let meta = FileMeta {
                file_size: sizes.iter().sum(),
                format,
                ..Default::default()
            };
            assert!(meta.valid_inventory());
            let dir = if extension == "series" {
                format!("owner/index/{}/", meta.file_id)
            } else {
                format!("owner/{}/", meta.file_id)
            };
            let entries = meta.narthex_objects("owner/").unwrap();
            let expected = vec![
                (format!("{dir}part-0.{extension}"), sizes[0]),
                (format!("{dir}part-1.{extension}"), sizes[1]),
            ];
            assert_eq!(entries, expected);
        }
    }

    #[test]
    fn test_narthex_file_metadata_compatibility() {
        let legacy = serde_json::to_value(FileMeta::default()).unwrap();
        assert!(legacy.get("format").is_none());
        assert_eq!(
            serde_json::from_value::<FileMeta>(legacy).unwrap().format,
            FileFormat::Parquet
        );

        let decode = |fixture: &str| {
            let json: serde_json::Value = serde_json::from_str(fixture).unwrap();
            let edit = &json["actions"][0]["Edit"];
            ["files_to_add", "series_indexes_to_add"]
                .map(|field| serde_json::from_value::<Vec<FileMeta>>(edit[field].clone()).unwrap())
        };
        let canonical = decode(include_str!(
            "../../../../tests/compatibility/manifest/narthex/delta.json"
        ));
        for (files, name) in canonical
            .iter()
            .zip(["narthex_samples", "narthex_series_index"])
        {
            assert!(!files.is_empty());
            for file in files {
                let json = serde_json::to_value(file).unwrap();
                assert!(json["format"].get(name).is_some());
                assert_eq!(&serde_json::from_value::<FileMeta>(json).unwrap(), file);
            }
        }
    }

    #[test]
    fn test_shared_metadata_keeps_independent_lifetimes() {
        let meta = FileMetaRef::from(FileMeta::default());
        let purger = Arc::new(crate::sst::file_purger::NoopFilePurger);
        let first = FileHandle::new(meta.clone(), purger.clone());
        let second = FileHandle::new(meta.clone(), purger);
        assert!(FileMetaRef::ptr_eq(&meta, &first.inner.meta));
        assert!(FileMetaRef::ptr_eq(
            &meta,
            &first.inner.lifetime.meta.lock().unwrap()
        ));
        assert!(!Arc::ptr_eq(&first.inner.lifetime, &second.inner.lifetime));
        assert!(first.inner.primary_key_range.read().unwrap().is_none());
        first.mark_deleted();
        assert!(!second.is_deleted());

        let mut updated = meta.as_ref().clone();
        updated.index_version = 1;
        let updated = FileMetaRef::from(updated);
        second.mark_metadata_miss();
        let replacement = second.with_updated_index(updated.clone());
        assert!(replacement.take_metadata_miss());
        assert!(!second.take_metadata_miss());
        assert_eq!(second.meta_ref().index_version, 0);
        assert_eq!(replacement.meta_ref().index_version, 1);
        assert!(Arc::ptr_eq(
            &replacement.inner.lifetime,
            &second.inner.lifetime
        ));
        assert!(FileMetaRef::ptr_eq(
            &updated,
            &second.inner.lifetime.meta.lock().unwrap()
        ));
    }

    #[test]
    fn test_runtime_handles_share_partition_expressions() {
        #[derive(Debug)]
        struct TrackedPurger(FileReferenceManagerRef);

        impl crate::sst::file_purger::FilePurger for TrackedPurger {
            fn purge_file(&self, _: FileMeta) {}

            fn file_ref_manager(&self) -> Option<FileReferenceManagerRef> {
                Some(self.0.clone())
            }
        }

        let purger = Arc::new(TrackedPurger(Arc::new(FileReferenceManager::new(None))));
        let handles: Vec<_> = (0..2)
            .map(|_| {
                FileHandle::new(
                    FileMeta {
                        region_id: RegionId::new(1, 1),
                        file_id: FileId::random(),
                        partition_expr: Some(col("tag").lt(Value::UInt32(10)).into()),
                        ..Default::default()
                    },
                    purger.clone(),
                )
            })
            .collect();
        assert!(PartitionExprRef::ptr_eq(
            handles[0].meta_ref().partition_expr.as_ref().unwrap(),
            handles[1].meta_ref().partition_expr.as_ref().unwrap(),
        ));
    }

    #[test]
    fn test_raw_metadata_bounds_do_not_allocate_a_cache() {
        let bounds = (Bytes::from_static(b"a"), Bytes::from_static(b"z"));
        let meta = FileMeta {
            primary_key_min: Some(bounds.0.clone()),
            primary_key_max: Some(bounds.1.clone()),
            ..Default::default()
        };
        let handle = FileHandle::new(meta, Arc::new(crate::sst::file_purger::NoopFilePurger));
        assert_eq!(Some(bounds.clone()), handle.raw_primary_key_range());
        assert!(handle.inner.primary_key_range.read().unwrap().is_none());
        handle.set_primary_key_range((Bytes::from_static(b"b"), Bytes::from_static(b"y")));
        assert_eq!(Some(bounds), handle.raw_primary_key_range());
        assert!(handle.inner.primary_key_range.read().unwrap().is_none());
    }

    fn create_file_meta(file_id: FileId, level: Level) -> FileMeta {
        FileMeta {
            region_id: 0.into(),
            file_id,
            time_range: FileTimeRange::default(),
            level,
            file_size: 0,
            max_row_group_uncompressed_size: 0,
            available_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
            indexes: vec![ColumnIndexMetadata {
                column_id: 0,
                created_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
                ..Default::default()
            }],
            index_file_size: 0,
            index_version: 0,
            num_rows: 0,
            num_row_groups: 0,
            sequence: None,
            partition_expr: None,
            num_series: 0,
            ..Default::default()
        }
    }

    #[test]
    fn test_sketch_manifest_compatibility() {
        let legacy = r#"{
            "region_id": 0,
            "file_id": "bc5896ec-e4d8-4017-a80d-f2de73188d55",
            "time_range": [
                {"value": 0, "unit": "Millisecond"},
                {"value": 0, "unit": "Millisecond"}
            ],
            "available_indexes": [],
            "indexes": [],
            "level": 0
        }"#;
        let legacy: FileMeta = serde_json::from_str(legacy).unwrap();
        assert!(legacy.indexes.is_empty());
        assert!(!legacy.exists_index());
        let old_column = r#"{"column_id":3,"created_indexes":["InvertedIndex"]}"#;
        let column: ColumnIndexMetadata = serde_json::from_str(old_column).unwrap();
        assert_eq!(
            serde_json::to_value(&column).unwrap(),
            serde_json::from_str::<serde_json::Value>(old_column).unwrap()
        );
        let mut metadata = legacy.clone();
        metadata.index_version = 7;
        metadata.indexes = vec![ColumnIndexMetadata {
            column_id: 3,
            created_indexes: SmallVec::from_iter([
                IndexType::HllIndex,
                IndexType::KllIndex,
                IndexType::MgIndex,
            ]),
            ..Default::default()
        }];
        let encoded = serde_json::to_string(&metadata).unwrap();
        let decoded: FileMeta = serde_json::from_str(&encoded).unwrap();
        assert_eq!(metadata, decoded);
        assert!(decoded.exists_index());
        assert_eq!(decoded.index_version(), Some(7));
        assert_eq!(
            serde_json::to_value(&decoded.indexes[0].created_indexes).unwrap(),
            serde_json::json!(["HllIndex", "KllIndex", "MgIndex"])
        );
    }

    #[test]
    fn test_deserialize_file_meta() {
        let file_meta = create_file_meta(FileId::random(), 0);
        let serialized_file_meta = serde_json::to_string(&file_meta).unwrap();
        let deserialized_file_meta = serde_json::from_str(&serialized_file_meta);
        assert_eq!(file_meta, deserialized_file_meta.unwrap());
    }

    #[test]
    fn test_deserialize_from_string() {
        let json_file_meta = "{\"region_id\":0,\"file_id\":\"bc5896ec-e4d8-4017-a80d-f2de73188d55\",\
        \"time_range\":[{\"value\":0,\"unit\":\"Millisecond\"},{\"value\":0,\"unit\":\"Millisecond\"}],\
        \"available_indexes\":[\"InvertedIndex\"],\"indexes\":[{\"column_id\": 0, \"created_indexes\": [\"InvertedIndex\"]}],\"level\":0}";
        let file_meta = create_file_meta(
            FileId::from_str("bc5896ec-e4d8-4017-a80d-f2de73188d55").unwrap(),
            0,
        );
        let deserialized_file_meta: FileMeta = serde_json::from_str(json_file_meta).unwrap();
        assert_eq!(file_meta, deserialized_file_meta);
    }

    #[test]
    fn test_deserialize_legacy_vector_index() {
        let json = r#"{
            "region_id": 0,
            "file_id": "bc5896ec-e4d8-4017-a80d-f2de73188d55",
            "time_range": [{"value":0,"unit":"Millisecond"},{"value":0,"unit":"Millisecond"}],
            "available_indexes": ["VectorIndex", "InvertedIndex"],
            "indexes": [{"column_id": 1, "created_indexes": ["VectorIndex"]}],
            "level": 0
        }"#;
        let meta: FileMeta = serde_json::from_str(json).unwrap();
        assert!(meta.inverted_index_available());
        assert!(!meta.fulltext_index_available());
        assert!(!meta.bloom_filter_index_available());
        let encoded = serde_json::to_value(&meta).unwrap();
        assert_eq!(
            encoded["available_indexes"],
            serde_json::json!(["VectorIndex", "InvertedIndex"])
        );
        assert_eq!(
            encoded["indexes"][0]["created_indexes"],
            serde_json::json!(["VectorIndex"])
        );
    }

    #[test]
    fn test_file_meta_with_partition_expr() {
        let file_id = FileId::random();
        let partition_expr = PartitionExpr::new(
            col("a"),
            partition::expr::RestrictedOp::GtEq,
            Value::UInt32(10).into(),
        );

        let file_meta_with_partition = FileMeta {
            region_id: 0.into(),
            file_id,
            time_range: FileTimeRange::default(),
            level: 0,
            file_size: 0,
            max_row_group_uncompressed_size: 0,
            available_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
            indexes: vec![ColumnIndexMetadata {
                column_id: 0,
                created_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
                ..Default::default()
            }],
            index_file_size: 0,
            index_version: 0,
            num_rows: 0,
            num_row_groups: 0,
            sequence: None,
            partition_expr: Some(partition_expr.clone().into()),
            num_series: 0,
            ..Default::default()
        };

        // Test serialization/deserialization
        let serialized = serde_json::to_string(&file_meta_with_partition).unwrap();
        let deserialized: FileMeta = serde_json::from_str(&serialized).unwrap();
        assert_eq!(file_meta_with_partition, deserialized);

        // Verify the serialized JSON contains the expected partition expression string
        let serialized_value: serde_json::Value = serde_json::from_str(&serialized).unwrap();
        assert!(serialized_value["partition_expr"].as_str().is_some());
        let partition_expr_json = serialized_value["partition_expr"].as_str().unwrap();
        assert!(partition_expr_json.contains("\"Column\":\"a\""));
        assert!(partition_expr_json.contains("\"op\":\"GtEq\""));

        // Test with None (legacy files)
        let file_meta_none = FileMeta {
            partition_expr: None,
            ..file_meta_with_partition.clone()
        };
        let serialized_none = serde_json::to_string(&file_meta_none).unwrap();
        let deserialized_none: FileMeta = serde_json::from_str(&serialized_none).unwrap();
        assert_eq!(file_meta_none, deserialized_none);
    }

    #[test]
    fn test_file_meta_partition_expr_backward_compatibility() {
        // Test that we can deserialize old JSON format with partition_expr as string
        let json_with_partition_expr = r#"{
            "region_id": 0,
            "file_id": "bc5896ec-e4d8-4017-a80d-f2de73188d55",
            "time_range": [
                {"value": 0, "unit": "Millisecond"},
                {"value": 0, "unit": "Millisecond"}
            ],
            "level": 0,
            "file_size": 0,
            "available_indexes": ["InvertedIndex"],
            "index_file_size": 0,
            "num_rows": 0,
            "num_row_groups": 0,
            "sequence": null,
            "partition_expr": "{\"Expr\":{\"lhs\":{\"Column\":\"a\"},\"op\":\"GtEq\",\"rhs\":{\"Value\":{\"UInt32\":10}}}}"
        }"#;

        let file_meta: FileMeta = serde_json::from_str(json_with_partition_expr).unwrap();
        assert!(file_meta.partition_expr.is_some());
        let expr = file_meta.partition_expr.unwrap();
        assert_eq!(format!("{}", expr), "a >= 10");

        // Test empty partition expression string
        let json_with_empty_expr = r#"{
            "region_id": 0,
            "file_id": "bc5896ec-e4d8-4017-a80d-f2de73188d55",
            "time_range": [
                {"value": 0, "unit": "Millisecond"},
                {"value": 0, "unit": "Millisecond"}
            ],
            "level": 0,
            "file_size": 0,
            "available_indexes": [],
            "index_file_size": 0,
            "num_rows": 0,
            "num_row_groups": 0,
            "sequence": null,
            "partition_expr": ""
        }"#;

        let file_meta_empty: FileMeta = serde_json::from_str(json_with_empty_expr).unwrap();
        assert!(file_meta_empty.partition_expr.is_none());

        // Test null partition expression
        let json_with_null_expr = r#"{
            "region_id": 0,
            "file_id": "bc5896ec-e4d8-4017-a80d-f2de73188d55",
            "time_range": [
                {"value": 0, "unit": "Millisecond"},
                {"value": 0, "unit": "Millisecond"}
            ],
            "level": 0,
            "file_size": 0,
            "available_indexes": [],
            "index_file_size": 0,
            "num_rows": 0,
            "num_row_groups": 0,
            "sequence": null,
            "partition_expr": null
        }"#;

        let file_meta_null: FileMeta = serde_json::from_str(json_with_null_expr).unwrap();
        assert!(file_meta_null.partition_expr.is_none());

        // Test partition expression doesn't exist
        let json_with_empty_expr = r#"{
            "region_id": 0,
            "file_id": "bc5896ec-e4d8-4017-a80d-f2de73188d55",
            "time_range": [
                {"value": 0, "unit": "Millisecond"},
                {"value": 0, "unit": "Millisecond"}
            ],
            "level": 0,
            "file_size": 0,
            "available_indexes": [],
            "index_file_size": 0,
            "num_rows": 0,
            "num_row_groups": 0,
            "sequence": null
        }"#;

        let file_meta_empty: FileMeta = serde_json::from_str(json_with_empty_expr).unwrap();
        assert!(file_meta_empty.partition_expr.is_none());
    }

    #[test]
    fn test_json_path_index_manifest_compatibility() {
        let legacy: FileMeta = serde_json::from_str(
            r#"{"indexes":[{"column_id":7,"created_indexes":["InvertedIndex"]}]}"#,
        )
        .unwrap();
        assert!(legacy.indexes[0].json_path.is_none());
        assert!(legacy.json_path_index_skips.is_empty());

        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/compatibility/manifest/json_path_indexes/file-meta.json"
        ))
        .unwrap();
        let file: FileMeta = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(file.indexes[0].json_path.as_deref().unwrap(), ["a", "b"]);
        assert_eq!(file.indexes[1].json_path.as_deref().unwrap(), ["a.b"]);
        assert!(file.indexes[2].json_path.is_none());
        assert!(
            file.json_path_index_skips
                .iter()
                .any(|skip| skip.column_id == 7
                    && skip.path == ["a", "b"]
                    && skip.index_type == IndexType::FulltextIndex)
        );
        let encoded = serde_json::to_value(file).unwrap();
        for key in ["indexes", "json_path_index_skips"] {
            assert_eq!(encoded[key], fixture[key]);
        }
    }

    #[test]
    fn test_file_meta_indexes_backward_compatibility() {
        // Old FileMeta format without the 'indexes' field
        let json_old_file_meta = r#"{
            "region_id": 0,
            "file_id": "bc5896ec-e4d8-4017-a80d-f2de73188d55",
            "time_range": [
                {"value": 0, "unit": "Millisecond"},
                {"value": 0, "unit": "Millisecond"}
            ],
            "available_indexes": ["InvertedIndex"],
            "level": 0,
            "file_size": 0,
            "index_file_size": 0,
            "num_rows": 0,
            "num_row_groups": 0
        }"#;

        let deserialized_file_meta: FileMeta = serde_json::from_str(json_old_file_meta).unwrap();

        // Verify backward compatibility: indexes field should default to empty vec
        assert_eq!(deserialized_file_meta.indexes, vec![]);

        let expected_indexes: IndexTypes = SmallVec::from_iter([IndexType::InvertedIndex]);
        assert_eq!(deserialized_file_meta.available_indexes, expected_indexes);

        assert_eq!(
            deserialized_file_meta.file_id,
            FileId::from_str("bc5896ec-e4d8-4017-a80d-f2de73188d55").unwrap()
        );
        assert!(!deserialized_file_meta.preserve_row_sequence);
    }

    #[test]
    fn test_file_meta_preserve_row_sequence_serde() {
        let file_meta = FileMeta {
            preserve_row_sequence: true,
            ..Default::default()
        };

        let serialized = serde_json::to_string(&file_meta).unwrap();
        let value: serde_json::Value = serde_json::from_str(&serialized).unwrap();
        assert_eq!(value["preserve_row_sequence"], true);

        let deserialized: FileMeta = serde_json::from_str(&serialized).unwrap();
        assert_eq!(file_meta, deserialized);

        let file_meta_false = FileMeta {
            preserve_row_sequence: false,
            ..file_meta.clone()
        };
        let serialized_false = serde_json::to_string(&file_meta_false).unwrap();
        let value_false: serde_json::Value = serde_json::from_str(&serialized_false).unwrap();
        assert!(value_false.get("preserve_row_sequence").is_none());
    }

    #[test]
    fn test_file_meta_row_sequence_provenance() {
        let region_id = RegionId::from_u64(4294967297);
        let file_id = FileId::from_str("4b220a70-2b03-4641-9687-b65d94641208").unwrap();
        let file_meta = FileMeta {
            region_id,
            file_id,
            row_sequence_provenance: Some(RowSequenceProvenance::Original),
            ..Default::default()
        };
        assert!(file_meta.has_original_row_sequences());

        let value = serde_json::to_value(&file_meta).unwrap();
        assert_eq!(
            serde_json::json!("original"),
            value["row_sequence_provenance"]
        );
        assert_eq!(
            file_meta,
            serde_json::from_value::<FileMeta>(value).unwrap()
        );

        // A non-Parquet encoding has no sequence column this statement could describe.
        let non_parquet = FileMeta {
            format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
                parts: Default::default(),
            })),
            ..file_meta.clone()
        };
        assert!(!non_parquet.has_original_row_sequences());

        // Absence is omitted and never means "not original".
        let unproved = FileMeta {
            region_id,
            file_id,
            ..Default::default()
        };
        let value = serde_json::to_value(&unproved).unwrap();
        assert!(value.get("row_sequence_provenance").is_none());
        let decoded = serde_json::from_value::<FileMeta>(value).unwrap();
        assert!(!decoded.has_original_row_sequences());
        assert_eq!(unproved, decoded);
    }

    #[test]
    fn test_file_meta_substituted_up_to_serde() {
        let region_id = RegionId::from_u64(4294967297);
        let file_id = FileId::from_str("4b220a70-2b03-4641-9687-b65d94641208").unwrap();
        let file_meta = FileMeta {
            region_id,
            file_id,
            row_sequence_provenance: Some(RowSequenceProvenance::SubstitutedUpTo { cut: 7 }),
            ..Default::default()
        };
        assert!(!file_meta.has_original_row_sequences());

        let value = serde_json::to_value(&file_meta).unwrap();
        assert_eq!(
            serde_json::json!({"substituted_up_to": {"cut": 7}}),
            value["row_sequence_provenance"]
        );
        assert_eq!(
            file_meta,
            serde_json::from_value::<FileMeta>(value).unwrap()
        );
    }

    #[test]
    fn test_is_index_consistent_with_region() {
        fn new_column_meta(
            id: ColumnId,
            name: &str,
            inverted: bool,
            fulltext: bool,
            skipping: bool,
        ) -> ColumnMetadata {
            let mut column_schema =
                ColumnSchema::new(name, ConcreteDataType::string_datatype(), true);
            if inverted {
                column_schema = column_schema.with_inverted_index(true);
            }
            if fulltext {
                column_schema = column_schema
                    .with_fulltext_options(FulltextOptions::new_unchecked(
                        true,
                        FulltextAnalyzer::English,
                        false,
                        FulltextBackend::Bloom,
                        1000,
                        0.01,
                    ))
                    .unwrap();
            }
            if skipping {
                column_schema = column_schema
                    .with_skipping_options(SkippingIndexOptions::new_unchecked(
                        1024,
                        0.01,
                        datatypes::schema::SkippingIndexType::BloomFilter,
                    ))
                    .unwrap();
            }

            ColumnMetadata {
                column_schema,
                semantic_type: api::v1::SemanticType::Tag,
                column_id: id,
            }
        }

        // Case 1: Perfect match. File has exactly the required indexes.
        let mut file_meta = FileMeta {
            indexes: vec![ColumnIndexMetadata {
                column_id: 1,
                created_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
                ..Default::default()
            }],
            ..Default::default()
        };
        let region_meta = vec![new_column_meta(1, "tag1", true, false, false)];
        assert!(file_meta.is_index_consistent_with_region(&region_meta, &IndexOptions::default()));

        // Case 2: Superset match. File has more indexes than required.
        file_meta.indexes = vec![ColumnIndexMetadata {
            column_id: 1,
            created_indexes: SmallVec::from_iter([
                IndexType::InvertedIndex,
                IndexType::BloomFilterIndex,
            ]),
            ..Default::default()
        }];
        let region_meta = vec![new_column_meta(1, "tag1", true, false, false)];
        assert!(file_meta.is_index_consistent_with_region(&region_meta, &IndexOptions::default()));

        // Case 3: Missing index type. File has the column but lacks the required index type.
        file_meta.indexes = vec![ColumnIndexMetadata {
            column_id: 1,
            created_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
            ..Default::default()
        }];
        let region_meta = vec![new_column_meta(1, "tag1", true, true, false)]; // Requires fulltext too
        assert!(!file_meta.is_index_consistent_with_region(&region_meta, &IndexOptions::default()));

        // Case 4: Missing column. Region requires an index on a column not in the file's index list.
        file_meta.indexes = vec![ColumnIndexMetadata {
            column_id: 2, // File only has index for column 2
            created_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
            ..Default::default()
        }];
        let region_meta = vec![new_column_meta(1, "tag1", true, false, false)]; // Requires index on column 1
        assert!(!file_meta.is_index_consistent_with_region(&region_meta, &IndexOptions::default()));

        // Case 5: No indexes required by region. Should always be consistent.
        file_meta.indexes = vec![ColumnIndexMetadata {
            column_id: 1,
            created_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
            ..Default::default()
        }];
        let region_meta = vec![new_column_meta(1, "tag1", false, false, false)]; // No index required
        assert!(file_meta.is_index_consistent_with_region(&region_meta, &IndexOptions::default()));

        // Case 6: Empty file indexes. Region requires an index.
        file_meta.indexes = vec![];
        let region_meta = vec![new_column_meta(1, "tag1", true, false, false)];
        assert!(!file_meta.is_index_consistent_with_region(&region_meta, &IndexOptions::default()));

        // Case 7: Multiple columns, one is inconsistent.
        file_meta.indexes = vec![
            ColumnIndexMetadata {
                column_id: 1,
                created_indexes: SmallVec::from_iter([IndexType::InvertedIndex]),
                ..Default::default()
            },
            ColumnIndexMetadata {
                column_id: 2, // Column 2 is missing the required BloomFilterIndex
                created_indexes: SmallVec::from_iter([IndexType::FulltextIndex]),
                ..Default::default()
            },
        ];
        let region_meta = vec![
            new_column_meta(1, "tag1", true, false, false),
            new_column_meta(2, "tag2", false, true, true), // Requires Fulltext and BloomFilter
        ];
        assert!(!file_meta.is_index_consistent_with_region(&region_meta, &IndexOptions::default()));

        // Case 8: Inverted indexes the builder skips by index options are not required.
        file_meta.indexes = vec![];
        let region_meta = vec![new_column_meta(1, "tag1", true, false, false)];
        let mut index_options = IndexOptions::default();
        index_options.inverted_index.ignore_column_ids = vec![1];
        assert!(file_meta.is_index_consistent_with_region(&region_meta, &index_options));
        let mut index_options = IndexOptions::default();
        index_options.inverted_index.segment_row_count = 0;
        assert!(file_meta.is_index_consistent_with_region(&region_meta, &index_options));
    }

    #[test]
    fn test_index_consistency_requires_configured_positions() {
        use datatypes::extension::json::JsonMetadata;
        use datatypes::json::{JsonSettings, JsonTypeHint};
        use datatypes::types::json_type::{JsonNativeType, JsonObjectType};

        let native = |positions| {
            FulltextOptions::new_unchecked(
                true,
                FulltextAnalyzer::English,
                false,
                FulltextBackend::Tantivy,
                1000,
                0.01,
            )
            .with_positions(positions)
            .unwrap()
        };
        let hint = |path: &str, positions| JsonTypeHint {
            path: vec![path.to_string()],
            data_type: ConcreteDataType::string_datatype(),
            inverted_index: false,
            skipping_index: None,
            fulltext_index: Some(native(positions)),
        };
        let mut json = ColumnSchema::new(
            "data",
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
            true,
        );
        json.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::try_new(vec![hint("a", true), hint("b", false)], Some(0)).unwrap(),
        ))));
        let columns = |positions| {
            vec![
                ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "msg",
                        ConcreteDataType::string_datatype(),
                        true,
                    )
                    .with_fulltext_options(native(positions))
                    .unwrap(),
                    semantic_type: api::v1::SemanticType::Field,
                    column_id: 1,
                },
                ColumnMetadata {
                    column_schema: json.clone(),
                    semantic_type: api::v1::SemanticType::Field,
                    column_id: 2,
                },
            ]
        };
        let index = |column_id, path: Option<&str>, fulltext_positions| ColumnIndexMetadata {
            column_id,
            json_path: path.map(|path| vec![path.to_string()]),
            created_indexes: SmallVec::from_iter([IndexType::FulltextIndex]),
            fulltext_bloom_version: FULLTEXT_NATIVE_VERSION,
            fulltext_positions,
        };
        // Positions of the column, of path `a` (configured with them) and of path
        // `b` (configured without), or `None` if the target has no index.
        let file = |column: bool, a: Option<bool>, b: bool| FileMeta {
            indexes: [
                Some(index(1, None, column)),
                a.map(|a| index(2, Some("a"), a)),
                Some(index(2, Some("b"), b)),
            ]
            .into_iter()
            .flatten()
            .collect(),
            ..Default::default()
        };
        let consistent = |file: FileMeta, positions| {
            file.is_index_consistent_with_region(&columns(positions), &IndexOptions::default())
        };

        assert!(consistent(file(true, Some(true), false), true));
        assert!(!consistent(file(false, Some(true), false), true));
        assert!(!consistent(file(true, Some(false), false), true));
        assert!(!consistent(file(true, None, false), true));
        // Positions beyond the configuration don't make a file outdated.
        assert!(consistent(file(true, Some(true), true), true));
        assert!(consistent(file(true, Some(true), false), false));
        // A path skipped for this file needs no index.
        let mut skipped = file(true, None, false);
        skipped.json_path_index_skips.push(JsonPathIndexSkip {
            column_id: 2,
            path: vec!["a".to_string()],
            index_type: IndexType::FulltextIndex,
        });
        assert!(consistent(skipped, true));
    }

    #[test]
    fn test_index_consistency_requires_current_fulltext_bloom_version() {
        let fulltext_column = |backend| {
            let column_schema = ColumnSchema::new("msg", ConcreteDataType::string_datatype(), true)
                .with_fulltext_options(FulltextOptions::new_unchecked(
                    true,
                    FulltextAnalyzer::English,
                    false,
                    backend,
                    1000,
                    0.01,
                ))
                .unwrap();
            vec![ColumnMetadata {
                column_schema,
                semantic_type: api::v1::SemanticType::Field,
                column_id: 1,
            }]
        };
        let file_meta = |fulltext_bloom_version| FileMeta {
            indexes: vec![ColumnIndexMetadata {
                fulltext_positions: false,
                column_id: 1,
                created_indexes: SmallVec::from_iter([IndexType::FulltextIndex]),
                fulltext_bloom_version,
                json_path: None,
            }],
            ..Default::default()
        };

        let bloom = fulltext_column(FulltextBackend::Bloom);
        // Written before the version was recorded, i.e. with the old bloom blob.
        assert!(!file_meta(0).is_index_consistent_with_region(&bloom, &IndexOptions::default()));
        assert!(
            file_meta(FULLTEXT_BLOOM_VERSION)
                .is_index_consistent_with_region(&bloom, &IndexOptions::default())
        );
        // A newer Bloom blob still serves the Bloom backend; native requires an exact match.
        assert!(
            file_meta(FULLTEXT_BLOOM_VERSION + 1)
                .is_index_consistent_with_region(&bloom, &IndexOptions::default())
        );
        // Tantivy blobs record 0 and must be rebuilt.
        let tantivy = fulltext_column(FulltextBackend::Tantivy);
        assert!(!file_meta(0).is_index_consistent_with_region(&tantivy, &IndexOptions::default()));
        assert!(
            file_meta(FULLTEXT_NATIVE_VERSION)
                .is_index_consistent_with_region(&tantivy, &IndexOptions::default())
        );
        // Switching the backend either way rebuilds the index.
        assert!(
            !file_meta(FULLTEXT_NATIVE_VERSION)
                .is_index_consistent_with_region(&bloom, &IndexOptions::default())
        );
        assert!(
            !file_meta(FULLTEXT_BLOOM_VERSION)
                .is_index_consistent_with_region(&tantivy, &IndexOptions::default())
        );

        let skipped = FileMeta {
            json_path_index_skips: vec![JsonPathIndexSkip {
                column_id: 1,
                path: Vec::new(),
                index_type: IndexType::FulltextIndex,
            }],
            ..Default::default()
        };
        assert!(skipped.is_index_consistent_with_region(&tantivy, &IndexOptions::default()));
        assert!(!skipped.is_index_consistent_with_region(&bloom, &IndexOptions::default()));
    }

    #[tokio::test]
    async fn test_uncommitted_narthex_cleanup_evicts_write_cache() {
        use common_test_util::temp_dir::create_temp_dir;

        use crate::access_layer::AccessLayer;
        use crate::cache::CacheManager;
        use crate::cache::file_cache::IndexValue;
        use crate::test_util::TestEnv;

        let mut env = TestEnv::new().await;
        let store = env.init_object_store_manager();
        let cache_dir = create_temp_dir("uncommitted-narthex-cache");
        let write_cache = env
            .create_write_cache_from_path(cache_dir.path().to_str().unwrap(), ReadableSize::mb(8))
            .await;
        let file_cache = write_cache.file_cache();
        let cache = Arc::new(
            CacheManager::builder()
                .write_cache(Some(write_cache))
                .build(),
        );
        let layer = Arc::new(AccessLayer::new(
            "narthex_cleanup",
            PathType::Bare,
            store.clone(),
            env.get_puffin_manager(),
            env.get_intermediate_manager(),
        ));
        let region_id = RegionId::new(42, 1);
        let region_dir = layer.build_region_dir(region_id);

        // Finalized samples and series index are evicted from write cache and object storage.
        let samples_id = FileId::random();
        let series_id = FileId::random();
        let samples_dir = NarthexFileKind::Samples.dir(&region_dir, samples_id);
        let series_dir = NarthexFileKind::SeriesIndex.dir(&region_dir, series_id);
        let samples_parts = [
            location::narthex_part_path(&samples_dir, 0, "samples"),
            location::narthex_part_path(&samples_dir, 1, "samples"),
        ];
        let series_parts = [
            location::narthex_part_path(&series_dir, 0, "series"),
            location::narthex_part_path(&series_dir, 1, "series"),
        ];
        for (part, path) in samples_parts.iter().enumerate() {
            store.write(path, vec![1u8; 16]).await.unwrap();
            let key = IndexKey::new(region_id, samples_id, FileType::Samples(part as u32));
            file_cache
                .local_store()
                .write(&file_cache.cache_file_path(key), vec![1u8; 16])
                .await
                .unwrap();
            file_cache.put(key, IndexValue::new(16)).await;
        }
        for (part, path) in series_parts.iter().enumerate() {
            store.write(path, vec![2u8; 24]).await.unwrap();
            let key = IndexKey::new(region_id, series_id, FileType::Series(part as u32));
            file_cache
                .local_store()
                .write(&file_cache.cache_file_path(key), vec![2u8; 24])
                .await
                .unwrap();
            file_cache.put(key, IndexValue::new(24)).await;
        }

        let uncommitted = UncommittedSsts::new(region_id, layer, Some(cache));
        uncommitted.track(&[SstInfo {
            file_id: samples_id,
            format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
                parts: smallvec::smallvec![
                    NarthexSamplePartMeta {
                        file_size: 16,
                        tail_size: 4,
                    },
                    NarthexSamplePartMeta {
                        file_size: 16,
                        tail_size: 4,
                    },
                ],
            })),
            ..Default::default()
        }]);
        uncommitted.track_series_index(&FileMeta {
            region_id,
            file_id: series_id,
            format: FileFormat::NarthexSeriesIndex(Box::new(NarthexSeriesIndexMeta {
                catalog_tail_size: 8,
                parts: smallvec::smallvec![
                    NarthexPartMeta { file_size: 24 },
                    NarthexPartMeta { file_size: 24 },
                ],
            })),
            ..Default::default()
        });

        uncommitted.cleanup_for_test().await.unwrap();
        file_cache.run_pending_tasks().await;

        for (part, path) in samples_parts.iter().enumerate() {
            assert!(!store.exists(path).await.unwrap());
            let key = IndexKey::new(region_id, samples_id, FileType::Samples(part as u32));
            assert!(!file_cache.contains_key(&key));
        }
        for (part, path) in series_parts.iter().enumerate() {
            assert!(!store.exists(path).await.unwrap());
            let key = IndexKey::new(region_id, series_id, FileType::Series(part as u32));
            assert!(!file_cache.contains_key(&key));
        }
    }
}
