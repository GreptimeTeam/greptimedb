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

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::hash::{Hash, Hasher};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use base64::prelude::{BASE64_STANDARD, Engine};
use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_telemetry::{debug, error, warn};
use common_time::Timestamp;
use datatypes::schema::FulltextBackend;
use partition::expr::PartitionExpr;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use store_api::metadata::ColumnMetadata;
use store_api::region_request::PathType;
use store_api::storage::{ColumnId, FileId, IndexVersion, RegionId, SequenceNumber};
use tokio::time::Instant;

use crate::access_layer::AccessLayerRef;
use crate::cache::CacheManagerRef;
use crate::cache::file_cache::{FileType, IndexKey};
use crate::region::options::IndexOptions;
use crate::sst::file_metadata::MetadataRef;
use crate::sst::file_purger::FilePurgerRef;
use crate::sst::file_ref::{FileReferenceManager, FileReferenceManagerRef};
use crate::sst::index::fulltext_index::FULLTEXT_BLOOM_VERSION;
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
    fn is_parquet(&self) -> bool {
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

/// Sequence summary of a half-open time window in Unix seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowSequence {
    pub start: i64,
    pub end: i64,
    pub max_sequence: u64,
}

impl WindowSequence {
    /// Every fixed window touched by the inclusive SST bounds, including pre-epoch timestamps.
    pub(crate) fn starts(range: FileTimeRange, width: i64) -> impl Iterator<Item = i64> {
        Self::starts_rotated(range, width, None)
    }

    /// Visits the windows after the cursor first, then wraps to the start of the range.
    pub(crate) fn starts_rotated(
        range: FileTimeRange,
        width: i64,
        after: Option<i64>,
    ) -> impl Iterator<Item = i64> {
        let first = range.0.split().0.div_euclid(width);
        let last = range.1.split().0.div_euclid(width);
        let after = after.map(|start| start.div_euclid(width));
        let (suffix, prefix) = match after {
            Some(cursor) => (
                cursor.checked_add(1).map(|next| first.max(next)..=last),
                Some(first..=last.min(cursor)),
            ),
            None => (Some(first..=last), None),
        };
        suffix
            .into_iter()
            .flatten()
            .chain(prefix.into_iter().flatten())
            .filter_map(move |n| {
                n.checked_mul(width)
                    .filter(|s| s.checked_add(width).is_some())
            })
    }

    pub(crate) fn intersects(&self, range: FileTimeRange) -> bool {
        self.start <= range.1.split().0 && range.0.split().0 < self.end
    }
}

/// Checks the collective watermark across every window spanned by a sample SST.
pub(crate) fn series_windows_cover(
    windows: &BTreeMap<i64, WindowSequence>,
    file: &FileMeta,
) -> bool {
    let Some(seq) = file.sequence else {
        return false;
    };
    let (first, last) = file.time_range;
    let mut cursor = first.split().0;
    let Some((&start, _)) = windows.range(..=cursor).next_back() else {
        return false;
    };
    for (_, w) in windows.range(start..) {
        if w.start > cursor || w.end <= cursor || w.max_sequence < seq.get() {
            return false;
        }
        if last.split().0 < w.end {
            return true;
        }
        cursor = w.end;
    }
    false
}

/// Immutable narthex series index. Coverage identifies samples; it does not own them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NarthexSeriesIndexMeta {
    /// Encoded size of manifest.json.
    pub manifest_size: u64,
    /// Parts in part-ID order, starting at zero.
    pub parts: SmallVec<[NarthexPartMeta; 1]>,
    /// Fixed time window and sequence watermark covered by this index.
    pub window: WindowSequence,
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
    /// Created indexes of the file for each column.
    ///
    /// This is essentially a more granular, column-level version of `available_indexes`,
    /// primarily used for manual index building in the asynchronous index construction mode.
    ///
    /// For backward compatibility, older `FileMeta` versions might only contain `available_indexes`.
    /// In such cases, we cannot deduce specific column index information from `available_indexes` alone.
    /// Therefore, defaulting this `indexes` field to an empty list during deserialization is a
    /// reasonable and necessary step to ensure column information consistency.
    pub indexes: Vec<ColumnIndexMetadata>,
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
    /// Range of rows this reference may read, or `None` for every physical row.
    ///
    /// This is a row authorization for one reference only, not ownership and not a
    /// deletion right: the file stays readable through every other reference that
    /// authorizes the row. `partition_expr` keeps its meaning, the expression of the
    /// region that created the file. Repartition narrows the range to what both the
    /// source and the target region admit.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_partition_expr",
        deserialize_with = "deserialize_partition_expr"
    )]
    pub owned_range: Option<PartitionExprRef>,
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

/// Metadata of indexes created for a specific column in an SST file.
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
    /// List of index types that have been successfully created for this column.
    pub created_indexes: IndexTypes,
    /// Version of the column's fulltext bloom index. `0` means not recorded: the column
    /// has no bloom index, or its index is the legacy format, which `ssts_index_meta`
    /// reports as version 1.
    #[serde(skip_serializing_if = "is_zero")]
    pub fulltext_bloom_version: u8,
}

fn is_zero(version: &u8) -> bool {
    *version == 0
}

impl FileMeta {
    pub(crate) fn series_window(&self) -> Option<WindowSequence> {
        match &self.format {
            FileFormat::NarthexSeriesIndex(meta) => Some(meta.window),
            _ => None,
        }
    }

    /// Returns the authoritative object path, using the first part for Narthex samples.
    pub fn file_path(&self, table_dir: &str, path_type: PathType) -> String {
        match &self.format {
            FileFormat::Parquet => location::sst_file_path(table_dir, self.file_id(), path_type),
            format => {
                let region_dir =
                    location::region_dir_from_table_dir(table_dir, self.region_id, path_type);
                let file_dir = location::narthex_file_dir(&region_dir, self.file_id);
                if matches!(format, FileFormat::NarthexSamples(_)) {
                    location::narthex_part_path(&file_dir, 0, "samples")
                } else {
                    location::narthex_manifest_path(&file_dir)
                }
            }
        }
    }

    /// Resolves the ordered part inventory and manifest against the physical owner's directory.
    pub(crate) fn narthex_objects(
        &self,
        region_dir: &str,
    ) -> Option<Vec<crate::series_index::artifact::ArtifactObject>> {
        use crate::series_index::artifact::ArtifactObject;
        let part_object = |dir: &str, extension, id, file_size, tail_size| ArtifactObject {
            path: location::narthex_part_path(dir, id, extension),
            file_size,
            tail_size,
        };
        match &self.format {
            FileFormat::Parquet => None,
            FileFormat::NarthexSamples(meta) => {
                let dir = location::narthex_file_dir(region_dir, self.file_id);
                Some(
                    meta.parts
                        .iter()
                        .enumerate()
                        .map(|(id, part)| {
                            part_object(&dir, "samples", id, part.file_size, Some(part.tail_size))
                        })
                        .collect(),
                )
            }
            FileFormat::NarthexSeriesIndex(meta) => {
                let dir = location::narthex_file_dir(region_dir, self.file_id);
                let mut objects = Vec::with_capacity(meta.parts.len() + 1);
                objects.extend(
                    meta.parts
                        .iter()
                        .enumerate()
                        .map(|(id, part)| part_object(&dir, "series", id, part.file_size, None)),
                );
                objects.push(ArtifactObject {
                    path: location::narthex_manifest_path(&dir),
                    file_size: meta.manifest_size,
                    tail_size: None,
                });
                Some(objects)
            }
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
                if meta.parts.is_empty() {
                    return false;
                }
                meta.parts
                    .iter()
                    .try_fold(meta.manifest_size, |total, part| {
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

    /// Exact, persistable identity of this reference's row authorization.
    ///
    /// [`PartitionExpr`]'s own equality compares literals as Rust `Value`s, where
    /// two coercible literals (`TIME 1 second` and `TIME 1000 milliseconds`) are
    /// equal although they admit different rows. Every decision that asks whether
    /// a reference's range changed compares this key instead: it is the serialized
    /// form, which keeps the literal's physical type, and it is what a manifest
    /// stores, so a range built in memory compares equal to the same range decoded.
    /// Canonicalizing first matches the decoder, which canonicalizes on read.
    ///
    /// The identity itself is [`PartitionExpr::exact_key`], shared with the reader,
    /// the planner and the remap so all of them agree on what "the same predicate"
    /// means.
    pub(crate) fn owned_range_key(&self) -> Option<String> {
        self.owned_range.as_deref().map(|expr| expr.exact_key())
    }

    /// Whether both references authorize exactly the same rows.
    ///
    /// `FileMeta`'s own equality cannot answer this: it compares `owned_range`
    /// with [`PartitionExpr`] equality, which treats two literals of different
    /// physical types as equal.
    pub(crate) fn same_owned_range(&self, other: &FileMeta) -> bool {
        self.owned_range_key() == other.owned_range_key()
    }

    /// Whether `other` describes the same reference as this one: structurally
    /// equal metadata with the range compared exactly.
    ///
    /// Every metadata-reuse decision - a live version fast path, a manifest entry,
    /// an interned value - must use this instead of `==`, so a re-authorized range
    /// is never kept as "unchanged".
    pub(crate) fn same_reference(&self, other: &FileMeta) -> bool {
        self == other && self.same_owned_range(other)
    }

    /// Whether `updated` only re-authorizes this reference.
    ///
    /// Repartition republishes an existing physical SST with a new `owned_range`.
    /// Every other field must agree, including the index view: an entry that also
    /// carries a different index view is a replacement to validate, never an
    /// ownership-only change. Callers must additionally require that the change
    /// cannot widen the reference (see `prepare_region_edit`).
    #[allow(dead_code)]
    pub(crate) fn reauthorizes_owned_range(&self, updated: &FileMeta) -> bool {
        // The range is compared exactly: two literals that only compare equal as
        // Rust `Value`s still authorize different rows, so moving between them is
        // a real re-authorization, not "no change".
        if self.same_owned_range(updated) {
            return false;
        }
        let mut reauthorized = updated.clone();
        reauthorized.owned_range = self.owned_range.clone();
        &reauthorized == self
    }

    /// Whether both entries name the same physical object.
    ///
    /// The creator region, the file id and the format together derive the object
    /// path (see [Self::file_path]), so two entries that disagree on any of them
    /// are different files that merely collide on a file id.
    pub(crate) fn is_same_physical_object(&self, other: &FileMeta) -> bool {
        self.region_id == other.region_id
            && self.file_id == other.file_id
            && self.format == other.format
    }

    /// Whether `incoming` publishes a newer index view of this physical SST.
    ///
    /// Live version updates and a manifest reopen both go through
    /// [Self::reconcile_reference], so this rule must be the whole definition of
    /// "newer":
    /// - two present index views compare by generation, and the incoming
    ///   descriptors win at the same generation because a generation names the
    ///   index file, not the columns described inside it;
    /// - an index beats a missing one at the same generation, including at
    ///   generation 0, because a missing index may be a description taken before
    ///   a rebuild;
    /// - a missing index at a generation past 0 is a removal watermark: it keeps
    ///   that generation and never resurrects the index it retired, so an index
    ///   that is not strictly newer than a watermark is refused.
    pub(crate) fn supersedes_index_view(&self, incoming: &FileMeta) -> bool {
        match (self.exists_index(), incoming.exists_index()) {
            // A description without an index retires one only at or above the
            // current generation; below it, it is a stale snapshot of the same file.
            // Between two indexless descriptions only the generation watermark
            // moves, and a watermark never goes back.
            //
            // At generation 0 the tie belongs to the index: nothing had been
            // retired there, so the missing descriptor is a snapshot taken before
            // the first build published in place. Letting it win would drop the
            // index and queue its file for removal.
            (true, false) if incoming.index_version == 0 && self.index_version == 0 => false,
            (_, false) => incoming.index_version >= self.index_version,
            // A missing index at a non-zero generation retired index files, so an
            // index that is not strictly newer would resurrect them. Nothing was
            // retired at generation 0, where a first build publishes in place.
            (false, true) => incoming.index_version > self.index_version || self.index_version == 0,
            // Two index views compare by generation. At the same generation the
            // incoming descriptors win: a generation names the index file, and a
            // rebuild may describe more (or fewer) columns inside it without
            // producing a new one.
            (true, true) => incoming.index_version >= self.index_version,
        }
    }

    /// Reconciles this reference with `incoming`, another description of the same
    /// physical SST.
    ///
    /// The row authorization belongs to one reference, so it always comes from
    /// `incoming`; the index view follows [Self::supersedes_index_view] so that a
    /// live update and a reopen publish the same thing.
    ///
    /// Only a description of the same physical object may inherit this one's index
    /// descriptors: version maps are keyed by the bare file id, so a foreign
    /// creator region (or another on-disk format) that collides on an id would
    /// otherwise advertise index files that belong to another object, and a reopen
    /// would publish descriptors the live version never owned.
    pub(crate) fn reconcile_reference(&self, incoming: &FileMeta) -> FileMeta {
        let mut reconciled = incoming.clone();
        if self.is_same_physical_object(incoming) && !self.supersedes_index_view(incoming) {
            reconciled.available_indexes = self.available_indexes.clone();
            reconciled.indexes = self.indexes.clone();
            reconciled.index_file_size = self.index_file_size;
            reconciled.index_version = self.index_version;
        }
        reconciled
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

    /// Check whether the file index is consistent with the given region metadata
    /// and index options.
    pub fn is_index_consistent_with_region(
        &self,
        metadata: &[ColumnMetadata],
        index_options: &IndexOptions,
    ) -> bool {
        let id_to_indexes = self
            .indexes
            .iter()
            .map(|index| (index.column_id, index))
            .collect::<std::collections::HashMap<_, _>>();
        let inverted_options = &index_options.inverted_index;
        for column in metadata {
            let schema = &column.column_schema;
            // The index builder never creates these inverted indexes, so expecting
            // them would make every manual build rebuild the file again.
            let expects_inverted = schema.is_inverted_indexed()
                && inverted_options.segment_row_count > 0
                && !inverted_options
                    .ignore_column_ids
                    .contains(&column.column_id);
            let expects_fulltext = schema.is_fulltext_indexed();
            let expects_skipping = schema.is_skipping_indexed();
            if !expects_inverted && !expects_fulltext && !expects_skipping {
                continue;
            }
            let missing_index = |index_type: IndexType| {
                debug!(
                    "File index is missing, region_id: {}, file_id: {}, column_id: {}, index_type: {:?}",
                    self.region_id, self.file_id, column.column_id, index_type
                );
                false
            };
            let Some(index) = id_to_indexes.get(&column.column_id) else {
                debug!(
                    "File has no index for column, region_id: {}, file_id: {}, column_id: {}",
                    self.region_id, self.file_id, column.column_id
                );
                return false;
            };
            let indexes = &index.created_indexes;
            if expects_inverted && !indexes.contains(&IndexType::InvertedIndex) {
                return missing_index(IndexType::InvertedIndex);
            }
            if expects_fulltext && !indexes.contains(&IndexType::FulltextIndex) {
                return missing_index(IndexType::FulltextIndex);
            }
            if schema
                .fulltext_options()
                .ok()
                .flatten()
                .is_some_and(|options| options.enable && options.backend == FulltextBackend::Bloom)
                && index.fulltext_bloom_version < FULLTEXT_BLOOM_VERSION
            {
                debug!(
                    "Fulltext bloom index is outdated, region_id: {}, file_id: {}, column_id: {}, version: {}, current: {}",
                    self.region_id,
                    self.file_id,
                    column.column_id,
                    index.fulltext_bloom_version,
                    FULLTEXT_BLOOM_VERSION
                );
                return false;
            }
            if expects_skipping && !indexes.contains(&IndexType::BloomFilterIndex) {
                return missing_index(IndexType::BloomFilterIndex);
            }
        }
        true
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
    ///
    /// The compaction reservation is part of the SST lifetime, not of one metadata
    /// view: a guard taken from the replaced handle must release the file the
    /// version now publishes, otherwise a range-only replacement leaks
    /// `compacting = true` and skips the file forever.
    ///
    /// The lifetime, the reservation and the purger belong to one physical object,
    /// and version maps are keyed by the bare file id. A metadata view that names a
    /// different object (another creator region or another on-disk format, both of
    /// which change the path) must therefore not inherit them in any build profile:
    /// it becomes a new logical reference instead, so a purger can never delete a
    /// path this handle never owned.
    pub(crate) fn with_updated_index(&self, meta: impl Into<FileMetaRef>) -> Self {
        let meta = meta.into();
        if !self.meta_ref().is_same_physical_object(&meta) {
            warn!(
                "File id {} names a different physical object, {} instead of {}; treating it as a new file",
                meta.file_id,
                meta.region_id,
                self.region_id()
            );
            return Self::new(meta, self.inner.lifetime.file_purger.clone());
        }
        let primary_key_range = meta
            .primary_key_range()
            .or_else(|| self.raw_primary_key_range());
        let lifetime = self.inner.lifetime.clone();
        let compacting = self.inner.compacting.clone();
        Self {
            inner: Arc::new(FileHandleInner::with_lifetime(
                meta,
                lifetime,
                primary_key_range,
                compacting,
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

    /// Returns when this logical reference to a sample SST became visible.
    pub(crate) fn samples_opened_at(&self) -> Option<Instant> {
        self.inner.lifetime.samples_opened_at
    }

    pub fn set_compacting(&self, compacting: bool) {
        self.inner.compacting.store(compacting, Ordering::Relaxed);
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
    /// Shared with every replacement view of the same SST lifetime, so a
    /// compaction reservation survives an index or range-only replacement.
    compacting: Arc<AtomicBool>,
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
            samples_opened_at: matches!(meta.format, FileFormat::NarthexSamples(_))
                .then(Instant::now),
            meta: Mutex::new(meta.clone()),
            deleted: AtomicBool::new(false),
            file_purger,
            file_ref_manager,
        });
        Self::from_registered_metadata(
            meta,
            lifetime,
            primary_key_range,
            Arc::new(AtomicBool::new(false)),
        )
    }

    fn with_lifetime(
        meta: FileMetaRef,
        lifetime: Arc<SstLifetime>,
        primary_key_range: Option<(Bytes, Bytes)>,
        compacting: Arc<AtomicBool>,
    ) -> Self {
        let meta = Self::register_metadata(meta, lifetime.file_ref_manager.as_deref());
        *lifetime.meta.lock().unwrap() = meta.clone();
        Self::from_registered_metadata(meta, lifetime, primary_key_range, compacting)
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
        compacting: Arc<AtomicBool>,
    ) -> Self {
        // Raw bounds already in metadata need no per-handle cache until alignment.
        let primary_key_range = primary_key_range
            .filter(|range| meta.primary_key_range().as_ref() != Some(range))
            .map(|range| Box::new(PrimaryKeyRange::Raw(range)));
        Self {
            meta,
            compacting,
            primary_key_range: RwLock::new(primary_key_range),
            lifetime,
        }
    }
}

/// Physical deletion must wait for readers of every index metadata version.
/// Independent logical references (for example, copied regions) do not share this guard.
struct SstLifetime {
    /// Runtime age of this reference, preserved across index metadata updates.
    samples_opened_at: Option<Instant>,
    /// Latest metadata ensures final purge includes indexes newer than the last reader's view.
    meta: Mutex<FileMetaRef>,
    deleted: AtomicBool,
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

#[derive(Clone, Copy)]
enum UncommittedFile {
    Parquet { index_version: u64, has_index: bool },
    Narthex { samples_parts: Option<usize> },
}

/// Tracks SSTs from creation until their manifest edit is committed.
///
/// Flush and local compaction jobs use this to remove files that were written successfully but
/// abandoned by cancellation or a later failure.
#[derive(Clone)]
pub(crate) struct UncommittedSsts {
    region_id: RegionId,
    files: Arc<Mutex<HashMap<FileId, UncommittedFile>>>,
    access_layer: AccessLayerRef,
    cache_manager: Option<CacheManagerRef>,
}

#[async_trait::async_trait]
impl SstWriteGuard for UncommittedSsts {
    async fn before_create_narthex(&self, file_id: RegionFileId) -> crate::error::Result<()> {
        self.files.lock().unwrap().insert(
            file_id.file_id(),
            UncommittedFile::Narthex {
                samples_parts: None,
            },
        );
        Ok(())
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
                        samples_parts: Some(samples.parts.len()),
                    },
                    FileFormat::NarthexSeriesIndex(_) => UncommittedFile::Narthex {
                        samples_parts: None,
                    },
                },
            );
        }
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
                UncommittedFile::Narthex { samples_parts } => {
                    if let Some(parts) = samples_parts
                        && let Some(cache) =
                            self.cache_manager.as_ref().and_then(|c| c.write_cache())
                    {
                        for part in (0..parts)
                            .map(|i| Some(i as u32))
                            .chain(std::iter::once(None))
                        {
                            cache
                                .remove(IndexKey::new(self.region_id, id, FileType::Samples(part)))
                                .await;
                        }
                    }

                    if let Err(error) = self
                        .access_layer
                        .delete_narthex_artifact(self.region_id, id)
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

pub async fn delete_index(
    region_index_id: RegionIndexId,
    access_layer: &AccessLayerRef,
    cache_manager: &Option<CacheManagerRef>,
) -> crate::error::Result<()> {
    delete_index_and_purge(region_index_id, access_layer, cache_manager).await?;

    Ok(())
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
    fn fixed_windows_cover_spanning_samples() {
        let file = FileMeta {
            time_range: (Timestamp::new_millisecond(-1), Timestamp::new_second(10)),
            sequence: NonZeroU64::new(8),
            ..Default::default()
        };
        let starts = WindowSequence::starts(file.time_range, 10).collect::<Vec<_>>();
        assert_eq!(starts, [-10, 0, 10]);
        let mut windows = starts
            .into_iter()
            .map(|start| {
                (
                    start,
                    WindowSequence {
                        start,
                        end: start + 10,
                        max_sequence: 8,
                    },
                )
            })
            .collect();
        assert!(series_windows_cover(&windows, &file));
        windows.get_mut(&0).unwrap().max_sequence = 7;
        assert!(!series_windows_cover(&windows, &file));
        windows.remove(&0);
        assert!(!series_windows_cover(&windows, &file));
    }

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
            window: WindowSequence {
                start: 0,
                end: 10,
                max_sequence: 7,
            },
            manifest_size: 5,
            parts: smallvec::smallvec![
                NarthexPartMeta { file_size: 11 },
                NarthexPartMeta { file_size: 7 }
            ],
        }));
        for (format, extension, manifest_size) in
            [(samples, "samples", None), (series, "series", Some(5))]
        {
            let meta = FileMeta {
                file_size: 18 + manifest_size.unwrap_or(0),
                format,
                ..Default::default()
            };
            assert!(meta.valid_inventory());
            let dir = format!("owner/{}/", meta.file_id);
            let objects = meta.narthex_objects("owner/").unwrap();
            let entries: Vec<_> = objects
                .into_iter()
                .map(|object| (object.path, object.file_size))
                .collect();
            let mut expected = vec![
                (format!("{dir}part-0.{extension}"), 11),
                (format!("{dir}part-1.{extension}"), 7),
            ];
            if let Some(size) = manifest_size {
                expected.push((format!("{dir}manifest.json"), size));
            }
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

    fn test_indexed_meta() -> FileMeta {
        FileMeta {
            region_id: RegionId::new(1, 1),
            file_id: FileId::random(),
            level: 1,
            index_version: 7,
            index_file_size: 1024,
            available_indexes: [IndexType::InvertedIndex].into_iter().collect(),
            indexes: vec![ColumnIndexMetadata {
                column_id: 1,
                created_indexes: [IndexType::InvertedIndex].into_iter().collect(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn test_ownership_only_change_never_exempts_the_index_view() {
        let existing = test_indexed_meta();
        let range = PartitionExpr::new(
            col("tag"),
            partition::expr::RestrictedOp::Lt,
            Value::UInt32(10).into(),
        );

        // Only the row authorization moved: this is the one admissible change.
        let mut reauthorized = existing.clone();
        reauthorized.owned_range = Some(PartitionExprRef::from(range.clone()));
        assert!(existing.reauthorizes_owned_range(&reauthorized));
        assert!(reauthorized.reauthorizes_owned_range(&existing));

        // An edit that also moves the index view is a replacement to validate, not
        // an ownership-only change: publishing an unverified index with a range
        // would advertise index files nobody checked.
        for mutate in [
            |meta: &mut FileMeta| meta.index_version = 3,
            |meta: &mut FileMeta| meta.index_file_size = 0,
            |meta: &mut FileMeta| meta.available_indexes.clear(),
            |meta: &mut FileMeta| meta.indexes.clear(),
        ] {
            let mut with_view = reauthorized.clone();
            mutate(&mut with_view);
            assert!(
                !existing.reauthorizes_owned_range(&with_view),
                "an index view change must not be treated as an ownership-only change"
            );
        }
    }

    #[test]
    fn test_index_view_reconciliation_keeps_the_newer_description() {
        // (a) An indexed reference beats a stale indexless snapshot.
        let existing = test_indexed_meta();
        let mut stale = existing.clone();
        stale.index_version = 3;
        stale.index_file_size = 0;
        stale.available_indexes.clear();
        stale.indexes.clear();
        assert!(!existing.supersedes_index_view(&stale));
        let reconciled = existing.reconcile_reference(&stale);
        assert_eq!(7, reconciled.index_version);
        assert_eq!(1024, reconciled.index_file_size);
        assert!(reconciled.inverted_index_available());

        // (b) A removal watermark keeps its generation and is never resurrected:
        // the index it retired was reserved and GCed.
        let mut watermark = existing.clone();
        watermark.index_version = 9;
        watermark.index_file_size = 0;
        watermark.available_indexes.clear();
        watermark.indexes.clear();
        assert!(!watermark.supersedes_index_view(&stale));
        let reconciled = watermark.reconcile_reference(&stale);
        assert!(!reconciled.exists_index());
        assert_eq!(9, reconciled.index_version);

        // A rebuild past the watermark is newer and does publish.
        let mut rebuilt = stale.clone();
        rebuilt.index_version = 10;
        rebuilt.available_indexes = [IndexType::InvertedIndex].into_iter().collect();
        rebuilt.index_file_size = 2048;
        assert!(watermark.supersedes_index_view(&rebuilt));

        // (c) An index at generation 0 is still newer than no index at generation 0.
        let fresh = FileMeta {
            region_id: existing.region_id,
            file_id: existing.file_id,
            level: 1,
            ..Default::default()
        };
        let mut first_build = fresh.clone();
        first_build.available_indexes = [IndexType::InvertedIndex].into_iter().collect();
        assert!(fresh.supersedes_index_view(&first_build));
        // An indexless description at or past the current generation retires the
        // index; case (a) is the stale, lower-generation direction.
        assert!(first_build.supersedes_index_view(&stale));
        // A retirement published past the current generation wins: the index file
        // it retires is reserved for GC, so the descriptor must go with it.
        let mut retired = first_build.clone();
        retired.index_version = 1;
        retired.available_indexes.clear();
        assert!(first_build.supersedes_index_view(&retired));
        // At generation 0 the tie belongs to the index instead: nothing was
        // retired there, so the indexless description is a snapshot taken before
        // the in-place first build. Letting it win would drop the index.
        let mut stale_at_zero = first_build.clone();
        stale_at_zero.available_indexes.clear();
        assert!(!first_build.supersedes_index_view(&stale_at_zero));
        let reconciled = first_build.reconcile_reference(&stale_at_zero);
        assert!(reconciled.inverted_index_available());
        assert_eq!(0, reconciled.index_version);
        // The incoming row authorization always survives, whichever description
        // wins the index view.
        let range = PartitionExprRef::from(PartitionExpr::new(
            col("tag"),
            partition::expr::RestrictedOp::Lt,
            Value::UInt32(1).into(),
        ));
        let mut ranged_build = first_build.clone();
        ranged_build.owned_range = Some(range.clone());
        let reconciled = fresh.reconcile_reference(&ranged_build);
        assert!(reconciled.inverted_index_available());
        assert_eq!(0, reconciled.index_version);
        assert_eq!(Some(&range), reconciled.owned_range.as_ref());
    }

    #[test]
    fn test_index_view_is_not_inherited_by_a_different_creator() {
        // Version maps are keyed by the bare file id, so an entry from another
        // creator region collides on the id without naming this object (the path
        // comes from the creator). It must not inherit this entry's descriptors.
        let existing = test_indexed_meta();
        let mut foreign = existing.clone();
        foreign.region_id = RegionId::new(1, 2);
        foreign.index_version = 0;
        foreign.index_file_size = 0;
        foreign.available_indexes.clear();
        foreign.indexes.clear();
        assert!(!existing.is_same_physical_object(&foreign));

        let reconciled = existing.reconcile_reference(&foreign);
        assert!(!reconciled.exists_index());
        assert_eq!(0, reconciled.index_version);
        assert_eq!(0, reconciled.index_file_size);
        assert_eq!(foreign.region_id, reconciled.region_id);

        // Another on-disk format is another object too.
        let mut other_format = existing.clone();
        other_format.format = FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
            parts: smallvec::smallvec![NarthexSamplePartMeta {
                file_size: 1,
                tail_size: 0,
            }],
        }));
        other_format.index_version = 0;
        other_format.available_indexes.clear();
        other_format.indexes.clear();
        assert!(!existing.reconcile_reference(&other_format).exists_index());

        // The same object still inherits the newer view.
        let mut stale = existing.clone();
        stale.index_version = 3;
        stale.available_indexes.clear();
        stale.indexes.clear();
        let reconciled = existing.reconcile_reference(&stale);
        assert!(reconciled.inverted_index_available());
        assert_eq!(7, reconciled.index_version);
    }

    #[test]
    fn test_replacement_reuses_a_lifetime_only_for_the_same_physical_object() {
        let meta = test_indexed_meta();
        let purger = Arc::new(crate::sst::file_purger::NoopFilePurger);
        let handle = FileHandle::new(FileMetaRef::from(meta.clone()), purger.clone());
        handle.try_set_compacting();

        // Same creator, id and format: one physical object, one lifetime.
        let mut same = meta.clone();
        same.index_version = 8;
        let replacement = handle.with_updated_index(FileMetaRef::from(same.clone()));
        assert!(Arc::ptr_eq(
            &replacement.inner.lifetime,
            &handle.inner.lifetime
        ));
        assert!(replacement.compacting(), "the reservation is shared");

        // Another creator region derives another object path. Reusing the lifetime
        // would let its purger delete a file this handle never owned, so the
        // replacement starts a new reference in every build profile.
        let mut foreign = meta.clone();
        foreign.region_id = RegionId::new(1, 2);
        let isolated = handle.with_updated_index(FileMetaRef::from(foreign.clone()));
        assert!(!Arc::ptr_eq(
            &isolated.inner.lifetime,
            &handle.inner.lifetime
        ));
        assert_eq!(foreign.index_version, isolated.meta_ref().index_version);
        assert!(!isolated.compacting());
        assert!(!isolated.is_deleted());

        // A Narthex inventory lives under another directory than a Parquet file.
        let mut other_format = meta.clone();
        other_format.format = FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
            parts: smallvec::smallvec![NarthexSamplePartMeta {
                file_size: 1,
                tail_size: 0,
            }],
        }));
        assert!(!meta.is_same_physical_object(&other_format));
        assert!(!meta.is_same_physical_object(&foreign));
        assert!(meta.is_same_physical_object(&same));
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
        let replacement = second.with_updated_index(updated.clone());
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
                column_id: 1,
                created_indexes: SmallVec::from_iter([IndexType::FulltextIndex]),
                fulltext_bloom_version,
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
        // Tantivy indexes carry no bloom version.
        let tantivy = fulltext_column(FulltextBackend::Tantivy);
        assert!(file_meta(0).is_index_consistent_with_region(&tantivy, &IndexOptions::default()));
    }
}
