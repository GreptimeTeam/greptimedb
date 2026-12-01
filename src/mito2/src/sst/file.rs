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
/// Shared inputs owned by table compaction, not a deeper region-compaction level.
/// This sentinel is persisted; L0=0 and L1=1 retain their original meanings, and
/// taking the maximum value keeps every future ordinary level below it.
pub const LEVEL_SHARED: Level = Level::MAX;
/// Storage slot that holds shared references inside the fixed level array.
pub(crate) const SHARED_LEVEL_SLOT: usize = 2;
/// Number of level storage slots: L0, L1 and the shared slot.
pub(crate) const LEVEL_SLOT_COUNT: usize = SHARED_LEVEL_SLOT + 1;

/// Maps a persisted level to its storage slot, if the level is representable.
pub(crate) const fn level_slot(level: Level) -> Option<usize> {
    match level {
        0 | 1 => Some(level as usize),
        LEVEL_SHARED => Some(SHARED_LEVEL_SLOT),
        _ => None,
    }
}

pub(crate) const fn is_supported_level(level: Level) -> bool {
    level <= 1 || (cfg!(feature = "enterprise") && level == LEVEL_SHARED)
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

/// Narthex samples objects owned by one immutable file ID.
/// Common bounds, statistics and sequence semantics remain in [`FileMeta`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NarthexSamplesMeta {
    /// Encoded size of manifest.json.
    pub manifest_size: u64,
    /// Parts in part-ID order, starting at zero.
    pub parts: SmallVec<[NarthexPartMeta; 1]>,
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
        let first = range.0.split().0.div_euclid(width);
        let last = range.1.split().0.div_euclid(width);
        (first..=last).filter_map(move |n| {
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
/// unproved, never "not original": a missing, legacy, or unrecognized value states
/// nothing. `FileMeta::physical_row_sequence_proof` returns the statement that names
/// the file, `FileMeta::has_original_row_sequences` is the predicate for
/// [`Self::Original`], and [`FileMeta::preserve_row_sequence`] is the unrelated
/// target-effective marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowSequenceProvenance {
    /// Every encoded row keeps the sequence number that its region's allocator
    /// assigned to it, so the file's numbers form one allocator domain.
    ///
    /// The identity names the file the producer proved. A [`FileMeta`] whose
    /// `(region_id, file_id)` differs is not proved, so a copy, an adoption, or any
    /// other re-labeling of the bytes cannot inherit the statement.
    Original {
        /// Region whose allocator assigned the numbers.
        region_id: RegionId,
        /// File whose bytes carry those numbers.
        file_id: FileId,
    },
    /// Every encoded number strictly above `cut` is original in this file's allocator
    /// domain; a number at or below it may be a substitution the writer made for rows
    /// whose own numbers it could not keep.
    ///
    /// A positive `cut` is a bound, not a verdict: rows at or below it may still carry a
    /// number their allocating region assigned, so a reader must not treat it as an
    /// equality. `cut == 0` is the widest bound and states that the column carries no
    /// trustworthy per-row number at all; it is not the least numerical cut, so it absorbs
    /// every other bound of a merge.
    ///
    /// An exact read of the individual numbers cannot use such a file: it refuses it with
    /// `SequenceRangeUnsupported` instead of serving a look-alike (see
    /// `read::scan_region::exact_sequence_range`).
    ///
    /// The identity names the file the producer proved, exactly as [`Self::Original`]
    /// does.
    SubstitutedUpTo {
        /// Region whose allocator assigned the original numbers.
        region_id: RegionId,
        /// File whose bytes carry the numbers.
        file_id: FileId,
        /// Highest physical number a writer may have substituted.
        cut: SequenceNumber,
    },
}

const ORIGINAL_ROW_SEQUENCE_TOKEN: &str = "original:";
const SUBSTITUTED_ROW_SEQUENCE_TOKEN: &str = "substituted:";

impl RowSequenceProvenance {
    /// States that `file_id`'s bytes in `region_id` carry its allocator's numbers.
    pub(crate) fn original(region_id: RegionId, file_id: FileId) -> Self {
        Self::Original { region_id, file_id }
    }

    /// States that `file_id`'s bytes in `region_id` substitute no number above `cut`.
    pub(crate) fn substituted_up_to(
        region_id: RegionId,
        file_id: FileId,
        cut: SequenceNumber,
    ) -> Self {
        Self::SubstitutedUpTo {
            region_id,
            file_id,
            cut,
        }
    }

    /// Returns whether the statement names exactly this `(region_id, file_id)`.
    pub(crate) fn proves(&self, region_id: RegionId, file_id: FileId) -> bool {
        let (proved_region, proved_file) = match self {
            Self::Original { region_id, file_id }
            | Self::SubstitutedUpTo {
                region_id, file_id, ..
            } => (region_id, file_id),
        };
        *proved_region == region_id && *proved_file == file_id
    }

    /// Reads the persisted token. An unrecognized token is unproved rather than
    /// malformed, so a value written by a newer producer cannot fail a reader.
    ///
    /// Each kind keeps its own prefix, so a producer that only knows the `original:`
    /// spelling reads a [`Self::SubstitutedUpTo`] token as unproved instead of as an
    /// [`Self::Original`] statement.
    pub(crate) fn parse(token: &str) -> Option<Self> {
        if let Some(identity) = token.strip_prefix(ORIGINAL_ROW_SEQUENCE_TOKEN) {
            let (region_id, file_id) = identity.split_once('/')?;
            return Some(Self::original(
                RegionId::from_u64(region_id.parse().ok()?),
                file_id.parse().ok()?,
            ));
        }
        let mut parts = token
            .strip_prefix(SUBSTITUTED_ROW_SEQUENCE_TOKEN)?
            .split('/');
        let region_id = RegionId::from_u64(parts.next()?.parse().ok()?);
        let file_id = parts.next()?.parse().ok()?;
        let cut = parts.next()?.parse().ok()?;
        parts
            .next()
            .is_none()
            .then(|| Self::substituted_up_to(region_id, file_id, cut))
    }
}

impl fmt::Display for RowSequenceProvenance {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Original { region_id, file_id } => write!(
                f,
                "{ORIGINAL_ROW_SEQUENCE_TOKEN}{}/{}",
                region_id.as_u64(),
                file_id
            ),
            Self::SubstitutedUpTo {
                region_id,
                file_id,
                cut,
            } => write!(
                f,
                "{SUBSTITUTED_ROW_SEQUENCE_TOKEN}{}/{}/{cut}",
                region_id.as_u64(),
                file_id
            ),
        }
    }
}

impl Serialize for RowSequenceProvenance {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(self)
    }
}

fn deserialize_row_sequence_provenance<'de, D>(
    deserializer: D,
) -> Result<Option<RowSequenceProvenance>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let token: Option<String> = Option::deserialize(deserializer)?;
    Ok(token.as_deref().and_then(RowSequenceProvenance::parse))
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
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_row_sequence_provenance"
    )]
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

    /// Returns the authoritative object path, using the artifact manifest for narthex files.
    pub fn file_path(&self, table_dir: &str, path_type: PathType) -> String {
        match &self.format {
            FileFormat::Parquet => location::sst_file_path(table_dir, self.file_id(), path_type),
            _ => {
                let region_dir =
                    location::region_dir_from_table_dir(table_dir, self.region_id, path_type);
                let file_dir = location::narthex_file_dir(&region_dir, self.file_id);
                location::narthex_manifest_path(&file_dir)
            }
        }
    }

    /// Resolves the ordered part inventory and manifest against the physical owner's directory.
    pub(crate) fn narthex_objects(
        &self,
        region_dir: &str,
    ) -> Option<Vec<crate::series_index::artifact::ArtifactObject>> {
        use crate::series_index::artifact::ArtifactObject;
        let (manifest, parts, extension) = match &self.format {
            FileFormat::Parquet => return None,
            FileFormat::NarthexSamples(meta) => (meta.manifest_size, &meta.parts, "samples"),
            FileFormat::NarthexSeriesIndex(meta) => (meta.manifest_size, &meta.parts, "series"),
        };
        let dir = location::narthex_file_dir(region_dir, self.file_id);
        let mut objects = Vec::with_capacity(parts.len() + 1);
        for (id, part) in parts.iter().enumerate() {
            objects.push(ArtifactObject {
                path: format!("{dir}part-{id}.{extension}"),
                file_size: part.file_size,
            });
        }
        objects.push(ArtifactObject {
            path: location::narthex_manifest_path(&dir),
            file_size: manifest,
        });
        Some(objects)
    }

    /// Checks that a Narthex inventory describes one complete immutable artifact.
    pub(crate) fn valid_inventory(&self) -> bool {
        let (manifest, parts) = match &self.format {
            FileFormat::Parquet => return true,
            FileFormat::NarthexSamples(meta) => (meta.manifest_size, &meta.parts),
            FileFormat::NarthexSeriesIndex(meta) => (meta.manifest_size, &meta.parts),
        };
        !parts.is_empty()
            && parts
                .iter()
                .try_fold(manifest, |total, part| total.checked_add(part.file_size))
                == Some(self.file_size)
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

    /// Returns the row-sequence statement this file proves about its own encoded bytes.
    ///
    /// `None` unless the producer stated one, the statement names exactly this
    /// `(region_id, file_id)` - so a copy, an adoption, or a re-labeled file cannot
    /// inherit it - and the encoding has a `__sequence` column to describe. It is not
    /// [`Self::preserve_row_sequence`] and must not be derived from the target barrier,
    /// dedup markers, or footer statistics.
    pub(crate) fn physical_row_sequence_proof(&self) -> Option<RowSequenceProvenance> {
        if !self.format.is_parquet() {
            return None;
        }
        self.row_sequence_provenance
            .filter(|provenance| provenance.proves(self.region_id, self.file_id))
    }

    /// Returns whether this file's encoded rows carry the sequence numbers its own
    /// region's allocator assigned to them.
    ///
    /// True only for [`RowSequenceProvenance::Original`] naming exactly this file, so a
    /// copy, an adoption, or a re-labeled file cannot inherit it, and a substitution bound
    /// never passes for one. It is not [`Self::preserve_row_sequence`] and must not be
    /// derived from the target barrier, dedup markers, or footer statistics. A reader that
    /// can use a substitution bound asks [`Self::physical_row_sequence_proof`] instead.
    pub(crate) fn has_original_row_sequences(&self) -> bool {
        matches!(
            self.physical_row_sequence_proof(),
            Some(RowSequenceProvenance::Original { .. })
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

/// The bound at or below which a row of `input` may carry a number a substitution produced, when
/// the rows are written into `target_region_id`'s sequence domain; `None` when no row of it can.
///
/// The statement is per input file, not per row: a merge either keeps every number an input
/// carries or replaces a whole file's column with that file's admission barrier, so one bound
/// covers every row the input contributes. A writer stamps it on every object it writes, which is
/// what lets a later exact read refuse the object instead of guessing which of its rows a cursor
/// already consumed.
pub(crate) fn input_substitution_bound(
    input: &FileMeta,
    target_region_id: RegionId,
) -> Option<SequenceNumber> {
    // A row of another region is written with the barrier the file was admitted at, whatever
    // numbers its own bytes carry, so the barrier is the bound that covers it.
    if input.region_id != target_region_id {
        return input.sequence.map(|sequence| sequence.get());
    }
    match input.physical_row_sequence_proof() {
        // Numbers at or below the cut the file inherited may be substitution values.
        Some(RowSequenceProvenance::SubstitutedUpTo { cut, .. }) => Some(cut),
        // A proven or unproved local file adds no substituted number of its own: an unproved one
        // leaves the whole output unproved under A's rule, and a proven one keeps its numbers.
        _ => None,
    }
}

/// Folds one input's bound into the bound the object already carries.
///
/// `0` is the widest bound and not the least one, so it absorbs every other bound whatever the
/// order of the inputs.
pub(crate) fn fold_input_bound(
    bound: Option<SequenceNumber>,
    at: SequenceNumber,
) -> SequenceNumber {
    if at == 0 || bound == Some(0) {
        return 0;
    }
    bound.map_or(at, |current| current.max(at))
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
    file_purger: FilePurgerRef,
    /// Tracks each metadata view's readers independently for object-store index GC.
    file_ref_manager: Option<FileReferenceManagerRef>,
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
    Narthex,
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
        self.files
            .lock()
            .unwrap()
            .insert(file_id.file_id(), UncommittedFile::Narthex);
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
                match sst.format {
                    FileFormat::Parquet => UncommittedFile::Parquet {
                        index_version: sst.index_metadata.version,
                        has_index: sst.index_metadata.file_size > 0,
                    },
                    _ => UncommittedFile::Narthex,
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
                UncommittedFile::Narthex => {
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
            manifest_size: 5,
            parts: smallvec::smallvec![
                NarthexPartMeta { file_size: 11 },
                NarthexPartMeta { file_size: 7 }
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
        for (format, extension) in [(samples, "samples"), (series, "series")] {
            let meta = FileMeta {
                file_size: 23,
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
            assert_eq!(
                entries,
                [
                    (format!("{dir}part-0.{extension}"), 11),
                    (format!("{dir}part-1.{extension}"), 7),
                    (format!("{dir}manifest.json"), 5),
                ]
            );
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
            row_sequence_provenance: Some(RowSequenceProvenance::original(region_id, file_id)),
            ..Default::default()
        };
        assert!(file_meta.has_original_row_sequences());

        let value = serde_json::to_value(&file_meta).unwrap();
        assert_eq!(
            serde_json::json!("original:4294967297/4b220a70-2b03-4641-9687-b65d94641208"),
            value["row_sequence_provenance"]
        );
        assert_eq!(
            file_meta,
            serde_json::from_value::<FileMeta>(value).unwrap()
        );

        // The statement belongs to the file it names, so re-labeling the bytes under
        // another file or region cannot inherit it.
        let renamed_file = FileMeta {
            file_id: FileId::random(),
            ..file_meta.clone()
        };
        assert!(!renamed_file.has_original_row_sequences());
        let rehomed_file = FileMeta {
            region_id: RegionId::from_u64(4294967298),
            ..file_meta.clone()
        };
        assert!(!rehomed_file.has_original_row_sequences());

        // A target-effective marker or a barrier alone says nothing about the bytes.
        let marked_only = FileMeta {
            row_sequence_provenance: None,
            preserve_row_sequence: true,
            sequence: NonZeroU64::new(8),
            ..file_meta.clone()
        };
        assert!(!marked_only.has_original_row_sequences());

        // A non-Parquet encoding has no sequence column this statement could describe.
        let non_parquet = FileMeta {
            format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
                manifest_size: 0,
                parts: Default::default(),
            })),
            ..file_meta.clone()
        };
        assert!(!non_parquet.has_original_row_sequences());

        // A value written by a newer producer is unproved, not unreadable.
        let mut unknown = serde_json::to_value(&file_meta).unwrap();
        unknown["row_sequence_provenance"] =
            serde_json::json!("rewritten:4294967297/4b220a70-2b03-4641-9687-b65d94641208");
        let decoded = serde_json::from_value::<FileMeta>(unknown).unwrap();
        assert!(!decoded.has_original_row_sequences());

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

    /// The substitution bound is a fact about one file's bytes: it names them, it survives
    /// the wire form including the zero sentinel, and no re-labeling inherits it.
    #[test]
    fn test_file_meta_substituted_up_to_names_the_file_and_cut() {
        let region_id = RegionId::from_u64(4294967297);
        let file_id = FileId::from_str("4b220a70-2b03-4641-9687-b65d94641208").unwrap();
        for cut in [0, 7] {
            let substituted = FileMeta {
                region_id,
                file_id,
                row_sequence_provenance: Some(RowSequenceProvenance::substituted_up_to(
                    region_id, file_id, cut,
                )),
                ..Default::default()
            };
            // A bound never passes for the affirmative statement, whatever its cut is.
            assert!(!substituted.has_original_row_sequences());
            assert_eq!(
                Some(RowSequenceProvenance::SubstitutedUpTo {
                    region_id,
                    file_id,
                    cut
                }),
                substituted.physical_row_sequence_proof()
            );

            let value = serde_json::to_value(&substituted).unwrap();
            assert_eq!(
                serde_json::json!(format!(
                    "substituted:4294967297/4b220a70-2b03-4641-9687-b65d94641208/{cut}"
                )),
                value["row_sequence_provenance"]
            );
            assert_eq!(
                substituted,
                serde_json::from_value::<FileMeta>(value).unwrap()
            );

            // A reader that only knows the `original:` spelling reads this as unproved.
            let token = substituted.row_sequence_provenance.unwrap().to_string();
            assert!(!token.starts_with("original:"), "{token}");

            let renamed_file = FileMeta {
                file_id: FileId::random(),
                ..substituted.clone()
            };
            assert_eq!(None, renamed_file.physical_row_sequence_proof());
            let rehomed_file = FileMeta {
                region_id: RegionId::from_u64(4294967298),
                ..substituted.clone()
            };
            assert_eq!(None, rehomed_file.physical_row_sequence_proof());
            let non_parquet = FileMeta {
                format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
                    manifest_size: 0,
                    parts: Default::default(),
                })),
                ..substituted.clone()
            };
            assert_eq!(None, non_parquet.physical_row_sequence_proof());
            assert!(!non_parquet.has_original_row_sequences());
        }

        // A malformed bound is unproved rather than unreadable.
        for token in [
            "substituted:1/2",
            "substituted:1/2/3/4",
            "substituted:1/not-a-file/3",
        ] {
            assert_eq!(None, RowSequenceProvenance::parse(token), "{token}");
        }
    }
}
