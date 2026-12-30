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

use std::convert::TryFrom;
use std::sync::Arc;

use common_base::range_read::RangeReader;
use common_telemetry::warn;
use greptime_proto::v1::index::{BloomFilterMeta, InvertedIndexMeta, InvertedIndexMetas};
use index::bitmap::BitmapType;
use index::bloom_filter::reader::{BloomFilterReader, BloomFilterReaderImpl};
use index::fulltext_index::Config as FulltextConfig;
use index::inverted_index::format::reader::{InvertedIndexBlobReader, InvertedIndexReader};
use index::json_path;
use index::target::IndexTarget;
use puffin::blob_metadata::BlobMetadata;
use puffin::puffin_manager::file_key::PuffinFileKey;
use puffin::puffin_manager::{PuffinManager, PuffinReader};
use serde_json::{Map, Value, json};
use store_api::sst_entry::{
    IndexMetaEntry, PUFFIN_INDEX_TYPE_BLOOM_FILTER, PUFFIN_INDEX_TYPE_FULLTEXT_BLOOM,
    PUFFIN_INDEX_TYPE_FULLTEXT_INVERTED, PUFFIN_INDEX_TYPE_FULLTEXT_TANTIVY,
    PUFFIN_INDEX_TYPE_INVERTED,
};
use store_api::storage::{ColumnId, RegionId};

use crate::cache::index::bloom_filter_index::{
    BloomFilterIndexCacheRef, CachedBloomFilterIndexBlobReader, Tag,
};
use crate::cache::index::inverted_index::{CachedInvertedIndexBlobReader, InvertedIndexCacheRef};
use crate::sst::file::{FileMeta, RegionIndexId};
use crate::sst::index::bloom_filter::INDEX_BLOB_TYPE as BLOOM_BLOB_TYPE;
use crate::sst::index::fulltext_index::{
    FULLTEXT_BLOOM_VERSION, INDEX_BLOB_TYPE_BLOOM as FULLTEXT_BLOOM_BLOB_TYPE,
    INDEX_BLOB_TYPE_BLOOM_V1 as FULLTEXT_BLOOM_V1_BLOB_TYPE,
    INDEX_BLOB_TYPE_NATIVE as FULLTEXT_NATIVE_BLOB_TYPE,
    INDEX_BLOB_TYPE_TANTIVY as FULLTEXT_TANTIVY_BLOB_TYPE,
};
use crate::sst::index::inverted_index::INDEX_BLOB_TYPE as INVERTED_BLOB_TYPE;
use crate::sst::index::puffin_manager::{SstPuffinManager, SstPuffinReader};

const TARGET_TYPE_UNKNOWN: &str = "unknown";

const TARGET_TYPE_COLUMN: &str = "column";

const TARGET_TYPE_JSON_PATH: &str = "json_path";

const TARGET_TYPE_JSON_PATH_SET: &str = "json_path_set";

/// Index type of the dedicated JSON path blob; `store_api` names no constant for it.
const PUFFIN_INDEX_TYPE_JSON_PATH: &str = "json_path";

pub(crate) struct IndexEntryContext<'a> {
    pub(crate) table_dir: &'a str,
    pub(crate) index_file_path: &'a str,
    pub(crate) region_id: RegionId,
    pub(crate) file: &'a FileMeta,
    pub(crate) node_id: Option<u64>,
}

/// Collect index metadata entries present in the SST puffin file.
pub(crate) async fn collect_index_entries_from_puffin(
    manager: SstPuffinManager,
    region_index_id: RegionIndexId,
    context: IndexEntryContext<'_>,
    bloom_filter_cache: Option<BloomFilterIndexCacheRef>,
    inverted_index_cache: Option<InvertedIndexCacheRef>,
) -> Vec<IndexMetaEntry> {
    let mut entries = Vec::new();

    let file_key = manager.file_key(&region_index_id);
    let reader = match manager.reader(&region_index_id).await {
        Ok(reader) => reader,
        Err(err) => {
            warn!(
                err;
                "Failed to open puffin index file, table_dir: {}, file_id: {}",
                context.table_dir,
                context.file.file_id
            );
            return entries;
        }
    };

    let file_metadata = match reader.metadata().await {
        Ok(metadata) => metadata,
        Err(err) => {
            warn!(
                err;
                "Failed to read puffin file metadata, table_dir: {}, file_id: {}",
                context.table_dir,
                context.file.file_id
            );
            return entries;
        }
    };

    for blob in &file_metadata.blobs {
        match BlobIndexTypeTargetKey::from_blob_type(&blob.blob_type) {
            Some(BlobIndexTypeTargetKey::BloomFilter(target_key)) => {
                let bloom_meta = try_read_bloom_meta(
                    &reader,
                    &file_key,
                    blob.blob_type.as_str(),
                    target_key,
                    bloom_filter_cache.as_ref(),
                    Tag::Skipping,
                    &context,
                )
                .await;

                let bloom_value = bloom_meta.as_deref().map(bloom_meta_value);
                let (target_type, target_json) = decode_target_info(target_key);
                let meta_json = build_meta_json(bloom_value, None, None);
                let entry = build_index_entry(
                    &context,
                    PUFFIN_INDEX_TYPE_BLOOM_FILTER,
                    target_type,
                    target_key.to_string(),
                    target_json,
                    blob.length as u64,
                    meta_json,
                );
                entries.push(entry);
            }
            Some(BlobIndexTypeTargetKey::FulltextBloom(target_key, bloom_version)) => {
                let bloom_meta = try_read_bloom_meta(
                    &reader,
                    &file_key,
                    blob.blob_type.as_str(),
                    target_key,
                    bloom_filter_cache.as_ref(),
                    Tag::Fulltext,
                    &context,
                )
                .await;

                let bloom_value = bloom_meta.as_deref().map(bloom_meta_value);
                let fulltext_value = Some(fulltext_meta_value(blob, Some(bloom_version)));
                let (target_type, target_json) = decode_target_info(target_key);
                let meta_json = build_meta_json(bloom_value, fulltext_value, None);
                let entry = build_index_entry(
                    &context,
                    PUFFIN_INDEX_TYPE_FULLTEXT_BLOOM,
                    target_type,
                    target_key.to_string(),
                    target_json,
                    blob.length as u64,
                    meta_json,
                );
                entries.push(entry);
            }
            Some(BlobIndexTypeTargetKey::FulltextOther(target_key, index_type)) => {
                let fulltext_value = Some(fulltext_meta_value(blob, None));
                let (target_type, target_json) = decode_target_info(target_key);
                let meta_json = build_meta_json(None, fulltext_value, None);
                let entry = build_index_entry(
                    &context,
                    index_type,
                    target_type,
                    target_key.to_string(),
                    target_json,
                    blob.length as u64,
                    meta_json,
                );
                entries.push(entry);
            }
            Some(BlobIndexTypeTargetKey::Inverted) => {
                let mut inverted_entries = collect_inverted_entries(
                    &reader,
                    &file_key,
                    inverted_index_cache.as_ref(),
                    &context,
                )
                .await;
                entries.append(&mut inverted_entries);
            }
            Some(BlobIndexTypeTargetKey::JsonPath { version, column_id }) => {
                let entry =
                    build_json_path_entry(&reader, blob, version, column_id, &context).await;
                entries.push(entry);
            }
            None => {}
        }
    }

    entries
}

async fn collect_inverted_entries(
    reader: &SstPuffinReader,
    file_key: &PuffinFileKey<RegionIndexId>,
    cache: Option<&InvertedIndexCacheRef>,
    context: &IndexEntryContext<'_>,
) -> Vec<IndexMetaEntry> {
    // Read the inverted index blob and surface its per-column metadata entries.
    let guard = match reader.blob(INVERTED_BLOB_TYPE).await {
        Ok(guard) => guard,
        Err(err) => {
            warn!(
                err;
                "Failed to open inverted index blob, table_dir: {}, file_id: {}",
                context.table_dir,
                context.file.file_id
            );
            return Vec::new();
        }
    };

    let blob_reader = match guard.reader().await {
        Ok(reader) => reader,
        Err(err) => {
            warn!(
                err;
                "Failed to build inverted index blob reader, table_dir: {}, file_id: {}",
                context.table_dir,
                context.file.file_id
            );
            return Vec::new();
        }
    };

    let blob_size = blob_reader
        .metadata()
        .await
        .ok()
        .map(|meta| meta.content_length);
    let metas = if let (Some(cache), Some(blob_size)) = (cache, blob_size) {
        let reader = CachedInvertedIndexBlobReader::new(
            file_key.clone(),
            blob_size,
            InvertedIndexBlobReader::new(blob_reader),
            cache.clone(),
        );
        match reader.metadata(None).await {
            Ok(metas) => metas,
            Err(err) => {
                warn!(
                    err;
                    "Failed to read inverted index metadata, table_dir: {}, file_id: {}",
                    context.table_dir,
                    context.file.file_id
                );
                return Vec::new();
            }
        }
    } else {
        let reader = InvertedIndexBlobReader::new(blob_reader);
        match reader.metadata(None).await {
            Ok(metas) => metas,
            Err(err) => {
                warn!(
                    err;
                    "Failed to read inverted index metadata, table_dir: {}, file_id: {}",
                    context.table_dir,
                    context.file.file_id
                );
                return Vec::new();
            }
        }
    };

    build_inverted_entries(context, metas.as_ref())
}

fn build_inverted_entries(
    context: &IndexEntryContext<'_>,
    metas: &InvertedIndexMetas,
) -> Vec<IndexMetaEntry> {
    let mut entries = Vec::new();
    for (name, meta) in &metas.metas {
        let (target_type, target_json) = decode_target_info(name);
        let inverted_value = inverted_meta_value(meta, metas);
        let meta_json = build_meta_json(None, None, Some(inverted_value));
        let entry = build_index_entry(
            context,
            PUFFIN_INDEX_TYPE_INVERTED,
            target_type,
            name.clone(),
            target_json,
            meta.inverted_index_size,
            meta_json,
        );
        entries.push(entry);
    }
    entries
}

/// One entry for the dedicated JSON path blob of a column.
async fn build_json_path_entry(
    reader: &SstPuffinReader,
    blob: &BlobMetadata,
    version: u8,
    column_id: ColumnId,
    context: &IndexEntryContext<'_>,
) -> IndexMetaEntry {
    let geometry = read_json_path_geometry(reader, blob, version, column_id, context).await;
    json_path_entry(context, column_id, blob.length, geometry)
}

/// Reads only the header of a JSON path blob: it states the geometry, and the sections
/// behind it are needed by queries, not by this table.
async fn read_json_path_geometry(
    reader: &SstPuffinReader,
    blob: &BlobMetadata,
    version: u8,
    column_id: ColumnId,
    context: &IndexEntryContext<'_>,
) -> JsonPathGeometry {
    if version != json_path::FORMAT_VERSION {
        // Another layout: the name still tells the version and the column, nothing
        // in the body can be read without knowing that layout.
        return JsonPathGeometry::UnsupportedVersion(version);
    }
    if blob.length < json_path::HEADER_LEN as i64 {
        warn!(
            "JSON path index blob is shorter than its header, table_dir: {}, file_id: {}, blob: {}",
            context.table_dir, context.file.file_id, blob.blob_type
        );
        return JsonPathGeometry::Unknown(version);
    }

    let header = match reader.blob(&blob.blob_type).await {
        Ok(guard) => match guard.reader().await {
            Ok(blob_reader) => match blob_reader.read(0..json_path::HEADER_LEN as u64).await {
                Ok(header) => json_path::parse_blob_header(&header),
                Err(err) => {
                    warn!(
                        err;
                        "Failed to read JSON path index header, table_dir: {}, file_id: {}, blob: {}",
                        context.table_dir,
                        context.file.file_id,
                        blob.blob_type
                    );
                    None
                }
            },
            Err(err) => {
                warn!(
                    err;
                    "Failed to open JSON path index blob reader, table_dir: {}, file_id: {}, blob: {}",
                    context.table_dir,
                    context.file.file_id,
                    blob.blob_type
                );
                None
            }
        },
        Err(err) => {
            warn!(
                err;
                "Failed to open JSON path index blob, table_dir: {}, file_id: {}, blob: {}",
                context.table_dir,
                context.file.file_id,
                blob.blob_type
            );
            None
        }
    };

    match header {
        Some(header) if header.column_id != column_id => {
            warn!(
                "JSON path index header names column {}, the blob name names column {}, table_dir: {}, file_id: {}, blob: {}",
                header.column_id,
                column_id,
                context.table_dir,
                context.file.file_id,
                blob.blob_type
            );
            JsonPathGeometry::Unknown(version)
        }
        Some(header) => JsonPathGeometry::Known(header),
        None => JsonPathGeometry::Unknown(version),
    }
}

fn json_path_entry(
    context: &IndexEntryContext<'_>,
    column_id: ColumnId,
    blob_length: i64,
    geometry: JsonPathGeometry,
) -> IndexMetaEntry {
    // Puffin lengths are signed: a negative one is corruption, not a huge blob.
    let (blob_size, geometry) = match u64::try_from(blob_length) {
        Ok(blob_size) => (blob_size, geometry),
        Err(_) => (0, JsonPathGeometry::InvalidLength(geometry.version())),
    };
    let target_key = IndexTarget::JsonPathSet(column_id).encode();
    let (target_type, target_json) = decode_target_info(&target_key);
    let meta_json = Some(json!({ "json_path": geometry.as_json() }).to_string());
    build_index_entry(
        context,
        PUFFIN_INDEX_TYPE_JSON_PATH,
        target_type,
        target_key,
        target_json,
        blob_size,
        meta_json,
    )
}

/// What the header of a JSON path index blob said about the blob.
enum JsonPathGeometry {
    /// A header this build understands and that agrees with the blob name.
    Known(json_path::BlobHeader),
    /// A blob layout this build does not know: only the version it declares is known.
    UnsupportedVersion(u8),
    /// The header is missing or contradicts the blob name: no geometry is reported.
    Unknown(u8),
    /// The blob declares a negative length, so not even a header can be read.
    InvalidLength(u8),
}

impl JsonPathGeometry {
    fn version(&self) -> u8 {
        match self {
            Self::Known(header) => header.format_version,
            Self::UnsupportedVersion(version) => *version,
            Self::Unknown(version) => *version,
            Self::InvalidLength(version) => *version,
        }
    }

    fn as_json(&self) -> Value {
        match self {
            Self::Known(header) => json!({
                "format_version": header.format_version,
                "granularity": header.granularity,
                "segment_count": header.segment_count,
                "total_rows": header.total_rows,
            }),
            Self::UnsupportedVersion(version) => json!({ "format_version": version }),
            Self::Unknown(version) => json!({
                "format_version": version,
                "error": "failed_to_verify_header",
            }),
            Self::InvalidLength(version) => json!({
                "format_version": version,
                "error": "invalid_blob_length",
            }),
        }
    }
}

async fn try_read_bloom_meta(
    reader: &SstPuffinReader,
    file_key: &PuffinFileKey<RegionIndexId>,
    blob_type: &str,
    target_key: &str,
    cache: Option<&BloomFilterIndexCacheRef>,
    tag: Tag,
    context: &IndexEntryContext<'_>,
) -> Option<Arc<BloomFilterMeta>> {
    let column_id = decode_column_id(target_key);

    // Failures are logged but do not abort the overall metadata collection.
    match reader.blob(blob_type).await {
        Ok(guard) => match guard.reader().await {
            Ok(blob_reader) => {
                let blob_size = blob_reader
                    .metadata()
                    .await
                    .ok()
                    .map(|meta| meta.content_length);
                let bloom_reader = BloomFilterReaderImpl::new(blob_reader);
                let result = match (cache, column_id, blob_size) {
                    (Some(cache), Some(column_id), Some(blob_size)) => {
                        CachedBloomFilterIndexBlobReader::new(
                            file_key.clone(),
                            IndexTarget::ColumnId(column_id),
                            tag,
                            blob_size,
                            bloom_reader,
                            cache.clone(),
                        )
                        .metadata(None)
                        .await
                    }
                    _ => bloom_reader.metadata(None).await,
                };

                match result {
                    Ok(meta) => Some(meta),
                    Err(err) => {
                        warn!(
                            err;
                            "Failed to read index metadata, table_dir: {}, file_id: {}, blob: {}",
                            context.table_dir,
                            context.file.file_id,
                            blob_type
                        );
                        None
                    }
                }
            }
            Err(err) => {
                warn!(
                    err;
                    "Failed to open index blob reader, table_dir: {}, file_id: {}, blob: {}",
                    context.table_dir,
                    context.file.file_id,
                    blob_type
                );
                None
            }
        },
        Err(err) => {
            warn!(
                err;
                "Failed to open index blob, table_dir: {}, file_id: {}, blob: {}",
                context.table_dir,
                context.file.file_id,
                blob_type
            );
            None
        }
    }
}

fn decode_target_info(target_key: &str) -> (String, String) {
    match IndexTarget::decode(target_key) {
        Ok(IndexTarget::ColumnId(id)) => (
            TARGET_TYPE_COLUMN.to_string(),
            json!({ "column": id }).to_string(),
        ),
        Ok(IndexTarget::JsonPath(target)) => (
            TARGET_TYPE_JSON_PATH.to_string(),
            json!({ "json_path": { "column": target.column_id(), "path": target.path() } })
                .to_string(),
        ),
        Ok(IndexTarget::JsonPathSet(id)) => (
            TARGET_TYPE_JSON_PATH_SET.to_string(),
            json!({ "json_path_set": { "column": id } }).to_string(),
        ),
        Err(_) => (
            TARGET_TYPE_UNKNOWN.to_string(),
            json!({ "error": "failed_to_decode" }).to_string(),
        ),
    }
}

fn decode_column_id(target_key: &str) -> Option<ColumnId> {
    match IndexTarget::decode(target_key) {
        Ok(IndexTarget::ColumnId(id)) => Some(id),
        _ => None,
    }
}

fn bloom_meta_value(meta: &BloomFilterMeta) -> Value {
    json!({
        "rows_per_segment": meta.rows_per_segment,
        "segment_count": meta.segment_count,
        "row_count": meta.row_count,
        "bloom_filter_size": meta.bloom_filter_size,
    })
}

fn fulltext_meta_value(blob: &BlobMetadata, bloom_version: Option<u8>) -> Value {
    let config = FulltextConfig::from_blob_metadata(blob).unwrap_or_default();
    let mut value = json!({
        "analyzer": config.analyzer.to_str(),
        "case_sensitive": config.case_sensitive,
    });
    if let Some(version) = bloom_version {
        value["bloom_version"] = json!(version);
    }
    value
}

fn inverted_meta_value(meta: &InvertedIndexMeta, metas: &InvertedIndexMetas) -> Value {
    let bitmap_type = BitmapType::try_from(meta.bitmap_type)
        .map(|bt| format!("{:?}", bt))
        .unwrap_or_else(|_| meta.bitmap_type.to_string());
    json!({
        "bitmap_type": bitmap_type,
        "base_offset": meta.base_offset,
        "inverted_index_size": meta.inverted_index_size,
        "relative_fst_offset": meta.relative_fst_offset,
        "fst_size": meta.fst_size,
        "relative_null_bitmap_offset": meta.relative_null_bitmap_offset,
        "null_bitmap_size": meta.null_bitmap_size,
        "segment_row_count": metas.segment_row_count,
        "total_row_count": metas.total_row_count,
    })
}

fn build_meta_json(
    bloom: Option<Value>,
    fulltext: Option<Value>,
    inverted: Option<Value>,
) -> Option<String> {
    let mut map = Map::new();
    if let Some(value) = bloom {
        map.insert("bloom".to_string(), value);
    }
    if let Some(value) = fulltext {
        map.insert("fulltext".to_string(), value);
    }
    if let Some(value) = inverted {
        map.insert("inverted".to_string(), value);
    }
    if map.is_empty() {
        None
    } else {
        Some(Value::Object(map).to_string())
    }
}

enum BlobIndexTypeTargetKey<'a> {
    BloomFilter(&'a str),
    /// Target key and version of a fulltext bloom blob.
    FulltextBloom(&'a str, u8),
    /// Target key and index type of a fulltext blob without bloom metadata.
    FulltextOther(&'a str, &'static str),
    Inverted,
    /// Format version and column of a dedicated JSON path blob.
    JsonPath {
        version: u8,
        column_id: ColumnId,
    },
}

impl<'a> BlobIndexTypeTargetKey<'a> {
    fn from_blob_type(blob_type: &'a str) -> Option<Self> {
        if let Some(target_key) = Self::target_key_from_blob(blob_type, BLOOM_BLOB_TYPE) {
            Some(BlobIndexTypeTargetKey::BloomFilter(target_key))
        } else if let Some(target_key) =
            // v2 goes first: the v1 type is a prefix of it.
            Self::target_key_from_blob(blob_type, FULLTEXT_BLOOM_BLOB_TYPE)
        {
            Some(BlobIndexTypeTargetKey::FulltextBloom(
                target_key,
                FULLTEXT_BLOOM_VERSION,
            ))
        } else if let Some(target_key) =
            Self::target_key_from_blob(blob_type, FULLTEXT_BLOOM_V1_BLOB_TYPE)
        {
            Some(BlobIndexTypeTargetKey::FulltextBloom(target_key, 1))
        } else if let Some(target_key) =
            Self::target_key_from_blob(blob_type, FULLTEXT_TANTIVY_BLOB_TYPE)
        {
            Some(BlobIndexTypeTargetKey::FulltextOther(
                target_key,
                PUFFIN_INDEX_TYPE_FULLTEXT_TANTIVY,
            ))
        } else if let Some(target_key) =
            Self::target_key_from_blob(blob_type, FULLTEXT_NATIVE_BLOB_TYPE)
        {
            Some(BlobIndexTypeTargetKey::FulltextOther(
                target_key,
                PUFFIN_INDEX_TYPE_FULLTEXT_INVERTED,
            ))
        } else if blob_type == INVERTED_BLOB_TYPE {
            Some(BlobIndexTypeTargetKey::Inverted)
        } else if let Some((version, column_id)) = json_path::parse_blob_name(blob_type) {
            Some(BlobIndexTypeTargetKey::JsonPath { version, column_id })
        } else {
            None
        }
    }

    fn target_key_from_blob(blob_type: &'a str, prefix: &str) -> Option<&'a str> {
        // Blob types encode their target as "<prefix>-<target>".
        blob_type
            .strip_prefix(prefix)
            .and_then(|suffix| suffix.strip_prefix('-'))
    }
}

fn build_index_entry(
    context: &IndexEntryContext<'_>,
    index_type: &str,
    target_type: String,
    target_key: String,
    target_json: String,
    blob_size: u64,
    meta_json: Option<String>,
) -> IndexMetaEntry {
    IndexMetaEntry {
        table_dir: context.table_dir.to_string(),
        index_file_path: context.index_file_path.to_string(),
        region_id: context.region_id,
        table_id: context.region_id.table_id(),
        region_number: context.region_id.region_number(),
        region_group: context.region_id.region_group(),
        region_sequence: context.region_id.region_sequence(),
        file_id: context.file.file_id.to_string(),
        index_file_size: Some(context.file.index_file_size),
        index_type: index_type.to_string(),
        target_type,
        target_key,
        target_json,
        blob_size: Some(blob_size),
        meta_json,
        node_id: context.node_id,
        min_ts: context.file.time_range.0,
        max_ts: context.file.time_range.1,
        num_parts: 1,
        num_series: None,
    }
}

#[cfg(test)]
mod tests {
    use common_time::Timestamp;
    use index::json_path::Builder;
    use store_api::storage::FileId;

    use super::*;

    fn test_file() -> FileMeta {
        FileMeta {
            region_id: RegionId::new(22, 1),
            file_id: FileId::from_bytes([42; 16]),
            index_file_size: 2000,
            time_range: (
                Timestamp::new_millisecond(10),
                Timestamp::new_millisecond(20),
            ),
            ..Default::default()
        }
    }

    fn test_context(file: &FileMeta) -> IndexEntryContext<'_> {
        IndexEntryContext {
            table_dir: "test/",
            index_file_path: "test/index/index.puffin",
            region_id: RegionId::with_group_and_seq(11, 3, 5),
            file,
            node_id: Some(42),
        }
    }

    #[test]
    fn test_json_path_blob_type_separates_version_from_column() {
        let name = json_path::blob_name(17);
        assert_eq!(name, "greptime-json-path-index-v1-17");
        assert_eq!(
            json_path::parse_blob_name(&name),
            Some((json_path::FORMAT_VERSION, 17))
        );
        assert_eq!(
            json_path::parse_blob_name("greptime-json-path-index-v1"),
            None
        );
        assert_eq!(json_path::parse_blob_name("json-path-set-v1-17"), None);
        assert!(matches!(
            BlobIndexTypeTargetKey::from_blob_type(&name),
            Some(BlobIndexTypeTargetKey::JsonPath { version, column_id })
                if version == json_path::FORMAT_VERSION && column_id == 17
        ));
    }

    #[test]
    fn test_json_path_entry_reports_column_and_header_geometry() {
        let blob = Builder::new(17, 4, 1 << 20)
            .expect("builder")
            .finish()
            .expect("blob");
        let header = json_path::parse_blob_header(&blob[..json_path::HEADER_LEN]).expect("header");
        assert_eq!(header.column_id, 17);
        assert_eq!(header.granularity, 4);
        assert_eq!(header.total_rows, 0);
        assert_eq!(header.segment_count, 0);

        let file = test_file();
        let entry = json_path_entry(
            &test_context(&file),
            17,
            blob.len() as i64,
            JsonPathGeometry::Known(header),
        );
        assert_eq!(entry.index_type, PUFFIN_INDEX_TYPE_JSON_PATH);
        assert_eq!(entry.target_type, TARGET_TYPE_JSON_PATH_SET);
        assert_eq!(entry.target_key, "json-path-set-v1-17");
        assert_eq!(entry.target_json, r#"{"json_path_set":{"column":17}}"#);
        assert_eq!(entry.table_dir, "test/");
        assert_eq!(entry.index_file_path, "test/index/index.puffin");
        let region_id = RegionId::with_group_and_seq(11, 3, 5);
        assert_eq!(entry.region_id, region_id);
        assert_eq!(entry.table_id, 11);
        assert_eq!(entry.region_number, region_id.region_number());
        assert_eq!(entry.region_group, 3);
        assert_eq!(entry.region_sequence, 5);
        assert_eq!(entry.file_id, file.file_id.to_string());
        assert_eq!(entry.index_file_size, Some(2000));
        assert_eq!(entry.node_id, Some(42));
        assert_eq!(entry.min_ts, file.time_range.0);
        assert_eq!(entry.max_ts, file.time_range.1);
        assert_eq!(entry.num_parts, 1);
        assert_eq!(entry.num_series, None);
        assert_eq!(entry.blob_size, Some(blob.len() as u64));
        let meta: Value = serde_json::from_str(entry.meta_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            meta,
            json!({
                "json_path": {
                    "format_version": 1,
                    "granularity": 4,
                    "segment_count": 0,
                    "total_rows": 0,
                }
            })
        );
    }

    #[test]
    fn test_json_path_entry_reports_no_geometry_it_cannot_verify() {
        let file = test_file();
        let entry = json_path_entry(
            &test_context(&file),
            9,
            160,
            JsonPathGeometry::Unknown(json_path::FORMAT_VERSION),
        );
        assert_eq!(entry.index_type, PUFFIN_INDEX_TYPE_JSON_PATH);
        assert_eq!(entry.target_key, "json-path-set-v1-9");
        assert_eq!(entry.blob_size, Some(160));
        let meta: Value = serde_json::from_str(entry.meta_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            meta,
            json!({
                "json_path": {
                    "format_version": 1,
                    "error": "failed_to_verify_header",
                }
            })
        );

        let entry = json_path_entry(
            &test_context(&file),
            9,
            160,
            JsonPathGeometry::UnsupportedVersion(2),
        );
        let meta: Value = serde_json::from_str(entry.meta_json.as_deref().unwrap()).unwrap();
        assert_eq!(meta, json!({ "json_path": { "format_version": 2 } }));
    }

    #[test]
    fn test_json_path_negative_length_keeps_target_without_geometry() {
        let blob = Builder::new(9, 4, 1 << 20)
            .expect("builder")
            .finish()
            .expect("blob");
        let header = json_path::parse_blob_header(&blob[..json_path::HEADER_LEN]).expect("header");
        let invalid_length = json!({
            "json_path": {
                "format_version": 1,
                "error": "invalid_blob_length",
            }
        });

        // A header that would otherwise be reported is dropped, not truncated to 0.
        let file = test_file();
        let entry = json_path_entry(&test_context(&file), 9, -1, JsonPathGeometry::Known(header));
        assert_eq!(entry.index_type, PUFFIN_INDEX_TYPE_JSON_PATH);
        assert_eq!(entry.target_type, TARGET_TYPE_JSON_PATH_SET);
        assert_eq!(entry.target_key, "json-path-set-v1-9");
        assert_eq!(entry.target_json, r#"{"json_path_set":{"column":9}}"#);
        assert_eq!(entry.blob_size, Some(0));
        let meta: Value = serde_json::from_str(entry.meta_json.as_deref().unwrap()).unwrap();
        assert_eq!(meta, invalid_length);

        // The production path reaches the conversion with an unreadable header.
        let entry = json_path_entry(
            &test_context(&file),
            9,
            -1,
            JsonPathGeometry::Unknown(json_path::FORMAT_VERSION),
        );
        assert_eq!(entry.blob_size, Some(0));
        let meta: Value = serde_json::from_str(entry.meta_json.as_deref().unwrap()).unwrap();
        assert_eq!(meta, invalid_length);
    }

    #[test]
    fn test_decode_json_path_set_target() {
        let target = IndexTarget::JsonPathSet(17);
        let key = target.encode();
        assert_eq!(
            decode_target_info(&key),
            (
                "json_path_set".to_string(),
                r#"{"json_path_set":{"column":17}}"#.to_string(),
            )
        );
        assert_eq!(decode_column_id(&key), None);
        assert_eq!(
            decode_target_info("not-a-valid-target"),
            (
                "unknown".to_string(),
                r#"{"error":"failed_to_decode"}"#.to_string(),
            )
        );
    }
}
