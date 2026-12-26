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

use object_store::util;
use snafu::OptionExt as _;
use store_api::metric_engine_consts::{DATA_REGION_SUBDIR, METADATA_REGION_SUBDIR};
use store_api::path_utils::region_name;
use store_api::region_request::PathType;
use store_api::storage::{FileId, IndexVersion, RegionId};

use crate::error::UnexpectedSnafu;
use crate::sst::file::{RegionFileId, RegionIndexId};

/// Generate region dir from table_dir, region_id and path_type
pub fn region_dir_from_table_dir(
    table_dir: &str,
    region_id: RegionId,
    path_type: PathType,
) -> String {
    let region_name = region_name(region_id.table_id(), region_id.region_sequence());
    let base_region_dir = util::join_dir(table_dir, &region_name);

    match path_type {
        PathType::Bare => base_region_dir,
        PathType::Data => util::join_dir(&base_region_dir, DATA_REGION_SUBDIR),
        PathType::Metadata => util::join_dir(&base_region_dir, METADATA_REGION_SUBDIR),
    }
}

/// Generate index dir from region_dir
pub fn index_dir(region_dir: &str) -> String {
    util::join_dir(region_dir, "index")
}

/// Directory containing one authoritative Narthex samples artifact.
pub(crate) fn narthex_samples_dir(region_dir: &str, file_id: FileId) -> String {
    util::join_dir(region_dir, &file_id.to_string())
}

/// Directory containing one authoritative Narthex series index.
pub(crate) fn narthex_series_index_dir(region_dir: &str, file_id: FileId) -> String {
    util::join_dir(&index_dir(region_dir), &file_id.to_string())
}

/// Object-store path of a part in a Narthex file directory.
pub(crate) fn narthex_part_path(dir: &str, id: usize, extension: &str) -> String {
    format!("{dir}part-{id}.{extension}")
}

/// Parent directory of an object-store key, including the trailing separator.
pub(crate) fn parent_dir(path: &str) -> Option<&str> {
    path.rfind('/').map(|index| &path[..=index])
}

/// Recognizes an artifact directory in a region listing.
pub(crate) fn is_narthex_file_dir(path: &str) -> bool {
    path.trim_end_matches('/')
        .rsplit('/')
        .next()
        .is_some_and(|name| FileId::parse_str(name).is_ok())
}

/// Recovers the physical owner from a listed artifact object, without FileMeta.
pub(crate) fn parse_narthex_file_id(path: &str) -> Option<FileId> {
    let (parent, name) = path.rsplit_once('/')?;
    if name.is_empty() || name == "." || name == ".." {
        return None;
    }
    parent.rsplit('/').next()?.parse().ok()
}

/// File name of a Parquet SST object.
pub(crate) fn sst_file_name(file_id: FileId) -> String {
    format!("{file_id}.parquet")
}

/// File name of a Puffin index object in its canonical form. The initial index has version 0.
pub(crate) fn index_file_name(file_id: FileId, version: IndexVersion) -> String {
    if version == 0 {
        format!("{file_id}.puffin")
    } else {
        format!("{file_id}.{version}.puffin")
    }
}

pub fn sst_file_path(table_dir: &str, region_file_id: RegionFileId, path_type: PathType) -> String {
    let region_dir = region_dir_from_table_dir(table_dir, region_file_id.region_id(), path_type);
    util::join_path(&region_dir, &sst_file_name(region_file_id.file_id()))
}

pub fn index_file_path(table_dir: &str, index_id: RegionIndexId, path_type: PathType) -> String {
    let region_dir = region_dir_from_table_dir(table_dir, index_id.region_id(), path_type);
    let index_dir = index_dir(&region_dir);
    util::join_path(
        &index_dir,
        &index_file_name(index_id.file_id(), index_id.version),
    )
}

/// Legacy function for backward compatibility - creates index file path using RegionFileId with version 0
pub fn index_file_path_legacy(
    table_dir: &str,
    region_file_id: RegionFileId,
    path_type: PathType,
) -> String {
    let index_id = RegionIndexId::new(region_file_id, 0);
    index_file_path(table_dir, index_id, path_type)
}

/// Parse file ID and version from index filename
pub fn parse_index_file_info(filepath: &str) -> crate::error::Result<(FileId, u64)> {
    let filename = filepath.rsplit('/').next().context(UnexpectedSnafu {
        reason: format!("invalid file path: {}", filepath),
    })?;
    let parts: Vec<&str> = filename.split('.').collect();

    if parts.len() == 2 && parts[1] == "puffin" {
        // Legacy format: {file_id}.puffin (version 0)
        let file_id = parts[0];
        FileId::parse_str(file_id).map(|id| (id, 0)).map_err(|e| {
            UnexpectedSnafu {
                reason: format!("invalid file id: {}, err: {}", file_id, e),
            }
            .build()
        })
    } else if parts.len() == 3 && parts[2] == "puffin" {
        // New format: {file_id}.{version}.puffin
        let file_id = parts[0];
        let version = parts[1].parse::<u64>().map_err(|_| {
            UnexpectedSnafu {
                reason: format!("invalid version in file name: {}", filename),
            }
            .build()
        })?;
        FileId::parse_str(file_id)
            .map(|id| (id, version))
            .map_err(|e| {
                UnexpectedSnafu {
                    reason: format!("invalid file id: {}, err: {}", file_id, e),
                }
                .build()
            })
    } else {
        UnexpectedSnafu {
            reason: format!("invalid index file name: {}", filename),
        }
        .fail()
    }
}

/// Whether `path` is a canonical Puffin index object inside the region's index directory.
pub(crate) fn is_canonical_puffin_path(region_dir: &str, path: &str) -> bool {
    let index_dir = index_dir(region_dir.trim_start_matches('/'));
    let path = path.trim_start_matches('/');
    if parent_dir(path) != Some(index_dir.as_str()) {
        return false;
    }
    let Some(name) = path.rsplit('/').next() else {
        return false;
    };
    let Ok((file_id, version)) = parse_index_file_info(name) else {
        return false;
    };
    name == index_file_name(file_id, version)
}

/// Flat objects recognized by SST garbage collection. Narthex uses a directory inventory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SstObjectType {
    Parquet,
    Puffin(u64),
}

impl SstObjectType {
    pub(crate) fn parse(suffix: &str) -> Option<Self> {
        match suffix {
            "parquet" => Some(Self::Parquet),
            "puffin" => Some(Self::Puffin(0)),
            other => Some(Self::Puffin(other.strip_suffix(".puffin")?.parse().ok()?)),
        }
    }
}

pub fn parse_file_id_type_from_path(
    filepath: &str,
) -> crate::error::Result<(FileId, crate::cache::file_cache::FileType)> {
    parse_sst_object_path(filepath).map(|(id, kind)| (id, kind.into()))
}

pub(crate) fn parse_sst_object_path(
    filepath: &str,
) -> crate::error::Result<(FileId, SstObjectType)> {
    let filename = filepath.rsplit('/').next().context(UnexpectedSnafu {
        reason: format!("invalid file path: {}", filepath),
    })?;
    // get part before first '.'
    let parts: Vec<&str> = filename.split('.').collect();
    if parts.len() < 2 {
        return UnexpectedSnafu {
            reason: format!("invalid file name: {}", filename),
        }
        .fail();
    }
    let file_id = parts[0];
    let file_id = FileId::parse_str(file_id).map_err(|e| {
        UnexpectedSnafu {
            reason: format!("invalid file id: {}, err: {}", file_id, e),
        }
        .build()
    })?;
    let file_type =
        SstObjectType::parse(parts[1..].join(".").as_str()).context(UnexpectedSnafu {
            reason: format!("invalid file type in file name: {}", filename),
        })?;
    Ok((file_id, file_type))
}

#[cfg(test)]
mod tests {
    use store_api::storage::{FileId, RegionId};

    use super::*;

    #[test]
    fn test_narthex_locations() {
        let id = FileId::random();
        let dir = narthex_samples_dir("table/region/", id);
        assert_eq!(dir, format!("table/region/{id}/"));
        let series_dir = narthex_series_index_dir("table/region/", id);
        assert_eq!(series_dir, format!("table/region/index/{id}/"));
        for (dir, extension) in [(&dir, "samples"), (&series_dir, "series")] {
            assert!(is_narthex_file_dir(dir));
            let path = narthex_part_path(dir, 0, extension);
            assert_eq!(parse_narthex_file_id(&path), Some(id));
            assert_eq!(parse_narthex_file_id(dir), None);
        }
        assert_eq!(
            parse_narthex_file_id("table/region/index/part-0.series"),
            None
        );
        assert_eq!(
            parse_narthex_file_id(&format!("{dir}../part-0.series")),
            None
        );
        assert!(!is_narthex_file_dir("table/region/index/"));
    }

    #[test]
    fn test_sst_file_path() {
        let file_id = FileId::random();
        let region_file_id = RegionFileId::new(RegionId::new(1, 2), file_id);
        assert_eq!(
            sst_file_path("table_dir", region_file_id, PathType::Bare),
            format!("table_dir/1_0000000002/{}.parquet", file_id)
        );
        assert_eq!(
            sst_file_path("table_dir", region_file_id, PathType::Data),
            format!("table_dir/1_0000000002/data/{}.parquet", file_id)
        );
        assert_eq!(
            sst_file_path("table_dir", region_file_id, PathType::Metadata),
            format!("table_dir/1_0000000002/metadata/{}.parquet", file_id)
        );
    }

    #[test]
    fn test_index_file_path() {
        let file_id = FileId::random();
        let region_file_id = RegionFileId::new(RegionId::new(1, 2), file_id);
        let index_id = RegionIndexId::new(region_file_id, 0);
        assert_eq!(
            index_file_path("table_dir", index_id, PathType::Bare),
            format!("table_dir/1_0000000002/index/{}.puffin", file_id)
        );
        assert_eq!(
            index_file_path("table_dir", index_id, PathType::Data),
            format!("table_dir/1_0000000002/data/index/{}.puffin", file_id)
        );
        assert_eq!(
            index_file_path("table_dir", index_id, PathType::Metadata),
            format!("table_dir/1_0000000002/metadata/index/{}.puffin", file_id)
        );
    }

    #[test]
    fn test_index_file_path_versioned() {
        let file_id = FileId::random();
        let region_file_id = RegionFileId::new(RegionId::new(1, 2), file_id);
        let index_id_v1 = RegionIndexId::new(region_file_id, 1);
        let index_id_v2 = RegionIndexId::new(region_file_id, 2);

        assert_eq!(
            index_file_path("table_dir", index_id_v1, PathType::Bare),
            format!("table_dir/1_0000000002/index/{}.1.puffin", file_id)
        );
        assert_eq!(
            index_file_path("table_dir", index_id_v2, PathType::Bare),
            format!("table_dir/1_0000000002/index/{}.2.puffin", file_id)
        );
    }

    #[test]
    fn test_parse_index_file_info() {
        // Test legacy format
        let file_id = FileId::random();
        let result =
            parse_index_file_info(&format!("table_dir/1_0000000002/index/{file_id}.puffin"))
                .unwrap();
        assert_eq!(result.0.to_string(), file_id.to_string());
        assert_eq!(result.1, 0);

        // Test versioned format
        let result =
            parse_index_file_info(&format!("table_dir/1_0000000002/index/{file_id}.1.puffin"))
                .unwrap();
        assert_eq!(result.0.to_string(), file_id.to_string());
        assert_eq!(result.1, 1);

        let result =
            parse_index_file_info(&format!("table_dir/1_0000000002/index/{file_id}.42.puffin"))
                .unwrap();
        assert_eq!(result.0.to_string(), file_id.to_string());
        assert_eq!(result.1, 42);
    }

    #[test]
    fn test_parse_file_id_type_from_path() {
        // Test parquet file
        let file_id = FileId::random();
        let path = format!("table_dir/1_0000000002/data/{}.parquet", file_id);
        let result = parse_file_id_type_from_path(&path).unwrap();
        assert_eq!(result.0.to_string(), file_id.to_string());
        assert_eq!(result.1, crate::cache::file_cache::FileType::Parquet);

        // Test puffin file (legacy format, version 0)
        let file_id = FileId::random();
        let path = format!("table_dir/1_0000000002/index/{}.puffin", file_id);
        let result = parse_file_id_type_from_path(&path).unwrap();
        assert_eq!(result.0.to_string(), file_id.to_string());
        assert_eq!(result.1, crate::cache::file_cache::FileType::Puffin(0));

        // Test versioned puffin file
        let file_id = FileId::random();
        let path = format!("table_dir/1_0000000002/index/{}.1.puffin", file_id);
        let result = parse_file_id_type_from_path(&path).unwrap();
        assert_eq!(result.0.to_string(), file_id.to_string());
        assert_eq!(result.1, crate::cache::file_cache::FileType::Puffin(1));

        // Test with different path types
        let file_id = FileId::random();
        let path = format!("table_dir/1_0000000002/metadata/{}.parquet", file_id);
        let result = parse_file_id_type_from_path(&path).unwrap();
        assert_eq!(result.0.to_string(), file_id.to_string());
        assert_eq!(result.1, crate::cache::file_cache::FileType::Parquet);

        // Test with bare path type
        let file_id = FileId::random();
        let path = format!("table_dir/1_0000000002/{}.parquet", file_id);
        let result = parse_file_id_type_from_path(&path).unwrap();
        assert_eq!(result.0.to_string(), file_id.to_string());
        assert_eq!(result.1, crate::cache::file_cache::FileType::Parquet);

        // Test error cases
        // Invalid file extension
        let result = parse_file_id_type_from_path("table_dir/1_0000000002/data/test.invalid");
        assert!(result.is_err());

        // Invalid file ID
        let result =
            parse_file_id_type_from_path("table_dir/1_0000000002/data/invalid-file-id.parquet");
        assert!(result.is_err());

        // No file extension
        let result = parse_file_id_type_from_path("table_dir/1_0000000002/data/test");
        assert!(result.is_err());

        // Empty filename
        let result = parse_file_id_type_from_path("table_dir/1_0000000002/data/");
        assert!(result.is_err());
    }
}
