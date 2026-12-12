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

//! Cache size of different cache value.

use parquet::file::metadata::ParquetMetaData;

/// Returns estimated size of [ParquetMetaData].
pub fn parquet_meta_size(meta: &ParquetMetaData) -> usize {
    meta.memory_size()
}

/// Chooses the smallest power-of-two scale that reserves Moka's largest weight.
pub(crate) fn disk_cache_bytes_per_unit(budget: u64) -> u64 {
    let mut bytes_per_unit = 1;
    while budget / bytes_per_unit >= u64::from(u32::MAX) {
        bytes_per_unit *= 2;
    }
    bytes_per_unit
}

/// Rounds an entry up to a whole weight unit.
pub(crate) fn disk_cache_weight(bytes: u64, bytes_per_unit: u64) -> u32 {
    u32::try_from(bytes.div_ceil(bytes_per_unit)).unwrap_or(u32::MAX)
}

/// Converts exact file sizes at the boundary of the signed byte gauge.
pub(crate) fn disk_cache_metric_bytes(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::basic::{Repetition, Type as PhysicalType};
    use parquet::file::metadata::{ColumnIndexBuilder, FileMetaData, ParquetMetaDataBuilder};
    use parquet::schema::types::{SchemaDescriptor, Type as SchemaType};

    use super::*;

    #[test]
    fn disk_cache_weight_scales_budget_down_and_entries_up() {
        let max = u64::from(u32::MAX);
        let byte_budget = max - 1;
        let byte_scale = disk_cache_bytes_per_unit(byte_budget);
        assert_eq!(byte_scale, 1);
        assert_eq!(byte_budget / byte_scale, max - 1);
        assert_eq!(disk_cache_weight(max - 1, byte_scale), u32::MAX - 1);
        assert_eq!(disk_cache_weight(max + 1, byte_scale), u32::MAX);

        let pair_scale = disk_cache_bytes_per_unit(max);
        assert_eq!(pair_scale, 2);
        assert_eq!(max / pair_scale, max / 2);
        assert_eq!(disk_cache_weight(max, pair_scale), (max / 2 + 1) as u32);
        assert_eq!(disk_cache_weight(0, pair_scale), 0);
        assert_eq!(disk_cache_weight(1, pair_scale), 1);

        let largest_scale = disk_cache_bytes_per_unit(u64::MAX);
        let largest_capacity = u64::MAX / largest_scale;
        assert_eq!(largest_scale, 1 << 33);
        assert!(largest_capacity < max);
        assert_eq!(
            u64::from(disk_cache_weight(u64::MAX, largest_scale)),
            largest_capacity + 1
        );
    }

    #[test]
    fn parquet_meta_size_counts_byte_array_column_index_buffers() {
        let field = Arc::new(
            SchemaType::primitive_type_builder("tag", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            SchemaType::group_type_builder("schema")
                .with_fields(vec![field])
                .build()
                .unwrap(),
        );
        let schema_descr = Arc::new(SchemaDescriptor::new(schema));
        let file_metadata = FileMetaData::new(2, 3, None, None, schema_descr, None);

        let mut column_index = ColumnIndexBuilder::new(PhysicalType::BYTE_ARRAY);
        for page in 0..3u8 {
            column_index.append(false, vec![page; 4096], vec![page + 1; 4096], 0);
        }
        let metadata = ParquetMetaDataBuilder::new(file_metadata)
            .set_column_index(Some(vec![vec![column_index.build().unwrap()]]))
            .build();

        let min_max_bytes = 3 * 4096 * 2;
        assert!(
            parquet_meta_size(&metadata) >= min_max_bytes,
            "metadata size should include the byte-array page-index min/max buffers"
        );
    }
}
