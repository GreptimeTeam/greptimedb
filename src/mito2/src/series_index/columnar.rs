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

//! Columnar series format. See `docs/formats/mito-series.md` for the wire contract.

mod catalog;
pub(crate) mod codec;
mod metadata;
pub(crate) use metadata::{
    HEADER_SIZE as SERIES_HEADER_SIZE, Page, PageReference, TRAILER_SIZE as SERIES_TRAILER_SIZE,
    Trailer,
};
pub(crate) mod reader;
#[cfg(test)]
mod tests;
pub(crate) mod writer;

use std::sync::Arc;

use common_time::timestamp::TimeUnit;
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use object_store::ObjectStore;
use serde::{Deserialize, Serialize};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::FileId;

use crate::error::{InvalidMetaSnafu, Result};
use crate::series_index::{MetricSeriesId, ROW_COUNT_COLUMN, TABLE_ID_COLUMN, TSID_COLUMN};

pub(crate) const VERSION: u32 = 2;
/// Version 1 files carry no per-series time bounds. They stay readable so that index
/// merges can rewrite them as the current version.
pub(crate) const VERSION_WITHOUT_TIME_BOUNDS: u32 = 1;

/// Packing and compression choices are internal and do not change the wire version.
#[derive(Debug, Clone)]
pub(crate) struct ColumnarSeriesFormat {
    pub(crate) block_rows: usize,
    pub(crate) zstd_level: i32,
    pub(crate) compression: codec::Compression,
    pub(crate) part_bytes: u64,
    pub(crate) metadata_bytes: usize,
    pub(crate) page_bytes: usize,
    pub(crate) root_capacity: usize,
}

impl Default for ColumnarSeriesFormat {
    fn default() -> Self {
        Self {
            block_rows: 8192,
            zstd_level: 1,
            compression: codec::Compression::Zstd,
            part_bytes: 512 * 1024 * 1024,
            metadata_bytes: 8 * 1024 * 1024,
            page_bytes: metadata::PAGE_TARGET,
            root_capacity: metadata::ROOT_CAPACITY,
        }
    }
}

impl ColumnarSeriesFormat {
    pub(crate) fn narthex_writer(
        &self,
        metadata: RegionMetadataRef,
        store: ObjectStore,
        file_id: FileId,
        region_dir: &str,
    ) -> Result<Box<writer::ColumnarWriter>> {
        Ok(Box::new(writer::ColumnarWriter::new(
            self.clone(),
            metadata,
            store,
            file_id,
            region_dir,
        )?))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Tag {
    pub(crate) column_id: u32,
    pub(crate) name: Arc<str>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Part {
    #[serde(skip)]
    pub(crate) part_id: u32,
    #[serde(skip)]
    pub(crate) file_size: u64,
    pub(crate) num_series: u64,
    pub(crate) first: MetricSeriesId,
    pub(crate) last: MetricSeriesId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Descriptor {
    /// Absent in version 1 files.
    pub(crate) time_bounds: Option<TimeBounds>,
    pub(crate) parts: Vec<Part>,
}

#[derive(Debug, Clone)]
pub(crate) struct Catalog {
    pub(crate) generation: FileId,
    pub(crate) tags: Vec<Tag>,
    pub(crate) files: Vec<Part>,
    pub(crate) final_trailer: Trailer,
    /// `None` when the file has no per-series time bounds.
    pub(crate) time_bounds: Option<TimeBounds>,
}

/// Encoding of the per-series time bounds. A stored bound `q` stands for
/// `q * granularity` in `unit`; minimums are rounded down and maximums up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TimeBounds {
    pub(crate) unit: TimeUnit,
    pub(crate) granularity: i64,
}

impl TimeBounds {
    /// Pruning only needs bounds as fine as typical query steps and lookbacks. Coarser
    /// values repeat across series and compress better. The coverage bucket is a multiple of the
    /// same granularity, so both read it from one definition.
    const GRANULARITY_SECONDS: i64 = crate::series_index::coverage::TIME_BOUNDS_SECONDS;

    pub(crate) fn new(unit: TimeUnit) -> Self {
        Self {
            unit,
            granularity: Self::GRANULARITY_SECONDS * (1_000_000_000 / i64::from(unit.factor())),
        }
    }

    pub(crate) fn floor(self, value: i64) -> i64 {
        value.div_euclid(self.granularity)
    }

    pub(crate) fn ceil(self, value: i64) -> i64 {
        // Cannot overflow: the quotient is at most `i64::MAX / granularity`.
        self.floor(value) + i64::from(value.rem_euclid(self.granularity) != 0)
    }

    /// The time a stored bound stands for, in `unit`.
    pub(crate) fn value(self, stored: i64) -> i64 {
        stored.saturating_mul(self.granularity)
    }
}

impl Catalog {
    fn retained_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.files.capacity() * std::mem::size_of::<Part>()
            + self.tags.capacity() * std::mem::size_of::<Tag>()
            + self
                .tags
                .iter()
                .map(|tag| tag.name.len() + 2 * std::mem::size_of::<usize>())
                .sum::<usize>()
    }

    pub(crate) fn schema(&self) -> SchemaRef {
        let mut fields = vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
        ];
        fields.extend(self.tags.iter().map(|tag| {
            crate::sst::with_field_id(
                Field::new(tag.name.as_ref(), DataType::Utf8, true),
                tag.column_id,
            )
        }));
        Arc::new(Schema::new(fields))
    }
}

pub(crate) fn invalid(reason: impl Into<String>) -> crate::error::Error {
    InvalidMetaSnafu {
        reason: reason.into(),
    }
    .build()
}

pub(crate) fn require(valid: bool, reason: &str) -> Result<()> {
    if valid { Ok(()) } else { Err(invalid(reason)) }
}

pub(crate) fn unsupported(reason: impl Into<String>) -> crate::error::Error {
    crate::error::UnsupportedOperationSnafu {
        err_msg: reason.into(),
    }
    .build()
}
