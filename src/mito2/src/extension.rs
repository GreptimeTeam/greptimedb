// Copyright 2023-2026 GrepTime Inc.
//
// This file is part of the GreptimeDB Enterprise Edition and is licensed under
// the GreptimeDB Enterprise License. You may not use this file except in
// compliance with that license. A copy of the license is available at the root
// of this repository in the file LICENSE-ENTERPRISE.
//
// Unless required by applicable law or agreed to in writing, this software is
// distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use common_error::ext::BoxedError;
use common_time::Timestamp;
use common_time::range::TimestampRange;
use datatypes::series::raw::MetricSeriesId;
use snafu::{OptionExt, ensure};
use store_api::region_engine::RegionRole;
use store_api::storage::{ScanRequest, SequenceNumber};

use crate::cache::CacheStrategy;
use crate::error::{InvalidRequestSnafu, Result, StaleLeaderViewSnafu};
use crate::read::BoxedRecordBatchStream;
use crate::read::range::RowGroupIndex;
use crate::read::scan_region::{ScanRegion, StreamContext, file_in_range};
use crate::read::scan_util::PartitionMetrics;
use crate::read::stream::ScanBatchStream;
use crate::region::version::VersionRef;
use crate::region::{MitoRegion, MitoRegionRef};
use crate::sst::FormatType;
use crate::sst::file::{FileMeta, overlaps};
use crate::sst::file_purger::FilePurgerRef;
use crate::sst::parquet::file_range::PreFilterMode;
use crate::sst::version::SstVersion;

pub type InclusiveTimeRange = (Timestamp, Timestamp);

/// Per-range read options passed to [`ExtensionRange::flat_reader`].
#[derive(Debug, Clone, Copy)]
pub struct ExtensionRangeReadOptions {
    /// How aggressively to pre-filter columns before merging with other sources
    /// in the same partition range.
    pub pre_filter_mode: PreFilterMode,
}

/// [`ExtensionRange`] is used to represent a scannable "range" for mito engine, just like the
/// memtable range and sst file range, but resides on the outside.
/// It can be scanned side by side as other ranges to produce the final result, so it's very useful
/// to extend the source of data in GreptimeDB.
pub trait ExtensionRange: Debug + Send + Sync {
    /// The number of rows in this range.
    fn num_rows(&self) -> u64;

    /// The timestamp of the start and end (both inclusive) of the data within this range.
    fn time_range(&self) -> InclusiveTimeRange;

    /// The row groups number in this range.
    fn num_row_groups(&self) -> u64;

    /// Native readers discover keys independently of the selected sample streams.
    fn narthex_reader(&self) -> Option<Arc<dyn NarthexReader>> {
        None
    }

    /// Create the flat reader for reading this range in flat format.
    fn flat_reader(
        &self,
        context: &StreamContext,
        options: ExtensionRangeReadOptions,
    ) -> BoxedExtensionFlatRangeReader;
}

pub type BoxedExtensionRange = Box<dyn ExtensionRange>;

/// The reader to read an extension range in flat format (producing [`RecordBatch`]).
#[async_trait]
pub trait ExtensionFlatRangeReader: Send {
    /// Read the extension range by creating a stream that produces [`RecordBatch`].
    async fn read(
        self: Box<Self>,
        context: Arc<StreamContext>,
        metrics: PartitionMetrics,
        index: RowGroupIndex,
    ) -> Result<BoxedRecordBatchStream, BoxedError>;
}

pub type BoxedExtensionFlatRangeReader = Box<dyn ExtensionFlatRangeReader>;

/// A read against the memtables from one discovery view.
pub enum NarthexRead {
    /// Projects the requested series columns without decoding samples.
    Series(Vec<String>),
    /// Reads samples by series ID, timestamp and descending sequence, retaining deletes.
    Samples(Vec<MetricSeriesId>),
}

/// Reopenable input to a prepared Narthex scan. Each call has independent
/// traversal state and must use the same sequence boundary.
pub trait NarthexReader: Send + Sync {
    /// Opens an independent stream at the sequence captured during discovery.
    fn read(self: Arc<Self>, request: NarthexRead) -> BoxedRecordBatchStream;
}

/// A provider chooses how its sources participate in a scan, once per request.
pub enum ExtensionSources {
    /// Supplements the local view with independently readable ranges.
    Ranges(Vec<BoxedExtensionRange>),
    /// Replaces the entire view. Combining compacted files with stale local
    /// files could read the same rows twice.
    Native(Box<NativeScan>),
}

/// A complete set of sources captured from a single leader version.
pub struct NativeSources {
    /// Schema used to interpret the unflushed batches.
    pub schema_version: u64,
    /// Samples overlapping the requested time range.
    pub files: Vec<FileMeta>,
    /// Series indexes from the same version as the samples.
    pub series_indexes: Vec<FileMeta>,
    /// Flush boundary separating the discovered files from the unflushed tail.
    pub flushed_sequence: SequenceNumber,
    /// Inclusive upper bound shared by series discovery and sample reads.
    pub committed_sequence: SequenceNumber,
    /// Combined range of overlapping memtables, scanned together for series ordering.
    pub tail: Option<(InclusiveTimeRange, u64)>,
}

/// Native sources bound to the receiving region's file reference manager.
pub struct NativeScan {
    sources: NativeSources,
    purger: FilePurgerRef,
    tail: Option<BoxedExtensionRange>,
}

impl NativeScan {
    /// Replaces the SST view only for this scan, leaving the region version intact.
    pub(crate) fn prepare(
        self,
        version: &mut VersionRef,
        request: &ScanRequest,
    ) -> Result<Vec<BoxedExtensionRange>> {
        let region_id = version.metadata.region_id;
        ensure!(
            self.sources.schema_version == version.metadata.schema_version,
            InvalidRequestSnafu {
                region_id,
                reason: "leader and follower schemas differ"
            }
        );
        ensure!(
            !request.snapshot_on_scan
                && request.memtable_min_sequence.is_none()
                && request.memtable_max_sequence.is_none(),
            InvalidRequestSnafu {
                region_id,
                reason: "native follower sources require an unfenced scan"
            }
        );
        let mut ssts = SstVersion::new(version.metadata.clone());
        ssts.add_series_indexes(self.purger.clone(), self.sources.series_indexes.into_iter());
        ssts.add_files(self.purger, self.sources.files.into_iter());
        Arc::make_mut(version).ssts = Arc::new(ssts);
        Ok(self.tail.into_iter().collect())
    }
}

impl MitoRegion {
    /// Binds the leader's files and lazy memtable reader to this scan only.
    pub fn native_scan_sources(
        &self,
        sources: NativeSources,
        make_range: impl FnOnce(InclusiveTimeRange, u64) -> BoxedExtensionRange,
    ) -> ExtensionSources {
        let tail = sources.tail.map(|(time, rows)| make_range(time, rows));
        ExtensionSources::Native(Box::new(NativeScan {
            sources,
            tail,
            purger: self.file_purger.clone(),
        }))
    }

    /// Opens the unflushed tail at the captured sequence. A flush changes the
    /// file inventory, so an empty tail could hide newly flushed rows.
    pub async fn scan_leader_tail(
        &self,
        mut request: ScanRequest,
        flushed_sequence: SequenceNumber,
        schema_version: u64,
        read: NarthexRead,
    ) -> Result<ScanBatchStream> {
        let region_id = self.region_id();
        let upper = request
            .memtable_max_sequence
            .context(StaleLeaderViewSnafu { region_id })?;
        let current = self.version_control.current();
        let version = current.version;
        if self.region_role() != RegionRole::Leader
            || version.flushed_sequence != flushed_sequence
            || version.metadata.schema_version != schema_version
            || version.options.sst_format != Some(FormatType::Narthex)
            || current.committed_sequence < upper
        {
            return StaleLeaderViewSnafu { region_id }.fail();
        }
        version.ensure_no_pending_tails()?;
        request.skip_sst_files = true;
        ScanRegion::new(
            version,
            self.access_layer.clone(),
            request,
            CacheStrategy::Disabled,
        )
        .leader_tail(upper, read)
        .await
    }

    /// Captures both file lists and the unflushed tail from one version.
    pub fn capture_native_sources(&self, time: TimestampRange) -> Result<NativeSources> {
        let current = self.version_control.current();
        let version = current.version;
        version.ensure_no_pending_tails()?;
        ensure!(
            version.options.sst_format == Some(FormatType::Narthex),
            InvalidRequestSnafu {
                region_id: self.region_id(),
                reason: "expected a Narthex region"
            }
        );
        let in_query =
            |(start, end)| TimestampRange::new_inclusive(Some(start), Some(end)).intersects(&time);
        let files = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files())
            .filter(|file| file_in_range(file, &time))
            .map(|file| file.meta_ref().clone())
            .collect::<Vec<_>>();
        // Sample compaction can span a gap between independent series indexes.
        // Keep all indexes that might cover a selected file. Prepared scans
        // check the exact overlaps before opening them.
        let sample_span = files
            .iter()
            .map(|file| file.time_range)
            .reduce(|a, b| (a.0.min(b.0), a.1.max(b.1)));
        let series_indexes = version
            .ssts
            .series_indexes()
            .values()
            .filter(|file| sample_span.is_some_and(|span| overlaps(&span, &file.time_range())))
            .map(|file| file.meta_ref().clone())
            .collect();
        let tail = version
            .memtables
            .list_memtables()
            .into_iter()
            .filter_map(|m| {
                let stats = m.stats();
                Some((
                    stats.time_range().filter(|bounds| in_query(*bounds))?,
                    stats.num_rows() as u64,
                ))
            })
            .reduce(|((a, b), n), ((c, d), m)| ((a.min(c), b.max(d)), n + m));
        Ok(NativeSources {
            schema_version: version.metadata.schema_version,
            files,
            series_indexes,
            tail,
            flushed_sequence: version.flushed_sequence,
            committed_sequence: current.committed_sequence,
        })
    }
}

/// The provider to feed the extension ranges into the mito scanner.
#[async_trait]
pub trait ExtensionRangeProvider: Send + Sync {
    /// Selects the source representation once, before planning ranges.
    async fn find_sources(
        &self,
        _format: FormatType,
        flushed_sequence: SequenceNumber,
        timestamp_range: TimestampRange,
        request: &ScanRequest,
    ) -> Result<ExtensionSources> {
        self.find_extension_ranges(flushed_sequence, timestamp_range, request)
            .await
            .map(ExtensionSources::Ranges)
    }

    /// Range-only providers can continue to implement the original interface.
    async fn find_extension_ranges(
        &self,
        _flushed_sequence: SequenceNumber,
        _timestamp_range: TimestampRange,
        _request: &ScanRequest,
    ) -> Result<Vec<BoxedExtensionRange>> {
        Ok(Vec::new())
    }
}

pub type BoxedExtensionRangeProvider = Box<dyn ExtensionRangeProvider>;

/// The factory to create an [`ExtensionRangeProvider`], injecting some utilities.
pub trait ExtensionRangeProviderFactory: Send + Sync {
    fn create_extension_range_provider(&self, region: MitoRegionRef)
    -> BoxedExtensionRangeProvider;
}

pub type BoxedExtensionRangeProviderFactory = Box<dyn ExtensionRangeProviderFactory>;
