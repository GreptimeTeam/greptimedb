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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use api::v1::SemanticType;
use arrow_schema::extension::ExtensionType;
use common_telemetry::{debug, warn};
use datatypes::arrow::array::{Array, ArrayRef, StructArray};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::extension::json::Json2ExtensionType;
use datatypes::vectors::Helper;
use futures::io::Cursor;
use index::bloom_filter::creator::BloomFilterCreator;
use index::target::IndexTarget;
use mito_codec::index::{IndexValueCodec, IndexValuesCodec};
use mito_codec::row_converter::sparse::SparsePrimaryKeyView;
use mito_codec::row_converter::{SortField, SparseOffsetsCache};
use puffin::puffin_manager::{PuffinWriter, PutOptions};
use smallvec::SmallVec;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{ColumnId, FileId};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

use crate::error::{
    BiErrorsSnafu, BloomFilterFinishSnafu, DecodeSnafu, EncodeSnafu, IndexOptionsSnafu,
    OperateAbortedIndexSnafu, PuffinAddBlobSnafu, PushBloomFilterValueSnafu, Result,
};
use crate::read::Batch;
use crate::sst::index::TYPE_BLOOM_FILTER_INDEX;
use crate::sst::index::bloom_filter::INDEX_BLOB_TYPE;
use crate::sst::index::column::{column_index_rows, extract_json_type_hint_values};
use crate::sst::index::intermediate::{
    IntermediateLocation, IntermediateManager, TempFileProvider,
};
use crate::sst::index::json_path;
use crate::sst::index::primary_key::PrimaryKeyRuns;
use crate::sst::index::puffin_manager::SstPuffinWriter;
use crate::sst::index::statistics::{ByteCount, RowCount, Statistics};

/// The buffer size for the pipe used to send index data to the puffin blob.
const PIPE_BUFFER_SIZE_FOR_SENDING_BLOB: usize = 8192;

/// The indexer for the bloom filter index.
pub struct BloomFilterIndexer {
    /// The bloom filter creators.
    creators: HashMap<IndexTarget, BloomFilterCreator>,

    /// Path-set targets, which write one dedicated JSON path blob each and never a Bloom
    /// blob. A builder that gives up leaves its target without a blob.
    path_builders: HashMap<IndexTarget, json_path::PathIndexBuilder>,

    skipped_targets: Vec<IndexTarget>,

    /// The provider for intermediate files.
    temp_file_provider: Arc<TempFileProvider>,

    /// Codec for decoding primary keys.
    codec: IndexValuesCodec,
    /// Scratch storage for extracting indexed tags from sparse primary keys.
    pk_offsets: SparseOffsetsCache,
    /// Reusable buffer for encoding materialized values and extracting sparse labels.
    value_buf: Vec<u8>,

    /// Whether the indexing process has been aborted.
    aborted: bool,

    /// The statistics of the indexer.
    stats: Statistics,

    /// The global memory usage.
    global_memory_usage: Arc<AtomicUsize>,

    /// Region metadata for column lookups.
    metadata: RegionMetadataRef,
}

impl BloomFilterIndexer {
    /// Creates a new bloom filter indexer.
    #[cfg(any(test, feature = "testing"))]
    pub fn new(
        sst_file_id: FileId,
        metadata: &RegionMetadataRef,
        intermediate_manager: IntermediateManager,
        memory_usage_threshold: Option<usize>,
    ) -> Result<Option<Self>> {
        let mut targets = Vec::new();
        for column in &metadata.column_metadatas {
            targets.extend(Self::targets(column)?);
        }
        Self::new_with_targets(
            sst_file_id,
            metadata,
            intermediate_manager,
            memory_usage_threshold,
            targets,
        )
    }

    /// Creates one file-level creator from already resolved targets.
    pub(crate) fn new_with_targets(
        sst_file_id: FileId,
        metadata: &RegionMetadataRef,
        intermediate_manager: IntermediateManager,
        memory_usage_threshold: Option<usize>,
        targets: Vec<(IndexTarget, datatypes::schema::SkippingIndexOptions)>,
    ) -> Result<Option<Self>> {
        let mut creators = HashMap::new();
        let mut path_builders = HashMap::new();
        let mut skipped_targets = Vec::new();

        let temp_file_provider = Arc::new(TempFileProvider::new(
            IntermediateLocation::new(&metadata.region_id, &sst_file_id),
            intermediate_manager,
        ));
        let global_memory_usage = Arc::new(AtomicUsize::new(0));

        for (target, options) in targets {
            if let IndexTarget::JsonPathSet(column_id) = target {
                let Some(builder) = json_path::PathIndexBuilder::new(
                    column_id,
                    options.granularity,
                    memory_usage_threshold,
                ) else {
                    warn!(
                        "Skip the JSON path index of column {column_id}: it cannot start with its granularity and memory budget"
                    );
                    skipped_targets.push(target);
                    continue;
                };
                path_builders.insert(target, builder);
                continue;
            }
            let creator = BloomFilterCreator::new(
                options.granularity as _,
                options.false_positive_rate(),
                temp_file_provider.clone(),
                global_memory_usage.clone(),
                memory_usage_threshold,
            );
            creators.insert(target, creator);
        }

        if creators.is_empty() && path_builders.is_empty() && skipped_targets.is_empty() {
            return Ok(None);
        }

        let codec = IndexValuesCodec::from_tag_columns(
            metadata.primary_key_encoding,
            metadata.primary_key_columns(),
        );
        let indexer = Self {
            creators,
            path_builders,
            skipped_targets,
            temp_file_provider,
            codec,
            pk_offsets: SparseOffsetsCache::new(),
            value_buf: Vec::new(),
            aborted: false,
            stats: Statistics::new(TYPE_BLOOM_FILTER_INDEX),
            global_memory_usage,
            metadata: metadata.clone(),
        };
        Ok(Some(indexer))
    }

    pub(crate) async fn reuse_path_prefix(
        &mut self,
        context: &crate::sst::index::handler::BuildContext<'_>,
        targets: &[(IndexTarget, datatypes::schema::SkippingIndexOptions)],
        budget: Option<usize>,
    ) {
        if context.ordered_path_inputs.is_empty() {
            return;
        }
        for (target, options) in targets {
            let IndexTarget::JsonPathSet(column_id) = target else {
                continue;
            };
            let Some(builder) = self.path_builders.get_mut(target) else {
                continue;
            };
            if builder
                .import_prefix(
                    *column_id,
                    options.granularity,
                    context.ordered_path_inputs,
                    context.input_puffin_manager,
                )
                .await
                .is_none()
            {
                // No rows have been consumed yet, so even a partially imported
                // directory can be discarded without losing coverage.
                *builder =
                    json_path::PathIndexBuilder::new(*column_id, options.granularity, budget)
                        .expect("the same configuration already created this builder");
            }
        }
    }

    /// Resolves all targets of one column without creating index state.
    pub(crate) fn targets(
        column: &store_api::metadata::ColumnMetadata,
    ) -> Result<Vec<(IndexTarget, datatypes::schema::SkippingIndexOptions)>> {
        let options = column
            .column_schema
            .skipping_index_options()
            .context(IndexOptionsSnafu {
                column_name: &column.column_schema.name,
            })?;

        let mut targets = Vec::new();
        if let Some(options) = options {
            targets.push((IndexTarget::ColumnId(column.column_id), options));
        }
        if column.semantic_type == SemanticType::Field && column.column_schema.data_type.is_json2()
        {
            let options = column
                .column_schema
                .path_index_options()
                .context(IndexOptionsSnafu {
                    column_name: &column.column_schema.name,
                })?;
            if let Some(options) = options {
                targets.push((IndexTarget::JsonPathSet(column.column_id), options));
            }
        }
        if column.column_schema.data_type.is_json2()
            && let Ok(Some(extension)) = column.column_schema.extension_type::<Json2ExtensionType>()
        {
            for hint in extension.metadata().json_settings().type_hints() {
                let Some(options) = &hint.skipping_index else {
                    continue;
                };
                if let Ok(target) = IndexTarget::new_json_path(column.column_id, hint.path.clone())
                {
                    targets.push((target, options.clone()));
                }
            }
        }
        Ok(targets)
    }

    /// Updates index with a batch of rows.
    /// Garbage will be cleaned up if failed to update.
    ///
    /// TODO(zhongzc): duplicate with `mito2::sst::index::inverted_index::creator::InvertedIndexCreator`
    pub async fn update(&mut self, batch: &mut Batch) -> Result<()> {
        ensure!(!self.aborted, OperateAbortedIndexSnafu);

        if self.creators.is_empty() && self.path_builders.is_empty() {
            return Ok(());
        }

        if let Err(update_err) = self.do_update(batch).await {
            // clean up garbage if failed to update
            if let Err(err) = self.do_cleanup().await {
                if cfg!(any(test, feature = "test")) {
                    panic!("Failed to clean up index creator, err: {err:?}",);
                } else {
                    warn!(err; "Failed to clean up index creator");
                }
            }
            return Err(update_err);
        }

        Ok(())
    }

    /// Updates the bloom filter index with the given flat format RecordBatch.
    pub async fn update_flat(&mut self, batch: &RecordBatch) -> Result<()> {
        ensure!(!self.aborted, OperateAbortedIndexSnafu);

        if (self.creators.is_empty() && self.path_builders.is_empty()) || batch.num_rows() == 0 {
            return Ok(());
        }

        if let Err(update_err) = self.do_update_flat(batch).await {
            // clean up garbage if failed to update
            if let Err(err) = self.do_cleanup().await {
                if cfg!(any(test, feature = "test")) {
                    panic!("Failed to clean up index creator, err: {err:?}",);
                } else {
                    warn!(err; "Failed to clean up index creator");
                }
            }
            return Err(update_err);
        }

        Ok(())
    }

    /// Finishes index creation and cleans up garbage.
    /// Returns the number of rows and bytes written.
    ///
    /// TODO(zhongzc): duplicate with `mito2::sst::index::inverted_index::creator::InvertedIndexCreator`
    pub(crate) async fn finish(
        &mut self,
        puffin_writer: &mut SstPuffinWriter,
    ) -> Result<(RowCount, ByteCount)> {
        ensure!(!self.aborted, OperateAbortedIndexSnafu);

        if self.stats.row_count() == 0 {
            // no IO is performed, no garbage to clean up, just return
            return Ok((0, 0));
        }

        let finish_res = self.do_finish(puffin_writer).await;
        // clean up garbage no matter finish successfully or not
        if let Err(err) = self.do_cleanup().await {
            if cfg!(any(test, feature = "test")) {
                panic!("Failed to clean up index creator, err: {err:?}",);
            } else {
                warn!(err; "Failed to clean up index creator");
            }
        }

        finish_res.map(|_| (self.stats.row_count(), self.stats.byte_count()))
    }

    /// Aborts index creation and clean up garbage.
    ///
    /// TODO(zhongzc): duplicate with `mito2::sst::index::inverted_index::creator::InvertedIndexCreator`
    pub async fn abort(&mut self) -> Result<()> {
        if self.aborted {
            return Ok(());
        }
        self.aborted = true;

        self.do_cleanup().await
    }

    async fn do_update(&mut self, batch: &mut Batch) -> Result<()> {
        let mut guard = self.stats.record_update();

        let n = batch.num_rows();
        guard.inc_row_count(n);
        let mut skipped = Vec::new();

        for (target, builder) in &mut self.path_builders {
            let IndexTarget::JsonPathSet(column_id) = target else {
                continue;
            };
            let root = batch
                .field_col_value(*column_id)
                .map(|values| values.data.to_arrow_array());
            // A batch without rows registers no path and is no unknown one either.
            if n > 0 && !Self::push_path_rows(builder, root.as_ref(), n) {
                skipped.push(target.clone());
            }
        }

        for (target, creator) in &mut self.creators {
            let (vector, field) = match target {
                // Path-set targets write their own blob and never own a Bloom creator.
                IndexTarget::JsonPathSet(_) => continue,
                IndexTarget::ColumnId(col_id) => {
                    if let Some(col_info) = self.codec.pk_col_info(*col_id) {
                        let pk_idx = col_info.idx;
                        let field = &col_info.field;
                        let elems = batch
                            .pk_col_value(self.codec.decoder(), pk_idx, *col_id)?
                            .filter(|v| !v.is_null())
                            .map(|v| {
                                let mut buf = vec![];
                                IndexValueCodec::encode_nonnull_value(
                                    v.as_value_ref(),
                                    field,
                                    &mut buf,
                                )
                                .context(EncodeSnafu)?;
                                Ok(buf)
                            })
                            .transpose()?;
                        creator
                            .push_n_row_elems(n, elems)
                            .await
                            .context(PushBloomFilterValueSnafu)?;
                        continue;
                    }

                    let Some(values) = batch.field_col_value(*col_id) else {
                        debug!(
                            "Column {} not found in the batch during building bloom filter index",
                            col_id
                        );
                        continue;
                    };
                    let field = SortField::new(values.data.data_type());
                    (values.data.clone(), field)
                }
                IndexTarget::JsonPath(path) => {
                    let root = batch
                        .field_col_value(path.column_id())
                        .with_context(|| crate::error::InvalidRecordBatchSnafu {
                            reason: format!(
                                "Missing JSON index column {} in batch",
                                path.column_id()
                            ),
                        })?
                        .data
                        .to_arrow_array();
                    let vector = extract_json_type_hint_values(&root, path.path())?;
                    let field = SortField::new(vector.data_type());
                    (vector, field)
                }
            };
            for row in 0..n {
                let value =
                    IndexValueCodec::encode_value(vector.get_ref(row), &field, &mut self.value_buf)
                        .context(EncodeSnafu)?;
                creator
                    .push_n_row_elem(1, value)
                    .await
                    .context(PushBloomFilterValueSnafu)?;
            }
        }

        // The timer borrows the statistics, and giving up a column borrows the whole indexer.
        drop(guard);
        for target in skipped {
            self.abandon_path_target(&target);
        }
        Ok(())
    }

    async fn do_update_flat(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut guard = self.stats.record_update();

        let n = batch.num_rows();
        guard.inc_row_count(n);

        let is_sparse = self.metadata.primary_key_encoding == PrimaryKeyEncoding::Sparse;
        let mut sparse_columns: SmallVec<[(ColumnId, &mut BloomFilterCreator); 8]> =
            SmallVec::new();
        let mut skipped = Vec::new();

        for (target, builder) in &mut self.path_builders {
            let IndexTarget::JsonPathSet(column_id) = target else {
                continue;
            };
            let root = self
                .metadata
                .column_by_id(*column_id)
                .and_then(|column| batch.column_by_name(&column.column_schema.name));
            if !Self::push_path_rows(builder, root, n) {
                skipped.push(target.clone());
            }
        }

        for (target, creator) in &mut self.creators {
            // Path-set targets write their own blob and never own a Bloom creator.
            if matches!(target, IndexTarget::JsonPathSet(_)) {
                continue;
            }
            let col_id = match target {
                IndexTarget::ColumnId(id) | IndexTarget::JsonPathSet(id) => *id,
                IndexTarget::JsonPath(path) => path.column_id(),
            };
            // Safety: `creators` are created from the metadata so it won't be None.
            let column_meta = self.metadata.column_by_id(col_id).unwrap();
            let column_name = &column_meta.column_schema.name;
            if let Some(column_array) = batch.column_by_name(column_name) {
                // Convert Arrow array to VectorRef
                let vector = match target {
                    IndexTarget::ColumnId(_) => Helper::try_into_vector(column_array.clone())
                        .context(crate::error::ConvertVectorSnafu)?,
                    IndexTarget::JsonPath(path) => {
                        extract_json_type_hint_values(column_array, path.path())?
                    }
                    IndexTarget::JsonPathSet(_) => unreachable!(),
                };
                let sort_field = SortField::new(vector.data_type());

                for (row, count) in column_index_rows(batch, column_meta.semantic_type) {
                    let elem = IndexValueCodec::encode_value(
                        vector.get_ref(row),
                        &sort_field,
                        &mut self.value_buf,
                    )
                    .context(EncodeSnafu)?;

                    creator
                        .push_n_row_elem(count, elem)
                        .await
                        .context(PushBloomFilterValueSnafu)?;
                }
            } else if matches!(target, IndexTarget::JsonPath(_)) {
                return crate::error::InvalidRecordBatchSnafu {
                    reason: format!("Missing JSON index column {column_name} in batch"),
                }
                .fail();
            } else if is_sparse && column_meta.semantic_type == SemanticType::Tag {
                if self.codec.pk_col_info(col_id).is_some() {
                    sparse_columns.push((col_id, creator));
                }
            } else {
                debug!(
                    "Column {} not found in the batch during building bloom filter index",
                    column_name
                );
            }
        }

        if !sparse_columns.is_empty() {
            for (pk, count) in PrimaryKeyRuns::try_new(batch)? {
                let mut view =
                    SparsePrimaryKeyView::new(pk, &mut self.pk_offsets).context(DecodeSnafu)?;
                for (col_id, creator) in &mut sparse_columns {
                    let value = IndexValueCodec::encode_sparse_value(
                        &mut view,
                        *col_id,
                        &mut self.value_buf,
                    )
                    .context(DecodeSnafu)?;
                    creator
                        .push_n_row_elem(count, value)
                        .await
                        .context(PushBloomFilterValueSnafu)?;
                }
            }
        }
        drop(sparse_columns);

        // The timer borrows the statistics, and giving up a column borrows the whole indexer.
        drop(guard);
        for target in skipped {
            self.abandon_path_target(&target);
        }
        Ok(())
    }

    /// Registers every row of `root` in `builder`.
    ///
    /// `false` means the column must be given up: the root is missing or of another shape,
    /// a row is unknown, or the memory budget is spent.
    fn push_path_rows(
        builder: &mut json_path::PathIndexBuilder,
        root: Option<&ArrayRef>,
        row_count: usize,
    ) -> bool {
        let Some(root) = root.and_then(|array| array.as_any().downcast_ref::<StructArray>()) else {
            return false;
        };
        if root.len() != row_count {
            return false;
        }
        let start = builder.consume_prefix(row_count);
        start == row_count || builder.push_rows(root, start..row_count).is_some()
    }

    /// Gives up one path-set column: dropping the builder leaves no blob to publish for it.
    fn abandon_path_target(&mut self, target: &IndexTarget) {
        match self
            .path_builders
            .remove(target)
            .and_then(|builder| builder.abandoned())
        {
            Some(reason) => warn!("Skip the JSON path index of {}: {reason}", target.encode()),
            None => warn!(
                "Skip the JSON path index of {}: a remainder row is unknown",
                target.encode()
            ),
        }
        self.skipped_targets.push(target.clone());
    }

    /// TODO(zhongzc): duplicate with `mito2::sst::index::inverted_index::creator::InvertedIndexCreator`
    async fn do_finish(&mut self, puffin_writer: &mut SstPuffinWriter) -> Result<()> {
        let mut guard = self.stats.record_finish();

        for (id, creator) in &mut self.creators {
            let written_bytes = Self::do_finish_single_creator(id, creator, puffin_writer).await?;
            guard.inc_byte_count(written_bytes);
        }

        for (target, builder) in std::mem::take(&mut self.path_builders) {
            let IndexTarget::JsonPathSet(column_id) = &target else {
                continue;
            };
            let blob_key = json_path::blob_key(*column_id);
            let Some(blob) = builder.finish() else {
                // Serialization needs room on top of a build that fit the budget: the column
                // ships no blob while every other blob of the file still does.
                warn!(
                    "Skip the JSON path index of {}: it cannot be serialized",
                    target.encode()
                );
                self.skipped_targets.push(target);
                continue;
            };
            let written_bytes = puffin_writer
                .put_blob(
                    &blob_key,
                    Cursor::new(blob),
                    PutOptions::default(),
                    Default::default(),
                )
                .await
                .context(PuffinAddBlobSnafu)?;
            guard.inc_byte_count(written_bytes);
        }

        Ok(())
    }

    async fn do_cleanup(&mut self) -> Result<()> {
        let mut _guard = self.stats.record_cleanup();

        self.creators.clear();
        self.path_builders.clear();
        self.temp_file_provider.cleanup().await
    }

    /// Data flow of finishing index:
    ///
    /// ```text
    ///                               (In Memory Buffer)
    ///                                    ┌──────┐
    ///  ┌─────────────┐                   │ PIPE │
    ///  │             │ write index data  │      │
    ///  │ IndexWriter ├──────────────────►│ tx   │
    ///  │             │                   │      │
    ///  └─────────────┘                   │      │
    ///                  ┌─────────────────┤ rx   │
    ///  ┌─────────────┐ │ read as blob    └──────┘
    ///  │             │ │
    ///  │ PuffinWriter├─┤
    ///  │             │ │ copy to file    ┌──────┐
    ///  └─────────────┘ └────────────────►│ File │
    ///                                    └──────┘
    /// ```
    ///
    /// TODO(zhongzc): duplicate with `mito2::sst::index::inverted_index::creator::InvertedIndexCreator`
    async fn do_finish_single_creator(
        target: &IndexTarget,
        creator: &mut BloomFilterCreator,
        puffin_writer: &mut SstPuffinWriter,
    ) -> Result<ByteCount> {
        let (tx, rx) = tokio::io::duplex(PIPE_BUFFER_SIZE_FOR_SENDING_BLOB);

        let target_key = target.encode();
        let blob_name = format!("{INDEX_BLOB_TYPE}-{target_key}");
        let (index_finish, puffin_add_blob) = futures::join!(
            creator.finish(tx.compat_write()),
            puffin_writer.put_blob(
                &blob_name,
                rx.compat(),
                PutOptions::default(),
                Default::default(),
            )
        );

        match (
            puffin_add_blob.context(PuffinAddBlobSnafu),
            index_finish.context(BloomFilterFinishSnafu),
        ) {
            (Err(e1), Err(e2)) => BiErrorsSnafu {
                first: Box::new(e1),
                second: Box::new(e2),
            }
            .fail()?,

            (Ok(_), e @ Err(_)) => e?,
            (e @ Err(_), Ok(_)) => e.map(|_| ())?,
            (Ok(written_bytes), Ok(_)) => {
                return Ok(written_bytes);
            }
        }

        Ok(0)
    }

    /// Returns the memory usage of the indexer.
    pub fn memory_usage(&self) -> usize {
        self.global_memory_usage
            .load(std::sync::atomic::Ordering::Relaxed)
            + self
                .path_builders
                .values()
                .map(json_path::PathIndexBuilder::memory_usage)
                .sum::<usize>()
    }

    /// Returns the targets indexed by this creator.
    pub fn indexed_targets(&self) -> impl Iterator<Item = &IndexTarget> {
        self.creators.keys().chain(self.path_builders.keys())
    }

    pub(crate) fn skipped_targets(&self) -> impl Iterator<Item = &IndexTarget> {
        self.skipped_targets.iter()
    }
}

#[cfg(test)]
pub(crate) mod tests {

    use api::v1::SemanticType;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, SkippingIndexOptions, SkippingIndexType};
    use datatypes::value::ValueRef;
    use datatypes::vectors::{UInt8Vector, UInt64Vector};
    use index::bloom_filter::reader::{BloomFilterReader, BloomFilterReaderImpl};
    use mito_codec::row_converter::{DensePrimaryKeyCodec, PrimaryKeyCodecExt};
    use object_store::ObjectStore;
    use object_store::services::Memory;
    use puffin::puffin_manager::{PuffinManager, PuffinReader};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;

    use super::*;
    use crate::access_layer::FilePathProvider;
    use crate::read::BatchColumn;
    use crate::sst::file::{RegionFileId, RegionIndexId};
    use crate::sst::index::puffin_manager::PuffinManagerFactory;

    pub fn mock_object_store() -> ObjectStore {
        ObjectStore::new(Memory::default()).unwrap()
    }

    pub async fn new_intm_mgr(path: impl AsRef<str>) -> IntermediateManager {
        IntermediateManager::init_fs(path).await.unwrap()
    }

    pub struct TestPathProvider;

    impl FilePathProvider for TestPathProvider {
        fn build_index_file_path(&self, file_id: RegionFileId) -> String {
            file_id.file_id().to_string()
        }

        fn build_index_file_path_with_version(&self, index_id: RegionIndexId) -> String {
            index_id.file_id.file_id().to_string()
        }

        fn build_sst_file_path(&self, file_id: RegionFileId) -> String {
            file_id.file_id().to_string()
        }
    }

    /// tag_str:
    ///   - type: string
    ///   - index: bloom filter
    ///   - granularity: 2
    ///   - column_id: 1
    ///
    /// ts:
    ///   - type: timestamp
    ///   - index: time index
    ///   - column_id: 2
    ///
    /// field_u64:
    ///   - type: uint64
    ///   - index: bloom filter
    ///   - granularity: 4
    ///   - column_id: 3
    pub fn mock_region_metadata() -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 2));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "tag_str",
                    ConcreteDataType::string_datatype(),
                    false,
                )
                .with_skipping_options(SkippingIndexOptions::new_unchecked(
                    2,
                    0.01,
                    SkippingIndexType::BloomFilter,
                ))
                .unwrap(),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "field_u64",
                    ConcreteDataType::uint64_datatype(),
                    false,
                )
                .with_skipping_options(SkippingIndexOptions::new_unchecked(
                    4,
                    0.01,
                    SkippingIndexType::BloomFilter,
                ))
                .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .primary_key(vec![1]);

        Arc::new(builder.build().unwrap())
    }

    pub fn new_batch(str_tag: impl AsRef<str>, u64_field: impl IntoIterator<Item = u64>) -> Batch {
        let fields = vec![(0, SortField::new(ConcreteDataType::string_datatype()))];
        let codec = DensePrimaryKeyCodec::with_fields(fields);
        let row: [ValueRef; 1] = [str_tag.as_ref().into()];
        let primary_key = codec.encode(row.into_iter()).unwrap();

        let u64_field = BatchColumn {
            column_id: 3,
            data: Arc::new(UInt64Vector::from_iter_values(u64_field)),
        };
        let num_rows = u64_field.data.len();

        Batch::new(
            primary_key,
            Arc::new(UInt64Vector::from_iter_values(std::iter::repeat_n(
                0, num_rows,
            ))),
            Arc::new(UInt64Vector::from_iter_values(std::iter::repeat_n(
                0, num_rows,
            ))),
            Arc::new(UInt8Vector::from_iter_values(std::iter::repeat_n(
                1, num_rows,
            ))),
            vec![u64_field],
        )
        .unwrap()
    }

    fn json_path_test_metadata() -> RegionMetadataRef {
        use datatypes::types::json_type::{JsonNativeType, JsonObjectType};

        let mut metadata = (*mock_region_metadata()).clone();
        let column = &mut metadata.column_metadatas[2].column_schema;
        column.data_type = ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new()));
        column.unset_skipping_options().unwrap();
        Arc::new(metadata)
    }

    fn json_path_test_root(values: Vec<Option<&str>>, mixed: bool) -> ArrayRef {
        use datatypes::arrow::array::{Array, Int64Array, StringArray};
        use datatypes::arrow::datatypes::Field;
        use datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME;
        use parquet::variant::json_to_variant;

        let values: ArrayRef = Arc::new(StringArray::from(values));
        let variant = json_to_variant(&values).unwrap();
        let field = Arc::new(variant.field(JSON2_REMAINDER_FIELD_NAME));
        let mut fields = vec![field];
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(variant.into_inner())];
        if mixed {
            fields.push(Arc::new(Field::new(
                "materialized",
                arrow_schema::DataType::Int64,
                true,
            )));
            arrays.push(Arc::new(Int64Array::from(vec![Some(42); values.len()])));
        }
        let root = StructArray::new(fields.into(), arrays, None);
        assert_eq!(root.len(), values.len());
        Arc::new(root)
    }

    fn json_path_flat_batch(root: Option<ArrayRef>, rows: usize) -> RecordBatch {
        use datatypes::arrow::array::StringArray;
        use datatypes::arrow::datatypes::{Field, Schema};

        let tag: ArrayRef = Arc::new(StringArray::from(vec!["tag1"; rows]));
        let mut fields = vec![Field::new("tag_str", tag.data_type().clone(), false)];
        let mut arrays = vec![tag];
        if let Some(root) = root {
            fields.push(Field::new("field_u64", root.data_type().clone(), true));
            arrays.push(root);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    fn json_path_batch(root: Option<ArrayRef>, rows: usize) -> Batch {
        let batch = new_batch("tag1", 0..rows as u64);
        let fields = root
            .into_iter()
            .map(|array| BatchColumn {
                column_id: 3,
                data: Helper::try_into_vector(array).unwrap(),
            })
            .collect();
        batch.with_fields(fields).unwrap()
    }

    async fn update_json_path_batch(
        indexer: &mut BloomFilterIndexer,
        root: Option<ArrayRef>,
        rows: usize,
        flat: bool,
    ) {
        if flat {
            indexer
                .update_flat(&json_path_flat_batch(root, rows))
                .await
                .unwrap();
        } else {
            indexer
                .update(&mut json_path_batch(root, rows))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn test_json_path_set_row_alignment_and_blob_readback() {
        use std::ops::Range;

        use common_base::range_read::RangeReader;
        use index::json_path::{Directory, Edge};

        use crate::sst::index::handler::IndexCreator;

        for flat in [false, true] {
            for mixed in [false, true] {
                let (dir, factory) =
                    PuffinManagerFactory::new_for_test_async("bloom_json_path_rows_").await;
                let metadata = json_path_test_metadata();
                let file_id = FileId::random();
                let target = IndexTarget::JsonPathSet(3);
                let mut indexer = BloomFilterIndexer::new_with_targets(
                    file_id,
                    &metadata,
                    new_intm_mgr(dir.path().to_string_lossy()).await,
                    None,
                    vec![
                        (
                            target.clone(),
                            SkippingIndexOptions::new(2, 0.01, Default::default()).unwrap(),
                        ),
                        (
                            IndexTarget::ColumnId(1),
                            SkippingIndexOptions::new(2, 0.01, Default::default()).unwrap(),
                        ),
                    ],
                )
                .unwrap()
                .unwrap();
                let root = json_path_test_root(
                    vec![
                        Some("{}"),
                        None,
                        Some(r#"{"a":1,"b":2,"items":[{"x":1},{"x":2}]}"#),
                        Some(r#"{"d":{"e":3}}"#),
                        Some("{}"),
                        None,
                        Some(r#"{"last":true}"#),
                    ],
                    mixed,
                );
                for (start, len) in [(0, 1), (1, 3), (4, 3)] {
                    update_json_path_batch(&mut indexer, Some(root.slice(start, len)), len, flat)
                        .await;
                }
                assert!(indexer.indexed_targets().any(|item| item == &target));
                assert!(
                    indexer
                        .indexed_targets()
                        .any(|item| item == &IndexTarget::ColumnId(1))
                );
                assert!(indexer.skipped_targets().next().is_none());

                let manager = factory.build(mock_object_store(), TestPathProvider);
                let index_id =
                    RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
                let mut writer = manager.writer(&index_id).await.unwrap();
                let completed = IndexCreator::finish(&mut indexer, &mut writer)
                    .await
                    .unwrap();
                assert_eq!(completed.len(), 2);
                assert!(completed.iter().any(|entry| entry.target == target));
                assert!(
                    completed
                        .iter()
                        .any(|entry| entry.target == IndexTarget::ColumnId(1))
                );
                let index_file_size = writer.finish().await.unwrap();
                let puffin = manager.reader(&index_id).await.unwrap();
                // The ordinary Bloom blob of the tag survives; the path-set target has no
                // Bloom blob beside its own, so no term is ever written twice.
                assert!(puffin.blob("greptime-bloom-filter-v1-1").await.is_ok());
                assert!(puffin.blob("greptime-bloom-filter-v1-3").await.is_err());
                assert!(
                    puffin
                        .blob("greptime-bloom-filter-v1-json-path-set-v1-3")
                        .await
                        .is_err()
                );
                assert!(puffin.blob(&json_path::blob_key(1)).await.is_err());

                let blob = puffin.blob(&json_path::blob_key(3)).await.unwrap();
                let length = blob.metadata().length as u64;
                let bytes = blob.reader().await.unwrap().read(0..length).await.unwrap();
                let directory = Directory::parse(&bytes, 3, 7).expect("read back the blob");
                let hits = |path: &[Edge<'_>]| {
                    let ranges = directory.lookup(path).expect("the blob answers");
                    assert!(ranges.iter().all(|range: &Range<u64>| range.end <= 7));
                    ranges
                };
                let covered = |path: &[Edge<'_>], row: u64| {
                    hits(path).iter().any(|range| range.contains(&row))
                };

                let items = [Edge::Field("items"), Edge::ArrayElement, Edge::Field("x")];
                assert!(covered(&items, 2));
                assert!(!covered(&items, 0));
                assert!(!covered(&items, 4));
                assert!(!covered(&items, 6));
                assert!(!covered(&[Edge::Field("items"), Edge::ArrayElement], 0));
                assert!(covered(&[Edge::Field("items")], 2));

                let deep = [Edge::Field("d"), Edge::Field("e")];
                assert!(covered(&deep, 3));
                assert!(!covered(&deep, 6));
                assert!(!covered(&[Edge::Field("d")], 0));

                assert!(covered(&[Edge::Field("last")], 6));
                assert!(!covered(&[Edge::Field("last")], 2));

                // Rows 0, 1, 4 and 5 hold nothing, so no path of the file is theirs.
                let absent = [Edge::Field("absent")];
                assert!(hits(&absent).is_empty());
                assert!(!covered(&[Edge::Field("a")], 4));

                // Reuse the persisted Puffin, not the in-memory source builder.
                let input = crate::sst::file::FileHandle::new(
                    crate::sst::file::FileMeta {
                        region_id: metadata.region_id,
                        file_id,
                        index_file_size,
                        json_path_set_bloom_columns: vec![3],
                        num_rows: 7,
                        ..Default::default()
                    },
                    Arc::new(crate::sst::file_purger::NoopFilePurger),
                );
                let mut reused = json_path::PathIndexBuilder::new(3, 2, None).unwrap();
                reused
                    .import_prefix(3, 2, &[input], &manager)
                    .await
                    .unwrap();
                assert_eq!(reused.consume_prefix(7), 7);
                assert_eq!(reused.finish().unwrap().as_slice(), bytes.as_ref());

                // Another column or another row count is not this index.
                assert!(Directory::parse(&bytes, 4, 7).is_none());
                assert!(Directory::parse(&bytes, 3, 6).is_none());
            }
        }
    }

    #[tokio::test]
    async fn test_json_path_set_abandoned_without_losing_other_targets() {
        use crate::sst::index::handler::IndexCreator;
        use datatypes::arrow::array::Int64Array;

        for flat in [false, true] {
            for bad in ["missing", "wrong_type", "bad_row"] {
                let (dir, factory) =
                    PuffinManagerFactory::new_for_test_async("bloom_json_path_abandon_").await;
                let metadata = json_path_test_metadata();
                let file_id = FileId::random();
                let target = IndexTarget::JsonPathSet(3);
                let tag = IndexTarget::ColumnId(1);
                let options = SkippingIndexOptions::new(2, 0.01, Default::default()).unwrap();
                let mut indexer = BloomFilterIndexer::new_with_targets(
                    file_id,
                    &metadata,
                    new_intm_mgr(dir.path().to_string_lossy()).await,
                    None,
                    vec![(target.clone(), options.clone()), (tag.clone(), options)],
                )
                .unwrap()
                .unwrap();
                update_json_path_batch(
                    &mut indexer,
                    Some(json_path_test_root(
                        vec![Some(r#"{"a":1,"b":2}"#), Some("{}")],
                        false,
                    )),
                    2,
                    flat,
                )
                .await;
                let root = match bad {
                    "missing" => None,
                    "wrong_type" => Some(Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
                    "bad_row" => Some(json_path_test_root(
                        vec![Some(r#"{"a":1}"#), Some("1")],
                        false,
                    )),
                    _ => unreachable!(),
                };
                update_json_path_batch(&mut indexer, root, 2, flat).await;
                assert!(!indexer.indexed_targets().any(|item| item == &target));
                assert!(indexer.indexed_targets().any(|item| item == &tag));
                assert_eq!(
                    IndexCreator::skipped_targets(&indexer),
                    vec![target.clone()]
                );
                assert_eq!(
                    indexer.memory_usage(),
                    indexer
                        .creators
                        .values()
                        .map(BloomFilterCreator::memory_usage)
                        .sum::<usize>(),
                );
                update_json_path_batch(
                    &mut indexer,
                    Some(json_path_test_root(vec![Some(r#"{"a":1}"#)], false)),
                    1,
                    flat,
                )
                .await;
                assert_eq!(
                    IndexCreator::skipped_targets(&indexer),
                    vec![target.clone()]
                );
                assert!(!indexer.indexed_targets().any(|item| item == &target));

                let manager = factory.build(mock_object_store(), TestPathProvider);
                let index_id =
                    RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
                let mut writer = manager.writer(&index_id).await.unwrap();
                let completed = IndexCreator::finish(&mut indexer, &mut writer)
                    .await
                    .unwrap();
                assert_eq!(completed.len(), 1);
                assert_eq!(completed[0].target, tag);
                assert_eq!(IndexCreator::skipped_targets(&indexer), vec![target]);
                writer.finish().await.unwrap();
                let puffin = manager.reader(&index_id).await.unwrap();
                // A given-up column leaves neither a Bloom nor a JSON path blob, so the
                // reader keeps scanning its rows.
                assert!(
                    puffin
                        .blob("greptime-bloom-filter-v1-json-path-set-v1-3")
                        .await
                        .is_err()
                );
                assert!(puffin.blob(&json_path::blob_key(3)).await.is_err());
                let blob = puffin.blob("greptime-bloom-filter-v1-1").await.unwrap();
                let reader = BloomFilterReaderImpl::new(blob.reader().await.unwrap());
                let meta = reader.metadata(None).await.unwrap();
                assert_eq!(meta.row_count, 5);
                for index in 0..meta.segment_count as usize {
                    let loc = &meta.bloom_filter_locs[meta.segment_loc_indices[index] as usize];
                    assert!(
                        reader
                            .bloom_filter(loc, None)
                            .await
                            .unwrap()
                            .contains(b"tag1")
                    );
                }
            }
        }
    }

    /// A path index whose budget only covers its build state, so that it can only give up
    /// while serializing.
    fn unaffordable_path_index(column_id: u32) -> json_path::PathIndexBuilder {
        use index::json_path::{Builder, Edge};

        let build = |budget| {
            let mut builder = Builder::new(column_id, 2, budget).unwrap();
            for _ in 0..2 {
                assert!(builder.child(0, Edge::Field("a")).is_some());
                assert!(builder.finish_row());
            }
            builder
        };
        let used = build(usize::MAX).memory_usage();
        json_path::PathIndexBuilder::from_builder(build(used))
    }

    #[tokio::test]
    async fn test_json_path_set_gives_up_at_finish_without_hiding_other_blobs() {
        use crate::sst::index::handler::IndexCreator;

        let (dir, factory) =
            PuffinManagerFactory::new_for_test_async("bloom_json_path_finish_").await;
        let metadata = json_path_test_metadata();
        let file_id = FileId::random();
        let target = IndexTarget::JsonPathSet(3);
        let tag = IndexTarget::ColumnId(1);
        let options = SkippingIndexOptions::new(2, 0.01, Default::default()).unwrap();
        let mut indexer = BloomFilterIndexer::new_with_targets(
            file_id,
            &metadata,
            new_intm_mgr(dir.path().to_string_lossy()).await,
            None,
            vec![(target.clone(), options.clone()), (tag.clone(), options)],
        )
        .unwrap()
        .unwrap();
        update_json_path_batch(
            &mut indexer,
            Some(json_path_test_root(
                vec![Some(r#"{"a":1,"b":2}"#), Some("{}")],
                false,
            )),
            2,
            true,
        )
        .await;
        indexer
            .path_builders
            .insert(target.clone(), unaffordable_path_index(3));
        assert!(indexer.indexed_targets().any(|item| item == &target));

        let manager = factory.build(mock_object_store(), TestPathProvider);
        let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
        let mut writer = manager.writer(&index_id).await.unwrap();
        let completed = IndexCreator::finish(&mut indexer, &mut writer)
            .await
            .unwrap();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].target, tag);
        assert_eq!(
            IndexCreator::skipped_targets(&indexer),
            vec![target.clone()]
        );
        writer.finish().await.unwrap();
        let puffin = manager.reader(&index_id).await.unwrap();
        assert!(puffin.blob("greptime-bloom-filter-v1-1").await.is_ok());
        assert!(puffin.blob(&json_path::blob_key(3)).await.is_err());
    }

    #[tokio::test]
    async fn test_json_path_set_puffin_failure_still_fails_the_finish() {
        use crate::sst::index::handler::IndexCreator;

        let (dir, factory) = PuffinManagerFactory::new_for_test_async("bloom_json_path_io_").await;
        let metadata = json_path_test_metadata();
        let file_id = FileId::random();
        let mut indexer = BloomFilterIndexer::new_with_targets(
            file_id,
            &metadata,
            new_intm_mgr(dir.path().to_string_lossy()).await,
            None,
            vec![(
                IndexTarget::JsonPathSet(3),
                SkippingIndexOptions::new(2, 0.01, Default::default()).unwrap(),
            )],
        )
        .unwrap()
        .unwrap();
        update_json_path_batch(
            &mut indexer,
            Some(json_path_test_root(vec![Some(r#"{"a":1}"#)], false)),
            1,
            true,
        )
        .await;

        let manager = factory.build(mock_object_store(), TestPathProvider);
        let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
        let mut writer = manager.writer(&index_id).await.unwrap();
        // The writer already holds this key, so the blob write fails.
        writer
            .put_blob(
                &json_path::blob_key(3),
                Cursor::new(vec![0_u8]),
                PutOptions::default(),
                Default::default(),
            )
            .await
            .unwrap();
        assert!(
            IndexCreator::finish(&mut indexer, &mut writer)
                .await
                .is_err()
        );
    }

    #[test]
    fn test_json_path_set_is_not_enabled_by_scalar_options() {
        let metadata = json_path_test_metadata();
        let mut column = metadata.column_metadatas[2].clone();
        column
            .column_schema
            .set_skipping_options(&SkippingIndexOptions::new(2, 0.01, Default::default()).unwrap())
            .unwrap();
        let targets = BloomFilterIndexer::targets(&column).unwrap();
        assert!(
            targets
                .iter()
                .any(|(target, _)| target == &IndexTarget::ColumnId(3))
        );
        assert!(
            !targets
                .iter()
                .any(|(target, _)| target == &IndexTarget::JsonPathSet(3))
        );
    }

    #[test]
    fn test_json_path_set_targets_require_explicit_opt_in() {
        use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
        use datatypes::json::{JsonSettings, JsonTypeHint};

        let metadata = json_path_test_metadata();
        let mut column = metadata.column_metadatas[2].clone();
        let options = SkippingIndexOptions::new(7, 0.01, Default::default()).unwrap();
        column
            .column_schema
            .set_path_index_options(&options)
            .unwrap();
        let targets = BloomFilterIndexer::targets(&column).unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].0, IndexTarget::JsonPathSet(3));
        assert_eq!(targets[0].1.granularity, 7);

        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["typed".into()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                fulltext_index: None,
                skipping_index: Some(options.clone()),
            }],
            Some(128),
        )
        .unwrap();
        column
            .column_schema
            .with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                settings,
            ))));
        let targets = BloomFilterIndexer::targets(&column).unwrap();
        assert_eq!(targets.len(), 2);
        assert!(
            targets
                .iter()
                .any(|(target, _)| target == &IndexTarget::JsonPathSet(3))
        );
        assert!(targets.iter().any(|(target, _)| {
            target == &IndexTarget::new_json_path(3, vec!["typed".into()]).unwrap()
        }));

        column.semantic_type = SemanticType::Tag;
        assert!(
            !BloomFilterIndexer::targets(&column)
                .unwrap()
                .iter()
                .any(|(target, _)| target == &IndexTarget::JsonPathSet(3))
        );
        column.semantic_type = SemanticType::Field;
        column.column_schema.mut_metadata().insert(
            datatypes::schema::PATH_INDEX_KEY.to_string(),
            "invalid".into(),
        );
        assert!(BloomFilterIndexer::targets(&column).is_err());
    }

    #[test]
    fn test_json_path_set_rejects_mismatched_root_length() {
        use index::json_path::{Directory, Edge};

        let mut builder = json_path::PathIndexBuilder::new(3, 2, None).unwrap();
        let root = json_path_test_root(vec![Some(r#"{"a":1}"#)], false);
        // A builder that registered no row still holds its own bookkeeping.
        let empty = builder.memory_usage();
        assert!(!BloomFilterIndexer::push_path_rows(
            &mut builder,
            Some(&root),
            2
        ));
        assert_eq!(
            builder.memory_usage(),
            empty,
            "a batch of the wrong root length charges nothing"
        );
        assert!(builder.abandoned().is_none());

        assert!(BloomFilterIndexer::push_path_rows(
            &mut builder,
            Some(&root),
            1
        ));
        assert!(builder.memory_usage() > empty);

        let blob = builder.finish().expect("the column still finishes");
        // The rejected batch consumed no row: the blob describes the single accepted one.
        assert!(Directory::parse(&blob, 3, 2).is_none());
        let directory = Directory::parse(&blob, 3, 1).expect("one row is registered");
        let rows = directory
            .lookup(&[Edge::Field("a")])
            .expect("the blob answers");
        assert_eq!(rows, std::iter::once(0_u64..1).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn test_json_path_set_target_is_not_recreated_after_empty_batch() {
        use crate::sst::index::handler::IndexCreator;

        let (dir, factory) =
            PuffinManagerFactory::new_for_test_async("bloom_json_path_empty_").await;
        let metadata = json_path_test_metadata();
        let target = IndexTarget::JsonPathSet(3);
        let file_id = FileId::random();
        let mut indexer = BloomFilterIndexer::new_with_targets(
            file_id,
            &metadata,
            new_intm_mgr(dir.path().to_string_lossy()).await,
            None,
            vec![(
                target.clone(),
                SkippingIndexOptions::new(2, 0.01, Default::default()).unwrap(),
            )],
        )
        .unwrap()
        .unwrap();
        update_json_path_batch(&mut indexer, None, 1, true).await;
        update_json_path_batch(&mut indexer, None, 0, true).await;
        assert!(indexer.indexed_targets().next().is_none());
        let manager = factory.build(mock_object_store(), TestPathProvider);
        let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
        let mut writer = manager.writer(&index_id).await.unwrap();
        assert!(
            IndexCreator::finish(&mut indexer, &mut writer)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(IndexCreator::skipped_targets(&indexer), vec![target]);
    }

    #[tokio::test]
    async fn test_json_path_set_only_abandoned_cleans_up() {
        use crate::sst::index::handler::IndexCreator;

        let (dir, factory) =
            PuffinManagerFactory::new_for_test_async("bloom_json_path_only_").await;
        let metadata = json_path_test_metadata();
        let target = IndexTarget::JsonPathSet(3);
        let file_id = FileId::random();
        let mut indexer = BloomFilterIndexer::new_with_targets(
            file_id,
            &metadata,
            new_intm_mgr(dir.path().to_string_lossy()).await,
            None,
            vec![(
                target.clone(),
                SkippingIndexOptions::new(1, 0.01, Default::default()).unwrap(),
            )],
        )
        .unwrap()
        .unwrap();
        update_json_path_batch(
            &mut indexer,
            Some(json_path_test_root(vec![Some(r#"{"a":1}"#)], false)),
            1,
            true,
        )
        .await;
        update_json_path_batch(&mut indexer, None, 1, true).await;
        assert_eq!(indexer.memory_usage(), 0);
        let manager = factory.build(mock_object_store(), TestPathProvider);
        let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
        let mut writer = manager.writer(&index_id).await.unwrap();
        assert!(
            IndexCreator::finish(&mut indexer, &mut writer)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(IndexCreator::skipped_targets(&indexer), vec![target]);
        assert_eq!(indexer.memory_usage(), 0);
    }

    #[tokio::test]
    async fn test_bloom_filter_indexer() {
        let prefix = "test_bloom_filter_indexer_";
        let tempdir = common_test_util::temp_dir::create_temp_dir(prefix);
        let object_store = mock_object_store();
        let intm_mgr = new_intm_mgr(tempdir.path().to_string_lossy()).await;
        let region_metadata = mock_region_metadata();
        let memory_usage_threshold = Some(1024);

        let file_id = FileId::random();
        let mut indexer =
            BloomFilterIndexer::new(file_id, &region_metadata, intm_mgr, memory_usage_threshold)
                .unwrap()
                .unwrap();

        // push 20 rows
        let mut batch = new_batch("tag1", 0..10);
        indexer.update(&mut batch).await.unwrap();

        let mut batch = new_batch("tag2", 10..20);
        indexer.update(&mut batch).await.unwrap();

        let (_d, factory) = PuffinManagerFactory::new_for_test_async(prefix).await;
        let puffin_manager = factory.build(object_store, TestPathProvider);

        let file_id = RegionFileId::new(region_metadata.region_id, file_id);
        let file_id = RegionIndexId::new(file_id, 0);
        let mut puffin_writer = puffin_manager.writer(&file_id).await.unwrap();
        let (row_count, byte_count) = indexer.finish(&mut puffin_writer).await.unwrap();
        assert_eq!(row_count, 20);
        assert!(byte_count > 0);
        puffin_writer.finish().await.unwrap();

        let puffin_reader = puffin_manager.reader(&file_id).await.unwrap();

        // tag_str
        {
            let blob_guard = puffin_reader
                .blob("greptime-bloom-filter-v1-1")
                .await
                .unwrap();
            let reader = blob_guard.reader().await.unwrap();
            let bloom_filter = BloomFilterReaderImpl::new(reader);
            let metadata = bloom_filter.metadata(None).await.unwrap();

            assert_eq!(metadata.segment_count, 10);
            for i in 0..5 {
                let loc = &metadata.bloom_filter_locs[metadata.segment_loc_indices[i] as usize];
                let bf = bloom_filter.bloom_filter(loc, None).await.unwrap();
                assert!(bf.contains(b"tag1"));
            }
            for i in 5..10 {
                let loc = &metadata.bloom_filter_locs[metadata.segment_loc_indices[i] as usize];
                let bf = bloom_filter.bloom_filter(loc, None).await.unwrap();
                assert!(bf.contains(b"tag2"));
            }
        }

        // field_u64
        {
            let sort_field = SortField::new(ConcreteDataType::uint64_datatype());

            let blob_guard = puffin_reader
                .blob("greptime-bloom-filter-v1-3")
                .await
                .unwrap();
            let reader = blob_guard.reader().await.unwrap();
            let bloom_filter = BloomFilterReaderImpl::new(reader);
            let metadata = bloom_filter.metadata(None).await.unwrap();

            assert_eq!(metadata.segment_count, 5);
            for i in 0u64..20 {
                let idx = i as usize / 4;
                let loc = &metadata.bloom_filter_locs[metadata.segment_loc_indices[idx] as usize];
                let bf = bloom_filter.bloom_filter(loc, None).await.unwrap();
                let mut buf = vec![];
                IndexValueCodec::encode_nonnull_value(ValueRef::UInt64(i), &sort_field, &mut buf)
                    .unwrap();

                assert!(bf.contains(&buf));
            }
        }
    }
}
