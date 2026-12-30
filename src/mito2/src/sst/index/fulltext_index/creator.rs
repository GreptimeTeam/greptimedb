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
use common_telemetry::warn;
use datatypes::arrow::array::{Array, LargeStringArray, StringArray};
use datatypes::arrow::datatypes::DataType;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::extension::json::Json2ExtensionType;
use datatypes::schema::FulltextBackend;
use datatypes::vectors::VectorRef;
use index::fulltext_index::create::{BloomFilterFulltextIndexCreator, FulltextIndexCreator};
use index::fulltext_index::native::{MAX_TERM_BUDGET, MIN_TERM_BUDGET};
use index::fulltext_index::{Config, KEY_FULLTEXT_CONFIG};
use index::target::IndexTarget;
use puffin::blob_metadata::CompressionCodec;
use puffin::puffin_manager::{PuffinWriter, PutOptions};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{ConcreteDataType, FileId};

use crate::error::{
    CastVectorSnafu, ComputeArrowSnafu, DataTypeMismatchSnafu, FulltextFinishSnafu,
    FulltextPushTextSnafu, IndexOptionsSnafu, InvalidConfigSnafu, InvalidRecordBatchSnafu,
    OperateAbortedIndexSnafu, PuffinAddBlobSnafu, Result, SerdeJsonSnafu,
};
use crate::read::Batch;
use crate::sst::index::TYPE_FULLTEXT_INDEX;
use crate::sst::index::column::extract_json_type_hint_values;
use crate::sst::index::fulltext_index::native::{NativeIndexBuilder, skips_target};
use crate::sst::index::fulltext_index::{INDEX_BLOB_TYPE_BLOOM, INDEX_BLOB_TYPE_NATIVE};
use crate::sst::index::intermediate::{
    IntermediateLocation, IntermediateManager, TempFileProvider,
};
use crate::sst::index::puffin_manager::SstPuffinWriter;
use crate::sst::index::statistics::{ByteCount, RowCount, Statistics};

/// Resolved column identity, name, target and options retained by a build plan.
pub(crate) type FulltextTarget = (
    store_api::storage::ColumnId,
    String,
    IndexTarget,
    datatypes::schema::FulltextOptions,
);

/// `FulltextIndexer` is responsible for creating fulltext indexes for SST files.
pub struct FulltextIndexer {
    /// Creators for each column.
    creators: HashMap<IndexTarget, SingleCreator>,
    /// Whether the index creation was aborted.
    aborted: bool,
    /// Statistics of index creation.
    stats: Statistics,
}

impl FulltextIndexer {
    /// Creates a new `FulltextIndexer`.
    #[cfg(test)]
    pub async fn new(
        sst_file_id: &FileId,
        intermediate_manager: &IntermediateManager,
        metadata: &RegionMetadataRef,
        compress: bool,
        mem_limit: usize,
    ) -> Result<Option<Self>> {
        let mut targets = Vec::new();
        for column in &metadata.column_metadatas {
            for (target, options) in Self::targets(column)? {
                targets.push((
                    column.column_id,
                    column.column_schema.name.clone(),
                    target,
                    options,
                ));
            }
        }
        Self::new_with_targets(
            sst_file_id,
            intermediate_manager,
            metadata,
            compress,
            mem_limit,
            targets,
        )
        .await
    }

    /// Creates one file-level creator from already resolved targets.
    pub(crate) async fn new_with_targets(
        sst_file_id: &FileId,
        intermediate_manager: &IntermediateManager,
        metadata: &RegionMetadataRef,
        compress: bool,
        mem_limit: usize,
        targets: Vec<FulltextTarget>,
    ) -> Result<Option<Self>> {
        if targets
            .iter()
            .any(|(_, _, target, _)| matches!(target, IndexTarget::JsonPathSet(_)))
        {
            return InvalidConfigSnafu {
                reason: "JSON path set targets are not supported for fulltext indexes".to_string(),
            }
            .fail();
        }
        let mut creators = HashMap::new();
        let global_memory_usage = Arc::new(AtomicUsize::new(0));
        // The file's threshold is split into per-target term budgets. With many
        // targets the lower bound lets the sum exceed the threshold.
        let native_targets = targets
            .iter()
            .filter(|(_, _, _, options)| options.backend == FulltextBackend::Tantivy)
            .count()
            .max(1);
        let native_budget = (mem_limit / native_targets).clamp(MIN_TERM_BUDGET, MAX_TERM_BUDGET);

        for (_, column_name, target, options) in targets {
            let config = super::fulltext_config(&options);
            // Each provider has its own directory, so JSON paths in the same
            // column don't share intermediate files.
            let temp_file_provider = Arc::new(TempFileProvider::new(
                IntermediateLocation::new(&metadata.region_id, sst_file_id),
                intermediate_manager.clone(),
            ));

            let inner = match options.backend {
                FulltextBackend::Tantivy => AltFulltextCreator::Native(
                    Some(NativeIndexBuilder::new(
                        options.case_sensitive,
                        options.positions,
                        native_budget,
                        temp_file_provider,
                    )),
                    config,
                    options.positions,
                ),
                FulltextBackend::Bloom => {
                    let creator = BloomFilterFulltextIndexCreator::new(
                        config,
                        options.granularity as _,
                        options.false_positive_rate(),
                        temp_file_provider.clone(),
                        global_memory_usage.clone(),
                        Some(mem_limit),
                    );
                    AltFulltextCreator::Bloom(creator, temp_file_provider)
                }
            };

            creators.insert(
                target.clone(),
                SingleCreator {
                    target,
                    column_name,
                    inner,
                    compress,
                },
            );
        }
        Ok((!creators.is_empty()).then(move || Self {
            creators,
            aborted: false,
            stats: Statistics::new(TYPE_FULLTEXT_INDEX),
        }))
    }

    /// Resolves all targets of one column without creating index state.
    pub(crate) fn targets(
        column: &store_api::metadata::ColumnMetadata,
    ) -> Result<Vec<(IndexTarget, datatypes::schema::FulltextOptions)>> {
        // Tag columns don't support fulltext index now.
        // If we need to support fulltext index for tag columns, we also need to parse
        // the codec and handle sparse encoding for flat format specially.
        if column.semantic_type == SemanticType::Tag {
            common_telemetry::debug!(
                "Skip creating fulltext index for tag column {}",
                column.column_schema.name
            );
            return Ok(Vec::new());
        }

        let options = column
            .column_schema
            .fulltext_options()
            .context(IndexOptionsSnafu {
                column_name: &column.column_schema.name,
            })?;

        let mut targets = Vec::new();
        if let Some(options) = options.filter(|options| options.enable) {
            targets.push((IndexTarget::ColumnId(column.column_id), options));
        }
        if column.column_schema.data_type.is_json2()
            && let Some(extension) = column
                .column_schema
                .extension_type::<Json2ExtensionType>()
                .context(IndexOptionsSnafu {
                    column_name: &column.column_schema.name,
                })?
        {
            for hint in extension.metadata().json_settings().type_hints() {
                let Some(options) = hint.fulltext_index.as_ref().filter(|o| o.enable) else {
                    continue;
                };
                match IndexTarget::new_json_path(column.column_id, hint.path.clone()) {
                    Ok(target) => targets.push((target, options.clone())),
                    Err(err) => {
                        warn!(
                            err;
                            "Skip invalid JSON fulltext index target, column_id: {}, path: {:?}",
                            column.column_id,
                            hint.path
                        );
                    }
                }
            }
        }
        Ok(targets)
    }

    /// Updates the index with the given batch.
    pub async fn update(&mut self, batch: &mut Batch) -> Result<()> {
        ensure!(!self.aborted, OperateAbortedIndexSnafu);

        if let Err(update_err) = self.do_update(batch).await {
            if let Err(err) = self.do_abort().await {
                if cfg!(any(test, feature = "test")) {
                    panic!("Failed to abort index creator, err: {err}");
                } else {
                    warn!(err; "Failed to abort index creator");
                }
            }
            return Err(update_err);
        }

        Ok(())
    }

    /// Updates the fulltext index with the given flat format RecordBatch.
    pub async fn update_flat(&mut self, batch: &RecordBatch) -> Result<()> {
        ensure!(!self.aborted, OperateAbortedIndexSnafu);

        if batch.num_rows() == 0 {
            return Ok(());
        }

        if let Err(update_err) = self.do_update_flat(batch).await {
            if let Err(err) = self.do_abort().await {
                if cfg!(any(test, feature = "test")) {
                    panic!("Failed to abort index creator, err: {err}");
                } else {
                    warn!(err; "Failed to abort index creator");
                }
            }
            return Err(update_err);
        }

        Ok(())
    }

    /// Finalizes the index creation.
    pub async fn finish(
        &mut self,
        puffin_writer: &mut SstPuffinWriter,
    ) -> Result<(RowCount, ByteCount)> {
        ensure!(!self.aborted, OperateAbortedIndexSnafu);

        match self.do_finish(puffin_writer).await {
            Ok(()) => Ok((self.stats.row_count(), self.stats.byte_count())),
            Err(finish_err) => {
                if let Err(err) = self.do_abort().await {
                    if cfg!(any(test, feature = "test")) {
                        panic!("Failed to abort index creator, err: {err}");
                    } else {
                        warn!(err; "Failed to abort index creator");
                    }
                }
                Err(finish_err)
            }
        }
    }

    /// Aborts the index creation.
    pub async fn abort(&mut self) -> Result<()> {
        if self.aborted {
            return Ok(());
        }

        self.do_abort().await
    }

    /// Returns the memory usage of the index creator.
    pub fn memory_usage(&self) -> usize {
        self.creators.values().map(|c| c.inner.memory_usage()).sum()
    }

    /// Returns the targets indexed by this creator.
    pub fn indexed_targets(&self) -> impl Iterator<Item = &IndexTarget> {
        self.creators
            .values()
            .filter(|c| !matches!(c.inner, AltFulltextCreator::Skipped))
            .map(|c| &c.target)
    }

    /// Returns the targets whose data did not fit the native index.
    pub fn skipped_targets(&self) -> impl Iterator<Item = &IndexTarget> {
        self.creators
            .values()
            .filter(|c| matches!(c.inner, AltFulltextCreator::Skipped))
            .map(|c| &c.target)
    }

    /// Returns the targets whose native index records term positions.
    pub fn positioned_targets(&self) -> impl Iterator<Item = &IndexTarget> {
        self.creators
            .values()
            .filter(|c| matches!(c.inner, AltFulltextCreator::Native(_, _, true)))
            .map(|c| &c.target)
    }

    /// Returns the targets indexed with the bloom backend.
    pub fn bloom_indexed_targets(&self) -> impl Iterator<Item = &IndexTarget> {
        self.creators
            .values()
            .filter(|c| matches!(c.inner, AltFulltextCreator::Bloom(..)))
            .map(|c| &c.target)
    }
}

impl FulltextIndexer {
    async fn do_update(&mut self, batch: &mut Batch) -> Result<()> {
        let mut guard = self.stats.record_update();
        guard.inc_row_count(batch.num_rows());

        for creator in self.creators.values_mut() {
            creator.update(batch).await?;
        }

        Ok(())
    }

    async fn do_update_flat(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut guard = self.stats.record_update();
        guard.inc_row_count(batch.num_rows());

        for creator in self.creators.values_mut() {
            creator.update_flat(batch).await?;
        }

        Ok(())
    }

    async fn do_finish(&mut self, puffin_writer: &mut SstPuffinWriter) -> Result<()> {
        let mut guard = self.stats.record_finish();

        let mut written_bytes = 0;
        for creator in self.creators.values_mut() {
            written_bytes += creator.finish(puffin_writer).await?;
        }

        guard.inc_byte_count(written_bytes);
        Ok(())
    }

    async fn do_abort(&mut self) -> Result<()> {
        let _guard = self.stats.record_cleanup();

        self.aborted = true;

        for (_, mut creator) in self.creators.drain() {
            creator.abort().await?;
        }

        Ok(())
    }
}

/// `SingleCreator` is a creator for a single column.
struct SingleCreator {
    /// Column or JSON path to index.
    target: IndexTarget,
    /// Column name.
    column_name: String,
    /// Inner creator.
    inner: AltFulltextCreator,
    /// Whether the index should be compressed.
    compress: bool,
}

impl SingleCreator {
    async fn update(&mut self, batch: &mut Batch) -> Result<()> {
        let column_id = match &self.target {
            IndexTarget::ColumnId(id) => *id,
            IndexTarget::JsonPath(path) => {
                let root = batch
                    .field_col_value(path.column_id())
                    .with_context(|| InvalidRecordBatchSnafu {
                        reason: format!("Missing JSON fulltext column {}", path.column_id()),
                    })?
                    .data
                    .to_arrow_array();
                let values = extract_json_type_hint_values(&root, path.path())?;
                return self.push_json_values(values).await;
            }
            IndexTarget::JsonPathSet(id) => {
                return InvalidRecordBatchSnafu {
                    reason: format!("JSON path set target {id} is not a fulltext index target"),
                }
                .fail();
            }
        };
        let text_column = batch.fields().iter().find(|c| c.column_id == column_id);
        match text_column {
            Some(column) => {
                let data = column
                    .data
                    .cast(&ConcreteDataType::string_datatype())
                    .context(CastVectorSnafu {
                        from: column.data.data_type(),
                        to: ConcreteDataType::string_datatype(),
                    })?;

                for i in 0..batch.num_rows() {
                    let data = data.get_ref(i);
                    let text = data
                        .try_into_string()
                        .context(DataTypeMismatchSnafu)?
                        .unwrap_or_default();
                    self.inner.push_text(text, &self.target).await?;
                }
            }
            _ => {
                // If the column is not found in the batch, push empty text.
                // Ensure that the number of texts pushed is the same as the number of rows in the SST,
                // so that the texts are aligned with the row ids.
                for _ in 0..batch.num_rows() {
                    self.inner.push_text("", &self.target).await?;
                }
            }
        }

        Ok(())
    }

    async fn update_flat(&mut self, batch: &RecordBatch) -> Result<()> {
        match &self.target {
            IndexTarget::JsonPath(path) => {
                let root = batch.column_by_name(&self.column_name).with_context(|| {
                    InvalidRecordBatchSnafu {
                        reason: format!("Missing JSON fulltext column {}", self.column_name),
                    }
                })?;
                let values = extract_json_type_hint_values(root, path.path())?;
                return self.push_json_values(values).await;
            }
            IndexTarget::JsonPathSet(id) => {
                return InvalidRecordBatchSnafu {
                    reason: format!("JSON path set target {id} is not a fulltext index target"),
                }
                .fail();
            }
            IndexTarget::ColumnId(_) => {}
        }
        // Find the column in the RecordBatch by name
        if let Some(column_array) = batch.column_by_name(&self.column_name) {
            // Convert Arrow array to string array.
            // TODO(yingwen): Use Utf8View later if possible.
            match column_array.data_type() {
                DataType::Utf8 => {
                    let string_array = column_array.as_any().downcast_ref::<StringArray>().unwrap();
                    for text_opt in string_array.iter() {
                        let text = text_opt.unwrap_or_default();
                        self.inner.push_text(text, &self.target).await?;
                    }
                }
                DataType::LargeUtf8 => {
                    let large_string_array = column_array
                        .as_any()
                        .downcast_ref::<LargeStringArray>()
                        .unwrap();
                    for text_opt in large_string_array.iter() {
                        let text = text_opt.unwrap_or_default();
                        self.inner.push_text(text, &self.target).await?;
                    }
                }
                _ => {
                    // For other types, cast to Utf8 as before
                    let array = datatypes::arrow::compute::cast(column_array, &DataType::Utf8)
                        .context(ComputeArrowSnafu)?;
                    let string_array = array.as_any().downcast_ref::<StringArray>().unwrap();
                    for text_opt in string_array.iter() {
                        let text = text_opt.unwrap_or_default();
                        self.inner.push_text(text, &self.target).await?;
                    }
                }
            }
        } else {
            // If the column is not found in the batch, push empty text.
            // Ensure that the number of texts pushed is the same as the number of rows in the SST,
            // so that the texts are aligned with the row ids.
            for _ in 0..batch.num_rows() {
                self.inner.push_text("", &self.target).await?;
            }
        }

        Ok(())
    }

    async fn push_json_values(&mut self, values: VectorRef) -> Result<()> {
        for row in 0..values.len() {
            let text = values
                .get_ref(row)
                .try_into_string()
                .context(DataTypeMismatchSnafu)?
                .unwrap_or_default();
            self.inner.push_text(text, &self.target).await?;
        }
        Ok(())
    }

    async fn finish(&mut self, puffin_writer: &mut SstPuffinWriter) -> Result<ByteCount> {
        let options = PutOptions {
            compression: self.compress.then_some(CompressionCodec::Zstd),
        };
        self.inner
            .finish(puffin_writer, &self.target, options)
            .await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort(&self.target).await;
        Ok(())
    }
}

/// The index a target writes, chosen by its backend.
#[allow(clippy::large_enum_variant)]
enum AltFulltextCreator {
    /// `None` once finished. The config is published as a blob property for
    /// index metadata listing. The flag tells whether the index records term
    /// positions.
    Native(Option<NativeIndexBuilder>, Config, bool),
    /// The target's data did not fit the native index; the file has no index for it.
    Skipped,
    Bloom(BloomFilterFulltextIndexCreator, Arc<TempFileProvider>),
}

impl AltFulltextCreator {
    async fn push_text(&mut self, text: &str, target: &IndexTarget) -> Result<()> {
        match self {
            Self::Native(slot, _, _) => {
                let Some(builder) = slot else {
                    return Ok(());
                };
                match builder.push(text).await {
                    Ok(()) => Ok(()),
                    Err(err) if skips_target(&err) => {
                        warn!(err; "Skip the native fulltext index of {:?} for this file", target);
                        let mut builder = slot.take().unwrap();
                        if let Err(err) = builder.cleanup().await {
                            warn!(err; "Failed to clean up the native fulltext index builder, target: {:?}", target);
                        }
                        *self = Self::Skipped;
                        Ok(())
                    }
                    Err(err) => Err(err).context(FulltextPushTextSnafu),
                }
            }
            Self::Skipped => Ok(()),
            Self::Bloom(creator, _) => creator.push_text(text).await.context(FulltextPushTextSnafu),
        }
    }

    fn memory_usage(&self) -> usize {
        match self {
            Self::Native(builder, _, _) => builder.as_ref().map_or(0, |b| b.memory_usage()),
            Self::Skipped => 0,
            Self::Bloom(creator, _) => creator.memory_usage(),
        }
    }

    async fn finish(
        &mut self,
        puffin_writer: &mut SstPuffinWriter,
        target: &IndexTarget,
        put_options: PutOptions,
    ) -> Result<ByteCount> {
        let target_key = target.encode();
        match self {
            Self::Native(slot, config, _) => {
                let Some(builder) = slot else {
                    return Ok(0);
                };
                let properties = HashMap::from([(
                    KEY_FULLTEXT_CONFIG.to_string(),
                    serde_json::to_string(config).context(SerdeJsonSnafu)?,
                )]);
                let blob = builder.finish().await?;
                let skipped = blob.is_none();
                let written = match blob {
                    Some(blob) => puffin_writer
                        .put_blob(
                            &format!("{INDEX_BLOB_TYPE_NATIVE}-{target_key}"),
                            blob,
                            // Frames are already compressed.
                            PutOptions { compression: None },
                            properties,
                        )
                        .await
                        .context(PuffinAddBlobSnafu),
                    None => Ok(0),
                };
                let mut builder = slot.take().unwrap();
                if let Err(err) = builder.cleanup().await {
                    warn!(err; "Failed to clean up the native fulltext index builder, target: {:?}", target);
                }
                if skipped {
                    *self = Self::Skipped;
                }
                written
            }
            Self::Skipped => Ok(0),
            Self::Bloom(creator, _) => {
                let blob_key = format!("{INDEX_BLOB_TYPE_BLOOM}-{target_key}");
                creator
                    .finish(puffin_writer, &blob_key, put_options)
                    .await
                    .context(FulltextFinishSnafu)
            }
        }
    }

    async fn abort(&mut self, target: &IndexTarget) {
        match self {
            Self::Native(slot, _, _) => {
                if let Some(mut builder) = slot.take()
                    && let Err(err) = builder.cleanup().await
                {
                    warn!(err; "Failed to clean up the native fulltext index builder, target: {:?}", target);
                }
            }
            Self::Skipped => {}
            Self::Bloom(creator, provider) => {
                if let Err(err) = creator.abort().await {
                    warn!(err; "Failed to abort the fulltext index creator in the Bloom Filter flavor, target: {:?}", target);
                }
                if let Err(err) = provider.cleanup().await {
                    warn!(err; "Failed to remove fulltext Bloom intermediate files for {:?}", target);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use api::v1::SemanticType;
    use common_base::BitVec;
    use datatypes::arrow::array::{ArrayRef, StructArray};
    use datatypes::arrow::buffer::NullBuffer;
    use datatypes::arrow::datatypes::{Field, Schema};
    use datatypes::data_type::DataType;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint};
    use datatypes::schema::{ColumnSchema, FulltextAnalyzer, FulltextOptions};
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use datatypes::vectors::{Helper, UInt8Vector, UInt64Vector};
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use object_store::ObjectStore;
    use object_store::services::Memory;
    use puffin::puffin_manager::{PuffinManager, PuffinWriter};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
    use store_api::region_request::PathType;
    use store_api::storage::{ColumnId, ConcreteDataType, FileId, RegionId};

    use super::*;
    use crate::access_layer::RegionFilePathFactory;
    use crate::read::{Batch, BatchColumn};
    use crate::sst::file::{RegionFileId, RegionIndexId};
    use crate::sst::index::fulltext_index::applier::FulltextIndexApplier;
    use crate::sst::index::fulltext_index::applier::builder::{FulltextRequest, FulltextTerm};
    use crate::sst::index::puffin_manager::PuffinManagerFactory;

    #[tokio::test]
    async fn test_path_set_rejected_by_fulltext_creator() {
        let (dir, _) = PuffinManagerFactory::new_for_test_async("fulltext_path_set").await;
        let metadata = mock_region_metadata(FulltextBackend::Bloom);
        let result = FulltextIndexer::new_with_targets(
            &FileId::random(),
            &new_intm_mgr(dir.path().to_string_lossy()).await,
            &metadata,
            false,
            1024,
            vec![(
                1,
                "text_english_case_sensitive".to_string(),
                IndexTarget::JsonPathSet(1),
                FulltextOptions::default(),
            )],
        )
        .await;
        assert!(result.is_err());

        for flat in [false, true] {
            let file_id = FileId::random();
            let mut indexer = FulltextIndexer::new(
                &file_id,
                &new_intm_mgr(dir.path().to_string_lossy()).await,
                &metadata,
                false,
                1024,
            )
            .await
            .unwrap()
            .unwrap();
            let target = IndexTarget::ColumnId(1);
            let mut creator = indexer.creators.remove(&target).unwrap();
            creator.target = IndexTarget::JsonPathSet(1);
            let error = if flat {
                let array: ArrayRef = Arc::new(StringArray::from(vec![Some("text")]));
                let batch = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new(
                        &creator.column_name,
                        array.data_type().clone(),
                        true,
                    )])),
                    vec![array],
                )
                .unwrap();
                creator.update_flat(&batch).await.unwrap_err()
            } else {
                let mut batch = new_batch(&[(Some("text"), None, None)]);
                creator.update(&mut batch).await.unwrap_err()
            };
            assert!(error.to_string().contains("not a fulltext index target"));
            creator.abort().await.unwrap();
            indexer.abort().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_json_fulltext_build_and_prune_both_formats() {
        for (flat, backend) in [
            (false, FulltextBackend::Bloom),
            (true, FulltextBackend::Bloom),
            (false, FulltextBackend::Tantivy),
            (true, FulltextBackend::Tantivy),
        ] {
            let (dir, factory) = PuffinManagerFactory::new_for_test_async("json_fulltext").await;
            let options = FulltextOptions::new(
                true,
                FulltextAnalyzer::English,
                false,
                backend.clone(),
                1,
                0.01,
            )
            .unwrap();
            let hints = ["message", "other/\".field"].map(|name| JsonTypeHint {
                path: vec![name.into()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: Some(options.clone()),
            });
            let mut column = ColumnSchema::new(
                "attrs",
                ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
                true,
            );
            column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                JsonSettings::try_new(hints.to_vec(), Some(0)).unwrap(),
            ))));
            let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 2));
            builder.push_column_metadata(ColumnMetadata {
                column_schema: column,
                semantic_type: SemanticType::Field,
                column_id: 1,
            });
            builder.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            });
            let metadata = Arc::new(builder.build().unwrap());
            let file_id = FileId::random();
            let manager = new_intm_mgr(dir.path().to_string_lossy()).await;
            let mut creator = FulltextIndexer::new(&file_id, &manager, &metadata, false, 1024)
                .await
                .unwrap()
                .unwrap();
            let messages: ArrayRef = Arc::new(StringArray::from(vec![
                Some("alpha"),
                None,
                Some("beta"),
                Some("alpha"),
            ]));
            let other: ArrayRef = Arc::new(StringArray::from(vec![
                Some("beta"),
                None,
                Some("alpha"),
                Some(""),
            ]));
            let root: ArrayRef = Arc::new(StructArray::new(
                vec![
                    Field::new("message", messages.data_type().clone(), true),
                    Field::new("other/\".field", other.data_type().clone(), true),
                ]
                .into(),
                vec![messages, other],
                Some(NullBuffer::from(vec![true, false, true, true])),
            ));
            for start in [0, 2] {
                let array = root.slice(start, 2);
                if flat {
                    let batch = RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new(
                            "attrs",
                            array.data_type().clone(),
                            true,
                        )])),
                        vec![array],
                    )
                    .unwrap();
                    creator.update_flat(&batch).await.unwrap();
                } else {
                    let mut batch = Batch::new(
                        vec![],
                        Arc::new(UInt64Vector::from_vec(vec![0, 1])),
                        Arc::new(UInt64Vector::from_vec(vec![0, 0])),
                        Arc::new(UInt8Vector::from_vec(vec![1, 1])),
                        vec![BatchColumn {
                            column_id: 1,
                            data: Helper::try_into_vector(array).unwrap(),
                        }],
                    )
                    .unwrap();
                    creator.update(&mut batch).await.unwrap();
                }
            }
            assert_eq!(creator.indexed_targets().count(), hints.len());
            assert!(
                creator
                    .indexed_targets()
                    .all(|target| matches!(target, IndexTarget::JsonPath(_)))
            );
            let bloom_targets: BTreeSet<_> = creator.bloom_indexed_targets().collect();
            if backend == FulltextBackend::Bloom {
                assert_eq!(bloom_targets, creator.indexed_targets().collect());
            } else {
                assert!(bloom_targets.is_empty());
            }
            let store = mock_object_store();
            let puffin = factory.build(
                store.clone(),
                RegionFilePathFactory::new("json_test".into(), PathType::Bare),
            );
            let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
            let mut writer = puffin.writer(&index_id).await.unwrap();
            let (rows, bytes) = creator.finish(&mut writer).await.unwrap();
            assert_eq!(rows, 4);
            assert!(bytes > 0);
            writer.finish().await.unwrap();
            let cache = Arc::new(
                crate::cache::index::bloom_filter_index::BloomFilterIndexCache::new(
                    1024 * 1024,
                    1024 * 1024,
                    1024,
                ),
            );
            for (path, term, expected) in [
                ("message", "alpha", vec![0, 3]),
                ("other/\".field", "alpha", vec![2]),
                ("message", "hidden", vec![]),
                ("message", "absent", vec![]),
            ] {
                let target = IndexTarget::new_json_path(1, vec![path.into()]).unwrap();
                let request = FulltextRequest {
                    terms: vec![FulltextTerm {
                        col_lowered: false,
                        term: term.into(),
                    }],
                    ..Default::default()
                };
                let applier = FulltextIndexApplier::new(
                    "json_test".into(),
                    PathType::Bare,
                    store.clone(),
                    BTreeMap::from([
                        (target, request.clone()),
                        (
                            IndexTarget::new_json_path(1, vec!["missing".into()]).unwrap(),
                            request,
                        ),
                    ]),
                    factory.clone(),
                    &metadata,
                )
                .with_bloom_filter_cache(Some(cache.clone()));
                let requests = applier.compatible_requests_for_sst(&metadata).unwrap();
                assert_eq!(requests.len(), 1);
                for (changed_options, footer_compatible) in [
                    (
                        FulltextOptions {
                            analyzer: FulltextAnalyzer::Chinese,
                            ..options.clone()
                        },
                        true,
                    ),
                    (
                        FulltextOptions {
                            case_sensitive: true,
                            ..options.clone()
                        },
                        false,
                    ),
                    (
                        FulltextOptions {
                            backend: if backend == FulltextBackend::Bloom {
                                FulltextBackend::Tantivy
                            } else {
                                FulltextBackend::Bloom
                            },
                            ..options.clone()
                        },
                        false,
                    ),
                ] {
                    let mut changed_hints = hints.to_vec();
                    for hint in &mut changed_hints {
                        hint.fulltext_index = Some(changed_options.clone());
                    }
                    let mut changed = (*metadata).clone();
                    changed.column_metadatas[0]
                        .column_schema
                        .with_extension_type(&Json2ExtensionType::new(Arc::new(
                            JsonMetadata::new(
                                JsonSettings::try_new(changed_hints, Some(0)).unwrap(),
                            ),
                        )));
                    assert_eq!(
                        applier.compatible_requests_for_sst(&changed).is_some(),
                        footer_compatible,
                    );
                }
                assert!(
                    applier
                        .compatible_requests_for_sst(&mock_region_metadata(FulltextBackend::Bloom))
                        .is_none()
                );
                for _ in 0..2 {
                    let ranges = applier
                        .apply_coarse(index_id, None, [(4, true)].into_iter(), &requests, None)
                        .await
                        .unwrap()
                        .unwrap();
                    let rows: Vec<_> = ranges[0].1.iter().cloned().flatten().collect();
                    // A Bloom filter may retain extra rows, but must retain every match.
                    assert!(expected.iter().all(|row| rows.contains(row)));
                    if backend == FulltextBackend::Tantivy {
                        assert_eq!(rows, expected, "path={path}, term={term}, flat={flat}");
                    }
                    if expected.is_empty() {
                        assert!(
                            rows.len() < 4,
                            "path={path}, term={term}, flat={flat}, rows={rows:?}"
                        );
                    }
                }
            }
        }
    }

    fn mock_object_store() -> ObjectStore {
        ObjectStore::new(Memory::default()).unwrap()
    }

    async fn new_intm_mgr(path: impl AsRef<str>) -> IntermediateManager {
        IntermediateManager::init_fs(path).await.unwrap()
    }

    fn mock_region_metadata(backend: FulltextBackend) -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 2));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "text_english_case_sensitive",
                    ConcreteDataType::string_datatype(),
                    true,
                )
                .with_fulltext_options(FulltextOptions::new_unchecked(
                    true,
                    FulltextAnalyzer::English,
                    true,
                    backend.clone(),
                    1,
                    0.01,
                ))
                .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "text_english_case_insensitive",
                    ConcreteDataType::string_datatype(),
                    true,
                )
                .with_fulltext_options(FulltextOptions::new_unchecked(
                    true,
                    FulltextAnalyzer::English,
                    false,
                    backend.clone(),
                    1,
                    0.01,
                ))
                .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "text_chinese",
                    ConcreteDataType::string_datatype(),
                    true,
                )
                .with_fulltext_options(FulltextOptions::new_unchecked(
                    true,
                    FulltextAnalyzer::Chinese,
                    false,
                    backend.clone(),
                    1,
                    0.01,
                ))
                .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 4,
            });

        Arc::new(builder.build().unwrap())
    }

    fn new_batch(
        rows: &[(
            Option<&str>, // text_english_case_sensitive
            Option<&str>, // text_english_case_insensitive
            Option<&str>, // text_chinese
        )],
    ) -> Batch {
        let mut vec_english_sensitive =
            ConcreteDataType::string_datatype().create_mutable_vector(0);
        let mut vec_english_insensitive =
            ConcreteDataType::string_datatype().create_mutable_vector(0);
        let mut vec_chinese = ConcreteDataType::string_datatype().create_mutable_vector(0);

        for (text_english_case_sensitive, text_english_case_insensitive, text_chinese) in rows {
            match text_english_case_sensitive {
                Some(s) => vec_english_sensitive.push_value_ref(&(*s).into()),
                None => vec_english_sensitive.push_null(),
            }
            match text_english_case_insensitive {
                Some(s) => vec_english_insensitive.push_value_ref(&(*s).into()),
                None => vec_english_insensitive.push_null(),
            }
            match text_chinese {
                Some(s) => vec_chinese.push_value_ref(&(*s).into()),
                None => vec_chinese.push_null(),
            }
        }

        let num_rows = vec_english_sensitive.len();
        Batch::new(
            vec![],
            Arc::new(UInt64Vector::from_iter_values(
                (0..num_rows).map(|n| n as u64),
            )),
            Arc::new(UInt64Vector::from_iter_values(std::iter::repeat_n(
                0, num_rows,
            ))),
            Arc::new(UInt8Vector::from_iter_values(std::iter::repeat_n(
                1, num_rows,
            ))),
            vec![
                BatchColumn {
                    column_id: 1,
                    data: vec_english_sensitive.to_vector(),
                },
                BatchColumn {
                    column_id: 2,
                    data: vec_english_insensitive.to_vector(),
                },
                BatchColumn {
                    column_id: 3,
                    data: vec_chinese.to_vector(),
                },
            ],
        )
        .unwrap()
    }

    /// Builds a fulltext index with `backend` over `rows` and returns a function that
    /// applies `(column, [(col_lowered, term)])` requests to it, one row per row group.
    async fn build_fulltext_applier_factory(
        backend: FulltextBackend,
        prefix: &str,
        rows: &[(
            Option<&str>, // text_english_case_sensitive
            Option<&str>, // text_english_case_insensitive
            Option<&str>, // text_chinese
        )],
    ) -> impl Fn(
        Vec<(ColumnId, Vec<(bool, &str)>)>,
        Option<BitVec>,
    ) -> BoxFuture<'static, Option<BTreeSet<u32>>> {
        let (d, factory) = PuffinManagerFactory::new_for_test_async(prefix).await;
        let table_dir = "table0".to_string();
        let sst_file_id = FileId::random();
        let object_store = mock_object_store();
        let region_metadata = mock_region_metadata(backend);
        let intm_mgr = new_intm_mgr(d.path().to_string_lossy()).await;

        let mut indexer =
            FulltextIndexer::new(&sst_file_id, &intm_mgr, &region_metadata, true, 1024)
                .await
                .unwrap()
                .unwrap();

        let row_count = rows.len();
        let mut batch = new_batch(rows);
        indexer.update(&mut batch).await.unwrap();

        let puffin_manager = factory.build(
            object_store.clone(),
            RegionFilePathFactory::new(table_dir.clone(), PathType::Bare),
        );
        let region_file_id = RegionFileId::new(region_metadata.region_id, sst_file_id);
        let index_id = RegionIndexId::new(region_file_id, 0);
        let mut writer = puffin_manager.writer(&index_id).await.unwrap();
        let _ = indexer.finish(&mut writer).await.unwrap();
        writer.finish().await.unwrap();

        move |terms_requests: Vec<(ColumnId, Vec<(bool, &str)>)>, coarse_mask: Option<BitVec>| {
            let _d = &d;
            let table_dir = table_dir.clone();
            let object_store = object_store.clone();
            let factory = factory.clone();

            let mut requests: BTreeMap<IndexTarget, FulltextRequest> = BTreeMap::new();

            // Add terms
            for (column_id, terms) in terms_requests {
                let fulltext_terms = terms
                    .into_iter()
                    .map(|(col_lowered, term)| FulltextTerm {
                        col_lowered,
                        term: term.to_string(),
                    })
                    .collect::<Vec<_>>();

                requests
                    .entry(IndexTarget::ColumnId(column_id))
                    .or_default()
                    .terms
                    .extend(fulltext_terms);
            }

            let applier = FulltextIndexApplier::new(
                table_dir,
                PathType::Bare,
                object_store,
                requests,
                factory,
                &region_metadata,
            );

            let requests = applier
                .compatible_requests_for_sst(&region_metadata)
                .unwrap();
            async move {
                let coarse_mask = coarse_mask.unwrap_or_default();
                // Only the first `rows` bits are rows of the file.
                let row_groups = (0..row_count).map(|i| (1, coarse_mask[i]));
                // row group id == row id
                let resp = applier
                    .apply_coarse(index_id, None, row_groups, &requests, None)
                    .await
                    .unwrap();
                resp.map(|r| {
                    r.into_iter()
                        .filter(|(_, ranges)| !ranges.is_empty())
                        .map(|(row_group_id, _)| row_group_id as u32)
                        .collect()
                })
            }
            .boxed()
        }
    }

    fn rows(row_ids: impl IntoIterator<Item = u32>) -> BTreeSet<u32> {
        row_ids.into_iter().collect()
    }

    /// The file threshold is split into per-target budgets. A row whose distinct
    /// terms exceed its target's budget drops only that target's blob for the file.
    #[tokio::test]
    async fn test_native_budget_is_split_across_targets() {
        use index::fulltext_index::native::NativeIndexReader;
        use puffin::puffin_manager::PuffinReader;

        // 11,000 distinct terms, estimated at 1,110,890 bytes: above 1 MiB, below 2 MiB.
        let wide: String = (0..11_000).map(|i| format!("w{i} ")).collect();
        let texts = [
            (Some(wide.as_str()), Some("alpha beta")),
            (Some("x"), None),
            (None, Some("beta")),
            (Some("x w5"), Some("Gamma alpha")),
        ];
        let rows: Vec<_> = texts.iter().map(|(a, b)| (*a, *b, None)).collect();
        // Three native targets: 6 MiB gives each 2 MiB, 2 MiB gives each the 1 MiB floor.
        for (mem_limit, wide_indexed) in [(6 << 20, true), (2 << 20, false)] {
            let (d, factory) = PuffinManagerFactory::new_for_test_async("native_budget_").await;
            let metadata = mock_region_metadata(FulltextBackend::Tantivy);
            let file_id = FileId::random();
            let mut indexer = FulltextIndexer::new(
                &file_id,
                &new_intm_mgr(d.path().to_string_lossy()).await,
                &metadata,
                false,
                mem_limit,
            )
            .await
            .unwrap()
            .unwrap();
            indexer.update(&mut new_batch(&rows)).await.unwrap();
            let puffin = factory.build(
                mock_object_store(),
                RegionFilePathFactory::new("table0".into(), PathType::Bare),
            );
            let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
            let mut writer = puffin.writer(&index_id).await.unwrap();
            indexer.finish(&mut writer).await.unwrap();
            writer.finish().await.unwrap();
            let skipped: Vec<_> = indexer.skipped_targets().cloned().collect();
            if wide_indexed {
                assert!(skipped.is_empty());
            } else {
                assert_eq!(skipped, vec![IndexTarget::ColumnId(1)]);
                assert!(!indexer.indexed_targets().any(|t| skipped.contains(t)));
            }

            let reader = puffin.reader(&index_id).await.unwrap();
            for (column_id, sensitive, column) in [
                (1, true, texts.map(|t| t.0)),
                (2, false, texts.map(|t| t.1)),
            ] {
                let key = format!(
                    "{INDEX_BLOB_TYPE_NATIVE}-{}",
                    IndexTarget::ColumnId(column_id).encode()
                );
                let blob = match reader.blob(&key).await {
                    Ok(blob) => blob,
                    Err(err) if err.is_blob_not_found() => {
                        assert!(column_id == 1 && !wide_indexed, "missing blob {key}");
                        continue;
                    }
                    Err(err) => panic!("{err}"),
                };
                assert!(column_id != 1 || wide_indexed);
                let source = blob.reader().await.unwrap();
                let index = NativeIndexReader::open(&source, texts.len()).await.unwrap();
                let mut truth = BTreeMap::<String, roaring::RoaringBitmap>::new();
                for (row, text) in column.iter().enumerate() {
                    let text = text.unwrap_or_default();
                    let text = if sensitive {
                        text.to_string()
                    } else {
                        text.to_lowercase()
                    };
                    for token in common_base::term_token::tokenize(&text) {
                        truth.entry(token.into()).or_default().insert(row as u32);
                    }
                }
                for (term, rows) in truth {
                    assert_eq!(index.find(&term).await.unwrap(), rows, "{key} {term}");
                }
            }
        }
    }

    #[tokio::test]
    async fn test_fulltext_bloom_shared_memory_spills() {
        let dir = common_test_util::temp_dir::create_temp_dir("shared_fulltext_memory");
        let metadata = mock_region_metadata(FulltextBackend::Bloom);
        let manager = new_intm_mgr(dir.path().to_string_lossy()).await;
        let mut indexer = FulltextIndexer::new(
            &FileId::random(),
            &manager,
            &metadata,
            false,
            2 * 1024 * 1024,
        )
        .await
        .unwrap()
        .unwrap();
        // Each target stays below 2 MB on its own; together they exceed the
        // shared threshold and must spill finalized Bloom filters to disk.
        for creator in indexer.creators.values_mut() {
            for row in 0..20_000 {
                creator
                    .inner
                    .push_text(&format!("row{row}"), &creator.target)
                    .await
                    .unwrap();
            }
        }
        let mut directories = vec![dir.path().join("__intm")];
        let mut spilled = Vec::new();
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    directories.push(entry.path());
                } else {
                    spilled.push(entry.path());
                }
            }
        }
        assert!(
            !spilled.is_empty(),
            "combined memory usage must trigger spilling"
        );
        indexer.abort().await.unwrap();
        assert!(spilled.iter().all(|path| !path.exists()));
    }

    #[tokio::test]
    async fn test_fulltext_index_basic_case_sensitive() {
        for backend in [FulltextBackend::Bloom, FulltextBackend::Tantivy] {
            let applier_factory = build_fulltext_applier_factory(
                backend,
                "test_fulltext_index_basic_case_sensitive_",
                &[
                    (Some("hello"), None, None),
                    (Some("world"), None, None),
                    (None, None, None),
                    (Some("Hello, World"), None, None),
                ],
            )
            .await;

            let row_ids = applier_factory(
                vec![(1, vec![(false, "hello")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([0])));

            let row_ids = applier_factory(
                vec![(1, vec![(false, "hello")])],
                Some(BitVec::from_slice(&[0b1110])), // row 0 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([])));

            let row_ids = applier_factory(
                vec![(1, vec![(true, "hello")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, None);

            let row_ids = applier_factory(
                vec![(1, vec![(false, "world")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([1])));

            let row_ids = applier_factory(
                vec![(1, vec![(false, "world")])],
                Some(BitVec::from_slice(&[0b1101])), // row 1 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([])));

            let row_ids = applier_factory(
                vec![(1, vec![(true, "world")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, None);

            let row_ids = applier_factory(
                vec![(1, vec![(false, "Hello")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(1, vec![(false, "Hello")])],
                Some(BitVec::from_slice(&[0b0111])), // row 3 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([])));

            let row_ids = applier_factory(
                vec![(1, vec![(true, "Hello")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, None);

            let row_ids = applier_factory(
                vec![(1, vec![(false, "Hello, World")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(1, vec![(false, "Hello, World")])],
                Some(BitVec::from_slice(&[0b0111])), // row 3 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([])));

            let row_ids = applier_factory(
                vec![(1, vec![(true, "Hello, World")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, None);
        }
    }

    #[tokio::test]
    async fn test_fulltext_index_basic_case_insensitive() {
        for backend in [FulltextBackend::Bloom, FulltextBackend::Tantivy] {
            let applier_factory = build_fulltext_applier_factory(
                backend,
                "test_fulltext_index_basic_case_insensitive_",
                &[
                    (None, Some("hello"), None),
                    (None, None, None),
                    (None, Some("world"), None),
                    (None, Some("Hello, World"), None),
                ],
            )
            .await;

            let row_ids = applier_factory(
                vec![(2, vec![(false, "hello")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([0, 3])));

            let row_ids = applier_factory(
                vec![(2, vec![(false, "hello")])],
                Some(BitVec::from_slice(&[0b1110])), // row 0 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(2, vec![(false, "world")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([2, 3])));

            let row_ids = applier_factory(
                vec![(2, vec![(false, "world")])],
                Some(BitVec::from_slice(&[0b1011])), // row 2 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(2, vec![(false, "Hello")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([0, 3])));

            let row_ids = applier_factory(
                vec![(2, vec![(false, "Hello")])],
                Some(BitVec::from_slice(&[0b0111])), // row 3 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([0])));

            let row_ids = applier_factory(
                vec![(2, vec![(false, "World")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([2, 3])));

            let row_ids = applier_factory(
                vec![(2, vec![(false, "World")])],
                Some(BitVec::from_slice(&[0b0111])), // row 3 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([2])));

            let row_ids = applier_factory(
                vec![(2, vec![(true, "hello")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([0, 3])));
        }
    }

    #[tokio::test]
    async fn test_native_drops_original_case_terms_after_irregular_lowercase() {
        let mask = || Some(BitVec::from_slice(&[0b11]));
        // `\u{212A}error` holds the word `error`, but lowercases to the single
        // word `kerror`, which is all the lowercased index stores.
        let apply = build_fulltext_applier_factory(
            FulltextBackend::Tantivy,
            "test_native_irregular_lowercase_",
            &[
                (None, Some("\u{212A}error"), None),
                (None, Some("ok"), None),
            ],
        )
        .await;
        assert_eq!(apply(vec![(2, vec![(false, "error")])], mask()).await, None);
        assert_eq!(
            apply(vec![(2, vec![(true, "kerror")])], mask()).await,
            Some(rows([0]))
        );

        let apply = build_fulltext_applier_factory(
            FulltextBackend::Tantivy,
            "test_native_regular_lowercase_",
            &[(None, Some("Error"), None), (None, Some("ok"), None)],
        )
        .await;
        assert_eq!(
            apply(vec![(2, vec![(false, "error")])], mask()).await,
            Some(rows([0]))
        );
    }

    #[tokio::test]
    async fn test_fulltext_index_basic_chinese() {
        for backend in [FulltextBackend::Bloom, FulltextBackend::Tantivy] {
            let applier_factory = build_fulltext_applier_factory(
                backend,
                "test_fulltext_index_basic_chinese_",
                &[
                    (None, None, Some("你好")),
                    (None, None, None),
                    (None, None, Some("世界")),
                    (None, None, Some("你好，世界")),
                ],
            )
            .await;

            let row_ids = applier_factory(
                vec![(3, vec![(false, "你好")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([0, 3])));

            let row_ids = applier_factory(
                vec![(3, vec![(false, "你好")])],
                Some(BitVec::from_slice(&[0b1110])), // row 0 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(3, vec![(false, "世界")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([2, 3])));

            let row_ids = applier_factory(
                vec![(3, vec![(false, "世界")])],
                Some(BitVec::from_slice(&[0b1011])), // row 2 is filtered out
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));
        }
    }

    #[tokio::test]
    async fn test_fulltext_index_multi_terms_case_sensitive() {
        for backend in [FulltextBackend::Bloom, FulltextBackend::Tantivy] {
            let applier_factory = build_fulltext_applier_factory(
                backend,
                "test_fulltext_index_multi_terms_case_sensitive_",
                &[
                    (Some("Hello"), None, None),
                    (Some("World"), None, None),
                    (None, None, None),
                    (Some("Hello, World"), None, None),
                ],
            )
            .await;

            let row_ids = applier_factory(
                vec![(1, vec![(false, "hello"), (false, "world")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([])));

            let row_ids = applier_factory(
                vec![(1, vec![(false, "Hello"), (false, "World")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(1, vec![(true, "Hello"), (false, "World")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([1, 3])));

            let row_ids = applier_factory(
                vec![(1, vec![(false, "Hello"), (true, "World")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([0, 3])));

            let row_ids = applier_factory(
                vec![(1, vec![(true, "Hello"), (true, "World")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, None);
        }
    }

    #[tokio::test]
    async fn test_fulltext_index_multi_terms_case_insensitive() {
        for backend in [FulltextBackend::Bloom, FulltextBackend::Tantivy] {
            let applier_factory = build_fulltext_applier_factory(
                backend,
                "test_fulltext_index_multi_terms_case_insensitive_",
                &[
                    (None, Some("hello"), None),
                    (None, None, None),
                    (None, Some("world"), None),
                    (None, Some("Hello, World"), None),
                ],
            )
            .await;

            let row_ids = applier_factory(
                vec![(2, vec![(false, "hello"), (false, "world")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(2, vec![(true, "hello"), (false, "world")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(2, vec![(false, "hello"), (true, "world")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(2, vec![(true, "hello"), (true, "world")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));
        }
    }

    #[tokio::test]
    async fn test_fulltext_index_multi_columns() {
        for backend in [FulltextBackend::Bloom, FulltextBackend::Tantivy] {
            let applier_factory = build_fulltext_applier_factory(
                backend,
                "test_fulltext_index_multi_columns_",
                &[
                    (Some("Hello"), None, Some("你好")),
                    (Some("World"), Some("world"), None),
                    (None, Some("World"), Some("世界")),
                    (
                        Some("Hello, World"),
                        Some("Hello, World"),
                        Some("你好，世界"),
                    ),
                ],
            )
            .await;

            let row_ids = applier_factory(
                vec![
                    (1, vec![(false, "Hello")]),
                    (2, vec![(false, "world")]),
                    (3, vec![(false, "你好")]),
                ],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([3])));

            let row_ids = applier_factory(
                vec![(1, vec![(false, "World")]), (2, vec![(false, "World")])],
                Some(BitVec::from_slice(&[0b1111])),
            )
            .await;
            assert_eq!(row_ids, Some(rows([1, 3])));
        }
    }
}
