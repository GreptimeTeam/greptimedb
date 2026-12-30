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

use std::sync::Arc;

use common_error::ext::BoxedError;
use common_telemetry::warn;
use index::target::IndexTarget;
use puffin::puffin_manager::{PuffinManager, PuffinWriter};

use crate::sst::file::{JsonPathIndexSkip, RegionFileId, RegionIndexId};
use crate::sst::index::puffin_manager::SstPuffinWriter;
use crate::sst::index::statistics::ByteCount;
use crate::sst::index::{IndexOutput, Indexer};

impl Indexer {
    pub(crate) async fn do_finish(&mut self) -> IndexOutput {
        self.dense_pk_decoder = None;
        if self.is_empty() && self.preserve.is_none() {
            return IndexOutput::default();
        }
        let Some(mut writer) = self.build_puffin_writer().await else {
            self.do_abort().await;
            return IndexOutput::default();
        };
        // From here the object may exist, so a build that publishes no descriptor still
        // owns the cleanup even when closing the writer fails.
        let unfinished = || IndexOutput {
            puffin_created: true,
            ..Default::default()
        };
        let mut output = unfinished();
        while !self.creators.is_empty() {
            let mut active = self.creators.remove(0);
            match active.creator.finish(&mut writer).await {
                Ok(entries) => {
                    if let Err(err) = entries.iter().try_for_each(|entry| entry.validate()) {
                        warn!(err; "Invalid index completion, region_id: {}, file_id: {}", self.region_id, self.file_id);
                        self.failure.get_or_insert_with(|| Arc::new(err));
                        drop(active);
                        self.do_abort().await;
                        return unfinished();
                    }
                    for target in active.creator.skipped_targets() {
                        for kind in &active.kinds {
                            self.skipped.push((*kind, target.clone()));
                        }
                    }
                    output.entries.extend(entries);
                }
                Err(err) => {
                    if active.is_builtin() && cfg!(any(test, feature = "test")) {
                        panic!("Failed to finish index: {err:?}");
                    }
                    warn!(err; "Failed to finish index, region_id: {}, file_id: {}, kinds: {:?}", self.region_id, self.file_id, active.kinds);
                    self.record_failure(err);
                    drop(active);
                    self.do_abort().await;
                    return unfinished();
                }
            }
        }
        // A JSON path skip is not recorded: path skips satisfy any backend, so a
        // later switch to Bloom would leave the path unindexed.
        let mut skips: Vec<_> = self
            .skipped
            .iter()
            .filter_map(|(kind, target)| match target {
                IndexTarget::ColumnId(column_id) => Some(JsonPathIndexSkip {
                    column_id: *column_id,
                    path: Vec::new(),
                    index_type: kind.index_type(),
                }),
                IndexTarget::JsonPath(_) | IndexTarget::JsonPathSet(_) => None,
            })
            .collect();
        // Rebuilds compare skip lists in order, and creators report targets unordered.
        skips.sort_unstable_by_key(|skip| (skip.column_id, skip.index_type));
        if output.entries.is_empty() && self.preserve.is_none() {
            // Every target was skipped: publish the skips without a Puffin file.
            drop(writer);
            self.do_abort().await;
            output.json_path_index_skips = skips;
            return output;
        }
        if let Some((source, id)) = self.preserve.take()
            && let Err(err) = writer.copy_blobs_from(&id, source.file_accessor()).await
        {
            self.record_failure(BoxedError::new(err));
            drop(writer);
            self.do_abort().await;
            return unfinished();
        }
        self.do_prune_intm_sst_dir().await;
        output.file_size = self.do_finish_puffin_writer(writer).await;
        if output.file_size == 0 {
            // The close failed but the object may be durable; drop the entries so no
            // descriptor is published, and let the caller remove the object.
            return unfinished();
        }
        output.version = self.index_version;
        output.json_path_index_skips = skips;
        output
    }

    async fn build_puffin_writer(&mut self) -> Option<SstPuffinWriter> {
        let puffin_manager = self.puffin_manager.clone()?;

        let err = match puffin_manager
            .writer(&RegionIndexId::new(
                RegionFileId::new(self.physical_region_id, self.file_id),
                self.index_version,
            ))
            .await
        {
            Ok(writer) => return Some(writer),
            Err(err) => err,
        };

        if cfg!(any(test, feature = "test")) {
            panic!(
                "Failed to create puffin writer, region_id: {}, file_id: {}, err: {:?}",
                self.region_id, self.file_id, err
            );
        } else {
            warn!(
                err; "Failed to create puffin writer, region_id: {}, file_id: {}",
                self.region_id, self.file_id,
            );
        }

        self.record_failure(BoxedError::new(err));
        None
    }

    async fn do_finish_puffin_writer(&mut self, writer: SstPuffinWriter) -> ByteCount {
        let err = match writer.finish().await {
            Ok(size) => return size,
            Err(err) => err,
        };

        // Use the production best-effort path in tests as well, so injected
        // close failures can verify that no index descriptors are published.
        warn!(
            err; "Failed to finish puffin writer, region_id: {}, file_id: {}",
            self.region_id, self.file_id,
        );

        self.record_failure(BoxedError::new(err));
        0
    }

    pub(crate) async fn do_prune_intm_sst_dir(&mut self) {
        if let Some(manager) = self.intermediate_manager.take()
            && let Err(e) = manager.prune_sst_dir(&self.region_id, &self.file_id).await
        {
            warn!(e; "Failed to prune intermediate SST directory, region_id: {}, file_id: {}", self.region_id, self.file_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use common_error::ext::BoxedError;
    use datatypes::arrow::record_batch::RecordBatch;
    use index::target::IndexTarget;
    use object_store::ObjectStore;
    use object_store::services::Memory;
    use store_api::region_request::PathType;
    use store_api::storage::{FileId, RegionId};

    use super::*;
    use crate::access_layer::RegionFilePathFactory;
    use crate::read::Batch;
    use crate::sst::index::handler::IndexCreator;
    use crate::sst::index::kind::IndexKind;
    use crate::sst::index::puffin_manager::PuffinManagerFactory;
    use crate::sst::index::{CompletedEntry, TYPE_BLOOM_FILTER_INDEX};

    struct SkippedCreator;

    #[async_trait::async_trait]
    impl IndexCreator for SkippedCreator {
        async fn update(&mut self, _batch: &mut Batch) -> Result<(), BoxedError> {
            Ok(())
        }

        async fn update_flat(&mut self, _batch: &RecordBatch) -> Result<(), BoxedError> {
            Ok(())
        }

        async fn finish(
            &mut self,
            _writer: &mut SstPuffinWriter,
        ) -> Result<Vec<CompletedEntry>, BoxedError> {
            Ok(Vec::new())
        }

        async fn abort(&mut self) -> Result<(), BoxedError> {
            Ok(())
        }

        fn memory_usage(&self) -> usize {
            0
        }

        fn skipped_targets(&self) -> Vec<IndexTarget> {
            vec![
                IndexTarget::JsonPathSet(7),
                IndexTarget::new_json_path(7, vec!["missing".into()]).unwrap(),
                IndexTarget::ColumnId(8),
            ]
        }
    }

    #[tokio::test]
    async fn test_skipped_path_set_is_not_persisted_as_a_column_skip() {
        let (_dir, factory) = PuffinManagerFactory::new_for_test_async("finish_path_set").await;
        let store = ObjectStore::new(Memory::default()).unwrap();
        let manager = factory.build(
            store,
            RegionFilePathFactory::new("table0".into(), PathType::Bare),
        );
        let region_id = RegionId::new(1, 1);
        let mut indexer = Indexer {
            file_id: FileId::random(),
            region_id,
            physical_region_id: region_id,
            puffin_manager: Some(manager),
            ..Default::default()
        };
        indexer.push_creator(
            vec![IndexKind::Bloom],
            Box::new(SkippedCreator),
            None,
            TYPE_BLOOM_FILTER_INDEX,
        );
        let output = indexer.finish().await;
        assert_eq!(indexer.skipped.len(), 3);
        assert!(
            indexer
                .skipped
                .contains(&(IndexKind::Bloom, IndexTarget::JsonPathSet(7)))
        );
        assert_eq!(
            output.json_path_index_skips,
            vec![JsonPathIndexSkip {
                column_id: 8,
                path: Vec::new(),
                index_type: IndexKind::Bloom.index_type(),
            }]
        );
    }
}
