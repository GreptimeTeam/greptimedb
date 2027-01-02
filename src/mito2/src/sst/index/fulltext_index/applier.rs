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

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::iter;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use common_base::range_read::{Metadata, RangeReader};
use common_base::term_token::{
    extract_like_probes, extract_regex_probes, extract_term_probes, has_whole_edge_tokens,
    is_token_before_cjk_bigrams, tokenize,
};
use common_base::tokenizer::{
    TokenFunction, TokenMatch, Tokenizer, tokenizer as registered_tokenizer,
};
use common_telemetry::{tracing, warn};
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::{FulltextBackend, FulltextOptions};
use index::bloom_filter::applier::{BloomFilterApplier, InListPredicate};
use index::bloom_filter::reader::{BloomFilterReadMetrics, BloomFilterReaderImpl};
use index::fulltext_index::Config;
use index::fulltext_index::error::{Error as IndexError, Result as IndexResult};
use index::fulltext_index::native::{NativeIndexReader, PhraseRows, is_indexed_term};
use index::target::IndexTarget;
use object_store::ObjectStore;
use puffin::puffin_manager::cache::PuffinMetadataCacheRef;
use puffin::puffin_manager::file_key::PuffinFileKey;
use puffin::puffin_manager::{GuardWithMetadata, PuffinManager, PuffinReader};
use roaring::RoaringBitmap;
use snafu::ResultExt;
use store_api::metadata::RegionMetadata;
use store_api::region_request::PathType;
use store_api::storage::ColumnId;

use crate::access_layer::{RegionFilePathFactory, WriteCachePathProvider};
use crate::cache::file_cache::{FileCacheRef, FileType, IndexKey};
use crate::cache::index::bloom_filter_index::{
    BloomFilterIndexCacheRef, CachedBloomFilterIndexBlobReader, CachedFulltextNativeReader, Tag,
};
use crate::error::{
    ApplyBloomFilterIndexSnafu, ApplyFulltextIndexSnafu, MetadataSnafu, PuffinBuildReaderSnafu,
    PuffinReadBlobSnafu, Result,
};
use crate::metrics::INDEX_APPLY_ELAPSED;
use crate::sst::file::{FileMeta, IndexType, RegionIndexId};
use crate::sst::index::column::fulltext_target_options;
use crate::sst::index::fulltext_index::applier::builder::{
    FulltextRequest, OrBranchLeaf, TokenQuery,
};
use crate::sst::index::fulltext_index::{
    FULLTEXT_NATIVE_VERSION, INDEX_BLOB_TYPE_BLOOM, INDEX_BLOB_TYPE_BLOOM_V2,
    INDEX_BLOB_TYPE_NATIVE, native_tokenizer_blob_type,
};
use crate::sst::index::puffin_manager::{
    PuffinManagerFactory, SstPuffinBlob, SstPuffinManager, SstPuffinReader,
};
use crate::sst::index::{TYPE_FULLTEXT_INDEX, trigger_index_background_download};

pub mod builder;

/// Metrics for tracking fulltext index apply operations.
#[derive(Default, Clone)]
pub struct FulltextIndexApplyMetrics {
    /// Total time spent applying the index.
    pub apply_elapsed: std::time::Duration,
    /// Number of blob cache misses.
    pub blob_cache_miss: usize,
    /// Metrics for bloom filter reads.
    pub bloom_filter_read_metrics: BloomFilterReadMetrics,
}

impl std::fmt::Debug for FulltextIndexApplyMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            apply_elapsed,
            blob_cache_miss,
            bloom_filter_read_metrics,
        } = self;

        if self.is_empty() {
            return write!(f, "{{}}");
        }
        write!(f, "{{")?;

        write!(f, "\"apply_elapsed\":\"{:?}\"", apply_elapsed)?;

        if *blob_cache_miss > 0 {
            write!(f, ", \"blob_cache_miss\":{}", blob_cache_miss)?;
        }
        write!(
            f,
            ", \"bloom_filter_read_metrics\":{:?}",
            bloom_filter_read_metrics
        )?;

        write!(f, "}}")
    }
}

impl FulltextIndexApplyMetrics {
    /// Returns true if the metrics are empty (contain no meaningful data).
    pub fn is_empty(&self) -> bool {
        self.apply_elapsed.is_zero()
    }

    /// Merges another metrics into this one.
    pub fn merge_from(&mut self, other: &Self) {
        self.apply_elapsed += other.apply_elapsed;
        self.blob_cache_miss += other.blob_cache_miss;
        self.bloom_filter_read_metrics
            .merge_from(&other.bloom_filter_read_metrics);
    }
}

/// `FulltextIndexApplier` is responsible for applying fulltext index to the provided SST files
pub struct FulltextIndexApplier {
    /// Requests to be applied.
    requests: Arc<BTreeMap<IndexTarget, FulltextRequest>>,

    /// Expected fulltext settings from the current schema.
    expected_options: BTreeMap<IndexTarget, FulltextOptions>,

    /// The source of the index.
    index_source: IndexSource,

    /// Cache for bloom filter index.
    bloom_filter_index_cache: Option<BloomFilterIndexCacheRef>,
}

pub type FulltextIndexApplierRef = Arc<FulltextIndexApplier>;

/// A native blob read directly or through the page cache.
enum NativeSource<R> {
    Direct(R),
    Cached(CachedFulltextNativeReader<R>),
}

#[async_trait]
impl<R: RangeReader> RangeReader for NativeSource<R> {
    async fn metadata(&self) -> std::io::Result<Metadata> {
        match self {
            Self::Direct(reader) => reader.metadata().await,
            Self::Cached(reader) => reader.metadata().await,
        }
    }

    async fn read(&self, range: Range<u64>) -> std::io::Result<Bytes> {
        match self {
            Self::Direct(reader) => reader.read(range).await,
            Self::Cached(reader) => reader.read(range).await,
        }
    }
}

impl FulltextIndexApplier {
    /// Creates a new `FulltextIndexApplier`.
    pub fn new(
        table_dir: String,
        path_type: PathType,
        store: ObjectStore,
        requests: BTreeMap<IndexTarget, FulltextRequest>,
        puffin_manager_factory: PuffinManagerFactory,
        metadata: &RegionMetadata,
    ) -> Self {
        let expected_options = requests
            .keys()
            .filter_map(|target| {
                fulltext_target_options(metadata, target)
                    .inspect_err(|err| warn!(err; "Failed to resolve expected fulltext options for {target:?}"))
                    .ok()
                    .flatten()
                    .map(|options| (target.clone(), options))
            })
            .collect();
        let requests = Arc::new(requests);
        let index_source = IndexSource::new(table_dir, path_type, puffin_manager_factory, store);

        Self {
            requests,
            expected_options,
            index_source,
            bloom_filter_index_cache: None,
        }
    }

    /// Keeps the targets whose column in this SST has the type the index needs
    /// and whose recorded index, if any, has the expected backend.
    /// Returns `None` when no compatible request remains for this SST.
    pub fn compatible_requests_for_sst(
        &self,
        metadata: &RegionMetadata,
        file: &FileMeta,
    ) -> Option<Arc<BTreeMap<IndexTarget, FulltextRequest>>> {
        if self
            .requests
            .keys()
            .all(|target| self.is_target_compatible(metadata, file, target))
        {
            return Some(self.requests.clone());
        }
        let requests: BTreeMap<_, _> = self
            .requests
            .iter()
            .filter(|(target, _)| self.is_target_compatible(metadata, file, target))
            .map(|(target, request)| (target.clone(), request.clone()))
            .collect();
        if requests.is_empty() {
            return None;
        }
        Some(Arc::new(requests))
    }

    /// Sets the file cache.
    pub fn with_file_cache(
        mut self,
        file_cache: Option<FileCacheRef>,
        download_on_miss: bool,
    ) -> Self {
        self.index_source
            .set_file_cache(file_cache, download_on_miss);
        self
    }

    /// Sets the puffin metadata cache.
    pub fn with_puffin_metadata_cache(
        mut self,
        puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
    ) -> Self {
        self.index_source
            .set_puffin_metadata_cache(puffin_metadata_cache);
        self
    }

    /// Sets the bloom filter cache.
    pub fn with_bloom_filter_cache(
        mut self,
        bloom_filter_index_cache: Option<BloomFilterIndexCacheRef>,
    ) -> Self {
        self.bloom_filter_index_cache = bloom_filter_index_cache;
        self
    }

    fn is_target_compatible(
        &self,
        metadata: &RegionMetadata,
        file: &FileMeta,
        target: &IndexTarget,
    ) -> bool {
        let Some(expected) = self.expected_options.get(target) else {
            return false;
        };
        // A rebuild doesn't update the Parquet metadata, so check only the
        // column type here. The expected backend picks the blob, and index
        // readers use that blob's own config.
        let data_type = |id| {
            metadata
                .column_by_id(id)
                .map(|column| &column.column_schema.data_type)
        };
        let (column_id, json_path, type_ok) = match target {
            IndexTarget::ColumnId(id) => (
                *id,
                None,
                data_type(*id).is_some_and(ConcreteDataType::is_string),
            ),
            IndexTarget::JsonPath(path) => (
                path.column_id(),
                Some(path.path()),
                data_type(path.column_id()).is_some_and(ConcreteDataType::is_json2),
            ),
        };
        // A recorded format version tells the blob type without reading the
        // Puffin file, which a missing blob would download for nothing. Version
        // 0 is not recorded, so the blob is probed.
        let other_backend = file.indexes.iter().any(|index| {
            index.column_id == column_id
                && index.json_path.as_deref() == json_path
                && index.created_indexes.contains(&IndexType::FulltextIndex)
                && index.fulltext_bloom_version != 0
                && (index.fulltext_bloom_version == FULLTEXT_NATIVE_VERSION)
                    != (expected.backend == FulltextBackend::Tantivy)
        });
        type_ok && !other_backend
    }
}

impl FulltextIndexApplier {
    /// Applies coarse-grained fulltext index to the specified SST file.
    /// Returns (row group id -> ranges) that match the queries.
    ///
    /// Row group id existing in the returned result means that the row group is searched.
    /// Empty ranges means that the row group is searched but no rows are found.
    ///
    /// # Arguments
    /// * `file_id` - The region file ID to apply predicates to
    /// * `file_size_hint` - Optional hint for file size to avoid extra metadata reads
    /// * `row_groups` - Iterator of row group lengths and whether to search in the row group
    /// * `requests` - Compatible requests for this SST
    /// * `metrics` - Optional mutable reference to collect metrics on demand
    #[allow(clippy::type_complexity)]
    #[tracing::instrument(
        skip_all,
        fields(file_id = %file_id)
    )]
    pub async fn apply_coarse(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        row_groups: impl Iterator<Item = (usize, bool)>,
        requests: &BTreeMap<IndexTarget, FulltextRequest>,
        mut metrics: Option<&mut FulltextIndexApplyMetrics>,
    ) -> Result<Option<Vec<(usize, Vec<Range<usize>>)>>> {
        let apply_start = Instant::now();

        let mut file_rows = 0;
        let (input, mut output) =
            Self::init_coarse_output(row_groups.inspect(|(len, _)| file_rows += len));
        let mut applied = false;

        for (target, request) in requests.iter() {
            if request.terms.is_empty()
                && request.likes.is_empty()
                && request.regexes.is_empty()
                && request.or_groups.is_empty()
                && request.phrases.is_empty()
            {
                continue;
            }

            let options = self.expected_options.get(target);
            let native = options.is_some_and(|options| options.backend == FulltextBackend::Tantivy);
            let tokenizer = options.and_then(|options| options.tokenizer.as_deref());
            applied |= if let Some(tokenizer) = tokenizer {
                self.apply_tokenizer_one_column(
                    file_id,
                    file_size_hint,
                    file_rows,
                    target,
                    tokenizer,
                    &request.phrases,
                    &mut output,
                    metrics.as_deref_mut(),
                )
                .await?
            } else if native {
                self.apply_native_one_column(
                    file_id,
                    file_size_hint,
                    file_rows,
                    target,
                    request,
                    &mut output,
                    metrics.as_deref_mut(),
                )
                .await?
            } else {
                self.apply_coarse_one_column(
                    file_id,
                    file_size_hint,
                    target,
                    request,
                    &mut output,
                    metrics.as_deref_mut(),
                )
                .await?
            };
        }

        if !applied {
            return Ok(None);
        }

        Self::adjust_coarse_output(input, &mut output);

        // Record elapsed time to histogram and collect metrics if requested
        let elapsed = apply_start.elapsed();
        INDEX_APPLY_ELAPSED
            .with_label_values(&[TYPE_FULLTEXT_INDEX])
            .observe(elapsed.as_secs_f64());

        if let Some(m) = metrics {
            m.apply_elapsed += elapsed;
        }

        Ok(Some(output))
    }

    async fn apply_coarse_one_column(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        target: &IndexTarget,
        request: &FulltextRequest,
        output: &mut [(usize, Vec<Range<usize>>)],
        mut metrics: Option<&mut FulltextIndexApplyMetrics>,
    ) -> Result<bool> {
        let target_key = target.encode();
        let blob_keys = [INDEX_BLOB_TYPE_BLOOM, INDEX_BLOB_TYPE_BLOOM_V2]
            .map(|blob_type| format!("{blob_type}-{target_key}"));
        let Some((key_index, file_key, reader)) = self
            .index_source
            .blob(file_id, &blob_keys, file_size_hint, metrics.as_deref_mut())
            .await?
        else {
            return Ok(false);
        };
        let before_cjk_bigrams = key_index == 1;
        let config =
            Config::from_blob_metadata(reader.metadata()).context(ApplyFulltextIndexSnafu)?;

        let predicates = Self::request_to_predicates(request, &config, before_cjk_bigrams);
        if predicates.is_empty() {
            // Nothing to prune with, so skip the bloom filter read of this column.
            return Ok(false);
        }

        let range_reader = reader.reader().await.context(PuffinBuildReaderSnafu)?;
        let reader = if let Some(bloom_filter_cache) = &self.bloom_filter_index_cache {
            let blob_size = range_reader
                .metadata()
                .await
                .context(MetadataSnafu)?
                .content_length;
            let reader = CachedBloomFilterIndexBlobReader::new(
                file_key,
                target.clone(),
                Tag::Fulltext,
                blob_size,
                BloomFilterReaderImpl::new(range_reader),
                bloom_filter_cache.clone(),
            );
            Box::new(reader) as _
        } else {
            Box::new(BloomFilterReaderImpl::new(range_reader)) as _
        };

        let mut applier = BloomFilterApplier::new(reader)
            .await
            .context(ApplyBloomFilterIndexSnafu)?;
        let mut row_groups = output.iter_mut().map(|(_, r)| r).collect::<Vec<_>>();
        applier
            .search_groups(
                &predicates,
                &mut row_groups,
                metrics.map(|m| &mut m.bloom_filter_read_metrics),
            )
            .await
            .context(ApplyBloomFilterIndexSnafu)?;

        Ok(true)
    }

    /// Narrows `output` to the rows the target's native postings allow. Returns
    /// `false` without pruning when the SST has no usable native blob for it.
    #[allow(clippy::too_many_arguments)]
    async fn apply_native_one_column(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        file_rows: usize,
        target: &IndexTarget,
        request: &FulltextRequest,
        output: &mut [(usize, Vec<Range<usize>>)],
        metrics: Option<&mut FulltextIndexApplyMetrics>,
    ) -> Result<bool> {
        // Files written before the native index, or whose data did not fit it,
        // have no such blob; they are scanned without pruning.
        let Some(source) = self
            .native_source_of(
                INDEX_BLOB_TYPE_NATIVE,
                file_id,
                file_size_hint,
                target,
                metrics,
            )
            .await?
        else {
            return Ok(false);
        };
        let rows = Self::native_rows(&source, file_rows, request).await;
        let rows = match rows {
            Ok(Some(rows)) => rows,
            Ok(None) => return Ok(false),
            // One bad frame makes every lookup of the target unreliable, so the
            // whole target is scanned instead.
            Err(err) if is_invalid_native_index(&err) => {
                warn!(err; "Ignore the invalid native fulltext index of {target:?} in {file_id}");
                return Ok(false);
            }
            Err(err) => return Err(err).context(ApplyFulltextIndexSnafu),
        };
        intersect_rows(&rows, output);
        Ok(true)
    }

    /// Narrows `output` by the target's postings of `tokenizer`, to rows that
    /// may match a call of every disjunction. A phrase the postings can't
    /// check by position prunes to the rows with all its tokens, and a
    /// disjunction with a call they can't decide is left out. Returns
    /// `false` without pruning when the tokenizer is not registered, the SST
    /// has no blob of it for the target, or no disjunction is left.
    #[allow(clippy::too_many_arguments)]
    async fn apply_tokenizer_one_column(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        file_rows: usize,
        target: &IndexTarget,
        tokenizer: &str,
        phrases: &[Vec<TokenQuery>],
        output: &mut [(usize, Vec<Range<usize>>)],
        metrics: Option<&mut FulltextIndexApplyMetrics>,
    ) -> Result<bool> {
        if phrases.is_empty() {
            return Ok(false);
        }
        let Some(tokens_of) = registered_tokenizer(tokenizer) else {
            return Ok(false);
        };
        let Some(source) = self
            .native_source_of(
                &native_tokenizer_blob_type(tokenizer),
                file_id,
                file_size_hint,
                target,
                metrics,
            )
            .await?
        else {
            return Ok(false);
        };
        let rows = Self::tokenizer_phrase_rows(&source, file_rows, &*tokens_of, phrases).await;
        let rows = match rows {
            Ok(Some(rows)) => rows,
            Ok(None) => return Ok(false),
            Err(err) if is_invalid_native_index(&err) => {
                warn!(err; "Ignore the invalid fulltext index of tokenizer '{tokenizer}' of {target:?} in {file_id}");
                return Ok(false);
            }
            Err(err) => return Err(err).context(ApplyFulltextIndexSnafu),
        };
        intersect_rows(&rows, output);
        Ok(true)
    }

    /// Returns the rows matching a call of every disjunction of `phrases`,
    /// or `None` if none of them can be decided. A disjunction with a call
    /// the postings can't decide is left out, since rows outside a decided
    /// disjunction can't match.
    async fn tokenizer_phrase_rows(
        source: &impl RangeReader,
        file_rows: usize,
        tokenizer: &dyn Tokenizer,
        phrases: &[Vec<TokenQuery>],
    ) -> IndexResult<Option<RoaringBitmap>> {
        let reader = NativeIndexReader::open(source, file_rows).await?;
        let mut rows: Option<RoaringBitmap> = None;
        'disjunctions: for disjunction in phrases {
            let mut found = RoaringBitmap::new();
            for call in disjunction {
                // The function is still evaluated on the selected rows, so a
                // superset only prunes less.
                let Some(call_rows) =
                    token_query_rows(&reader, tokenizer, call.kind, &call.literal, call.slop)
                        .await?
                else {
                    continue 'disjunctions;
                };
                found |= call_rows.into_rows();
            }
            let found = match rows.take() {
                Some(rows) => rows & found,
                None => found,
            };
            let empty = found.is_empty();
            rows = Some(found);
            if empty {
                break;
            }
        }
        Ok(rows)
    }

    /// Returns the rows of the file whose lowered text holds a term of every
    /// clause and no negative term. Each term is a lowercase native token or
    /// a phrase. Returns `None` when the file's postings can't prove
    /// them, including a phrase in a file without positions. With a token
    /// `function`, each term is its literal, decided by the postings of its
    /// tokenizer.
    #[allow(clippy::too_many_arguments)]
    pub async fn exact_term_rows(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        file_rows: usize,
        column_id: ColumnId,
        function: Option<&TokenFunction>,
        clauses: &[Vec<String>],
        negatives: &[String],
    ) -> Result<Option<RoaringBitmap>> {
        let target = IndexTarget::ColumnId(column_id);
        let (blob_type, tokens_of) = match function {
            Some(function) => {
                let Some(tokens_of) = registered_tokenizer(&function.tokenizer) else {
                    return Ok(None);
                };
                (
                    native_tokenizer_blob_type(&function.tokenizer),
                    Some((tokens_of, function.kind)),
                )
            }
            None => (INDEX_BLOB_TYPE_NATIVE.to_string(), None),
        };
        let Some(source) = self
            .native_source_of(&blob_type, file_id, file_size_hint, &target, None)
            .await?
        else {
            return Ok(None);
        };
        let tokens_of = tokens_of
            .as_ref()
            .map(|(tokenizer, kind)| (tokenizer.as_ref(), *kind));
        match Self::native_term_rows(&source, file_rows, tokens_of, clauses, negatives).await {
            Ok(rows) => Ok(rows),
            Err(err) if is_invalid_native_index(&err) => {
                warn!(err; "Ignore the invalid native fulltext index of {target:?} in {file_id}");
                Ok(None)
            }
            Err(err) => Err(err).context(ApplyFulltextIndexSnafu),
        }
    }

    async fn native_term_rows(
        source: &impl RangeReader,
        file_rows: usize,
        tokenizer: Option<(&dyn Tokenizer, TokenMatch)>,
        clauses: &[Vec<String>],
        negatives: &[String],
    ) -> IndexResult<Option<RoaringBitmap>> {
        let reader = NativeIndexReader::open(source, file_rows).await?;
        let term_rows = async |term: &str| match tokenizer {
            Some((tokenizer, kind)) => Ok(
                match token_query_rows(&reader, tokenizer, kind, term, 0).await? {
                    Some(PhraseRows::Exact(rows)) => Some(rows),
                    Some(PhraseRows::Superset(_)) | None => None,
                },
            ),
            None => Self::term_rows(&reader, term).await,
        };
        // A case-sensitive file holds the original tokens; `lower(column)`
        // would need every case variant of each term.
        if reader.case_sensitive() {
            return Ok(None);
        }
        // An unindexed term may be in rows its lookup misses. `phrase` checks
        // the words of a phrase.
        if tokenizer.is_none()
            && clauses
                .iter()
                .flatten()
                .chain(negatives)
                .any(|term| is_native_token(term) && !is_indexed_term(term))
        {
            return Ok(None);
        }
        let mut rows: Option<RoaringBitmap> = None;
        for clause in clauses {
            let mut hits = RoaringBitmap::new();
            for term in clause {
                let Some(term_rows) = term_rows(term).await? else {
                    return Ok(None);
                };
                hits |= term_rows;
            }
            let hits = match rows.take() {
                Some(rows) => rows & hits,
                None => hits,
            };
            if hits.is_empty() {
                return Ok(Some(hits));
            }
            rows = Some(hits);
        }
        // Without a positive clause the complement would include NULL rows.
        let Some(mut rows) = rows else {
            return Ok(None);
        };
        for term in negatives {
            let Some(term_rows) = term_rows(term).await? else {
                return Ok(None);
            };
            rows -= term_rows;
            if rows.is_empty() {
                break;
            }
        }
        Ok(Some(rows))
    }

    /// Returns the rows holding `term`, or `None` if it is a phrase the
    /// file's positions can't decide.
    async fn term_rows<R: RangeReader>(
        reader: &NativeIndexReader<'_, R>,
        term: &str,
    ) -> IndexResult<Option<RoaringBitmap>> {
        if is_native_token(term) {
            Ok(Some(reader.find(term).await?))
        } else {
            reader.phrase(term).await
        }
    }

    /// Opens the target's blob of `blob_type`, through the page cache when one
    /// is set.
    async fn native_source_of(
        &self,
        blob_type: &str,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        target: &IndexTarget,
        metrics: Option<&mut FulltextIndexApplyMetrics>,
    ) -> Result<Option<NativeSource<impl RangeReader + use<>>>> {
        let blob_key = format!("{blob_type}-{}", target.encode());
        let Some((_, file_key, blob)) = self
            .index_source
            .blob(file_id, &[blob_key], file_size_hint, metrics)
            .await?
        else {
            return Ok(None);
        };
        let source = blob.reader().await.context(PuffinBuildReaderSnafu)?;
        let Some(cache) = &self.bloom_filter_index_cache else {
            return Ok(Some(NativeSource::Direct(source)));
        };
        let blob_size = source
            .metadata()
            .await
            .context(MetadataSnafu)?
            .content_length;
        Ok(Some(NativeSource::Cached(CachedFulltextNativeReader::new(
            file_key,
            target.clone(),
            blob_size,
            source,
            cache.clone(),
        ))))
    }

    /// Returns the rows that can satisfy `request`, or `None` if no part of it
    /// can be looked up in the postings.
    async fn native_rows(
        source: &impl RangeReader,
        file_rows: usize,
        request: &FulltextRequest,
    ) -> IndexResult<Option<RoaringBitmap>> {
        let reader = NativeIndexReader::open(source, file_rows).await?;
        let lowered = !reader.case_sensitive();
        // A leaf on `lower(col)` needs lowercased tokens. A leaf on `col` needs
        // original tokens, which a lowercased file also holds, lowercased, when
        // lowercasing kept every token; its probe then finds a superset.
        let usable = |col_lowered: bool| {
            col_lowered == lowered || (!col_lowered && reader.lowercase_keeps_tokens())
        };
        let mut request = request.clone();
        request.terms.retain(|t| usable(t.col_lowered));
        request.likes.retain(|t| usable(t.col_lowered));
        request.regexes.retain(|t| usable(t.col_lowered));
        // A disjunction with an unusable leaf may hold rows no probe finds.
        request.or_groups.retain(|group| {
            group
                .iter()
                .flat_map(|branch| &branch.leaves)
                .all(|leaf| match leaf {
                    OrBranchLeaf::Term(t) => usable(t.col_lowered),
                    OrBranchLeaf::Like(t) => usable(t.col_lowered),
                })
        });
        let config = Config {
            case_sensitive: reader.case_sensitive(),
            ..Default::default()
        };
        let predicates = Self::request_to_predicates(&request, &config, false);
        if predicates.is_empty() {
            return Ok(None);
        }
        let mut rows: Option<RoaringBitmap> = None;
        // Each predicate is a disjunction of probes, and predicates are conjoined.
        for predicate in predicates {
            // An unindexed probe may still match rows the postings don't hold.
            if !predicate.list.iter().all(is_indexed_term) {
                continue;
            }
            let mut any = RoaringBitmap::new();
            for probe in &predicate.list {
                any |= reader.find(probe).await?;
            }
            match &mut rows {
                Some(rows) => *rows &= any,
                None => rows = Some(any),
            }
            if rows.as_ref().is_some_and(RoaringBitmap::is_empty) {
                break;
            }
        }
        Ok(rows)
    }

    /// Initializes the coarse output. Must call `adjust_coarse_output` after applying bloom filters.
    ///
    /// `row_groups` is a list of (row group length, whether to search).
    ///
    /// Returns (`input`, `output`):
    /// * `input` is a list of (row group index to search, row group range based on start of the file).
    /// * `output` is a list of (row group index to search, row group ranges based on start of the file).
    #[allow(clippy::type_complexity)]
    fn init_coarse_output(
        row_groups: impl Iterator<Item = (usize, bool)>,
    ) -> (Vec<(usize, Range<usize>)>, Vec<(usize, Vec<Range<usize>>)>) {
        // Calculates row groups' ranges based on start of the file.
        let mut input = Vec::with_capacity(row_groups.size_hint().0);
        let mut start = 0;
        for (i, (len, to_search)) in row_groups.enumerate() {
            let end = start + len;
            if to_search {
                input.push((i, start..end));
            }
            start = end;
        }

        // Initializes output with input ranges, but ranges are based on start of the file not the row group,
        // so we need to adjust them later.
        let output = input
            .iter()
            .map(|(i, range)| (*i, vec![range.clone()]))
            .collect::<Vec<_>>();

        (input, output)
    }

    /// Adjusts the coarse output. Makes the output ranges based on row group start.
    fn adjust_coarse_output(
        input: Vec<(usize, Range<usize>)>,
        output: &mut [(usize, Vec<Range<usize>>)],
    ) {
        // adjust ranges to be based on row group
        for ((_, output), (_, input)) in output.iter_mut().zip(input) {
            let start = input.start;
            for range in output.iter_mut() {
                range.start -= start;
                range.end -= start;
            }
        }
    }

    /// Converts terms, `LIKE` patterns, regex patterns and `OR` groups to predicates.
    ///
    /// Each term token, `LIKE` token or regex token becomes its own predicate, so
    /// those are conjoined.
    ///
    /// An `OR` group is distributed into CNF. A branch of several probes needs all of
    /// them, so `(a AND b) OR c` becomes `(a OR c) AND (b OR c)`: each clause holds one
    /// probe of every branch, which the bloom filter applier reads as a disjunction.
    ///
    /// `before_cjk_bigrams` keeps only the probes that blobs written before kana and
    /// Hangul runs were split into bigrams also store.
    fn request_to_predicates(
        request: &FulltextRequest,
        config: &Config,
        before_cjk_bigrams: bool,
    ) -> Vec<InListPredicate> {
        // Probes of a lowercased column come from lowercased text and are indexed as is;
        // a case-sensitive index has no tokens of the lowercased text.
        let probes = |col_lowered: bool, probes: Vec<String>| -> Vec<Vec<u8>> {
            let probes = probes
                .into_iter()
                .filter(|p| !before_cjk_bigrams || is_token_before_cjk_bigrams(p));
            match (col_lowered, config.case_sensitive) {
                (true, true) => vec![],
                (false, false) => probes.map(|p| p.to_lowercase().into_bytes()).collect(),
                _ => probes.map(String::into_bytes).collect(),
            }
        };
        let term_probes = request
            .terms
            .iter()
            .flat_map(|term| probes(term.col_lowered, extract_term_probes(&term.term)));
        let like_probes = request
            .likes
            .iter()
            .flat_map(|like| probes(like.col_lowered, extract_like_probes(&like.pattern)));
        let regex_probes = request
            .regexes
            .iter()
            .flat_map(|regex| probes(regex.col_lowered, extract_regex_probes(&regex.pattern)));

        // Predicates are conjoined, so a probe set repeated across them is redundant.
        let mut lists = HashSet::new();
        for probe in term_probes.chain(like_probes).chain(regex_probes) {
            lists.insert(iter::once(probe).collect::<BTreeSet<_>>());
        }
        'groups: for group in &request.or_groups {
            if group.is_empty() {
                continue;
            }
            let mut branches = Vec::with_capacity(group.len());
            for branch in group {
                let mut branch_probes = branch
                    .leaves
                    .iter()
                    .flat_map(|leaf| match leaf {
                        OrBranchLeaf::Term(term) => {
                            probes(term.col_lowered, extract_term_probes(&term.term))
                        }
                        OrBranchLeaf::Like(like) => {
                            probes(like.col_lowered, extract_like_probes(&like.pattern))
                        }
                    })
                    .collect::<Vec<_>>();
                branch_probes.sort();
                branch_probes.dedup();
                // A branch without a probe could still match a row group this
                // disjunction must keep, so the group prunes nothing instead.
                if branch_probes.is_empty() {
                    continue 'groups;
                }
                branches.push(branch_probes);
            }

            let exact_clauses = branches
                .iter()
                .try_fold(1usize, |clauses, branch| clauses.checked_mul(branch.len()));
            if !matches!(exact_clauses, Some(clauses) if clauses <= MAX_OR_GROUP_CLAUSES) {
                // One clause holding each branch's longest probe is one of the clauses
                // the exact product holds, so keeping only it prunes a subset of the
                // row groups the exact form prunes, never more.
                let mut clause = BTreeSet::new();
                for branch in &branches {
                    // Safety: branches hold no empty probe list.
                    let longest = branch.iter().max_by_key(|probe| probe.len()).unwrap();
                    clause.insert(longest.clone());
                }
                lists.insert(clause);
                continue;
            }

            let mut clauses = vec![BTreeSet::new()];
            for branch in &branches {
                if let [probe] = branch.as_slice() {
                    for clause in &mut clauses {
                        clause.insert(probe.clone());
                    }
                    continue;
                }
                let mut expanded = Vec::with_capacity(clauses.len() * branch.len());
                for clause in clauses {
                    for probe in branch {
                        let mut next = clause.clone();
                        next.insert(probe.clone());
                        expanded.push(next);
                    }
                }
                clauses = expanded;
            }
            lists.extend(clauses);
        }

        lists
            .into_iter()
            .map(|list| InListPredicate { list })
            .collect()
    }
}

/// Upper bound on the clauses one `OR` group may contribute to the CNF form.
///
/// A group with more combinations falls back to a single clause, which weakens
/// pruning but stays sound.
const MAX_OR_GROUP_CLAUSES: usize = 64;

fn is_invalid_native_index(err: &IndexError) -> bool {
    matches!(
        err,
        IndexError::InvalidNativeIndex { .. } | IndexError::DecodeNativeDirectory { .. }
    )
}

/// Keeps the parts of each searched row group's ranges that hold a row of
/// `rows`. Ranges are offsets from the start of the file.
fn intersect_rows(rows: &RoaringBitmap, output: &mut [(usize, Vec<Range<usize>>)]) {
    for (_, ranges) in output {
        let mut kept: Vec<Range<usize>> = Vec::new();
        for range in ranges.drain(..) {
            for row in rows.range(range.start as u32..range.end as u32) {
                let row = row as usize;
                match kept.last_mut() {
                    Some(last) if last.end == row => last.end += 1,
                    _ => kept.push(row..row + 1),
                }
            }
        }
        *ranges = kept;
    }
}

/// A blob found by [`IndexSource::blob`]: the position of its key, the file key and the blob.
type FoundBlob = (
    usize,
    PuffinFileKey<RegionIndexId>,
    GuardWithMetadata<SstPuffinBlob>,
);

/// The source of the index.
#[derive(Clone)]
struct IndexSource {
    table_dir: String,

    /// Path type for generating file paths.
    path_type: PathType,

    /// The puffin manager factory.
    puffin_manager_factory: PuffinManagerFactory,

    /// Managers keep backend identity resolution out of per-blob reads.
    remote_puffin_manager: SstPuffinManager,
    cached_puffin_manager: Option<SstPuffinManager>,

    /// Store responsible for accessing remote index files.
    remote_store: ObjectStore,

    /// Local file cache.
    file_cache: Option<FileCacheRef>,

    /// Whether a read that misses the file cache queues a download into it.
    download_on_miss: bool,

    /// The puffin metadata cache.
    puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
}

impl IndexSource {
    fn new(
        table_dir: String,
        path_type: PathType,
        puffin_manager_factory: PuffinManagerFactory,
        remote_store: ObjectStore,
    ) -> Self {
        let remote_puffin_manager = puffin_manager_factory.build(
            remote_store.clone(),
            RegionFilePathFactory::new(table_dir.clone(), path_type),
        );
        Self {
            table_dir,
            path_type,
            puffin_manager_factory,
            remote_puffin_manager,
            cached_puffin_manager: None,
            remote_store,
            file_cache: None,
            download_on_miss: false,
            puffin_metadata_cache: None,
        }
    }

    fn set_file_cache(&mut self, file_cache: Option<FileCacheRef>, download_on_miss: bool) {
        self.cached_puffin_manager = file_cache.as_ref().map(|cache| {
            self.puffin_manager_factory.build_cached(
                &self.remote_puffin_manager,
                cache.local_store(),
                WriteCachePathProvider::new(cache.clone()),
            )
        });
        self.file_cache = file_cache;
        self.download_on_miss = download_on_miss;
    }

    fn set_puffin_metadata_cache(&mut self, puffin_metadata_cache: Option<PuffinMetadataCacheRef>) {
        self.puffin_metadata_cache = puffin_metadata_cache;
    }

    /// Returns the first of `keys` present in the file, with its position in
    /// `keys`, from local cache or remote store. All keys are probed on one
    /// reader so the file metadata is read once.
    ///
    /// Returns `None` if no blob is found.
    async fn blob(
        &self,
        file_id: RegionIndexId,
        keys: &[String],
        file_size_hint: Option<u64>,
        metrics: Option<&mut FulltextIndexApplyMetrics>,
    ) -> Result<Option<FoundBlob>> {
        let (reader, fallbacked) = self.ensure_reader(file_id, file_size_hint).await?;

        // Track cache miss if fallbacked to remote
        if fallbacked && let Some(m) = metrics {
            m.blob_cache_miss += 1;
        }

        match Self::first_blob(&reader, keys).await {
            Ok(found) => Ok(found),
            Err(err) if fallbacked => Err(err).context(PuffinReadBlobSnafu),
            Err(err) => {
                warn!(err; "An unexpected error occurred while reading the cached index file. Fallback to remote index file.");
                let reader = self.build_remote(file_id, file_size_hint).await?;
                Self::first_blob(&reader, keys)
                    .await
                    .context(PuffinReadBlobSnafu)
            }
        }
    }

    async fn first_blob(
        reader: &SstPuffinReader,
        keys: &[String],
    ) -> puffin::error::Result<Option<FoundBlob>> {
        for (index, key) in keys.iter().enumerate() {
            match reader.blob(key).await {
                Ok(blob) => return Ok(Some((index, reader.file_key(), blob))),
                Err(err) if err.is_blob_not_found() => {}
                Err(err) => return Err(err),
            }
        }
        Ok(None)
    }

    /// Return reader and whether it is fallbacked to remote store.
    async fn ensure_reader(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
    ) -> Result<(SstPuffinReader, bool)> {
        match self.build_local_cache(file_id, file_size_hint).await {
            Ok(Some(r)) => Ok((r, false)),
            Ok(None) => Ok((self.build_remote(file_id, file_size_hint).await?, true)),
            Err(err) => Err(err),
        }
    }

    async fn build_local_cache(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
    ) -> Result<Option<SstPuffinReader>> {
        let (Some(file_cache), Some(puffin_manager)) =
            (&self.file_cache, &self.cached_puffin_manager)
        else {
            return Ok(None);
        };

        let index_key = IndexKey::new(
            file_id.region_id(),
            file_id.file_id(),
            FileType::Puffin(file_id.version),
        );
        if file_cache.get(index_key).await.is_none() {
            return Ok(None);
        };

        let puffin_manager = puffin_manager
            .clone()
            .with_puffin_metadata_cache(self.puffin_metadata_cache.clone());
        let reader = puffin_manager
            .reader(&file_id)
            .await
            .context(PuffinBuildReaderSnafu)?
            .with_file_size_hint(file_size_hint);
        Ok(Some(reader))
    }

    async fn build_remote(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
    ) -> Result<SstPuffinReader> {
        let path_factory = RegionFilePathFactory::new(self.table_dir.clone(), self.path_type);

        // Trigger background download if file cache and file size are available
        trigger_index_background_download(
            self.file_cache.as_ref().filter(|_| self.download_on_miss),
            &file_id,
            file_size_hint,
            &path_factory,
            &self.remote_store,
        );

        let puffin_manager = self
            .remote_puffin_manager
            .clone()
            .with_puffin_metadata_cache(self.puffin_metadata_cache.clone());

        let reader = puffin_manager
            .reader(&file_id)
            .await
            .context(PuffinBuildReaderSnafu)?
            .with_file_size_hint(file_size_hint);

        Ok(reader)
    }
}

/// A prefix of more terms is left to the scan, as reading the postings of
/// that many terms may cost more than the rows they rule out.
const MAX_PREFIX_TERMS: usize = 4096;

/// Returns the rows matching a call of a token function of `kind` with
/// `literal`, or `None` if the postings of its tokenizer can't bound them.
async fn token_query_rows<R: RangeReader>(
    reader: &NativeIndexReader<'_, R>,
    tokenizer: &dyn Tokenizer,
    kind: TokenMatch,
    literal: &str,
    slop: u32,
) -> IndexResult<Option<PhraseRows>> {
    match kind {
        TokenMatch::Phrase => {
            let tokens = tokenizer.tokens(literal);
            let terms: Vec<&str> = tokens.iter().map(AsRef::as_ref).collect();
            reader.token_phrase(&terms, slop).await
        }
        TokenMatch::Prefix => Ok(reader
            .prefix(literal.as_bytes(), MAX_PREFIX_TERMS)
            .await?
            .map(PhraseRows::Exact)),
    }
}

/// Whether `term`, a lowercase `matches_term` term, is one native token
/// rather than a phrase: ASCII alphanumerics, or two CJK characters, which
/// `matches_term` finds as a substring wherever the index has their bigram.
pub(crate) fn is_native_token(term: &str) -> bool {
    has_whole_edge_tokens(term) && tokenize(term).len() == 1
}

#[cfg(test)]
mod tests {
    use api::v1::SemanticType;
    use common_base::tokenizer::testing::LowercaseAlnum;
    use common_function::scalars::matches_term::MatchesTermFinder;
    use datatypes::arrow::array::{Scalar, StringArray};
    use datatypes::arrow::compute::kernels::comparison::like;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint};
    use datatypes::schema::{ColumnSchema, FulltextAnalyzer};
    use index::fulltext_index::Analyzer;
    use index::fulltext_index::native::{MAX_TERM_BUDGET, MAX_TERM_BYTES, NativeIndexWriter};
    use index::fulltext_index::tokenizer::{self, ScriptTokenizer};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;

    use super::*;
    use crate::sst::file::ColumnIndexMetadata;
    use crate::sst::index::fulltext_index::FULLTEXT_BLOOM_VERSION;
    use crate::sst::index::fulltext_index::applier::builder::{
        FulltextLike, FulltextRegex, FulltextTerm, OrBranch,
    };

    #[tokio::test]
    async fn test_native_drops_or_groups_with_unusable_leaves() {
        let mut writer = NativeIndexWriter::new(false, MAX_TERM_BUDGET);
        // `\u{212A}error` holds the word `error` but is stored as `kerror`.
        for text in ["\u{212A}error", "ok", "warn"] {
            writer.push(text).unwrap();
        }
        let blob = writer.finish().unwrap();
        let term = |col_lowered, term: &str| FulltextTerm {
            col_lowered,
            term: term.to_string(),
        };
        let group = vec![
            OrBranch {
                leaves: vec![OrBranchLeaf::Term(term(false, "error"))],
            },
            OrBranch {
                leaves: vec![OrBranchLeaf::Term(term(true, "warn"))],
            },
        ];

        let request = FulltextRequest {
            or_groups: vec![group.clone()],
            ..Default::default()
        };
        assert_eq!(
            FulltextIndexApplier::native_rows(&blob, 3, &request)
                .await
                .unwrap(),
            None
        );

        let request = FulltextRequest {
            terms: vec![term(true, "kerror")],
            or_groups: vec![group],
            ..Default::default()
        };
        let rows = FulltextIndexApplier::native_rows(&blob, 3, &request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows.iter().collect::<Vec<_>>(), vec![0]);
    }

    #[tokio::test]
    async fn test_native_term_rows() {
        let rows = [
            "ERROR disk full",
            "error: terror",
            "error_code=7",
            "",
            "warn disk",
            "Error retry disk",
        ];
        let blob = |case_sensitive, positions| {
            let mut writer = if positions {
                NativeIndexWriter::with_positions(case_sensitive, MAX_TERM_BUDGET)
            } else {
                NativeIndexWriter::new(case_sensitive, MAX_TERM_BUDGET)
            };
            for text in rows {
                writer.push(text).unwrap();
            }
            writer.finish().unwrap()
        };
        let lowered = blob(false, false);
        let positioned = blob(false, true);
        let rows_of = async |blob: &Vec<u8>, clauses: &[&[&str]], negatives: &[&str]| {
            let clauses: Vec<Vec<String>> = clauses
                .iter()
                .map(|clause| clause.iter().map(|term| term.to_string()).collect())
                .collect();
            let negatives: Vec<String> = negatives.iter().map(|term| term.to_string()).collect();
            FulltextIndexApplier::native_term_rows(blob, rows.len(), None, &clauses, &negatives)
                .await
                .unwrap()
                .map(|rows| rows.iter().collect::<Vec<_>>())
        };
        let term_rows = async |clauses: &[&[&str]], negatives: &[&str]| {
            rows_of(&lowered, clauses, negatives).await
        };
        assert_eq!(term_rows(&[&["error"]], &[]).await, Some(vec![0, 1, 2, 5]));
        assert_eq!(
            term_rows(&[&["error"], &["disk"]], &[]).await,
            Some(vec![0, 5])
        );
        assert_eq!(term_rows(&[&["error"]], &["disk"]).await, Some(vec![1, 2]));
        assert_eq!(
            term_rows(&[&["error"]], &["retry", "full"]).await,
            Some(vec![1, 2])
        );
        assert_eq!(term_rows(&[&["error"], &["warn"]], &[]).await, Some(vec![]));
        assert_eq!(term_rows(&[&["missing"]], &["error"]).await, Some(vec![]));
        assert_eq!(
            term_rows(&[&["error"]], &["missing"]).await,
            Some(vec![0, 1, 2, 5])
        );
        assert_eq!(term_rows(&[&["missing", "warn"]], &[]).await, Some(vec![4]));
        assert_eq!(
            term_rows(&[&["warn", "retry"], &["disk"]], &["full"]).await,
            Some(vec![4, 5])
        );
        // The complement of a posting would also hold rows without text.
        assert_eq!(term_rows(&[], &["error"]).await, None);
        let long = "x".repeat(MAX_TERM_BYTES + 1);
        let long = long.as_str();
        assert_eq!(term_rows(&[&[long]], &[]).await, None);
        assert_eq!(term_rows(&[&["error"]], &[long]).await, None);

        // Phrases are decided only from positions, in any clause or negation.
        assert_eq!(term_rows(&[&["disk full"]], &[]).await, None);
        assert_eq!(term_rows(&[&["error"]], &["disk full"]).await, None);
        let phrase = async |clauses: &[&[&str]], negatives: &[&str]| {
            rows_of(&positioned, clauses, negatives).await
        };
        assert_eq!(phrase(&[&["disk full"]], &[]).await, Some(vec![0]));
        assert_eq!(
            phrase(&[&["retry disk", "error_code"]], &[]).await,
            Some(vec![2, 5])
        );
        assert_eq!(
            phrase(&[&["error"]], &["disk full", "code=7"]).await,
            Some(vec![1, 5])
        );

        let sensitive = blob(true, false);
        assert_eq!(
            FulltextIndexApplier::native_term_rows(
                &sensitive,
                rows.len(),
                None,
                &[vec!["error".to_string()]],
                &[]
            )
            .await
            .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn test_native_cjk_terms() {
        let rows = [
            "登录手机号18888888888的动态key",
            "手机，号码",
            "旧手机",
            "手",
            "iphone手机",
            "サーバーエラー発生",
            "エラ",
            "오류가 발생",
        ];
        let blob = |positions| {
            let mut writer = if positions {
                NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET)
            } else {
                NativeIndexWriter::new(false, MAX_TERM_BUDGET)
            };
            for text in rows {
                writer.push(text).unwrap();
            }
            writer.finish().unwrap()
        };
        let term_rows = async |blob: &Vec<u8>, term: &str| {
            FulltextIndexApplier::native_term_rows(
                blob,
                rows.len(),
                None,
                &[vec![term.to_string()]],
                &[],
            )
            .await
            .unwrap()
            .map(|rows| rows.iter().collect::<Vec<_>>())
        };
        let matching = |term: &str| {
            let finder = MatchesTermFinder::new(term);
            (0..rows.len() as u32)
                .filter(|&row| finder.find(rows[row as usize]))
                .collect::<Vec<_>>()
        };
        // Two CJK characters are a bigram of every text that has them.
        let (lowered, positioned) = (blob(false), blob(true));
        for (term, expected) in [
            ("手机", vec![0, 1, 2, 4]),
            ("エラ", vec![5, 6]),
            ("오류", vec![7]),
        ] {
            assert_eq!(matching(term), expected, "{term}");
            assert_eq!(term_rows(&lowered, term).await, Some(expected), "{term}");
        }
        // Longer CJK terms need the positions of their bigrams.
        assert_eq!(term_rows(&lowered, "手机号").await, None);
        for term in [
            "手机号",
            "录手机号",
            "手机，号码",
            "エラー",
            "ラー発",
            "류가 발생",
        ] {
            assert_eq!(
                term_rows(&positioned, term).await,
                Some(matching(term)),
                "{term}"
            );
        }
        // An edge that is a single CJK character or not CJK may be part of a
        // longer token.
        for term in ["手", "e手机", "手机号1", "エ"] {
            assert_eq!(term_rows(&positioned, term).await, None, "{term}");
        }
    }

    #[tokio::test]
    async fn test_native_skips_unindexed_terms() {
        let long = "x".repeat(MAX_TERM_BYTES + 1);
        let mut writer = NativeIndexWriter::new(false, MAX_TERM_BUDGET);
        for text in [format!("{long} ok"), "ok".to_string(), "warn".to_string()] {
            writer.push(&text).unwrap();
        }
        let blob = writer.finish().unwrap();
        let term = |term: &str| FulltextTerm {
            col_lowered: true,
            term: term.to_string(),
        };

        let request = FulltextRequest {
            terms: vec![term(&long)],
            ..Default::default()
        };
        assert_eq!(
            FulltextIndexApplier::native_rows(&blob, 3, &request)
                .await
                .unwrap(),
            None
        );

        let request = FulltextRequest {
            terms: vec![term(&long), term("ok")],
            ..Default::default()
        };
        let rows = FulltextIndexApplier::native_rows(&blob, 3, &request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows.iter().collect::<Vec<_>>(), vec![0, 1]);
    }

    #[test]
    fn test_json_fulltext_sst_compatibility() {
        let (_dir, factory) = PuffinManagerFactory::new_for_test_block("json_fulltext_plan");
        let ordinary = IndexTarget::ColumnId(1);
        let path = IndexTarget::new_json_path(3, vec!["message".into()]).unwrap();
        let other = IndexTarget::new_json_path(3, vec!["other".into()]).unwrap();
        let missing = IndexTarget::new_json_path(3, vec!["missing".into()]).unwrap();
        for backend in [FulltextBackend::Bloom, FulltextBackend::Tantivy] {
            let options = FulltextOptions {
                enable: true,
                backend: backend.clone(),
                ..Default::default()
            };
            let metadata = json_metadata(Some(options.clone()));
            let requests = BTreeMap::from([
                (ordinary.clone(), FulltextRequest::default()),
                (path.clone(), FulltextRequest::default()),
                (other.clone(), FulltextRequest::default()),
            ]);
            let applier = FulltextIndexApplier::new(
                "test".into(),
                PathType::Bare,
                object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap(),
                requests,
                factory.clone(),
                &metadata,
            );
            let unchanged = applier
                .compatible_requests_for_sst(&metadata, &FileMeta::default())
                .unwrap();
            assert!(Arc::ptr_eq(&unchanged, &applier.requests));
            for name in [
                "granularity",
                "false_positive_rate",
                "analyzer",
                "case_sensitive",
                "backend",
                "disabled",
                "missing",
            ] {
                let mut changed = options.clone();
                match name {
                    "granularity" => changed.granularity += 1,
                    "false_positive_rate" => changed.false_positive_rate_in_10000 += 1,
                    "analyzer" => changed.analyzer = FulltextAnalyzer::Chinese,
                    "case_sensitive" => changed.case_sensitive = true,
                    "backend" => {
                        changed.backend = if backend == FulltextBackend::Bloom {
                            FulltextBackend::Tantivy
                        } else {
                            FulltextBackend::Bloom
                        };
                    }
                    "disabled" => changed.enable = false,
                    "missing" => {}
                    _ => unreachable!(),
                }
                // A rebuild after the change leaves the SST's Parquet metadata
                // as flushed, so its options don't decide which index applies.
                let sst = json_metadata((name != "missing").then_some(changed));
                let requests = applier
                    .compatible_requests_for_sst(&sst, &FileMeta::default())
                    .unwrap();
                assert!(
                    Arc::ptr_eq(&requests, &applier.requests),
                    "{backend:?}, {name}"
                );
            }
            let mut not_json = metadata.clone();
            not_json.column_metadatas[2].column_schema.data_type =
                ConcreteDataType::string_datatype();
            let requests = applier
                .compatible_requests_for_sst(&not_json, &FileMeta::default())
                .unwrap();
            assert_eq!(requests.keys().collect::<Vec<_>>(), [&ordinary]);
            // A path recorded with the other backend's format is skipped without
            // probing its blob; an unrecorded version is still probed.
            let recorded = |version| FileMeta {
                indexes: vec![ColumnIndexMetadata {
                    column_id: 3,
                    json_path: Some(vec!["message".into()]),
                    created_indexes: vec![IndexType::FulltextIndex].into(),
                    fulltext_bloom_version: version,
                    fulltext_positions: false,
                }],
                ..Default::default()
            };
            let (same, other_version) = if backend == FulltextBackend::Bloom {
                (FULLTEXT_BLOOM_VERSION, FULLTEXT_NATIVE_VERSION)
            } else {
                (FULLTEXT_NATIVE_VERSION, FULLTEXT_BLOOM_VERSION)
            };
            for version in [0, same] {
                let requests = applier
                    .compatible_requests_for_sst(&metadata, &recorded(version))
                    .unwrap();
                assert!(Arc::ptr_eq(&requests, &applier.requests));
            }
            let requests = applier
                .compatible_requests_for_sst(&metadata, &recorded(other_version))
                .unwrap();
            assert_eq!(
                requests.keys().collect::<Vec<_>>(),
                [&ordinary, &other],
                "{backend:?}"
            );
            // An unresolved query-side target must not become compatible merely
            // because the expected options map has no entry for it.
            let applier = FulltextIndexApplier::new(
                "test".into(),
                PathType::Bare,
                object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap(),
                BTreeMap::from([(missing.clone(), FulltextRequest::default())]),
                factory.clone(),
                &metadata,
            );
            assert!(
                applier
                    .compatible_requests_for_sst(&metadata, &FileMeta::default())
                    .is_none()
            );
            // Missing current options are also fail-closed even if the SST has them.
            let applier = FulltextIndexApplier::new(
                "test".into(),
                PathType::Bare,
                object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap(),
                BTreeMap::from([(path.clone(), FulltextRequest::default())]),
                factory.clone(),
                &json_metadata(None),
            );
            assert!(
                applier
                    .compatible_requests_for_sst(&metadata, &FileMeta::default())
                    .is_none()
            );
        }
    }

    #[test]
    fn test_ordinary_fulltext_sst_compatibility() {
        let (_dir, factory) = PuffinManagerFactory::new_for_test_block("ordinary_fulltext_plan");
        let metadata = mock_metadata_with_fulltext(FulltextBackend::Bloom);
        let applier = FulltextIndexApplier::new(
            "test".into(),
            PathType::Bare,
            object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap(),
            BTreeMap::from([(IndexTarget::ColumnId(1), FulltextRequest::default())]),
            factory,
            &metadata,
        );
        assert!(
            applier
                .compatible_requests_for_sst(&metadata, &FileMeta::default())
                .is_some()
        );
        assert!(
            applier
                .compatible_requests_for_sst(
                    &mock_metadata_with_fulltext(FulltextBackend::Tantivy),
                    &FileMeta::default()
                )
                .is_some()
        );
        let mut non_string = metadata.clone();
        non_string.column_metadatas[0].column_schema.data_type = ConcreteDataType::int64_datatype();
        assert!(
            applier
                .compatible_requests_for_sst(&non_string, &FileMeta::default())
                .is_none()
        );
        assert!(
            applier
                .compatible_requests_for_sst(
                    &mock_metadata_without_fulltext(),
                    &FileMeta::default()
                )
                .is_some()
        );
        let mut disabled = metadata.clone();
        disabled.column_metadatas[0]
            .column_schema
            .set_fulltext_options(&FulltextOptions {
                enable: false,
                ..Default::default()
            })
            .unwrap();
        assert!(
            applier
                .compatible_requests_for_sst(&disabled, &FileMeta::default())
                .is_some()
        );
    }

    /// A `matches_term`, `LIKE` or `~` predicate on `col`, or on `lower(col)` when
    /// `lowered`.
    enum Predicate<'a> {
        Term(&'a str),
        Like(&'a str),
        Regex(&'a str),
        LowerTerm(&'a str),
        LowerLike(&'a str),
    }

    impl Predicate<'_> {
        fn eval(&self, text: &str) -> bool {
            let like_matches = |text: &str, pattern: &str| {
                like(
                    &StringArray::from(vec![text]),
                    &Scalar::new(StringArray::from(vec![pattern])),
                )
                .unwrap()
                .value(0)
            };
            match self {
                Predicate::Term(term) => MatchesTermFinder::new(term).find(text),
                Predicate::Like(pattern) => like_matches(text, pattern),
                Predicate::Regex(pattern) => regex::Regex::new(pattern).unwrap().is_match(text),
                Predicate::LowerTerm(term) => {
                    MatchesTermFinder::new(term).find(&text.to_lowercase())
                }
                Predicate::LowerLike(pattern) => like_matches(&text.to_lowercase(), pattern),
            }
        }

        fn request(&self) -> FulltextRequest {
            let mut request = FulltextRequest::default();
            let col_lowered = !matches!(
                self,
                Predicate::Term(_) | Predicate::Like(_) | Predicate::Regex(_)
            );
            match *self {
                Predicate::Term(term) | Predicate::LowerTerm(term) => {
                    request.terms.push(FulltextTerm {
                        col_lowered,
                        term: term.to_string(),
                    })
                }
                Predicate::Like(pattern) | Predicate::LowerLike(pattern) => {
                    request.likes.push(FulltextLike {
                        col_lowered,
                        pattern: pattern.to_string(),
                    })
                }
                Predicate::Regex(pattern) => request.regexes.push(FulltextRegex {
                    col_lowered,
                    pattern: pattern.to_string(),
                }),
            }
            request
        }

        /// Asserts that every probe is among `text`'s indexed tokens, i.e. the bloom
        /// filter keeps the row, and returns the number of probes.
        fn assert_probes_indexed(&self, text: &str) -> usize {
            let mut num_probes = 0;
            for case_sensitive in [true, false] {
                let config = Config {
                    analyzer: Analyzer::English,
                    case_sensitive,
                };
                let tokens = tokenizer::Analyzer::new(Box::new(ScriptTokenizer), case_sensitive)
                    .analyze_text(text)
                    .unwrap()
                    .into_iter()
                    .collect::<HashSet<_>>();
                let predicates =
                    FulltextIndexApplier::request_to_predicates(&self.request(), &config, false);
                for predicate in &predicates {
                    assert!(
                        predicate.list.iter().any(|probe| tokens.contains(probe)),
                        "probe {:?} not indexed, text: {text:?}, case_sensitive: {case_sensitive}",
                        predicate
                            .list
                            .iter()
                            .map(|p| String::from_utf8_lossy(p))
                            .collect::<Vec<_>>(),
                    );
                }
                num_probes = predicates.len();
            }
            num_probes
        }
    }

    #[test]
    fn test_probes_keep_matching_rows() {
        // (text, predicate, whether the predicate yields probes)
        let cases = [
            ("hello_world", Predicate::Term("world"), true),
            ("trace_id=abc", Predicate::Term("id"), true),
            ("错误error日志", Predicate::Term("error"), true),
            (
                "登录手机号18888888888的动态key",
                Predicate::Term("手机号"),
                true,
            ),
            (
                "登录手机号18888888888的动态key",
                Predicate::Term("机号"),
                true,
            ),
            (
                "登录手机号18888888888的动态key",
                Predicate::Term("18888888888"),
                true,
            ),
            // The ASCII edge of a CJK term may continue in the text.
            (
                "登录手机号18888888888的动态key",
                Predicate::Term("机号1888"),
                true,
            ),
            ("中国农业银行", Predicate::Term("农业"), true),
            ("中国农业银行", Predicate::Term("农"), false),
            ("连接timeout.5次", Predicate::Term("timeout"), true),
            ("用户user-123登录", Predicate::Term("user"), true),
            (
                "CRITICAL error: disk",
                Predicate::Term("CRITICAL error"),
                true,
            ),
            ("café>", Predicate::Term("café"), true),
            (
                "connection timeout after 5s",
                Predicate::Like("%timeout%"),
                false,
            ),
            (
                "connection timeout after 5s",
                Predicate::Like("% timeout %"),
                true,
            ),
            (
                "connection timeout after 5s",
                Predicate::Like("connection%"),
                false,
            ),
            (
                "connection timeout after 5s",
                Predicate::Like("connection %"),
                true,
            ),
            (
                "connection timeout after 5s",
                Predicate::Like("%after 5s"),
                true,
            ),
            ("trace_id=abc", Predicate::Like(r"trace\_id=%"), true),
            ("trace_id=abc", Predicate::Like("trace_id=%"), false),
            ("100% done", Predicate::Like(r"100\% done"), true),
            ("错误error日志", Predicate::Like("%错误error日%"), true),
            ("错误error日志", Predicate::Like("%r日志"), true),
        ];
        let lowered_cases = [
            (
                "Connection TIMEOUT after 5s",
                Predicate::LowerTerm("timeout"),
                true,
            ),
            (
                "Connection TIMEOUT after 5s",
                Predicate::LowerLike("% timeout %"),
                true,
            ),
            // Lowercasing changes the class of U+212A KELVIN SIGN, splits U+0130 into
            // two characters, and lowercases `Σ` depending on what follows it.
            ("a\u{212A}b", Predicate::LowerTerm("akb"), true),
            ("\u{130}stanbul", Predicate::LowerTerm("stanbul"), true),
            ("ΟΔΟΣ.x", Predicate::LowerTerm("οδοσ"), true),
            ("错误Ошибка日志", Predicate::LowerTerm("ошибка"), true),
            ("ユーザーJoséがログイン", Predicate::LowerTerm("josé"), true),
            ("サーバーエラー発生", Predicate::LowerTerm("エラー"), true),
            ("오류가 발생", Predicate::LowerTerm("오류"), true),
        ];
        for (text, predicate, has_probes) in cases.into_iter().chain(lowered_cases) {
            assert!(predicate.eval(text), "case doesn't match: {text:?}");
            assert_eq!(
                predicate.assert_probes_indexed(text) > 0,
                has_probes,
                "text: {text:?}"
            );
        }
    }

    #[test]
    fn test_probes_keep_matching_rows_random() {
        // Word characters of every class, separators, LIKE metacharacters, and
        // characters whose lowercase changes length or class.
        const ALPHABET: &[char] = &[
            'a', 'b', 'A', '1', '_', '-', ' ', '.', '%', '\\', '错', '误', 'エ', 'ー', '오', 'é',
            'Д', '\u{212A}', '\u{130}', 'Σ',
        ];
        let mut rng = StdRng::seed_from_u64(42);
        let random_char = |rng: &mut StdRng| ALPHABET[rng.random_range(0..ALPHABET.len())];

        for _ in 0..20000 {
            let text = (0..rng.random_range(0..12))
                .map(|_| random_char(&mut rng))
                .collect::<String>();
            let chars = text.chars().collect::<Vec<_>>();
            let start = rng.random_range(0..=chars.len());
            let end = rng.random_range(start..=chars.len());

            let term = chars[start..end].iter().collect::<String>();
            let lowered = term.to_lowercase();
            for predicate in [Predicate::Term(&term), Predicate::LowerTerm(&lowered)] {
                if predicate.eval(&text) {
                    predicate.assert_probes_indexed(&text);
                }
            }

            let mut pattern = String::new();
            if start > 0 && rng.random_bool(0.5) {
                pattern.push('%');
            }
            for &c in &chars[start..end] {
                match rng.random_range(0..10) {
                    0 => pattern.push('%'),
                    1 => pattern.push('_'),
                    _ if matches!(c, '%' | '_' | '\\') => {
                        pattern.push('\\');
                        pattern.push(c);
                    }
                    _ => pattern.push(c),
                }
            }
            if end < chars.len() && rng.random_bool(0.5) {
                pattern.push('%');
            }
            let lowered = pattern.to_lowercase();
            for predicate in [Predicate::Like(&pattern), Predicate::LowerLike(&lowered)] {
                if predicate.eval(&text) {
                    predicate.assert_probes_indexed(&text);
                }
            }
        }
    }

    #[test]
    fn test_regex_probes_keep_matching_rows() {
        // (text, regex, whether the regex yields probes)
        let cases = [
            ("code=alpha status", "code=alpha status", true),
            ("timeout while connecting", "timeout while connecting", true),
            ("code=alpha status", "code=alpha status$", true),
            ("code=alpha status", "^code=alpha status$", true),
            // `~` matches anywhere, so a literal's edge is no proof of a token.
            ("connection refused", "connection refused", false),
            ("refused", "refuse", false),
            ("code=alpha status", "alpha", false),
            ("code=alpha status", "code=[a-z]+ status", false),
            ("code=alpha status", "code=.* status", false),
            ("code=alpha status", r"\bcode\b", false),
            // Alternations keep only what every branch requires.
            ("x alpha y", "x alpha y|z beta w", false),
            ("x alpha y", "x alpha y|z alpha w", true),
            // A repetition merges the body with the next copy, so `code (?:alpha)+
            // status` prunes nothing: `alphaalpha` is one token.
            ("code alphaalpha status", "code (?:alpha)+ status", false),
            // A repetition with a minimum of zero can skip its body.
            ("code alpha status", "code (?:alpha){1,3} status", false),
            ("codealpha status", "code(?:alpha)* status", false),
            // Case-insensitive patterns match text without their own characters.
            ("code=alpha status", "(?i)code=alpha status", false),
            ("错误error日志", "错误error日志", true),
        ];
        for (text, pattern, has_probes) in cases {
            let predicate = Predicate::Regex(pattern);
            assert!(predicate.eval(text), "case doesn't match: {text:?}");
            assert_eq!(
                predicate.assert_probes_indexed(text) > 0,
                has_probes,
                "text: {text:?}, pattern: {pattern:?}"
            );
        }
    }

    /// A small regex tree, rendered both to a pattern and to texts that match it.
    ///
    /// [`Self::expand`] only builds texts the pattern matches by construction, which
    /// lets one pattern be checked against several matching texts: repeats expand to
    /// one, two or three copies, a class to one of its characters and an alternation
    /// to one branch.
    enum RegexNode {
        Literal(String),
        Class(Vec<char>),
        Any,
        Concat(Vec<RegexNode>),
        Alt(Vec<RegexNode>),
        Repeat {
            body: Box<RegexNode>,
            min: u32,
            max: Option<u32>,
        },
    }

    impl RegexNode {
        fn render(&self) -> String {
            match self {
                RegexNode::Literal(text) => regex::escape(text),
                RegexNode::Class(chars) => format!(
                    "[{}]",
                    chars
                        .iter()
                        .map(|c| regex::escape(&c.to_string()))
                        .collect::<String>()
                ),
                RegexNode::Any => ".".to_string(),
                RegexNode::Concat(children) => children.iter().map(RegexNode::render).collect(),
                RegexNode::Alt(branches) => format!(
                    "(?:{})",
                    branches
                        .iter()
                        .map(RegexNode::render)
                        .collect::<Vec<_>>()
                        .join("|")
                ),
                RegexNode::Repeat { body, min, max } => match max {
                    None => format!("(?:{}){{{},}}", body.render(), min),
                    Some(max) => format!("(?:{}){{{},{}}}", body.render(), min, max),
                },
            }
        }

        fn expand(&self, variant: usize) -> String {
            match self {
                RegexNode::Literal(text) => text.clone(),
                RegexNode::Class(chars) => chars[variant % chars.len()].to_string(),
                RegexNode::Any => "x".to_string(),
                RegexNode::Concat(children) => children.iter().map(|c| c.expand(variant)).collect(),
                RegexNode::Alt(branches) => branches[variant % branches.len()].expand(variant),
                RegexNode::Repeat { body, min, max } => {
                    let upper = max.unwrap_or(min + 2).min(min + 2);
                    let count = min + variant as u32 % (upper - min + 1);
                    (0..count).map(|_| body.expand(variant)).collect()
                }
            }
        }
    }

    /// Word characters of every class and the separators between them.
    const REGEX_WORD_CHARS: &[char] = &['a', 'b', 'A', '1', 'é', 'Д', 'Σ', '错', '误'];
    const REGEX_SEPARATOR_CHARS: &[char] = &[
        ' ', '.', '-', '=', ':', '_', '|', '(', ')', '*', '\\', '^', '$', '[', ']',
    ];

    fn pick(rng: &mut StdRng, alphabet: &[char]) -> char {
        alphabet[rng.random_range(0..alphabet.len())]
    }

    fn random_word(rng: &mut StdRng) -> String {
        (0..rng.random_range(1..=3))
            .map(|_| pick(rng, REGEX_WORD_CHARS))
            .collect()
    }

    fn random_repeat_range(rng: &mut StdRng, min: u32) -> Option<u32> {
        match rng.random_range(0..3) {
            0 => None,
            1 => Some(min + 1),
            _ => Some(min + 2),
        }
    }

    fn random_regex_node(rng: &mut StdRng, depth: usize) -> RegexNode {
        let separator_run = |rng: &mut StdRng| {
            (0..rng.random_range(0..=2))
                .map(|_| pick(rng, REGEX_SEPARATOR_CHARS))
                .collect::<String>()
        };
        if depth == 0 {
            return RegexNode::Literal(random_word(rng));
        }
        match rng.random_range(0..12) {
            0..=2 => RegexNode::Literal(random_word(rng)),
            3 => RegexNode::Literal(separator_run(rng)),
            4 => RegexNode::Class(
                (0..rng.random_range(1..=3))
                    .map(|_| pick(rng, REGEX_WORD_CHARS))
                    .collect(),
            ),
            5 => RegexNode::Any,
            6 => RegexNode::Concat(
                (0..rng.random_range(2..=3))
                    .map(|_| random_regex_node(rng, depth - 1))
                    .collect(),
            ),
            7 => RegexNode::Alt(vec![
                random_regex_node(rng, depth - 1),
                random_regex_node(rng, depth - 1),
            ]),
            _ => {
                let min = [0, 1, 2][rng.random_range(0..3)];
                let body = if rng.random_bool(0.7) {
                    RegexNode::Literal(random_word(rng))
                } else {
                    random_regex_node(rng, depth - 1)
                };
                RegexNode::Repeat {
                    body: Box::new(body),
                    min,
                    max: random_repeat_range(rng, min),
                }
            }
        }
    }

    /// Every probe of a generated pattern must be a token of every text the pattern
    /// matches.
    ///
    /// The pattern is generated first and expanded into several matching texts, so a
    /// quantifier over a multi-character word is checked against both `word` and
    /// `wordword`, where the body's edge run is not a token. A corpus cut from a single
    /// text cannot reach that.
    #[test]
    fn test_regex_probes_hold_for_every_matching_text() {
        let mut rng = StdRng::seed_from_u64(11);
        let mut texts_matched = 0;
        let mut probed = 0;
        for _ in 0..4000 {
            // Half of the patterns are shaped like `X (?:word)+ Y`: a multi-character
            // body repeated right next to the separators that would otherwise make its
            // edge run look like a whole token.
            let node = if rng.random_bool(0.5) {
                let min = [1, 1, 2, 2][rng.random_range(0..4)];
                let separator_run = |rng: &mut StdRng| {
                    (1..=rng.random_range(1..=2))
                        .map(|_| pick(rng, REGEX_SEPARATOR_CHARS))
                        .collect::<String>()
                };
                RegexNode::Concat(vec![
                    RegexNode::Literal(separator_run(&mut rng)),
                    RegexNode::Repeat {
                        body: Box::new(RegexNode::Literal(random_word(&mut rng))),
                        min,
                        max: random_repeat_range(&mut rng, min),
                    },
                    RegexNode::Literal(separator_run(&mut rng)),
                ])
            } else {
                random_regex_node(&mut rng, 3)
            };
            let body = node.render();
            for variant in 0..3 {
                let text = node.expand(variant);
                let is_word = |c: char| c.is_alphanumeric() || c == '_';
                let first_is_word = text.chars().next().is_some_and(is_word);
                let last_is_word = text.chars().next_back().is_some_and(is_word);
                // `^`, `$` and `\b` hold at the edges of the expansion, so adding them
                // keeps the match while covering anchors and word boundaries.
                let mut patterns = vec![body.clone()];
                if first_is_word {
                    patterns.push(format!("^{body}"));
                    patterns.push(format!(r"\b{body}"));
                }
                if last_is_word {
                    patterns.push(format!("{body}$"));
                    patterns.push(format!(r"{body}\b"));
                }
                if first_is_word && last_is_word {
                    patterns.push(format!(r"^\b{body}\b$"));
                }
                for pattern in patterns {
                    let regex = regex::Regex::new(&pattern).unwrap();
                    assert!(
                        regex.is_match(&text),
                        "the expansion must match: {pattern:?} vs {text:?}"
                    );
                    texts_matched += 1;
                    let predicate = Predicate::Regex(&pattern);
                    probed += usize::from(predicate.assert_probes_indexed(&text) > 0);
                }
            }
        }
        // A generator that stops producing matches or probes would check nothing.
        assert!(texts_matched > 4000, "texts: {texts_matched}");
        assert!(probed > 100, "probes: {probed}");
    }

    fn test_config(case_sensitive: bool) -> Config {
        Config {
            analyzer: Analyzer::English,
            case_sensitive,
        }
    }

    fn term_branch(term: &str, col_lowered: bool) -> OrBranch {
        OrBranch {
            leaves: vec![OrBranchLeaf::Term(FulltextTerm {
                col_lowered,
                term: term.into(),
            })],
        }
    }

    /// Returns the probe lists of the predicates for `request`, sorted.
    fn predicate_lists(request: &FulltextRequest, config: &Config) -> Vec<BTreeSet<Vec<u8>>> {
        let mut lists = FulltextIndexApplier::request_to_predicates(request, config, false)
            .into_iter()
            .map(|predicate| predicate.list)
            .collect::<Vec<_>>();
        lists.sort();
        lists
    }

    #[test]
    fn test_request_to_predicates_keeps_tokens_of_blobs_before_cjk_bigrams() {
        let term = |term: &str| FulltextTerm {
            col_lowered: true,
            term: term.into(),
        };
        let request = FulltextRequest {
            terms: ["エラー", "josé", "错误", "error"].map(term).into(),
            // A branch left without probes keeps the whole disjunction.
            or_groups: vec![vec![term_branch("오류", true), term_branch("warn", true)]],
            ..Default::default()
        };
        let probes = |before_cjk_bigrams| {
            FulltextIndexApplier::request_to_predicates(
                &request,
                &test_config(false),
                before_cjk_bigrams,
            )
            .into_iter()
            .map(|predicate| {
                predicate
                    .list
                    .into_iter()
                    .map(|probe| String::from_utf8(probe).unwrap())
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect::<BTreeSet<_>>()
        };
        assert_eq!(
            probes(false),
            ["error", "jos", "é", "エラ", "ラー", "错误", "warn|오류"]
                .map(String::from)
                .into()
        );
        assert_eq!(
            probes(true),
            ["error", "jos", "错误"].map(String::from).into()
        );
    }

    #[test]
    fn test_request_to_predicates_or_group_distributes_branches() {
        // `matches_term(col, 'connection refused') OR matches_term(col, 'timeout')`
        // needs both tokens of the phrase, so it keeps the row groups of exactly
        // `(connection OR timeout) AND (refused OR timeout)`.
        let request = FulltextRequest {
            or_groups: vec![vec![
                term_branch("connection refused", false),
                term_branch("timeout", false),
            ]],
            ..Default::default()
        };
        assert_eq!(
            predicate_lists(&request, &test_config(false)),
            vec![
                BTreeSet::from([b"connection".to_vec(), b"timeout".to_vec()]),
                BTreeSet::from([b"refused".to_vec(), b"timeout".to_vec()]),
            ]
        );

        // A branch that is a conjunction of leaves needs every leaf's probes, so
        // `matches_term(col, 'timeout') OR (matches_term(col, 'disk') AND
        // col LIKE '% gamma theta')` keeps the row groups of exactly
        // `(timeout OR disk) AND (timeout OR gamma) AND (timeout OR theta)`.
        let conjunctive = FulltextRequest {
            or_groups: vec![vec![
                term_branch("timeout", false),
                OrBranch {
                    leaves: vec![
                        OrBranchLeaf::Term(FulltextTerm {
                            col_lowered: false,
                            term: "disk".into(),
                        }),
                        OrBranchLeaf::Like(FulltextLike {
                            col_lowered: false,
                            pattern: "% gamma theta".into(),
                        }),
                    ],
                },
            ]],
            ..Default::default()
        };
        assert_eq!(
            predicate_lists(&conjunctive, &test_config(false)),
            vec![
                BTreeSet::from([b"disk".to_vec(), b"timeout".to_vec()]),
                BTreeSet::from([b"gamma".to_vec(), b"timeout".to_vec()]),
                BTreeSet::from([b"theta".to_vec(), b"timeout".to_vec()]),
            ]
        );
    }

    #[test]
    fn test_request_to_predicates_or_group_clause_cap() {
        // Nine probes times eight probes exceeds the cap, so the group contributes one
        // clause holding each branch's longest probe.
        let long = "a1 a2 a3 a4 a5 a6 a7 a8 alongside";
        let other = "b1 b2 b3 b4 b5 b6 b7 blongest";
        let combinations = extract_term_probes(long).len() * extract_term_probes(other).len();
        assert!(combinations > MAX_OR_GROUP_CLAUSES, "{combinations}");
        let request = FulltextRequest {
            or_groups: vec![vec![term_branch(long, false), term_branch(other, false)]],
            ..Default::default()
        };
        let lists = predicate_lists(&request, &test_config(false));
        assert_eq!(
            lists,
            vec![BTreeSet::from([
                b"alongside".to_vec(),
                b"blongest".to_vec()
            ])],
            "the exact path would keep 72 clauses"
        );

        let eight = "c1 c2 c3 c4 c5 c6 c7 c8";
        let eight_other = "d1 d2 d3 d4 d5 d6 d7 d8";
        let combinations =
            extract_term_probes(eight).len() * extract_term_probes(eight_other).len();
        assert_eq!(combinations, MAX_OR_GROUP_CLAUSES);
        let request = FulltextRequest {
            or_groups: vec![vec![
                term_branch(eight, false),
                term_branch(eight_other, false),
            ]],
            ..Default::default()
        };
        let lists = predicate_lists(&request, &test_config(false));
        assert_eq!(lists.len(), MAX_OR_GROUP_CLAUSES);
        assert!(lists.iter().all(|list| list.len() == 2));
        assert!(lists.contains(&BTreeSet::from([b"c3".to_vec(), b"d7".to_vec()])));
    }

    #[test]
    fn test_request_to_predicates_or_group() {
        // `matches_term(col, 'gamma') AND (matches_term(col, 'alpha') OR matches_term(col, 'beta'))`
        let request = FulltextRequest {
            terms: vec![FulltextTerm {
                col_lowered: false,
                term: "gamma".into(),
            }],
            or_groups: vec![vec![
                term_branch("alpha", false),
                term_branch("beta", false),
            ]],
            ..Default::default()
        };
        // The group is one predicate holding one probe per branch, which the bloom
        // filter applier reads as a disjunction; terms stay as separate conjuncts.
        assert_eq!(
            predicate_lists(&request, &test_config(false)),
            vec![
                BTreeSet::from([b"alpha".to_vec(), b"beta".to_vec()]),
                BTreeSet::from([b"gamma".to_vec()]),
            ]
        );

        // The same probes under `AND` must stay two conjuncts instead of one disjunction.
        let and_request = FulltextRequest {
            terms: vec![
                FulltextTerm {
                    col_lowered: false,
                    term: "alpha".into(),
                },
                FulltextTerm {
                    col_lowered: false,
                    term: "beta".into(),
                },
            ],
            ..Default::default()
        };
        let and_predicates =
            FulltextIndexApplier::request_to_predicates(&and_request, &test_config(false), false);
        let mut and_lists = and_predicates
            .iter()
            .map(|p| p.list.clone())
            .collect::<Vec<_>>();
        and_lists.sort();
        assert_eq!(
            and_lists,
            vec![
                BTreeSet::from([b"alpha".to_vec()]),
                BTreeSet::from([b"beta".to_vec()])
            ]
        );
    }

    #[test]
    fn test_request_to_predicates_or_group_fails_open() {
        // A `lower(col)` branch has no probes against a case-sensitive index, so the
        // whole group is dropped instead of shrinking to its other branches.
        let lowered_chain = FulltextRequest {
            or_groups: vec![vec![
                term_branch("alpha", false),
                term_branch("beta", true),
                term_branch("gamma", false),
            ]],
            ..Default::default()
        };
        assert!(
            FulltextIndexApplier::request_to_predicates(&lowered_chain, &test_config(true), false)
                .is_empty()
        );
        let case_insensitive =
            FulltextIndexApplier::request_to_predicates(&lowered_chain, &test_config(false), false);
        assert_eq!(case_insensitive.len(), 1);
        assert_eq!(
            case_insensitive[0].list,
            BTreeSet::from([b"alpha".to_vec(), b"beta".to_vec(), b"gamma".to_vec()])
        );

        // A branch left without a leaf has no probe either, so the group is dropped
        // rather than pruned on the branches that do have one.
        let empty_branch = FulltextRequest {
            or_groups: vec![vec![
                term_branch("alpha", false),
                OrBranch { leaves: vec![] },
            ]],
            ..Default::default()
        };
        assert!(
            FulltextIndexApplier::request_to_predicates(&empty_branch, &test_config(false), false)
                .is_empty()
        );

        // A group whose branches all have probes keeps one probe per branch.
        let usable = FulltextRequest {
            or_groups: vec![vec![
                OrBranch {
                    leaves: vec![OrBranchLeaf::Like(FulltextLike {
                        col_lowered: false,
                        pattern: "flow %error".into(),
                    })],
                },
                term_branch("disk", false),
            ]],
            ..Default::default()
        };
        let predicates =
            FulltextIndexApplier::request_to_predicates(&usable, &test_config(false), false);
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0].list,
            BTreeSet::from([b"flow".to_vec(), b"disk".to_vec()])
        );
    }
    pub(crate) fn json_metadata(options: Option<FulltextOptions>) -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::from_existing(mock_metadata_with_fulltext(
            FulltextBackend::Bloom,
        ));
        let mut column =
            ColumnSchema::new("attrs", ConcreteDataType::json2(Default::default()), true);
        column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::try_new(
                vec![
                    JsonTypeHint {
                        path: vec!["message".into()],
                        data_type: ConcreteDataType::string_datatype(),
                        inverted_index: false,
                        skipping_index: None,
                        fulltext_index: options,
                    },
                    JsonTypeHint {
                        path: vec!["other".into()],
                        data_type: ConcreteDataType::string_datatype(),
                        inverted_index: false,
                        skipping_index: None,
                        fulltext_index: Some(FulltextOptions {
                            enable: true,
                            ..Default::default()
                        }),
                    },
                ],
                Some(0),
            )
            .unwrap(),
        ))));
        builder.push_column_metadata(ColumnMetadata {
            column_schema: column,
            semantic_type: SemanticType::Field,
            column_id: 3,
        });
        builder.build().unwrap()
    }

    pub(crate) fn mock_metadata_without_fulltext() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 2));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("text", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Field,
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
            });

        builder.build().unwrap()
    }

    pub(crate) fn mock_metadata_with_fulltext(backend: FulltextBackend) -> RegionMetadata {
        let mut metadata = mock_metadata_without_fulltext();
        metadata.column_metadatas[0]
            .column_schema
            .set_fulltext_options(&FulltextOptions {
                enable: true,
                backend,
                ..Default::default()
            })
            .unwrap();
        RegionMetadataBuilder::from_existing(metadata)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_tokenizer_term_rows_only_prove_exact_calls() {
        let call_rows = async |texts: &[String], kind: TokenMatch, literal: &str| {
            let mut writer =
                NativeIndexWriter::with_tokenizer(Arc::new(LowercaseAlnum), MAX_TERM_BUDGET);
            for text in texts {
                writer.push(text).unwrap();
            }
            let blob = writer.finish().unwrap();
            FulltextIndexApplier::native_term_rows(
                &blob,
                texts.len(),
                Some((&LowercaseAlnum, kind)),
                &[vec![literal.to_string()]],
                &[],
            )
            .await
            .unwrap()
            .map(|rows| rows.iter().collect::<Vec<_>>())
        };
        let mut texts = vec![
            "Connection, RESET!".to_string(),
            "reset connection".to_string(),
        ];
        let phrase = TokenMatch::Phrase;
        assert_eq!(
            call_rows(&texts, phrase, "connection reset").await,
            Some(vec![0])
        );
        // Past the position walk budget the postings only bound the rows,
        // which must not be counted as matches.
        texts.extend((0..300).map(|i| format!("connection x{i}")));
        texts.extend((0..300).map(|i| format!("reset y{i}")));
        assert_eq!(call_rows(&texts, phrase, "connection reset").await, None);

        let prefix = TokenMatch::Prefix;
        // `y29` and `y290` to `y299`.
        let expected = std::iter::once(302 + 29)
            .chain(302 + 290..302 + 300)
            .collect();
        assert_eq!(call_rows(&texts, prefix, "y29").await, Some(expected));
        // More terms than the limit are left to the scan.
        texts.extend((0..=MAX_PREFIX_TERMS).map(|i| format!("t{i}")));
        assert_eq!(call_rows(&texts, prefix, "t").await, None);
    }
}
