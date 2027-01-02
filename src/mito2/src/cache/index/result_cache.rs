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

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use common_cache::Cache;
use common_cache::metrics::CacheMetrics;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::Expr;
use index::bloom_filter::applier::InListPredicate;
use index::inverted_index::search::predicate::{Predicate, RangePredicate};
use index::target::IndexTarget;
use prometheus::IntGauge;
use roaring::RoaringBitmap;
use snafu::IntoError;
use store_api::storage::{ColumnId, FileId};

use crate::error::{Error, Result, ScanSeriesSnafu};
use crate::metrics::{CACHE_BYTES, CACHE_EVICTION, CACHE_HIT, CACHE_MISS, cache_loading_metrics};
use crate::series_index::columnar::reader::{Decoded, DecodedProjection};
use crate::sst::file::RegionIndexId;
use crate::sst::index::fulltext_index::applier::builder::{
    FulltextLike, FulltextRegex, FulltextRequest, FulltextTerm, OrBranch, OrBranchLeaf,
};
use crate::sst::parquet::json_leaf::JsonFilterBinding;
use crate::sst::parquet::row_selection::RowGroupSelection;

const INDEX_RESULT_TYPE: &str = "index_result";
const TERM_ROWS_TYPE: &str = "index_result_term_rows";
const SERIES_COLUMN_TYPE: &str = "index_result_series_column";
const SERIES_BLOCK_TYPE: &str = "index_result_series_block";

/// The location of an immutable payload within a published series index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SeriesIndexKey {
    pub(crate) generation: FileId,
    pub(crate) part_id: u32,
    pub(crate) offset: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum IndexResultKey {
    Parquet(PredicateKey, FileId),
    /// The rows of a file that term filters select, decided from its native postings.
    TermRows(Arc<TermRowsKey>),
    SeriesColumn(SeriesIndexKey),
    SeriesBlock(SeriesIndexKey),
}

impl IndexResultKey {
    fn metric_type(&self) -> &'static str {
        match self {
            Self::Parquet(..) => INDEX_RESULT_TYPE,
            Self::TermRows(..) => TERM_ROWS_TYPE,
            Self::SeriesColumn(_) => SERIES_COLUMN_TYPE,
            Self::SeriesBlock(_) => SERIES_BLOCK_TYPE,
        }
    }
}

enum IndexResultValue {
    Parquet(Arc<RowGroupSelection>),
    /// `None` if the postings can't decide the filters.
    TermRows(Option<Arc<RoaringBitmap>>),
    SeriesColumn(Arc<Decoded>),
    SeriesBlock(Arc<DecodedProjection>),
}

struct IndexResultEntry {
    value: IndexResultValue,
    weight: u32,
    bytes: IntGauge,
}

impl IndexResultEntry {
    fn new(key: &IndexResultKey, value: IndexResultValue, weight: u32) -> Arc<Self> {
        let bytes = CACHE_BYTES.with_label_values(&[key.metric_type()]);
        bytes.add(weight.into());
        Arc::new(Self {
            value,
            weight,
            bytes,
        })
    }
}

impl Drop for IndexResultEntry {
    fn drop(&mut self) {
        // Each cache entry owns its charge, including during replacement or cancelled insertion.
        self.bytes.sub(self.weight.into());
    }
}

const ENTRY_OVERHEAD: usize =
    size_of::<IndexResultKey>() + size_of::<IndexResultEntry>() + 2 * size_of::<usize>();

enum Uncached<T> {
    Oversized(Arc<T>),
    Error(Arc<Error>),
}

/// Term filters on a column, read from one physical index of a file.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct TermRowsKey {
    /// A copied region keeps the file id under another region.
    pub(crate) index_id: RegionIndexId,
    /// The index is only valid for the file's row count.
    pub(crate) num_rows: usize,
    pub(crate) column_id: ColumnId,
    /// Each clause is a disjunction of terms.
    pub(crate) clauses: Vec<Vec<String>>,
    pub(crate) negatives: Vec<String>,
}

impl TermRowsKey {
    fn mem_usage(&self) -> usize {
        size_of::<Self>()
            + self
                .clauses
                .iter()
                .map(|clause| {
                    size_of::<Vec<String>>()
                        + clause.iter().map(|term| term_size(term)).sum::<usize>()
                })
                .sum::<usize>()
            + self
                .negatives
                .iter()
                .map(|term| term_size(term))
                .sum::<usize>()
    }
}

fn term_size(term: &str) -> usize {
    size_of::<String>() + term.len()
}

fn series_column(value: &IndexResultValue) -> Arc<Decoded> {
    let IndexResultValue::SeriesColumn(column) = value else {
        unreachable!("series column key contains a different payload");
    };
    column.clone()
}

fn series_block(value: &IndexResultValue) -> Arc<DecodedProjection> {
    let IndexResultValue::SeriesBlock(block) = value else {
        unreachable!("series block key contains a different payload");
    };
    block.clone()
}

/// A shared cache for Parquet predicate results and immutable decoded series index payloads.
pub struct IndexResultCache {
    cache: Cache<IndexResultKey, Arc<IndexResultEntry>>,
    series_column_metrics: Arc<CacheMetrics>,
    series_block_metrics: Arc<CacheMetrics>,
}

impl IndexResultCache {
    /// Samples cache occupancy without touching the admission policy.
    pub(crate) fn stats(&self) -> common_cache::CacheStats {
        self.cache.stats()
    }

    /// Creates a new cache with the given capacity.
    pub fn new(capacity: u64) -> Self {
        let cache = Cache::new(
            INDEX_RESULT_TYPE,
            capacity,
            |_, entry: &Arc<IndexResultEntry>| entry.weight,
            |key: Arc<IndexResultKey>, _, cause| {
                CACHE_EVICTION
                    .with_label_values(&[key.metric_type(), cause.as_str()])
                    .inc();
            },
        );
        Self {
            cache,
            series_column_metrics: cache_loading_metrics(SERIES_COLUMN_TYPE),
            series_block_metrics: cache_loading_metrics(SERIES_BLOCK_TYPE),
        }
    }

    /// Puts a query result into the cache. It may cover only some row groups.
    pub async fn put(
        &self,
        predicate: PredicateKey,
        file_id: FileId,
        result: Arc<RowGroupSelection>,
    ) {
        let retained = ENTRY_OVERHEAD
            .saturating_add(predicate.mem_usage())
            .saturating_add(result.mem_usage());
        let Ok(weight) = u32::try_from(retained) else {
            return;
        };
        let key = IndexResultKey::Parquet(predicate, file_id);
        let entry = IndexResultEntry::new(&key, IndexResultValue::Parquet(result), weight);
        self.cache.insert(key, entry).await;
    }

    /// Gets a query result. Callers must handle any row groups it does not cover.
    pub async fn get(&self, key: &PredicateKey, file_id: FileId) -> Option<Arc<RowGroupSelection>> {
        let entry = self
            .lookup(&IndexResultKey::Parquet(key.clone(), file_id))
            .await?;
        let IndexResultValue::Parquet(result) = &entry.value else {
            unreachable!("Parquet key contains a series index payload");
        };
        Some(result.clone())
    }

    /// Records the rows that the term filters of `key` select, or `None` if
    /// the native postings can't decide them, and returns the cached rows.
    pub(crate) async fn put_term_rows(
        &self,
        key: Arc<TermRowsKey>,
        rows: Option<RoaringBitmap>,
    ) -> Option<Arc<RoaringBitmap>> {
        // An in-place difference leaves spare capacity in array containers,
        // which the weight estimate can't see. The clone drops it.
        let rows = rows.map(|rows| Arc::new(rows.clone()));
        let retained = ENTRY_OVERHEAD
            .saturating_add(key.mem_usage())
            .saturating_add(rows.as_ref().map_or(0, |rows| rows.serialized_size()));
        if let Ok(weight) = u32::try_from(retained)
            && u64::from(weight) <= self.cache.capacity()
        {
            let key = IndexResultKey::TermRows(key);
            let entry =
                IndexResultEntry::new(&key, IndexResultValue::TermRows(rows.clone()), weight);
            self.cache.insert(key, entry).await;
        }
        rows
    }

    /// Returns `None` on a miss, or what [`Self::put_term_rows`] recorded for `key`.
    pub(crate) async fn get_term_rows(
        &self,
        key: &Arc<TermRowsKey>,
    ) -> Option<Option<Arc<RoaringBitmap>>> {
        let entry = self.lookup(&IndexResultKey::TermRows(key.clone())).await?;
        let IndexResultValue::TermRows(rows) = &entry.value else {
            unreachable!("term rows key contains a different payload");
        };
        Some(rows.clone())
    }

    /// Returns a cached column without loading one. A caller that loads after this miss
    /// must use [`Self::fill_series_column`], so one probe costs one lookup.
    pub(crate) async fn lookup_series_column(&self, key: SeriesIndexKey) -> Option<Arc<Decoded>> {
        self.lookup_series(IndexResultKey::SeriesColumn(key), series_column)
            .await
    }

    /// Loads the column whose [`Self::lookup_series_column`] probe missed.
    pub(crate) async fn fill_series_column(
        &self,
        key: SeriesIndexKey,
        loader: impl Future<Output = Result<Decoded>> + Send,
    ) -> Result<Arc<Decoded>> {
        self.fill_series(
            IndexResultKey::SeriesColumn(key),
            &self.series_column_metrics,
            Decoded::retained_size,
            IndexResultValue::SeriesColumn,
            series_column,
            loader,
        )
        .await
    }

    /// Test helper: fills a column without the probe that lets readers answer a miss from
    /// a resident tag slice.
    #[cfg(test)]
    pub(crate) async fn load_series_column(
        &self,
        key: SeriesIndexKey,
        loader: impl Future<Output = Result<Decoded>> + Send,
    ) -> Result<Arc<Decoded>> {
        self.fill_series_column(key, loader).await
    }

    /// Returns an already resident block projection without loading one.
    pub(crate) async fn lookup_series_block(
        &self,
        key: SeriesIndexKey,
    ) -> Option<Arc<DecodedProjection>> {
        self.lookup_series(IndexResultKey::SeriesBlock(key), series_block)
            .await
    }

    /// Loads a predicate-independent block projection in the calling scan.
    pub(crate) async fn load_series_block(
        &self,
        key: SeriesIndexKey,
        loader: impl Future<Output = Result<DecodedProjection>> + Send,
    ) -> Result<Arc<DecodedProjection>> {
        let key = IndexResultKey::SeriesBlock(key);
        if let Some(entry) = self.lookup(&key).await {
            return Ok(series_block(&entry.value));
        }
        self.fill_series(
            key,
            &self.series_block_metrics,
            |columns: &DecodedProjection| {
                // The block can outlive separately cached entries for these columns.
                columns.capacity() * size_of::<(Arc<str>, Arc<Decoded>)>()
                    + columns
                        .iter()
                        .map(|(name, column)| {
                            name.len() + column.retained_size() + 2 * size_of::<usize>()
                        })
                        .sum::<usize>()
            },
            IndexResultValue::SeriesBlock,
            series_block,
            loader,
        )
        .await
    }

    pub(crate) async fn invalidate_all(&self) {
        self.cache.invalidate_all().await;
    }

    /// Removes cached results for the given file.
    pub fn invalidate_file(&self, file_id: FileId) {
        self.cache
            .invalidate_if(move |key, _| match key {
                IndexResultKey::Parquet(_, cached) => *cached == file_id,
                IndexResultKey::TermRows(terms) => terms.index_id.file_id() == file_id,
                _ => false,
            })
            .expect("cache should support invalidation closures");
    }

    async fn lookup(&self, key: &IndexResultKey) -> Option<Arc<IndexResultEntry>> {
        let result = self.cache.get(key).await;
        if result.is_some() {
            CACHE_HIT.with_label_values(&[key.metric_type()]).inc();
        } else {
            CACHE_MISS.with_label_values(&[key.metric_type()]).inc();
        }
        result
    }

    async fn lookup_series<T>(
        &self,
        key: IndexResultKey,
        extract: fn(&IndexResultValue) -> Arc<T>,
    ) -> Option<Arc<T>> {
        let entry = self.lookup(&key).await?;
        Some(extract(&entry.value))
    }

    /// Fills an entry whose lookup already missed, merging concurrent loads of one key
    /// and leaving a payload over the cache capacity uncached.
    async fn fill_series<T: Send + Sync + 'static>(
        &self,
        key: IndexResultKey,
        metrics: &CacheMetrics,
        retained_size: fn(&T) -> usize,
        wrap: fn(Arc<T>) -> IndexResultValue,
        extract: fn(&IndexResultValue) -> Arc<T>,
        loader: impl Future<Output = Result<T>> + Send,
    ) -> Result<Arc<T>> {
        let result = self
            .cache
            .try_get_with_unobserved(key.clone(), async {
                let value = Arc::new(
                    metrics
                        .loads
                        .observe(loader)
                        .await
                        .map_err(|error| Uncached::Error(Arc::new(error)))?,
                );
                let retained = retained_size(&value).saturating_add(ENTRY_OVERHEAD);
                if let Ok(weight) = u32::try_from(retained)
                    && u64::from(weight) <= self.cache.capacity()
                {
                    Ok(IndexResultEntry::new(&key, wrap(value), weight))
                } else {
                    Err(Uncached::Oversized(value))
                }
            })
            .await;

        match result {
            Ok(entry) => Ok(extract(&entry.value)),
            Err(outcome) => match outcome.as_ref() {
                Uncached::Oversized(value) => Ok(value.clone()),
                Uncached::Error(error) => Err(ScanSeriesSnafu.into_error(error.clone())),
            },
        }
    }
}

/// Key for different types of index predicates.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PredicateKey {
    /// Fulltext index predicate.
    Fulltext(FulltextIndexKey),
    /// Bloom filter predicate.
    Bloom(BloomFilterKey),
    /// Inverted index predicate.
    Inverted(InvertedIndexKey),
    /// Min-max pruning predicate.
    MinMax(MinMaxKey),
}

impl PredicateKey {
    /// Creates a new fulltext index key.
    pub fn new_fulltext(predicates: Arc<BTreeMap<IndexTarget, FulltextRequest>>) -> Self {
        Self::Fulltext(FulltextIndexKey::new(predicates))
    }

    /// Creates a new bloom filter key.
    pub fn new_bloom(predicates: Arc<BTreeMap<IndexTarget, Vec<InListPredicate>>>) -> Self {
        Self::Bloom(BloomFilterKey::new(predicates))
    }

    /// Creates a new inverted index key.
    pub fn new_inverted(predicates: Arc<BTreeMap<IndexTarget, Vec<Predicate>>>) -> Self {
        Self::Inverted(InvertedIndexKey::new(predicates))
    }

    /// Creates a new min-max pruning key.
    pub fn new_minmax(exprs: Arc<Vec<Expr>>, schema_version: u64, skip_fields: bool) -> Self {
        Self::MinMax(MinMaxKey::new(exprs, schema_version, skip_fields))
    }

    /// Creates a new min-max pruning key for a predicate with bound JSON2 leaf columns.
    pub(crate) fn new_minmax_with_bindings(
        exprs: Arc<Vec<Expr>>,
        bindings: Arc<[JsonFilterBinding]>,
        schema_version: u64,
        skip_fields: bool,
    ) -> Self {
        Self::MinMax(MinMaxKey::new_with_bindings(
            exprs,
            bindings,
            schema_version,
            skip_fields,
        ))
    }

    /// Returns the memory usage of this key.
    pub fn mem_usage(&self) -> usize {
        match self {
            Self::Fulltext(key) => key.mem_usage,
            Self::Bloom(key) => key.mem_usage,
            Self::Inverted(key) => key.mem_usage,
            Self::MinMax(key) => key.mem_usage,
        }
    }
}

/// Key for fulltext index queries.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct FulltextIndexKey {
    predicates: Arc<BTreeMap<IndexTarget, FulltextRequest>>,
    mem_usage: usize,
}

impl FulltextIndexKey {
    /// Creates a new fulltext index key with the given predicates.
    /// Calculates memory usage based on the size of terms and patterns.
    pub fn new(predicates: Arc<BTreeMap<IndexTarget, FulltextRequest>>) -> Self {
        let mem_usage = predicates
            .iter()
            .map(|(target, request)| {
                let target_size = target.approx_mem_size();
                let term_size = request
                    .terms
                    .iter()
                    .map(|term| term.term.len() + size_of::<FulltextTerm>())
                    .sum::<usize>();
                let like_size = request
                    .likes
                    .iter()
                    .map(|like| like.pattern.len() + size_of::<FulltextLike>())
                    .sum::<usize>();
                let regex_size = request
                    .regexes
                    .iter()
                    .map(|regex| regex.pattern.len() + size_of::<FulltextRegex>())
                    .sum::<usize>();
                let or_size = request
                    .or_groups
                    .iter()
                    .map(|group| {
                        group
                            .iter()
                            .map(|branch| {
                                size_of::<OrBranch>()
                                    + branch
                                        .leaves
                                        .iter()
                                        .map(|leaf| {
                                            size_of::<OrBranchLeaf>()
                                                + match leaf {
                                                    OrBranchLeaf::Term(term) => term.term.len(),
                                                    OrBranchLeaf::Like(like) => like.pattern.len(),
                                                }
                                        })
                                        .sum::<usize>()
                            })
                            .sum::<usize>()
                    })
                    .sum::<usize>();
                target_size + term_size + like_size + regex_size + or_size
            })
            .sum();
        Self {
            predicates,
            mem_usage,
        }
    }
}

/// Key for bloom filter queries.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct BloomFilterKey {
    predicates: Arc<BTreeMap<IndexTarget, Vec<InListPredicate>>>,
    mem_usage: usize,
}

impl BloomFilterKey {
    /// Creates a new bloom filter key with the given predicates.
    /// Calculates memory usage based on the size of predicate lists.
    pub fn new(predicates: Arc<BTreeMap<IndexTarget, Vec<InListPredicate>>>) -> Self {
        let mem_usage = predicates
            .iter()
            .map(|(target, predicates)| {
                target.approx_mem_size()
                    + predicates
                        .iter()
                        .map(|predicate| {
                            predicate.list.iter().map(|list| list.len()).sum::<usize>()
                        })
                        .sum::<usize>()
            })
            .sum();
        Self {
            predicates,
            mem_usage,
        }
    }
}

/// Key for inverted index queries.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct InvertedIndexKey {
    predicates: Arc<BTreeMap<IndexTarget, Vec<Predicate>>>,
    mem_usage: usize,
}

impl InvertedIndexKey {
    /// Creates a new inverted index key with the given predicates.
    /// Calculates memory usage based on the type and size of predicates.
    pub fn new(predicates: Arc<BTreeMap<IndexTarget, Vec<Predicate>>>) -> Self {
        let mem_usage = predicates
            .iter()
            .map(|(target, predicates)| {
                target.approx_mem_size()
                    + predicates
                        .iter()
                        .map(|predicate| match predicate {
                            Predicate::InList(predicate) => {
                                predicate.list.iter().map(|list| list.len()).sum::<usize>()
                            }
                            Predicate::Range(_) => size_of::<RangePredicate>(),
                            Predicate::RegexMatch(predicate) => predicate.pattern.len(),
                        })
                        .sum::<usize>()
            })
            .sum();

        Self {
            predicates,
            mem_usage,
        }
    }
}

/// Key for min-max pruning.
#[derive(Debug, Clone, Default)]
pub struct MinMaxKey {
    exprs: Arc<Vec<Expr>>,
    /// Bindings of materialized leaves the predicate was rewritten to.
    bindings: Arc<[JsonFilterBinding]>,
    schema_version: u64,
    skip_fields: bool,
    mem_usage: usize,
}

impl PartialEq for MinMaxKey {
    fn eq(&self, other: &Self) -> bool {
        self.exprs == other.exprs
            && self.bindings == other.bindings
            && self.schema_version == other.schema_version
            && self.skip_fields == other.skip_fields
    }
}

impl Eq for MinMaxKey {}

impl Hash for MinMaxKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.exprs.hash(state);
        self.bindings.hash(state);
        self.schema_version.hash(state);
        self.skip_fields.hash(state);
    }
}

impl MinMaxKey {
    pub fn new(exprs: Arc<Vec<Expr>>, schema_version: u64, skip_fields: bool) -> Self {
        Self::new_with_bindings(exprs, Arc::default(), schema_version, skip_fields)
    }

    pub(crate) fn new_with_bindings(
        exprs: Arc<Vec<Expr>>,
        bindings: Arc<[JsonFilterBinding]>,
        schema_version: u64,
        skip_fields: bool,
    ) -> Self {
        let mut mem_usage = size_of::<Vec<Expr>>()
            + 4 * size_of::<usize>()
            + (exprs.capacity() - exprs.len()) * size_of::<Expr>();
        for expr in exprs.iter() {
            expr.apply(|node| {
                mem_usage += size_of::<Expr>()
                    + match node {
                        Expr::Literal(value, _) => value.size() - size_of_val(value),
                        Expr::Column(column) => column.name.capacity(),
                        Expr::Cast(cast) => cast.field.size(),
                        _ => 0,
                    };
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("size calculation is infallible");
        }
        for binding in bindings.iter() {
            mem_usage += size_of::<JsonFilterBinding>()
                + binding.synthetic_name.capacity()
                + binding.root_column_name.capacity()
                + binding.path.capacity() * size_of::<String>()
                + binding
                    .path
                    .iter()
                    .map(|segment| segment.capacity())
                    .sum::<usize>();
        }
        Self {
            exprs,
            bindings,
            schema_version,
            skip_fields,
            mem_usage,
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use datatypes::arrow::datatypes::DataType as ArrowDataType;
    use index::inverted_index::search::predicate::Range;

    use super::*;
    use crate::sst::parquet::json_leaf::JsonFilterSource;

    #[tokio::test]
    async fn test_inverted_cache_separates_json_paths() {
        let key = |path: &str| {
            PredicateKey::new_inverted(Arc::new(BTreeMap::from([(
                IndexTarget::new_json_path(1, vec![path.into()]).unwrap(),
                vec![Predicate::Range(RangePredicate {
                    range: Range {
                        lower: None,
                        upper: None,
                    },
                })],
            )])))
        };
        let a = key("a");
        let b = key("b");
        let cache = IndexResultCache::new(10000);
        let file = FileId::random();
        cache
            .put(a.clone(), file, Arc::new(RowGroupSelection::new(10, 10)))
            .await;
        assert!(cache.get(&a, file).await.is_some());
        assert!(cache.get(&b, file).await.is_none());
    }

    #[test]
    fn test_minmax_key_should_distinguish_schema_version_and_skip_fields() {
        let exprs = Arc::new(vec![col("col").gt(lit(1_i64))]);
        let key = PredicateKey::new_minmax(exprs.clone(), 1, false);
        assert_ne!(key, PredicateKey::new_minmax(exprs.clone(), 1, true));
        assert_ne!(key, PredicateKey::new_minmax(exprs, 2, false));
    }

    #[test]
    fn test_minmax_key_uses_expr_identity_not_debug_or_estimate() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let d = "\"), None), Literal(Utf8View(\"";
        let (a, b, c) = ("a", "b", "c");
        let in_list = |values: Vec<String>| {
            let list = values
                .into_iter()
                .map(|value| lit(ScalarValue::Utf8View(Some(value))))
                .collect();
            col("label").in_list(list, false)
        };
        let colliding = in_list(vec![format!("{a}{d}{b}"), c.to_string()]);
        let matching = in_list(vec![a.to_string(), format!("{b}{d}{c}")]);
        assert_eq!(format!("{colliding:?}"), format!("{matching:?}"));

        let colliding_key = PredicateKey::new_minmax(Arc::new(vec![colliding]), 0, false);
        let matching_key = PredicateKey::new_minmax(Arc::new(vec![matching]), 0, false);
        assert_ne!(colliding_key, matching_key);

        let first = col("a").eq(lit(1_i64));
        let second = col("b").eq(lit(2_i64));
        let ordered =
            PredicateKey::new_minmax(Arc::new(vec![first.clone(), second.clone()]), 0, false);
        let equal =
            PredicateKey::new_minmax(Arc::new(vec![first.clone(), second.clone()]), 0, false);
        let reversed = PredicateKey::new_minmax(Arc::new(vec![second, first]), 0, false);
        let hash = |key: &PredicateKey| {
            let mut hasher = DefaultHasher::new();
            key.hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(ordered, equal);
        assert_eq!(hash(&ordered), hash(&equal));
        assert_ne!(ordered, reversed);
    }

    #[test]
    fn test_minmax_key_isolates_structured_bindings() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let exprs = || Arc::new(vec![col("__json_leaf_0").eq(lit(1_i64))]);
        let base_binding = || JsonFilterBinding {
            synthetic_name: "__json_leaf_0".to_string(),
            root_column_name: "code".to_string(),
            root_column_id: 0,
            path: vec!["code".to_string()],
            leaf_type: ArrowDataType::Int64,
            source: JsonFilterSource::Materialized { leaf_index: 3 },
        };
        let key = |bindings: Vec<JsonFilterBinding>| {
            PredicateKey::new_minmax_with_bindings(exprs(), bindings.into(), 0, false)
        };
        let plain = PredicateKey::new_minmax(exprs(), 0, false);
        let bound = key(vec![base_binding()]);
        let shared: Arc<[JsonFilterBinding]> = vec![base_binding()].into();
        let shared_key = PredicateKey::new_minmax_with_bindings(exprs(), shared.clone(), 0, false);
        let PredicateKey::MinMax(shared_key) = shared_key else {
            unreachable!();
        };
        assert!(Arc::ptr_eq(&shared, &shared_key.bindings));

        assert_ne!(plain, bound);
        for binding in [
            JsonFilterBinding {
                source: JsonFilterSource::Materialized { leaf_index: 4 },
                ..base_binding()
            },
            JsonFilterBinding {
                leaf_type: ArrowDataType::Utf8View,
                ..base_binding()
            },
            JsonFilterBinding {
                path: vec!["other".to_string()],
                ..base_binding()
            },
            JsonFilterBinding {
                root_column_name: "other".to_string(),
                ..base_binding()
            },
            JsonFilterBinding {
                root_column_id: 1,
                ..base_binding()
            },
            JsonFilterBinding {
                synthetic_name: "__json_leaf_1".to_string(),
                ..base_binding()
            },
        ] {
            assert_ne!(bound, key(vec![binding]));
        }
        assert_ne!(bound, key(vec![base_binding(), base_binding()]));
        assert_eq!(bound, key(vec![base_binding()]));

        let mut padded = base_binding();
        let mut segment = String::with_capacity(64);
        segment.push_str("code");
        padded.path = vec![segment];
        let padded_key = key(vec![padded]);
        assert_eq!(bound, padded_key);
        assert!(bound.mem_usage() > plain.mem_usage());
        assert!(padded_key.mem_usage() > bound.mem_usage());

        let hash = |key: &PredicateKey| {
            let mut hasher = DefaultHasher::new();
            key.hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(hash(&bound), hash(&padded_key));
    }

    #[tokio::test]
    async fn test_cache_capacity_limit() {
        let file = FileId::random();
        let predicate =
            PredicateKey::new_minmax(Arc::new(vec![col("tag").eq(lit("foo"))]), 1, false);
        let selection = Arc::new(RowGroupSelection::new(10, 10));
        let cache = IndexResultCache::new(
            (ENTRY_OVERHEAD + predicate.mem_usage() + selection.mem_usage()) as u64,
        );
        let block_key = SeriesIndexKey {
            generation: file,
            part_id: 0,
            offset: 0,
        };
        let block = IndexResultKey::SeriesBlock(block_key);

        let parquet_only = IndexResultCache::new(cache.cache.capacity());
        parquet_only
            .put(predicate.clone(), file, selection.clone())
            .await;
        parquet_only.cache.run_pending_tasks().await;
        assert!(parquet_only.get(&predicate, file).await.is_some());

        cache
            .load_series_block(block_key, async {
                Ok(DecodedProjection::from([(
                    "tag".into(),
                    Arc::new(Decoded::Null(10)),
                )]))
            })
            .await
            .unwrap();
        cache.cache.run_pending_tasks().await;
        assert!(cache.cache.get(&block).await.is_some());

        cache.put(predicate.clone(), file, selection).await;
        cache.cache.run_pending_tasks().await;
        assert_eq!(cache.cache.entry_count(), 1);
        assert!(cache.cache.weighted_size() <= cache.cache.capacity());
        assert_ne!(
            cache.get(&predicate, file).await.is_some(),
            cache.cache.get(&block).await.is_some()
        );
    }

    #[tokio::test]
    async fn series_probes_return_the_filled_entry_and_load_nothing() {
        let key = SeriesIndexKey {
            generation: FileId::random(),
            part_id: 0,
            offset: 8,
        };
        let cache = IndexResultCache::new(1024 * 1024);
        assert!(cache.lookup_series_column(key).await.is_none());
        assert!(
            cache
                .cache
                .get(&IndexResultKey::SeriesColumn(key))
                .await
                .is_none()
        );
        let filled = cache
            .fill_series_column(key, async { Ok(Decoded::Null(2)) })
            .await
            .unwrap();
        cache.cache.run_pending_tasks().await;
        let probed = cache
            .lookup_series_column(key)
            .await
            .expect("a filled column is resident");
        assert!(Arc::ptr_eq(&filled, &probed));

        let key = SeriesIndexKey { part_id: 1, ..key };
        assert!(cache.lookup_series_block(key).await.is_none());
        assert!(
            cache
                .cache
                .get(&IndexResultKey::SeriesBlock(key))
                .await
                .is_none()
        );
        let projection = DecodedProjection::from([("tag".into(), Arc::new(Decoded::Null(2)))]);
        let loaded = cache
            .load_series_block(key, async { Ok(projection) })
            .await
            .unwrap();
        cache.cache.run_pending_tasks().await;
        let resident = cache
            .lookup_series_block(key)
            .await
            .expect("a loaded block is resident");
        assert!(Arc::ptr_eq(&loaded, &resident));
    }
}
