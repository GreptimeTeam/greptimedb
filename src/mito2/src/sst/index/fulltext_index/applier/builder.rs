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

use common_base::term_token::extract_like_probes;
use common_telemetry::warn;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::{Like, ScalarFunction};
use datafusion_expr::{BinaryExpr, Expr, Operator};
use datatypes::schema::FulltextBackend;
use index::target::IndexTarget;
use object_store::ObjectStore;
use puffin::puffin_manager::cache::PuffinMetadataCacheRef;
use store_api::metadata::RegionMetadata;
use store_api::region_request::PathType;

use crate::cache::file_cache::FileCacheRef;
use crate::cache::index::bloom_filter_index::BloomFilterIndexCacheRef;
use crate::error::Result;
use crate::sst::index::column::{fulltext_target_options, json_index_target};
use crate::sst::index::fulltext_index::applier::FulltextIndexApplier;
use crate::sst::index::puffin_manager::PuffinManagerFactory;

/// A request for fulltext index.
///
/// It contains all the queries and terms for a column.
#[derive(Default, Debug, Clone, PartialEq, Eq, Hash)]
pub struct FulltextRequest {
    pub queries: Vec<FulltextQuery>,
    pub terms: Vec<FulltextTerm>,
    pub likes: Vec<FulltextLike>,
    /// Each inner `Vec` is one disjunction: a row group is prunable only if it
    /// contains none of its branches. Groups are conjoined with each other and with
    /// `terms`/`likes`.
    pub or_groups: Vec<Vec<OrBranch>>,
}

/// A query to be matched in fulltext index.
///
/// `query` is the query to be matched, e.g. "+foo -bar" in `SELECT * FROM t WHERE matches(text, "+foo -bar")`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FulltextQuery(pub String);

/// A term to be matched in fulltext index.
///
/// `term` is the term to be matched, e.g. "foo" in `SELECT * FROM t WHERE matches_term(text, "foo")`.
/// `col_lowered` indicates whether the column is lowercased, e.g. `col_lowered = true` when `matches_term(lower(text), "foo")`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FulltextTerm {
    pub col_lowered: bool,
    pub term: String,
}

/// A case-sensitive `LIKE` pattern to be matched in fulltext index.
///
/// `pattern` is e.g. "%foo bar%" in `SELECT * FROM t WHERE text LIKE '%foo bar%'`.
/// `col_lowered` indicates whether the column is lowercased, e.g. `lower(text) LIKE '%foo bar%'`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FulltextLike {
    pub col_lowered: bool,
    pub pattern: String,
}

/// One branch of a `matches_term`/`LIKE` disjunction on a single index target.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum OrBranch {
    Term(FulltextTerm),
    Like(FulltextLike),
}

/// `FulltextIndexApplierBuilder` is a builder for `FulltextIndexApplier`.
pub struct FulltextIndexApplierBuilder<'a> {
    table_dir: String,
    path_type: PathType,
    store: ObjectStore,
    puffin_manager_factory: PuffinManagerFactory,
    metadata: &'a RegionMetadata,
    file_cache: Option<FileCacheRef>,
    puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
    bloom_filter_cache: Option<BloomFilterIndexCacheRef>,
}

impl<'a> FulltextIndexApplierBuilder<'a> {
    /// Creates a new `FulltextIndexApplierBuilder`.
    pub fn new(
        table_dir: String,
        path_type: PathType,
        store: ObjectStore,
        puffin_manager_factory: PuffinManagerFactory,
        metadata: &'a RegionMetadata,
    ) -> Self {
        Self {
            table_dir,
            path_type,
            store,
            puffin_manager_factory,
            metadata,
            file_cache: None,
            puffin_metadata_cache: None,
            bloom_filter_cache: None,
        }
    }

    /// Sets the file cache to be used by the `FulltextIndexApplier`.
    pub fn with_file_cache(mut self, file_cache: Option<FileCacheRef>) -> Self {
        self.file_cache = file_cache;
        self
    }

    /// Sets the puffin metadata cache to be used by the `FulltextIndexApplier`.
    pub fn with_puffin_metadata_cache(
        mut self,
        puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
    ) -> Self {
        self.puffin_metadata_cache = puffin_metadata_cache;
        self
    }

    /// Sets the bloom filter cache to be used by the `FulltextIndexApplier`.
    pub fn with_bloom_filter_cache(
        mut self,
        bloom_filter_cache: Option<BloomFilterIndexCacheRef>,
    ) -> Self {
        self.bloom_filter_cache = bloom_filter_cache;
        self
    }

    /// Builds `SstIndexApplier` from the given expressions.
    pub fn build(self, exprs: &[Expr]) -> Result<Option<FulltextIndexApplier>> {
        let mut requests = BTreeMap::new();
        for expr in exprs {
            Self::extract_requests(expr, self.metadata, &mut requests);
        }

        // Check if any request carries a usable probe
        let has_requests = requests.iter().any(|(_, request)| {
            !request.queries.is_empty()
                || !request.terms.is_empty()
                || !request.likes.is_empty()
                || !request.or_groups.is_empty()
        });

        Ok(has_requests.then(|| {
            FulltextIndexApplier::new(
                self.table_dir,
                self.path_type,
                self.store,
                requests,
                self.puffin_manager_factory,
                self.metadata,
            )
            .with_file_cache(self.file_cache)
            .with_puffin_metadata_cache(self.puffin_metadata_cache)
            .with_bloom_filter_cache(self.bloom_filter_cache)
        }))
    }

    fn extract_requests(
        expr: &Expr,
        metadata: &'a RegionMetadata,
        requests: &mut BTreeMap<IndexTarget, FulltextRequest>,
    ) {
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) = expr
        {
            Self::extract_requests(left, metadata, requests);
            Self::extract_requests(right, metadata, requests);
            return;
        }
        let result = match expr {
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::Or, ..
            }) => Self::extract_or_request(expr, metadata, requests),
            _ => Self::extract_request(expr, metadata, requests),
        };
        if let Err(err) = result {
            warn!(err; "Failed to extract fulltext index predicate from {expr}");
        }
    }

    /// Extracts an `OR` chain of `matches_term`/`LIKE` leaves as one group of probes.
    ///
    /// Every leaf of the chain must be on the same index target, and every leaf must
    /// be a term probe: a chain holding a nested `AND`, `NOT`, `ILIKE`, `matches`, or
    /// a second target yields no group. The expression then keeps pruning nothing
    /// rather than pruning on a subset of its disjunction.
    fn extract_or_request(
        expr: &Expr,
        metadata: &RegionMetadata,
        requests: &mut BTreeMap<IndexTarget, FulltextRequest>,
    ) -> Result<()> {
        let mut leaves = Vec::new();
        if !Self::flatten_or_leaves(metadata, expr, &mut leaves)? {
            return Ok(());
        }
        let Some((target, _)) = leaves.first().cloned() else {
            return Ok(());
        };
        if leaves.iter().any(|(leaf_target, _)| *leaf_target != target) {
            return Ok(());
        }

        requests
            .entry(target)
            .or_default()
            .or_groups
            .push(leaves.into_iter().map(|(_, branch)| branch).collect());
        Ok(())
    }

    /// Collects the leaves of a same-target `OR` chain in order.
    ///
    /// Returns `false` if any operand is not a term probe, in which case the caller
    /// drops the whole chain.
    fn flatten_or_leaves(
        metadata: &RegionMetadata,
        expr: &Expr,
        leaves: &mut Vec<(IndexTarget, OrBranch)>,
    ) -> Result<bool> {
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) = expr
        {
            let left_ok = Self::flatten_or_leaves(metadata, left, leaves)?;
            let right_ok = Self::flatten_or_leaves(metadata, right, leaves)?;
            return Ok(left_ok && right_ok);
        }
        let Some(leaf) = Self::expr_to_or_branch(metadata, expr)? else {
            return Ok(false);
        };
        leaves.push(leaf);
        Ok(true)
    }

    /// Converts one operand of an `OR` chain into a branch on its index target.
    ///
    /// Only leaves are accepted: `AND`, `NOT`, `ILIKE`, and `matches` all return `None`.
    fn expr_to_or_branch(
        metadata: &RegionMetadata,
        expr: &Expr,
    ) -> Result<Option<(IndexTarget, OrBranch)>> {
        Ok(match expr {
            Expr::Like(like) => Self::expr_to_like(metadata, like)?
                .map(|(target, like)| (target, OrBranch::Like(like))),
            Expr::ScalarFunction(func) => Self::expr_to_term(metadata, func)?
                .map(|(target, term)| (target, OrBranch::Term(term))),
            _ => None,
        })
    }

    fn extract_request(
        expr: &Expr,
        metadata: &RegionMetadata,
        requests: &mut BTreeMap<IndexTarget, FulltextRequest>,
    ) -> Result<()> {
        match expr {
            Expr::Like(like) => {
                if let Some((target, like)) = Self::expr_to_like(metadata, like)? {
                    requests.entry(target).or_default().likes.push(like);
                }
            }
            Expr::ScalarFunction(func) => {
                if let Some((target, query)) = Self::expr_to_query(metadata, func)? {
                    requests.entry(target).or_default().queries.push(query);
                } else if let Some((target, term)) = Self::expr_to_term(metadata, func)? {
                    requests.entry(target).or_default().terms.push(term);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn expr_to_query(
        metadata: &RegionMetadata,
        f: &ScalarFunction,
    ) -> Result<Option<(IndexTarget, FulltextQuery)>> {
        if f.name() != "matches" {
            return Ok(None);
        }
        if f.args.len() != 2 {
            return Ok(None);
        }

        let Some(target) = Self::index_target_from_expr(metadata, &f.args[0])? else {
            return Ok(None);
        };

        let Expr::Literal(
            ScalarValue::Utf8(Some(query))
            | ScalarValue::LargeUtf8(Some(query))
            | ScalarValue::Utf8View(Some(query)),
            _,
        ) = &f.args[1]
        else {
            return Ok(None);
        };

        Ok(Some((target, FulltextQuery(query.clone()))))
    }

    fn expr_to_term(
        metadata: &RegionMetadata,
        f: &ScalarFunction,
    ) -> Result<Option<(IndexTarget, FulltextTerm)>> {
        if f.name() != "matches_term" {
            return Ok(None);
        }
        if f.args.len() != 2 {
            return Ok(None);
        }

        let (expr, lowered) = Self::unwrap_lower(&f.args[0]);
        let Some(target) = Self::index_target_from_expr(metadata, expr)? else {
            return Ok(None);
        };

        let Expr::Literal(
            ScalarValue::Utf8(Some(term))
            | ScalarValue::LargeUtf8(Some(term))
            | ScalarValue::Utf8View(Some(term)),
            _,
        ) = &f.args[1]
        else {
            return Ok(None);
        };

        Ok(Some((
            target,
            FulltextTerm {
                col_lowered: lowered,
                term: term.clone(),
            },
        )))
    }

    fn expr_to_like(
        metadata: &RegionMetadata,
        like: &Like,
    ) -> Result<Option<(IndexTarget, FulltextLike)>> {
        // `ILIKE` uses Unicode case folding, which disagrees with the index's
        // `to_lowercase` on characters like 'ſ', so its probes could miss rows.
        if like.negated || like.case_insensitive {
            return Ok(None);
        }
        // Probes assume arrow's default `\` escape.
        if !matches!(like.escape_char, None | Some('\\')) {
            return Ok(None);
        }

        let (expr, col_lowered) = Self::unwrap_lower(&like.expr);
        let Some(target) = Self::index_target_from_expr(metadata, expr)? else {
            return Ok(None);
        };
        let Some(options) = fulltext_target_options(metadata, &target)? else {
            return Ok(None);
        };
        if options.backend != FulltextBackend::Bloom {
            return Ok(None);
        }

        let Expr::Literal(
            ScalarValue::Utf8(Some(pattern))
            | ScalarValue::LargeUtf8(Some(pattern))
            | ScalarValue::Utf8View(Some(pattern)),
            _,
        ) = like.pattern.as_ref()
        else {
            return Ok(None);
        };
        if extract_like_probes(pattern).is_empty() {
            return Ok(None);
        }

        Ok(Some((
            target,
            FulltextLike {
                col_lowered,
                pattern: pattern.clone(),
            },
        )))
    }

    /// Resolves a column reference or JSON path expression to a single index target.
    /// Returns `None` for unsupported expressions without traversing their children.
    fn index_target_from_expr(
        metadata: &RegionMetadata,
        expr: &Expr,
    ) -> Result<Option<IndexTarget>> {
        if let Expr::Column(col) = expr {
            let Some(col) = metadata.column_by_name(&col.name) else {
                return Ok(None);
            };
            if !col.column_schema.data_type.is_string() {
                return Ok(None);
            }
            let target = IndexTarget::ColumnId(col.column_id);
            return Ok(fulltext_target_options(metadata, &target)?.map(|_| target));
        }
        let Some((target, ty)) = json_index_target(metadata, expr, |hint| {
            hint.fulltext_index
                .as_ref()
                .is_some_and(|options| options.enable)
        })?
        else {
            return Ok(None);
        };
        Ok(ty.is_string().then_some(target))
    }

    /// Returns the inner expression and `true` for `lower(expr)`, or the original
    /// expression and `false` otherwise.
    fn unwrap_lower(expr: &Expr) -> (&Expr, bool) {
        if let Expr::ScalarFunction(func) = expr
            && let Some(inner) = Self::extract_lower_arg(func)
        {
            return (inner, true);
        }
        (expr, false)
    }

    fn extract_lower_arg(lower_func: &ScalarFunction) -> Option<&Expr> {
        if lower_func.args.len() != 1 {
            return None;
        }

        if lower_func.name() != "lower" {
            return None;
        }

        Some(&lower_func.args[0])
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_function::function::FunctionRef;
    use common_function::function_factory::ScalarFunctionFactory;
    use common_function::scalars::json::json_get::JsonGetWithType;
    use common_function::scalars::matches::MatchesFunction;
    use common_function::scalars::matches_term::MatchesTermFunction;
    use datafusion::functions::string::lower;
    use datafusion_common::Column;
    use datafusion_expr::expr::{Like, ScalarFunction};
    use datafusion_expr::{Literal, ScalarUDF};
    use datatypes::schema::{FULLTEXT_KEY, FulltextOptions};
    use store_api::metadata::RegionMetadataBuilder;

    use super::*;
    use crate::sst::index::fulltext_index::applier::tests::{
        json_metadata, mock_metadata_with_fulltext, mock_metadata_without_fulltext,
    };

    #[test]
    fn test_json_fulltext_predicate_extraction() {
        let options = FulltextOptions {
            enable: true,
            ..Default::default()
        };
        let metadata = json_metadata(Some(options));
        let target = IndexTarget::new_json_path(3, vec!["message".into()]).unwrap();
        for literal in [
            ScalarValue::Utf8(Some("error timeout".into())),
            ScalarValue::LargeUtf8(Some("error timeout".into())),
            ScalarValue::Utf8View(Some("error timeout".into())),
        ] {
            let expr = json_expr("$.message", Some(ScalarValue::Utf8View(None)));
            let query = ScalarFunction::new_udf(
                matches_func(),
                vec![expr.clone(), Expr::Literal(literal.clone(), None)],
            );
            assert_eq!(
                FulltextIndexApplierBuilder::expr_to_query(&metadata, &query).unwrap(),
                Some((target.clone(), FulltextQuery("error timeout".into())))
            );
            for lowered in [false, true] {
                let expr = if lowered {
                    lower().call(vec![expr.clone()])
                } else {
                    expr.clone()
                };
                let term = ScalarFunction::new_udf(
                    matches_term_func(),
                    vec![expr.clone(), Expr::Literal(literal.clone(), None)],
                );
                let (actual, term) = FulltextIndexApplierBuilder::expr_to_term(&metadata, &term)
                    .unwrap()
                    .unwrap();
                assert_eq!(actual, target);
                assert_eq!(
                    term,
                    FulltextTerm {
                        col_lowered: lowered,
                        term: "error timeout".into()
                    }
                );
                let like = Like::new(
                    false,
                    Box::new(expr),
                    Box::new(Expr::Literal(literal.clone(), None)),
                    None,
                    false,
                );
                let (actual, like) = FulltextIndexApplierBuilder::expr_to_like(&metadata, &like)
                    .unwrap()
                    .unwrap();
                assert_eq!(actual, target);
                assert_eq!(
                    like,
                    FulltextLike {
                        col_lowered: lowered,
                        pattern: "error timeout".into()
                    }
                );
            }
        }
        for expr in [
            json_expr("$.missing", None),
            json_expr("$.message", Some(ScalarValue::Int64(None))),
        ] {
            assert!(
                FulltextIndexApplierBuilder::index_target_from_expr(&metadata, &expr)
                    .unwrap()
                    .is_none()
            );
        }
        for options in [None, Some(FulltextOptions::default())] {
            let metadata = json_metadata(options);
            let path = json_expr("$.message", None);
            for expr in [
                matches_func().call(vec![path.clone(), "error".lit()]),
                matches_term_func().call(vec![path.clone(), "error".lit()]),
                path.like("%error timeout%".lit()),
            ] {
                let mut requests = BTreeMap::new();
                FulltextIndexApplierBuilder::extract_requests(&expr, &metadata, &mut requests);
                assert!(requests.is_empty(), "{expr}");
            }
        }
    }

    fn json_expr(path: &str, ty: Option<ScalarValue>) -> Expr {
        let mut args = vec![datafusion_expr::col("attrs"), datafusion_expr::lit(path)];
        if let Some(ty) = ty {
            args.push(Expr::Literal(ty, None));
        }
        Expr::ScalarFunction(ScalarFunction::new_udf(JsonGetWithType::udf(), args))
    }

    fn mock_metadata() -> RegionMetadata {
        mock_metadata_with_fulltext(FulltextBackend::Bloom)
    }

    fn matches_func() -> Arc<ScalarUDF> {
        Arc::new(
            ScalarFunctionFactory::from(Arc::new(MatchesFunction::default()) as FunctionRef)
                .provide(Default::default()),
        )
    }

    fn matches_term_func() -> Arc<ScalarUDF> {
        Arc::new(
            ScalarFunctionFactory::from(Arc::new(MatchesTermFunction::default()) as FunctionRef)
                .provide(Default::default()),
        )
    }

    #[test]
    fn test_ordinary_fulltext_requests_require_enabled_index() {
        for options in [
            None,
            Some(FulltextOptions::default()),
            Some(FulltextOptions {
                enable: true,
                ..Default::default()
            }),
            Some(FulltextOptions {
                enable: true,
                backend: FulltextBackend::Tantivy,
                ..Default::default()
            }),
        ] {
            let enabled = options.as_ref().is_some_and(|options| options.enable);
            let bloom_enabled = options
                .as_ref()
                .is_some_and(|options| options.enable && options.backend == FulltextBackend::Bloom);
            let mut metadata = mock_metadata_without_fulltext();
            if let Some(options) = options {
                metadata.column_metadatas[0]
                    .column_schema
                    .set_fulltext_options(&options)
                    .unwrap();
            }
            let column = datafusion_expr::col("text");
            let expressions = [
                (
                    matches_func().call(vec![column.clone(), "error".lit()]),
                    enabled,
                ),
                (
                    matches_term_func().call(vec![column.clone(), "error".lit()]),
                    enabled,
                ),
                (
                    matches_term_func()
                        .call(vec![lower().call(vec![column.clone()]), "error".lit()]),
                    enabled,
                ),
                (column.like("%error timeout retry%".lit()), bloom_enabled),
            ];
            for (expr, expected) in expressions {
                let mut requests = BTreeMap::new();
                FulltextIndexApplierBuilder::extract_requests(&expr, &metadata, &mut requests);
                assert_eq!(!requests.is_empty(), expected, "{expr}");
            }
        }
    }

    #[test]
    fn test_expr_to_query_basic() {
        let metadata = mock_metadata();
        for literal in [
            ScalarValue::Utf8(Some("foo".into())),
            ScalarValue::LargeUtf8(Some("foo".into())),
            ScalarValue::Utf8View(Some("foo".into())),
        ] {
            let func = ScalarFunction::new_udf(
                matches_func(),
                vec![datafusion_expr::col("text"), Expr::Literal(literal, None)],
            );
            assert_eq!(
                FulltextIndexApplierBuilder::expr_to_query(&metadata, &func).unwrap(),
                Some((IndexTarget::ColumnId(1), FulltextQuery("foo".into())))
            );
        }
    }

    #[test]
    fn test_expr_to_query_wrong_num_args() {
        let metadata = mock_metadata();

        let func = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text"))],
            func: matches_func(),
        };

        assert!(
            FulltextIndexApplierBuilder::expr_to_query(&metadata, &func)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_expr_to_query_not_found_column() {
        let metadata = mock_metadata();

        let func = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("not_found")), "foo".lit()],
            func: matches_func(),
        };

        assert!(
            FulltextIndexApplierBuilder::expr_to_query(&metadata, &func)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_expr_to_query_column_wrong_data_type() {
        let metadata = mock_metadata();

        let func = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("ts")), "foo".lit()],
            func: matches_func(),
        };

        assert!(
            FulltextIndexApplierBuilder::expr_to_query(&metadata, &func)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_expr_to_query_pattern_not_string() {
        let metadata = mock_metadata();

        let func = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text")), 42.lit()],
            func: matches_func(),
        };

        assert!(
            FulltextIndexApplierBuilder::expr_to_query(&metadata, &func)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_expr_to_term_basic() {
        let metadata = mock_metadata();
        for literal in [
            ScalarValue::Utf8(Some("foo".into())),
            ScalarValue::LargeUtf8(Some("foo".into())),
            ScalarValue::Utf8View(Some("foo".into())),
        ] {
            let func = ScalarFunction::new_udf(
                matches_term_func(),
                vec![datafusion_expr::col("text"), Expr::Literal(literal, None)],
            );
            assert_eq!(
                FulltextIndexApplierBuilder::expr_to_term(&metadata, &func).unwrap(),
                Some((
                    IndexTarget::ColumnId(1),
                    FulltextTerm {
                        col_lowered: false,
                        term: "foo".into()
                    }
                ))
            );
        }
    }

    #[test]
    fn test_expr_to_term_with_lower() {
        let metadata = mock_metadata();

        let lower_func_expr = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text"))],
            func: lower(),
        };

        let func = ScalarFunction {
            args: vec![Expr::ScalarFunction(lower_func_expr), "foo".lit()],
            func: matches_term_func(),
        };

        let (target, term) = FulltextIndexApplierBuilder::expr_to_term(&metadata, &func)
            .unwrap()
            .unwrap();
        assert_eq!(target, IndexTarget::ColumnId(1));
        assert_eq!(
            term,
            FulltextTerm {
                col_lowered: true,
                term: "foo".to_string(),
            }
        );
    }

    #[test]
    fn test_expr_to_term_wrong_num_args() {
        let metadata = mock_metadata();

        let func = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text"))],
            func: matches_term_func(),
        };

        assert!(
            FulltextIndexApplierBuilder::expr_to_term(&metadata, &func)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_expr_to_term_wrong_function_name() {
        let metadata = mock_metadata();

        let func = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text")), "foo".lit()],
            func: matches_func(), // Using 'matches' instead of 'matches_term'
        };

        assert!(
            FulltextIndexApplierBuilder::expr_to_term(&metadata, &func)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_extract_lower_arg() {
        let func = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text"))],
            func: lower(),
        };

        let arg = FulltextIndexApplierBuilder::extract_lower_arg(&func).unwrap();
        match arg {
            Expr::Column(c) => {
                assert_eq!(c.name, "text");
            }
            _ => panic!("Expected Column expression"),
        }
    }

    #[test]
    fn test_extract_lower_arg_wrong_function() {
        let func = ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text"))],
            func: matches_func(), // Not 'lower'
        };

        assert!(FulltextIndexApplierBuilder::extract_lower_arg(&func).is_none());
    }

    #[test]
    fn test_extract_requests() {
        let metadata = mock_metadata();

        // Create a matches expression
        let matches_expr = Expr::ScalarFunction(ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text")), "foo".lit()],
            func: matches_func(),
        });

        let mut requests = BTreeMap::new();
        FulltextIndexApplierBuilder::extract_requests(&matches_expr, &metadata, &mut requests);

        assert_eq!(requests.len(), 1);
        let request = requests.get(&IndexTarget::ColumnId(1)).unwrap();
        assert_eq!(request.queries.len(), 1);
        assert_eq!(request.terms.len(), 0);
        assert_eq!(request.queries[0], FulltextQuery("foo".to_string()));
    }

    #[test]
    fn test_expr_to_like() {
        let like = |negated, case_insensitive, escape_char, pattern: &str| Like {
            negated,
            expr: Box::new(Expr::Column(Column::from_name("text"))),
            pattern: Box::new(pattern.lit()),
            escape_char,
            case_insensitive,
        };
        let bloom = mock_metadata_with_fulltext(FulltextBackend::Bloom);

        for escape_char in [None, Some('\\')] {
            assert_eq!(
                FulltextIndexApplierBuilder::expr_to_like(
                    &bloom,
                    &like(false, false, escape_char, "%foo bar baz%")
                )
                .unwrap(),
                Some((
                    IndexTarget::ColumnId(1),
                    FulltextLike {
                        col_lowered: false,
                        pattern: "%foo bar baz%".to_string(),
                    }
                ))
            );
        }
        let lowered = Like {
            expr: Box::new(Expr::ScalarFunction(ScalarFunction {
                args: vec![Expr::Column(Column::from_name("text"))],
                func: lower(),
            })),
            ..like(false, false, None, "%foo bar baz%")
        };
        assert_eq!(
            FulltextIndexApplierBuilder::expr_to_like(&bloom, &lowered).unwrap(),
            Some((
                IndexTarget::ColumnId(1),
                FulltextLike {
                    col_lowered: true,
                    pattern: "%foo bar baz%".to_string(),
                }
            ))
        );
        // NOT LIKE, ILIKE and other escape characters can't use the probes, and
        // '%foo%' has none.
        for like in [
            like(true, false, None, "%foo bar baz%"),
            like(false, true, None, "%foo bar baz%"),
            like(false, false, Some('!'), "%foo bar baz%"),
            like(false, false, None, "%foo%"),
        ] {
            assert_eq!(
                FulltextIndexApplierBuilder::expr_to_like(&bloom, &like).unwrap(),
                None
            );
        }
        // Only columns with a bloom fulltext index.
        for metadata in [
            mock_metadata_without_fulltext(),
            mock_metadata_with_fulltext(FulltextBackend::Tantivy),
        ] {
            assert_eq!(
                FulltextIndexApplierBuilder::expr_to_like(
                    &metadata,
                    &like(false, false, None, "%foo bar baz%")
                )
                .unwrap(),
                None
            );
        }
    }

    #[test]
    fn test_extract_requests_boolean_boundaries() {
        let metadata = json_metadata(Some(FulltextOptions {
            enable: true,
            ..Default::default()
        }));
        let ordinary = matches_func().call(vec![datafusion_expr::col("text"), "error".lit()]);
        let json = matches_term_func().call(vec![json_expr("$.message", None), "error".lit()]);
        let ordinary_target = IndexTarget::ColumnId(1);
        let json_target = IndexTarget::new_json_path(3, vec!["message".into()]).unwrap();
        for (expr, expected) in [
            (
                ordinary.clone().and(json.clone()),
                vec![ordinary_target.clone(), json_target],
            ),
            (ordinary.clone().or(json.clone()), vec![]),
            (Expr::Not(Box::new(json.clone())), vec![]),
            (
                ordinary.clone().and(json.or(ordinary.clone())),
                vec![ordinary_target],
            ),
        ] {
            let mut requests = BTreeMap::new();
            FulltextIndexApplierBuilder::extract_requests(&expr, &metadata, &mut requests);
            assert_eq!(
                requests.keys().cloned().collect::<Vec<_>>(),
                expected,
                "{expr}"
            );
        }
    }

    #[test]
    fn test_extract_requests_keeps_valid_conjunct_on_error() {
        let mut metadata = json_metadata(Some(FulltextOptions {
            enable: true,
            ..Default::default()
        }));
        let column = &mut metadata.column_metadatas[0].column_schema;
        let mut options = column.metadata().clone();
        options.insert(FULLTEXT_KEY.into(), "invalid json".into());
        *column = column.clone().with_metadata(options);
        let metadata = RegionMetadataBuilder::from_existing(metadata)
            .build()
            .unwrap();
        let column = datafusion_expr::col("text");
        let valid = matches_term_func().call(vec![json_expr("$.message", None), "error".lit()]);
        let expected = BTreeMap::from([(
            IndexTarget::new_json_path(3, vec!["message".into()]).unwrap(),
            FulltextRequest {
                terms: vec![FulltextTerm {
                    col_lowered: false,
                    term: "error".into(),
                }],
                ..Default::default()
            },
        )]);
        for invalid in [
            matches_func().call(vec![column.clone(), "error".lit()]),
            matches_term_func().call(vec![column.clone(), "error".lit()]),
            column.like("%error timeout%".lit()),
        ] {
            let mut requests = BTreeMap::new();
            assert!(
                FulltextIndexApplierBuilder::extract_request(&invalid, &metadata, &mut requests)
                    .is_err()
            );
            assert!(requests.is_empty());
            for expr in [
                invalid.clone().and(valid.clone()),
                valid.clone().and(invalid),
            ] {
                FulltextIndexApplierBuilder::extract_requests(&expr, &metadata, &mut requests);
                assert_eq!(requests, expected, "{expr}");
                requests.clear();
            }
        }
    }

    #[test]
    fn test_extract_multiple_requests() {
        let metadata = mock_metadata();

        // Create a matches expression
        let matches_expr = Expr::ScalarFunction(ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text")), "foo".lit()],
            func: matches_func(),
        });

        // Create a matches_term expression
        let matches_term_expr = Expr::ScalarFunction(ScalarFunction {
            args: vec![Expr::Column(Column::from_name("text")), "bar".lit()],
            func: matches_term_func(),
        });

        // Create a binary expression combining both
        let binary_expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(matches_expr),
            op: Operator::And,
            right: Box::new(matches_term_expr),
        });

        let mut requests = BTreeMap::new();
        FulltextIndexApplierBuilder::extract_requests(&binary_expr, &metadata, &mut requests);

        assert_eq!(requests.len(), 1);
        let request = requests.get(&IndexTarget::ColumnId(1)).unwrap();
        assert_eq!(request.queries.len(), 1);
        assert_eq!(request.terms.len(), 1);
        assert_eq!(request.queries[0], FulltextQuery("foo".to_string()));
        assert_eq!(
            request.terms[0],
            FulltextTerm {
                col_lowered: false,
                term: "bar".to_string(),
            }
        );
    }

    fn term(text: &str, col_lowered: bool) -> Expr {
        let col = datafusion_expr::col("text");
        let col = if col_lowered {
            lower().call(vec![col])
        } else {
            col
        };
        matches_term_func().call(vec![col, text.lit()])
    }

    fn or_branches(requests: &BTreeMap<IndexTarget, FulltextRequest>) -> Vec<Vec<OrBranch>> {
        assert_eq!(requests.len(), 1, "{requests:?}");
        let request = requests.get(&IndexTarget::ColumnId(1)).unwrap();
        assert!(request.terms.is_empty() && request.likes.is_empty());
        request.or_groups.clone()
    }

    fn extract(expr: &Expr, metadata: &RegionMetadata) -> BTreeMap<IndexTarget, FulltextRequest> {
        let mut requests = BTreeMap::new();
        FulltextIndexApplierBuilder::extract_requests(expr, metadata, &mut requests);
        requests
    }

    #[test]
    fn test_extract_requests_or_group() {
        let metadata = mock_metadata();
        let alpha = term("alpha", false);
        let beta = term("beta", false);
        let gamma = datafusion_expr::col("text").like("% gamma theta%".lit());

        for (expr, expected) in [
            (
                alpha.clone().or(beta.clone()),
                vec![
                    OrBranch::Term(FulltextTerm {
                        col_lowered: false,
                        term: "alpha".into(),
                    }),
                    OrBranch::Term(FulltextTerm {
                        col_lowered: false,
                        term: "beta".into(),
                    }),
                ],
            ),
            (
                term("alpha", true).or(beta.clone()),
                vec![
                    OrBranch::Term(FulltextTerm {
                        col_lowered: true,
                        term: "alpha".into(),
                    }),
                    OrBranch::Term(FulltextTerm {
                        col_lowered: false,
                        term: "beta".into(),
                    }),
                ],
            ),
            (
                alpha.clone().or(gamma),
                vec![
                    OrBranch::Term(FulltextTerm {
                        col_lowered: false,
                        term: "alpha".into(),
                    }),
                    OrBranch::Like(FulltextLike {
                        col_lowered: false,
                        pattern: "% gamma theta%".into(),
                    }),
                ],
            ),
        ] {
            let requests = extract(&expr, &metadata);
            assert_eq!(or_branches(&requests), vec![expected], "{expr}");
        }
    }

    #[test]
    fn test_extract_requests_or_rejects_nested() {
        let metadata = mock_metadata();
        let alpha = term("alpha", false);
        let beta = term("beta", false);
        let gamma = term("gamma", false);
        for expr in [
            // An `AND` on either side of the `OR`.
            alpha.clone().and(beta.clone()).or(beta.clone()),
            alpha.clone().or(beta.clone().and(alpha.clone())),
            // An `AND` inside a longer chain.
            alpha
                .clone()
                .or(beta.clone())
                .or(gamma.clone().and(alpha.clone())),
            alpha
                .clone()
                .or(beta.clone())
                .or(Expr::Not(Box::new(gamma.clone()))),
            // `NOT`, `NOT LIKE`, `ILIKE` and `matches` are not term probes.
            Expr::Not(Box::new(alpha.clone())).or(beta.clone()),
            alpha
                .clone()
                .or(datafusion_expr::col("text").not_like("beta%".lit())),
            alpha
                .clone()
                .or(datafusion_expr::col("text").ilike("beta%".lit())),
            // `LIKE` without a whole token to probe for.
            alpha
                .clone()
                .or(datafusion_expr::col("text").like("%flow%".lit())),
            alpha
                .clone()
                .or(matches_func().call(vec![datafusion_expr::col("text"), "beta".lit()])),
        ] {
            let requests = extract(&expr, &metadata);
            assert!(requests.is_empty(), "{expr}");
        }
    }

    #[test]
    fn test_extract_requests_or_chain() {
        let metadata = mock_metadata();
        let alpha = term("alpha", false);
        let beta = term("beta", false);
        let gamma = term("gamma", false);
        let branch = |term: &str| {
            OrBranch::Term(FulltextTerm {
                col_lowered: false,
                term: term.into(),
            })
        };
        let expected = vec![vec![branch("alpha"), branch("beta"), branch("gamma")]];

        // `OR` is associative, so both association orders yield the same chain.
        let left_assoc = alpha.clone().or(beta.clone()).or(gamma.clone());
        let right_assoc = alpha.clone().or(beta.clone().or(gamma.clone()));
        assert_eq!(or_branches(&extract(&left_assoc, &metadata)), expected);
        assert_eq!(or_branches(&extract(&right_assoc, &metadata)), expected);

        // A chain mixing a `LIKE` leaf keeps its order.
        let like = datafusion_expr::col("text").like("% gamma theta%".lit());
        let mixed = alpha.or(like).or(beta);
        assert_eq!(
            or_branches(&extract(&mixed, &metadata)),
            vec![vec![
                branch("alpha"),
                OrBranch::Like(FulltextLike {
                    col_lowered: false,
                    pattern: "% gamma theta%".into(),
                }),
                branch("beta"),
            ]]
        );
    }

    #[test]
    fn test_extract_requests_or_rejects_different_targets() {
        let metadata = json_metadata(Some(FulltextOptions {
            enable: true,
            ..Default::default()
        }));
        let ordinary = term("error", false);
        let json = matches_term_func().call(vec![json_expr("$.message", None), "error".lit()]);
        for expr in [
            ordinary.clone().or(json.clone()),
            json.clone().or(ordinary.clone()),
            // A third leaf on the other target rejects the whole chain.
            ordinary.clone().or(ordinary.clone()).or(json.clone()),
            ordinary.or(json.or(term("error", false))),
        ] {
            let requests = extract(&expr, &metadata);
            assert!(requests.is_empty(), "{expr}");
        }
    }

    #[test]
    fn test_or_group_changes_predicate_key() {
        let metadata = mock_metadata();
        let alpha = term("alpha", false);
        let beta = term("beta", false);
        let key = |expr: &Expr| {
            let requests = extract(expr, &metadata);
            assert!(!requests.is_empty(), "{expr}");
            crate::cache::index::result_cache::PredicateKey::new_fulltext(Arc::new(requests))
        };
        let and = key(&alpha.clone().and(beta.clone()));
        let or = key(&alpha.or(beta));
        assert_ne!(and, or);
    }
}
