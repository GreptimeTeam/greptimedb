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
use crate::sst::index::fulltext_index::applier::{FulltextIndexApplier, PatternProbes};
use crate::sst::index::puffin_manager::PuffinManagerFactory;

/// A request for fulltext index.
///
/// It contains all the queries and terms for a column.
#[derive(Default, Debug, Clone, PartialEq, Eq, Hash)]
pub struct FulltextRequest {
    pub queries: Vec<FulltextQuery>,
    pub terms: Vec<FulltextTerm>,
    pub likes: Vec<FulltextLike>,
    pub regexes: Vec<FulltextRegex>,
    /// Each inner `Vec` is one disjunction: a row group is prunable only if it
    /// contains none of its branches. A branch holds a conjunction of leaves, so
    /// every leaf probe of it must be present. Groups are conjoined with each other
    /// and with `terms`/`likes`.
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

/// A case-sensitive regex pattern to be matched in fulltext index.
///
/// `pattern` is e.g. "^error: " in `SELECT * FROM t WHERE text ~ '^error: '`.
/// `col_lowered` indicates whether the column is lowercased, e.g. `lower(text) ~ '^error: '`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FulltextRegex {
    pub col_lowered: bool,
    pub pattern: String,
}

/// One branch of a `matches_term`/`LIKE`/`~` disjunction on a single index target.
///
/// A branch is a conjunction: it matches only if every leaf does, so its probes are
/// the union of its leaves' probes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OrBranch {
    pub leaves: Vec<OrBranchLeaf>,
}

/// One probeable leaf of an [`OrBranch`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum OrBranchLeaf {
    Term(FulltextTerm),
    Like(FulltextLike),
    Regex(FulltextRegex),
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
        let mut probes = PatternProbes::default();
        for expr in exprs {
            Self::extract_requests(expr, self.metadata, &mut requests, &mut probes);
        }

        Ok((!requests.is_empty()).then(|| {
            FulltextIndexApplier::new_with_probes(
                self.table_dir,
                self.path_type,
                self.store,
                requests,
                probes,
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
        probes: &mut PatternProbes,
    ) {
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) = expr
        {
            Self::extract_requests(left, metadata, requests, probes);
            Self::extract_requests(right, metadata, requests, probes);
            return;
        }
        let result = match expr {
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::Or, ..
            }) => Self::extract_or_request(expr, metadata, requests, probes),
            _ => Self::extract_request(expr, metadata, requests, probes),
        };
        if let Err(err) = result {
            warn!(err; "Failed to extract fulltext index predicate from {expr}");
        }
    }

    /// Extracts an `OR` chain of `matches_term`/`LIKE`/`~` branches as one group of probes.
    ///
    /// A chain with any branch this cannot probe yields no group: pruning on the
    /// remaining branches could drop matching rows.
    fn extract_or_request(
        expr: &Expr,
        metadata: &RegionMetadata,
        requests: &mut BTreeMap<IndexTarget, FulltextRequest>,
        probes: &mut PatternProbes,
    ) -> Result<()> {
        let mut branches = Vec::new();
        if !Self::flatten_or_branches(metadata, expr, &mut branches, probes)? {
            return Ok(());
        }
        let Some((target, _)) = branches.first().cloned() else {
            return Ok(());
        };
        if branches
            .iter()
            .any(|(branch_target, _)| *branch_target != target)
        {
            return Ok(());
        }

        requests
            .entry(target)
            .or_default()
            .or_groups
            .push(branches.into_iter().map(|(_, branch)| branch).collect());
        Ok(())
    }

    /// Collects the branches of an `OR` chain in order.
    ///
    /// Returns `false` if any operand is neither a probeable leaf nor a chain of them.
    fn flatten_or_branches(
        metadata: &RegionMetadata,
        expr: &Expr,
        branches: &mut Vec<(IndexTarget, OrBranch)>,
        probes: &mut PatternProbes,
    ) -> Result<bool> {
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) = expr
        {
            let left_ok = Self::flatten_or_branches(metadata, left, branches, probes)?;
            let right_ok = Self::flatten_or_branches(metadata, right, branches, probes)?;
            return Ok(left_ok && right_ok);
        }
        let Some(branch) = Self::expr_to_or_branch(metadata, expr, probes)? else {
            return Ok(false);
        };
        branches.push(branch);
        Ok(true)
    }

    /// Collects the leaves of one operand of an `OR` chain on their index target.
    ///
    /// A leaf contributes itself; a chain of `AND` contributes the leaves of its
    /// children, since a branch matches only if every one of them does. A conjunct
    /// this cannot probe is skipped instead of fatal: it only narrows the branch, so
    /// pruning on the leaves that remain stays sound.
    ///
    /// `None` means the operand holds no evidence at all, which drops the chain when
    /// the operand stands for a whole branch. `OR` groups only feed the bloom coarse
    /// pass, so a leaf on another backend never contributes evidence either.
    fn expr_to_or_branch(
        metadata: &RegionMetadata,
        expr: &Expr,
        probes: &mut PatternProbes,
    ) -> Result<Option<(IndexTarget, OrBranch)>> {
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) = expr
        {
            let left = Self::expr_to_or_branch(metadata, left, probes)?;
            let right = Self::expr_to_or_branch(metadata, right, probes)?;
            return Ok(match (left, right) {
                (Some((left_target, mut branch)), Some((right_target, right_branch))) => {
                    if left_target != right_target {
                        return Ok(None);
                    }
                    // Repeating a leaf is harmless: a branch's probes are deduplicated
                    // before they become clauses.
                    branch.leaves.extend(right_branch.leaves);
                    Some((left_target, branch))
                }
                // An unprobeable conjunct only narrows the branch, so pruning on the
                // operand that does have leaves stays sound.
                (Some(branch), None) | (None, Some(branch)) => Some(branch),
                (None, None) => None,
            });
        }

        let leaf = match expr {
            Expr::Like(like) => Self::expr_to_like(metadata, like, probes)?
                .map(|(target, like)| (target, OrBranchLeaf::Like(like))),
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::RegexMatch,
                right,
            }) => Self::expr_to_regex(metadata, left, right, probes)?
                .map(|(target, regex)| (target, OrBranchLeaf::Regex(regex))),
            Expr::ScalarFunction(func) => Self::expr_to_term(metadata, func, probes)?
                .map(|(target, term)| (target, OrBranchLeaf::Term(term))),
            _ => None,
        };
        let Some((target, leaf)) = leaf else {
            return Ok(None);
        };
        let Some(options) = fulltext_target_options(metadata, &target)? else {
            return Ok(None);
        };
        if options.backend != FulltextBackend::Bloom {
            return Ok(None);
        }
        Ok(Some((target, OrBranch { leaves: vec![leaf] })))
    }

    fn extract_request(
        expr: &Expr,
        metadata: &RegionMetadata,
        requests: &mut BTreeMap<IndexTarget, FulltextRequest>,
        probes: &mut PatternProbes,
    ) -> Result<()> {
        match expr {
            Expr::Like(like) => {
                if let Some((target, like)) = Self::expr_to_like(metadata, like, probes)? {
                    requests.entry(target).or_default().likes.push(like);
                }
            }
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::RegexMatch,
                right,
            }) => {
                // Only `~` reaches this arm: `!~` and `!~*` match rows without the
                // pattern's literals, and `~*` and `!~*` fold case.
                if let Some((target, regex)) = Self::expr_to_regex(metadata, left, right, probes)? {
                    requests.entry(target).or_default().regexes.push(regex);
                }
            }
            Expr::ScalarFunction(func) => {
                if let Some((target, query)) = Self::expr_to_query(metadata, func)? {
                    requests.entry(target).or_default().queries.push(query);
                } else if let Some((target, term)) = Self::expr_to_term(metadata, func, probes)? {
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
        probes: &mut PatternProbes,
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
        probes.insert_term(term);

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
        probes: &mut PatternProbes,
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
        if probes.insert_like(pattern).is_empty() {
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

    /// Resolves `col ~ pattern` to a bloom fulltext index target and its pattern.
    ///
    /// Returns `None` when the pattern yields no probe: a request without probes
    /// only costs an index read.
    fn expr_to_regex(
        metadata: &RegionMetadata,
        left: &Expr,
        right: &Expr,
        probes: &mut PatternProbes,
    ) -> Result<Option<(IndexTarget, FulltextRegex)>> {
        let (expr, col_lowered) = Self::unwrap_lower(left);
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
        ) = right
        else {
            return Ok(None);
        };
        if probes.insert_regex(pattern).is_empty() {
            return Ok(None);
        }

        Ok(Some((
            target,
            FulltextRegex {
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
                let (actual, term) = FulltextIndexApplierBuilder::expr_to_term(
                    &metadata,
                    &term,
                    &mut PatternProbes::default(),
                )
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
                let (actual, like) = FulltextIndexApplierBuilder::expr_to_like(
                    &metadata,
                    &like,
                    &mut PatternProbes::default(),
                )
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
                let mut probes = PatternProbes::default();
                FulltextIndexApplierBuilder::extract_requests(
                    &expr,
                    &metadata,
                    &mut requests,
                    &mut probes,
                );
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
    fn test_regex_predicate_extraction() {
        let metadata = mock_metadata();
        let pattern = "code=alpha status";
        let regex_expr = |left: Expr, right: Expr| {
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(left),
                op: Operator::RegexMatch,
                right: Box::new(right),
            })
        };
        fn binary(expr: &Expr) -> (&Expr, &Expr) {
            match expr {
                Expr::BinaryExpr(binary) => (binary.left.as_ref(), binary.right.as_ref()),
                _ => unreachable!("{expr}"),
            }
        }

        for literal in [
            ScalarValue::Utf8(Some(pattern.into())),
            ScalarValue::LargeUtf8(Some(pattern.into())),
            ScalarValue::Utf8View(Some(pattern.into())),
        ] {
            for col_lowered in [false, true] {
                let mut left = datafusion_expr::col("text");
                if col_lowered {
                    left = lower().call(vec![left]);
                }
                let expr = regex_expr(left, Expr::Literal(literal.clone(), None));
                let (left, right) = binary(&expr);
                assert_eq!(
                    FulltextIndexApplierBuilder::expr_to_regex(
                        &metadata,
                        left,
                        right,
                        &mut PatternProbes::default()
                    )
                    .unwrap(),
                    Some((
                        IndexTarget::ColumnId(1),
                        FulltextRegex {
                            col_lowered,
                            pattern: pattern.into()
                        }
                    ))
                );

                let mut requests = BTreeMap::new();
                FulltextIndexApplierBuilder::extract_requests(
                    &expr,
                    &metadata,
                    &mut requests,
                    &mut PatternProbes::default(),
                );
                assert_eq!(
                    requests.get(&IndexTarget::ColumnId(1)).unwrap().regexes,
                    vec![FulltextRegex {
                        col_lowered,
                        pattern: pattern.into()
                    }]
                );
            }
        }

        // A pattern with no probe, a case-insensitive pattern and a pattern that is
        // not a literal keep the predicate out of the index.
        for right in [
            "alpha".lit(),
            "(?i)alpha".lit(),
            datafusion_expr::col("text"),
        ] {
            let expr = regex_expr(datafusion_expr::col("text"), right);
            let mut requests = BTreeMap::new();
            FulltextIndexApplierBuilder::extract_requests(
                &expr,
                &metadata,
                &mut requests,
                &mut PatternProbes::default(),
            );
            assert!(requests.is_empty(), "{expr}");
        }

        // Only `~` prunes: `!~` and `!~*` match rows without the pattern's literals,
        // and `~*` folds case.
        for op in [
            Operator::RegexNotMatch,
            Operator::RegexIMatch,
            Operator::RegexNotIMatch,
        ] {
            let expr = Expr::BinaryExpr(BinaryExpr {
                left: Box::new(datafusion_expr::col("text")),
                op,
                right: Box::new(pattern.lit()),
            });
            let mut requests = BTreeMap::new();
            FulltextIndexApplierBuilder::extract_requests(
                &expr,
                &metadata,
                &mut requests,
                &mut PatternProbes::default(),
            );
            assert!(requests.is_empty(), "{expr}");
        }

        // Another backend or no index at all has no bloom tokens to probe.
        for metadata in [
            mock_metadata_with_fulltext(FulltextBackend::Tantivy),
            mock_metadata_without_fulltext(),
        ] {
            let expr = regex_expr(datafusion_expr::col("text"), pattern.lit());
            let mut requests = BTreeMap::new();
            FulltextIndexApplierBuilder::extract_requests(
                &expr,
                &metadata,
                &mut requests,
                &mut PatternProbes::default(),
            );
            assert!(requests.is_empty(), "{expr}");
        }

        // A JSON path resolves through its fulltext hint.
        let json = json_metadata(Some(FulltextOptions {
            enable: true,
            ..Default::default()
        }));
        let expr = regex_expr(json_expr("$.message", None), pattern.lit());
        let (left, right) = binary(&expr);
        assert_eq!(
            FulltextIndexApplierBuilder::expr_to_regex(
                &json,
                left,
                right,
                &mut PatternProbes::default()
            )
            .unwrap()
            .map(|(target, _)| target),
            Some(IndexTarget::new_json_path(3, vec!["message".into()]).unwrap())
        );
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
                FulltextIndexApplierBuilder::extract_requests(
                    &expr,
                    &metadata,
                    &mut requests,
                    &mut PatternProbes::default(),
                );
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
                FulltextIndexApplierBuilder::expr_to_term(
                    &metadata,
                    &func,
                    &mut PatternProbes::default()
                )
                .unwrap(),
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

        let (target, term) = FulltextIndexApplierBuilder::expr_to_term(
            &metadata,
            &func,
            &mut PatternProbes::default(),
        )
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
            FulltextIndexApplierBuilder::expr_to_term(
                &metadata,
                &func,
                &mut PatternProbes::default()
            )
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
            FulltextIndexApplierBuilder::expr_to_term(
                &metadata,
                &func,
                &mut PatternProbes::default()
            )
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
        FulltextIndexApplierBuilder::extract_requests(
            &matches_expr,
            &metadata,
            &mut requests,
            &mut PatternProbes::default(),
        );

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
                    &like(false, false, escape_char, "%foo bar baz%"),
                    &mut PatternProbes::default()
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
            FulltextIndexApplierBuilder::expr_to_like(
                &bloom,
                &lowered,
                &mut PatternProbes::default()
            )
            .unwrap(),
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
                FulltextIndexApplierBuilder::expr_to_like(
                    &bloom,
                    &like,
                    &mut PatternProbes::default()
                )
                .unwrap(),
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
                    &like(false, false, None, "%foo bar baz%"),
                    &mut PatternProbes::default()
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
            FulltextIndexApplierBuilder::extract_requests(
                &expr,
                &metadata,
                &mut requests,
                &mut PatternProbes::default(),
            );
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
                FulltextIndexApplierBuilder::extract_request(
                    &invalid,
                    &metadata,
                    &mut requests,
                    &mut PatternProbes::default()
                )
                .is_err()
            );
            assert!(requests.is_empty());
            for expr in [
                invalid.clone().and(valid.clone()),
                valid.clone().and(invalid),
            ] {
                FulltextIndexApplierBuilder::extract_requests(
                    &expr,
                    &metadata,
                    &mut requests,
                    &mut PatternProbes::default(),
                );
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
        FulltextIndexApplierBuilder::extract_requests(
            &binary_expr,
            &metadata,
            &mut requests,
            &mut PatternProbes::default(),
        );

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

    fn regex(pattern: &str, col_lowered: bool) -> Expr {
        let col = datafusion_expr::col("text");
        let col = if col_lowered {
            lower().call(vec![col])
        } else {
            col
        };
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(col),
            op: Operator::RegexMatch,
            right: Box::new(pattern.lit()),
        })
    }

    fn or_branches(requests: &BTreeMap<IndexTarget, FulltextRequest>) -> Vec<Vec<OrBranch>> {
        assert_eq!(requests.len(), 1, "{requests:?}");
        let request = requests.get(&IndexTarget::ColumnId(1)).unwrap();
        assert!(request.terms.is_empty() && request.likes.is_empty() && request.regexes.is_empty());
        request.or_groups.clone()
    }

    fn extract(expr: &Expr, metadata: &RegionMetadata) -> BTreeMap<IndexTarget, FulltextRequest> {
        let mut requests = BTreeMap::new();
        FulltextIndexApplierBuilder::extract_requests(
            expr,
            metadata,
            &mut requests,
            &mut PatternProbes::default(),
        );
        requests
    }

    /// One `OR` branch holding `leaves` as a conjunction.
    fn branch(leaves: Vec<OrBranchLeaf>) -> OrBranch {
        OrBranch { leaves }
    }

    fn term_leaf(term: &str, col_lowered: bool) -> OrBranchLeaf {
        OrBranchLeaf::Term(FulltextTerm {
            col_lowered,
            term: term.into(),
        })
    }

    fn like_leaf(pattern: &str) -> OrBranchLeaf {
        OrBranchLeaf::Like(FulltextLike {
            col_lowered: false,
            pattern: pattern.into(),
        })
    }

    fn regex_leaf(pattern: &str, col_lowered: bool) -> OrBranchLeaf {
        OrBranchLeaf::Regex(FulltextRegex {
            col_lowered,
            pattern: pattern.into(),
        })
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
                    branch(vec![term_leaf("alpha", false)]),
                    branch(vec![term_leaf("beta", false)]),
                ],
            ),
            (
                term("alpha", true).or(beta.clone()),
                vec![
                    branch(vec![term_leaf("alpha", true)]),
                    branch(vec![term_leaf("beta", false)]),
                ],
            ),
            (
                alpha.clone().or(gamma),
                vec![
                    branch(vec![term_leaf("alpha", false)]),
                    branch(vec![like_leaf("% gamma theta%")]),
                ],
            ),
        ] {
            let requests = extract(&expr, &metadata);
            assert_eq!(or_branches(&requests), vec![expected], "{expr}");
        }
    }

    #[test]
    fn test_extract_requests_or_requires_bloom_target() {
        let chain = term("alpha", false).or(term("beta", false).and(term("gamma", false)));

        let tantivy = mock_metadata_with_fulltext(FulltextBackend::Tantivy);
        assert!(extract(&chain, &tantivy).is_empty(), "{chain}");

        let bloom = mock_metadata();
        assert_eq!(
            or_branches(&extract(&chain, &bloom)),
            vec![vec![
                branch(vec![term_leaf("alpha", false)]),
                branch(vec![term_leaf("beta", false), term_leaf("gamma", false)]),
            ]]
        );
    }

    #[test]
    fn test_extract_requests_or_rejects_unprobeable_branch() {
        let metadata = mock_metadata();
        let alpha = term("alpha", false);
        let beta = term("beta", false);
        let gamma = term("gamma", false);
        let level = datafusion_expr::col("level").eq("x".lit());
        for expr in [
            // A branch with no evidence of its own drops the chain, however it is
            // spelled: `NOT`, `NOT LIKE`, `ILIKE`, `LIKE` without a whole token,
            // `matches`, a plain scalar.
            Expr::Not(Box::new(alpha.clone())).or(beta.clone()),
            alpha
                .clone()
                .or(beta.clone())
                .or(Expr::Not(Box::new(gamma.clone()))),
            alpha
                .clone()
                .or(datafusion_expr::col("text").not_like("beta%".lit())),
            alpha
                .clone()
                .or(datafusion_expr::col("text").ilike("beta%".lit())),
            alpha
                .clone()
                .or(datafusion_expr::col("text").like("%flow%".lit())),
            alpha
                .clone()
                .or(matches_func().call(vec![datafusion_expr::col("text"), "beta".lit()])),
            alpha.clone().or(level.clone()),
            // A conjunction is only skipped while another conjunct has leaves; with
            // none of them left the branch holds no evidence either.
            alpha
                .clone()
                .or(Expr::Not(Box::new(beta.clone())).and(level.clone())),
            alpha.clone().or(level
                .clone()
                .and(datafusion_expr::col("ts").between(0i64.lit(), 1i64.lit()))),
            alpha.or(datafusion_expr::col("text")
                .is_not_null()
                .and(datafusion_expr::col("text").ilike("beta%".lit()))),
        ] {
            let requests = extract(&expr, &metadata);
            assert!(requests.is_empty(), "{expr}");
        }
    }

    #[test]
    fn test_extract_requests_or_regex_group() {
        let metadata = mock_metadata();
        let beta = term("beta", false);

        // `text ~ 'code=alpha status' OR matches_term(text, 'beta')` gives one group
        // whose branches probe `alpha` and `beta`.
        let mixed = regex("code=alpha status", false).or(beta.clone());
        assert_eq!(
            or_branches(&extract(&mixed, &metadata)),
            vec![vec![
                branch(vec![regex_leaf("code=alpha status", false)]),
                branch(vec![term_leaf("beta", false)]),
            ]]
        );

        // Two `~` branches keep their order.
        let both = regex("code=alpha status", false).or(regex("code=beta status", false));
        assert_eq!(
            or_branches(&extract(&both, &metadata)),
            vec![vec![
                branch(vec![regex_leaf("code=alpha status", false)]),
                branch(vec![regex_leaf("code=beta status", false)]),
            ]]
        );

        // `lower(text) ~ pattern` marks the leaf as lowercased, as the other leaves do.
        let lowered = regex("code=alpha status", true).or(beta);
        assert_eq!(
            or_branches(&extract(&lowered, &metadata)),
            vec![vec![
                branch(vec![regex_leaf("code=alpha status", true)]),
                branch(vec![term_leaf("beta", false)]),
            ]]
        );

        // A conjunct this cannot probe is skipped, so a `~` leaf next to one still
        // contributes its probes.
        let level = datafusion_expr::col("level").eq("x".lit());
        let skipped = term("alpha", false).or(regex("code=beta status", false).and(level));
        assert_eq!(
            or_branches(&extract(&skipped, &metadata)),
            vec![vec![
                branch(vec![term_leaf("alpha", false)]),
                branch(vec![regex_leaf("code=beta status", false)]),
            ]]
        );

        // A `~` conjunct adds a leaf to its branch like any other leaf does.
        let conjunct =
            term("alpha", false).or(regex("code=alpha status", false).and(term("beta", false)));
        assert_eq!(
            or_branches(&extract(&conjunct, &metadata)),
            vec![vec![
                branch(vec![term_leaf("alpha", false)]),
                branch(vec![
                    regex_leaf("code=alpha status", false),
                    term_leaf("beta", false),
                ]),
            ]]
        );
    }

    #[test]
    fn test_extract_requests_or_skips_unprobeable_conjunct() {
        let metadata = mock_metadata();
        let alpha = term("alpha", false);
        let beta = term("beta", false);
        let gamma = term("gamma", false);
        let delta = term("delta", false);
        let level = datafusion_expr::col("level").eq("x".lit());
        let alpha_branch = branch(vec![term_leaf("alpha", false)]);
        let beta_branch = branch(vec![term_leaf("beta", false)]);

        for (expr, expected) in [
            // A conjunct with no probe adds no leaf, whichever operand order it sits in.
            (
                alpha.clone().or(beta.clone().and(level.clone())),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                alpha.clone().or(level.clone().and(beta.clone())),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                alpha.clone().or(level.clone().and(gamma.clone())),
                vec![
                    alpha_branch.clone(),
                    branch(vec![term_leaf("gamma", false)]),
                ],
            ),
            // A disjunction inside a branch is dropped as a conjunct, not as a chain.
            (
                alpha
                    .clone()
                    .or(beta.clone().and(gamma.clone().or(delta.clone()))),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                beta.clone().and(gamma.clone().or(delta)).or(alpha.clone()),
                vec![beta_branch.clone(), alpha_branch.clone()],
            ),
            // `NOT`, `NOT LIKE`, `ILIKE`, `LIKE` without a whole token, `matches` and
            // plain scalars are skipped inside a conjunction.
            (
                alpha
                    .clone()
                    .or(beta.clone().and(Expr::Not(Box::new(gamma.clone())))),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                alpha.clone().or(beta
                    .clone()
                    .and(datafusion_expr::col("text").not_like("beta%".lit()))),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                alpha.clone().or(beta
                    .clone()
                    .and(datafusion_expr::col("text").ilike("beta%".lit()))),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                alpha.clone().or(beta
                    .clone()
                    .and(datafusion_expr::col("text").like("%flow%".lit()))),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                alpha.clone().or(beta
                    .clone()
                    .and(matches_func().call(vec![datafusion_expr::col("text"), "delta".lit()]))),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                alpha.clone().or(beta
                    .clone()
                    .and(datafusion_expr::col("ts").between(0i64.lit(), 1i64.lit()))),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            (
                alpha
                    .clone()
                    .or(beta.clone().and(datafusion_expr::col("text").is_not_null())),
                vec![alpha_branch.clone(), beta_branch.clone()],
            ),
            // The leaves that remain still all have to be there.
            (
                alpha.clone().or(beta.clone().and(level).and(gamma.clone())),
                vec![
                    alpha_branch.clone(),
                    branch(vec![term_leaf("beta", false), term_leaf("gamma", false)]),
                ],
            ),
        ] {
            assert_eq!(
                or_branches(&extract(&expr, &metadata)),
                vec![expected],
                "{expr}"
            );
        }
    }

    #[test]
    fn test_extract_requests_or_chain() {
        let metadata = mock_metadata();
        let alpha = term("alpha", false);
        let beta = term("beta", false);
        let gamma = term("gamma", false);
        let expected = vec![vec![
            branch(vec![term_leaf("alpha", false)]),
            branch(vec![term_leaf("beta", false)]),
            branch(vec![term_leaf("gamma", false)]),
        ]];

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
                branch(vec![term_leaf("alpha", false)]),
                branch(vec![like_leaf("% gamma theta%")]),
                branch(vec![term_leaf("beta", false)]),
            ]]
        );
    }

    #[test]
    fn test_extract_requests_or_branch_conjunction() {
        let metadata = mock_metadata();
        let alpha = term("alpha", false);
        let beta = term("beta", false);
        let gamma = term("gamma", false);

        // `alpha OR (beta AND gamma)` keeps two branches, and the second one needs
        // both of its leaves.
        assert_eq!(
            or_branches(&extract(
                &alpha.clone().or(beta.clone().and(gamma.clone())),
                &metadata
            )),
            vec![vec![
                branch(vec![term_leaf("alpha", false)]),
                branch(vec![term_leaf("beta", false), term_leaf("gamma", false)]),
            ]]
        );

        // A conjunction keeps every leaf's lowering in order, whichever way the
        // `AND` associates.
        let like = datafusion_expr::col("text").like("% gamma theta%".lit());
        let expected = vec![vec![
            branch(vec![term_leaf("alpha", true)]),
            branch(vec![
                term_leaf("beta", false),
                like_leaf("% gamma theta%"),
                term_leaf("gamma", false),
            ]),
        ]];
        let left_assoc = term("alpha", true).or(beta.clone().and(like.clone()).and(gamma.clone()));
        let right_assoc = term("alpha", true).or(beta.clone().and(like.clone().and(gamma.clone())));
        assert_eq!(or_branches(&extract(&left_assoc, &metadata)), expected);
        assert_eq!(or_branches(&extract(&right_assoc, &metadata)), expected);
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
            ordinary.clone().or(json.clone().or(term("error", false))),
            // A conjunction mixing the two targets rejects the whole chain too.
            ordinary.clone().or(ordinary.clone().and(json.clone())),
            ordinary.clone().or(json.clone().and(ordinary.clone())),
            ordinary
                .clone()
                .or(json.clone().or(ordinary.clone().and(json.clone()))),
        ] {
            let requests = extract(&expr, &metadata);
            assert!(requests.is_empty(), "{expr}");
        }
    }

    #[test]
    fn test_builder_passes_complete_probe_map_to_applier() {
        let metadata = mock_metadata();
        let like = datafusion_expr::col("text").like("% disk full %".lit());
        let regex_expr = regex("^error: disk$", false);
        let term_expr = term("connection refused", false);
        let and_expr = like
            .clone()
            .and(like.clone())
            .and(regex_expr.clone())
            .and(regex_expr.clone())
            .and(term_expr.clone())
            .and(term_expr.clone());
        let or_expr = like.clone().or(regex_expr.clone()).or(like).or(regex_expr);

        let (_dir, factory) = PuffinManagerFactory::new_for_test_block("fulltext_probe_once");
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let builder = FulltextIndexApplierBuilder::new(
            "test".into(),
            PathType::Bare,
            store.clone(),
            factory.clone(),
            &metadata,
        );
        let applier = builder.build(&[and_expr, or_expr]).unwrap().unwrap();
        let expected = FulltextIndexApplier::new(
            "test".into(),
            PathType::Bare,
            store,
            applier.requests.as_ref().clone(),
            factory,
            &metadata,
        );

        assert_eq!(applier.missing_probes, [0, 0, 0]);
        assert_eq!(applier.probes.terms, expected.probes.terms);
        assert_eq!(applier.probes.likes, expected.probes.likes);
        assert_eq!(applier.probes.regexes, expected.probes.regexes);
        assert_eq!(applier.probes.terms.len(), 1);
        assert_eq!(applier.probes.likes.len(), 1);
        assert_eq!(applier.probes.regexes.len(), 1);
    }
}
