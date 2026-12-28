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

//! Propagation of label matchers between the operands of a PromQL binary expression.

use promql_parser::label::{MatchOp, Matcher, Matchers};
use promql_parser::parser::{
    AggregateExpr, BinaryExpr, Expr, LabelModifier, VectorMatchCardinality, token,
};

/// Rollup functions emitting at most one output series per input series, carrying the labels of
/// the matrix selector they wrap. `absent_over_time` is excluded: it synthesizes a series from
/// the matchers when its input has none.
const LABEL_PRESERVING_RANGE_FUNCTIONS: [&str; 20] = [
    "avg_over_time",
    "changes",
    "count_over_time",
    "delta",
    "deriv",
    "double_exponential_smoothing",
    "idelta",
    "increase",
    "irate",
    "last_over_time",
    "max_over_time",
    "min_over_time",
    "predict_linear",
    "present_over_time",
    "quantile_over_time",
    "rate",
    "resets",
    "stddev_over_time",
    "stdvar_over_time",
    "sum_over_time",
];

/// Copies label matchers from one operand of `binary` to the other, so both scans discard
/// non-joining series instead of the join.
///
/// Arithmetic operands are inner-joined on their matching labels with plain column
/// equality, so a matcher on a matching label already holds for every surviving pair. Copying it
/// to the other operand can only drop rows that had no partner, whatever the matcher kind, and
/// `NULL` pairs only with `NULL`. Nor can it split a match group, whose series agree on every
/// matching label: a propagated matcher removes whole groups, so the cardinality check still
/// sees every group that takes part in the matching. A duplicate in a group without a partner
/// goes unreported as a result, where Prometheus fails the query on it.
/// Grouped matching is conservatively restricted to a provably unique one-side operand.
///
/// `left_tags` and `right_tags` are the tag columns of the planned operands: a matcher may just
/// as well constrain a value field, which the parsed expression does not distinguish from a
/// label. Matchers can cross an aggregate only on labels that partition its input.
/// `left_field_labels` and `right_field_labels` exclude value fields promoted to grouping
/// labels: filtering them before sample selection could replace the latest sample with an
/// older one (#9242).
///
/// `is_string_tag` checks the column type on both scans.
///
/// Whether a matcher reaches a scan is decided per receiving operand ([`preserves_label`]), so
/// propagation is one-way when only one of the two can take the filter.
pub(super) fn propagate(
    binary: &BinaryExpr,
    left_tags: &[String],
    right_tags: &[String],
    left_field_labels: &[String],
    right_field_labels: &[String],
    is_string_tag: impl Fn(&str) -> bool,
) -> Option<BinaryExpr> {
    match try_propagate(
        binary,
        left_tags,
        right_tags,
        left_field_labels,
        right_field_labels,
        is_string_tag,
    ) {
        Ok(rewritten) => Some(rewritten),
        Err(reason) => {
            common_telemetry::debug!("Matching filter not propagated ({reason}): {binary}");
            None
        }
    }
}

/// Finds the matchers a grouped match copies into its two scans, so both discard non-joining series
/// instead of the join.
///
/// `expr` is the matched layer itself: the binary expression whose operands hold the statement's
/// two selector occurrences. The native planner knows that layer while it collects the statement's
/// selectors, so this proof reads one layer and never re-walks the statement. A layer above it does
/// not change the answer: a copy leaves this layer's own result unchanged, and every layer above
/// answers from that result.
///
/// `left_source_tags` and `right_source_tags` are the tag columns of the two scans.
///
/// Only a grouped match whose one side is provably unique per matching key is copied: the native
/// plan adds scan filters and never a rewrite the caller could re-plan, so the one side has to be
/// an aggregate whose output labels are exactly the matching key.
///
/// The copy itself follows [`propagate`]: only labels that are matching keys, string tag columns of
/// both operands and carried by both operands may cross, matchers that hold for every value are not
/// copied, and a fill modifier or an unreadable operand refuses the whole layer.
pub(super) fn native_scan_matchers(
    expr: &Expr,
    left_source_tags: &[String],
    right_source_tags: &[String],
    is_string_tag: impl Fn(&str) -> bool,
) -> Option<[Vec<Matcher>; 2]> {
    let Expr::Binary(binary) = expr else {
        return None;
    };
    let modifier = binary.modifier.as_ref()?;
    let Some(LabelModifier::Include(on)) = modifier.matching.as_ref() else {
        return None;
    };
    let (tags, one_side) = match &modifier.card {
        VectorMatchCardinality::OneToMany(_) => (left_source_tags, binary.lhs.as_ref()),
        VectorMatchCardinality::ManyToOne(_) => (right_source_tags, binary.rhs.as_ref()),
        _ => return None,
    };
    let one_tags = explicit_unique_output_labels(one_side)?;
    if one_tags
        .iter()
        .any(|tag| !tags.contains(tag) || !on.labels.contains(tag))
        || on.labels.iter().any(|tag| !one_tags.contains(tag))
    {
        return None;
    }
    let (left_tags, right_tags) = match &modifier.card {
        VectorMatchCardinality::OneToMany(_) => (one_tags, right_source_tags),
        _ => (left_source_tags, one_tags),
    };
    let mut original = binary.clone();
    let mut rewritten = propagate(binary, left_tags, right_tags, &[], &[], |label| {
        preserves_label(&binary.lhs, label, false)
            && preserves_label(&binary.rhs, label, false)
            && is_string_tag(label)
    })?;
    let additions = |before: &mut Expr, after: &mut Expr| {
        let before = selector_matchers(before)?;
        let after = selector_matchers(after)?;
        Some(
            after
                .matchers
                .iter()
                .filter(|matcher| !before.matchers.contains(matcher))
                .cloned()
                .collect(),
        )
    };
    Some([
        additions(&mut original.lhs, &mut rewritten.lhs)?,
        additions(&mut original.rhs, &mut rewritten.rhs)?,
    ])
}

/// Proves that a grouped operand's output labels are exactly its explicit grouping set.
fn explicit_unique_output_labels(expr: &Expr) -> Option<&[String]> {
    let aggregate = unique_grouping_aggregate(expr)?;
    let Some(LabelModifier::Include(labels)) = &aggregate.modifier else {
        return None;
    };
    Some(&labels.labels)
}

/// `Err` carries why the rewrite does not apply, for [`propagate`] to log.
fn try_propagate(
    binary: &BinaryExpr,
    left_tags: &[String],
    right_tags: &[String],
    left_field_labels: &[String],
    right_field_labels: &[String],
    is_string_tag: impl Fn(&str) -> bool,
) -> Result<BinaryExpr, &'static str> {
    if !matches!(
        binary.op.id(),
        token::T_ADD | token::T_SUB | token::T_MUL | token::T_DIV | token::T_MOD | token::T_POW
    ) {
        return Err("operator is not arithmetic");
    }
    if let Some(modifier) = &binary.modifier
        && (modifier.fill_values.lhs.is_some() || modifier.fill_values.rhs.is_some())
    {
        return Err("operand carries a fill modifier");
    }
    let matching = binary
        .modifier
        .as_ref()
        .and_then(|modifier| modifier.matching.as_ref());

    let is_matching_label = |name: &String| {
        // PromQL reserves the `__` prefix; none of those names is a join key.
        !name.starts_with("__")
            && left_tags.contains(name)
            && right_tags.contains(name)
            // A grouping label that is a value field of the operand's input is not a series tag.
            && !left_field_labels.contains(name)
            && !right_field_labels.contains(name)
            && match matching {
                None => true,
                Some(LabelModifier::Include(on)) => on.labels.contains(name),
                Some(LabelModifier::Exclude(ignoring)) => !ignoring.labels.contains(name),
            }
    };
    if let Some(modifier) = &binary.modifier {
        let unique_on_matching_labels = |expr: &Expr, tags: &[String]| {
            unique_grouping_aggregate(expr).is_some() && tags.iter().all(&is_matching_label)
        };
        let supported_cardinality = match &modifier.card {
            VectorMatchCardinality::OneToOne => true,
            VectorMatchCardinality::ManyToOne(_) => {
                unique_on_matching_labels(&binary.rhs, right_tags)
            }
            VectorMatchCardinality::OneToMany(_) => {
                unique_on_matching_labels(&binary.lhs, left_tags)
            }
            VectorMatchCardinality::ManyToMany => false,
        };
        if !supported_cardinality {
            return Err("one-side uniqueness is not proven");
        }
    }
    let mut rewritten = binary.clone();
    let left = selector_matchers(&mut rewritten.lhs).ok_or("left operand is not a selector")?;
    let right = selector_matchers(&mut rewritten.rhs).ok_or("right operand is not a selector")?;
    if !left.or_matchers.is_empty() || !right.or_matchers.is_empty() {
        return Err("selector has an or matcher group");
    }

    let constraints = left
        .matchers
        .iter()
        .chain(&right.matchers)
        .filter(|matcher| {
            is_matching_label(&matcher.name)
                && !matches_every_value(matcher)
                && is_string_tag(&matcher.name)
        })
        .cloned()
        .collect::<Vec<_>>();

    let mut changed = false;
    for matcher in constraints {
        for (target, operand) in [
            (&mut left.matchers, &binary.lhs),
            (&mut right.matchers, &binary.rhs),
        ] {
            if !target.contains(&matcher) && preserves_label(operand, &matcher.name, true) {
                target.push(matcher.clone());
                changed = true;
            }
        }
    }
    if !changed {
        return Err("operands already carry the same matching-label matchers");
    }
    Ok(rewritten)
}

/// The match-all (`.*`) and match-nonempty (`.+`) patterns, recognized through the parser's
/// `^(?:...)$` anchor and any number of transparent non-capturing wrappers around the whole
/// pattern.
///
/// A plain non-capturing group (no flags) does not change the matching language, so `.*`,
/// `(?:.*)` and `(?:(?:.*))` are the same matcher. Peeling paired `(?:` / `)` wrappers and
/// comparing against exactly `.*` / `.+` suffices: only pure nested wrappers reduce to those.
/// Flagged groups such as `(?s:.*)` are not peeled because they can change what `.` matches.
pub(super) fn match_all_pattern(regex: &str) -> Option<&'static str> {
    let mut inner = regex.strip_prefix("^(?:")?.strip_suffix(")$")?;
    while let Some(rest) = inner.strip_prefix("(?:") {
        inner = rest.strip_suffix(')')?;
    }
    match inner {
        ".*" => Some(".*"),
        ".+" => Some(".+"),
        _ => None,
    }
}

/// [`super::PromPlanner::matchers_to_expr`] emits no filter for a match-all matcher, so copying
/// it to the other operand would only force a re-plan.
fn matches_every_value(matcher: &Matcher) -> bool {
    matches!(&matcher.op, MatchOp::Re(re) if match_all_pattern(re.as_str()) == Some(".*"))
}

/// Aggregations partitioning their input by the grouping labels, so that dropping input series
/// by a grouping label drops exactly the matching output series and leaves the remaining
/// aggregated values untouched.
///
/// Ranking aggregates instead retain input labels. `count_values` synthesizes a label.
fn partitions_by_grouping_labels(aggregate: &AggregateExpr) -> bool {
    matches!(
        aggregate.op.id(),
        token::T_SUM
            | token::T_AVG
            | token::T_COUNT
            | token::T_MIN
            | token::T_MAX
            | token::T_GROUP
            | token::T_STDDEV
            | token::T_STDVAR
            | token::T_QUANTILE
    )
}

/// Ranking operators supported by the planner; limitk and limit_ratio are not implemented.
fn ranks_by_grouping_labels(aggregate: &AggregateExpr) -> bool {
    matches!(aggregate.op.id(), token::T_TOPK | token::T_BOTTOMK)
}

/// Finds the aggregate that proves uniqueness per combination of output labels. Ranking narrows
/// its input, so it inherits the proof, and a scalar operand leaves both the labels and the number
/// of output series alone. The caller checks that every output label participates in matching.
fn unique_grouping_aggregate(expr: &Expr) -> Option<&AggregateExpr> {
    match expr {
        Expr::Paren(paren) => unique_grouping_aggregate(&paren.expr),
        Expr::Aggregate(aggregate) if partitions_by_grouping_labels(aggregate) => Some(aggregate),
        Expr::Aggregate(aggregate) if ranks_by_grouping_labels(aggregate) => {
            unique_grouping_aggregate(&aggregate.expr)
        }
        Expr::Binary(binary) => match vector_operand_is_lhs(binary) {
            Some(true) => unique_grouping_aggregate(&binary.lhs),
            Some(false) => unique_grouping_aggregate(&binary.rhs),
            None => None,
        },
        _ => None,
    }
}

fn vector_operand_is_lhs(binary: &BinaryExpr) -> Option<bool> {
    if !matches!(
        binary.op.id(),
        token::T_ADD | token::T_SUB | token::T_MUL | token::T_DIV | token::T_MOD | token::T_POW
    ) || binary.modifier.is_some()
    {
        return None;
    }
    if matches!(binary.lhs.as_ref(), Expr::NumberLiteral(_)) {
        Some(false)
    } else if matches!(binary.rhs.as_ref(), Expr::NumberLiteral(_)) {
        Some(true)
    } else {
        None
    }
}

/// Whether the selector's label reaches the join. When pushing a filter down through a
/// receiving operand, ranking must also partition by the label to keep the same candidates
/// within every surviving group.
fn preserves_label(expr: &Expr, label: &str, pushing_filter: bool) -> bool {
    match expr {
        Expr::VectorSelector(_) => true,
        Expr::Paren(paren) => preserves_label(&paren.expr, label, pushing_filter),
        Expr::Aggregate(aggregate) => {
            let preserves = (ranks_by_grouping_labels(aggregate) && !pushing_filter)
                || match &aggregate.modifier {
                    Some(LabelModifier::Include(labels)) => {
                        labels.labels.iter().any(|x| x == label)
                    }
                    Some(LabelModifier::Exclude(labels)) => {
                        labels.labels.iter().all(|x| x != label)
                    }
                    None => false,
                };
            preserves && preserves_label(&aggregate.expr, label, pushing_filter)
        }
        Expr::Binary(binary) => match vector_operand_is_lhs(binary) {
            Some(true) => preserves_label(&binary.lhs, label, pushing_filter),
            Some(false) => preserves_label(&binary.rhs, label, pushing_filter),
            None => false,
        },
        // A rollup emits at most one output series per input series and carries its labels.
        Expr::Call(call) if LABEL_PRESERVING_RANGE_FUNCTIONS.contains(&call.func.name) => true,
        _ => false,
    }
}

/// Finds the scanned selector through label-preserving operations. Aggregate partitioning
/// is checked separately for each propagated label.
fn selector_matchers(expr: &mut Expr) -> Option<&mut Matchers> {
    match expr {
        Expr::VectorSelector(selector) => Some(&mut selector.matchers),
        Expr::Paren(paren) => selector_matchers(&mut paren.expr),
        Expr::Aggregate(aggregate)
            if partitions_by_grouping_labels(aggregate) || ranks_by_grouping_labels(aggregate) =>
        {
            selector_matchers(&mut aggregate.expr)
        }
        Expr::Binary(binary) => match vector_operand_is_lhs(binary) {
            Some(true) => selector_matchers(&mut binary.lhs),
            Some(false) => selector_matchers(&mut binary.rhs),
            None => None,
        },
        Expr::Call(call) if LABEL_PRESERVING_RANGE_FUNCTIONS.contains(&call.func.name) => {
            // Every other argument is a scalar, so position does not matter.
            let matrix = single_matrix_argument(&call.args.args)?;
            match call.args.args[matrix].as_mut() {
                Expr::MatrixSelector(selector) => Some(&mut selector.vs.matchers),
                _ => None,
            }
        }
        // Label rewriting and subqueries need separate proofs.
        _ => None,
    }
}

fn single_matrix_argument(args: &[Box<Expr>]) -> Option<usize> {
    let mut found = None;
    for (index, arg) in args.iter().enumerate() {
        if matches!(arg.as_ref(), Expr::MatrixSelector(_)) {
            if found.is_some() {
                return None;
            }
            found = Some(index);
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use promql_parser::parser::parse;

    use super::*;

    /// The tag columns of the metrics the native tests read.
    const NATIVE_TAGS: &[&str] = &["job", "instance"];

    fn rewrite_with(query: &str, left_tags: &[&str], right_tags: &[&str]) -> Option<Expr> {
        rewrite_labels_with(query, left_tags, &[], right_tags, &[])
    }

    /// [`rewrite_with`] with the grouping labels of each operand that the planner found to be
    /// value fields of its input rather than tags (the metric's tags are `["host", "zone"]`).
    fn rewrite_labels_with(
        query: &str,
        left_tags: &[&str],
        left_field_labels: &[&str],
        right_tags: &[&str],
        right_field_labels: &[&str],
    ) -> Option<Expr> {
        let Expr::Binary(binary) = parse(query).unwrap() else {
            panic!("expected binary")
        };
        let owned = |tags: &[&str]| tags.iter().map(|tag| tag.to_string()).collect::<Vec<_>>();
        propagate(
            &binary,
            &owned(left_tags),
            &owned(right_tags),
            &owned(left_field_labels),
            &owned(right_field_labels),
            |_| true,
        )
        .map(Expr::Binary)
    }

    fn rewrite(query: &str) -> Option<Expr> {
        rewrite_with(query, &["host", "zone"], &["host", "zone"])
    }

    #[track_caller]
    fn assert_rewrite(query: &str, expected: &str) {
        assert_eq!(rewrite(query).unwrap(), parse(expected).unwrap(), "{query}");
        // Re-running the rewrite must be a no-op, including one-way propagation.
        assert!(rewrite(expected).is_none(), "{expected}");
    }

    /// The matchers [`native_scan_matchers`] adds to the left and to the right scan, as
    /// `name op "value"`.
    fn native_additions_with(
        query: &str,
        left_tags: &[&str],
        right_tags: &[&str],
        is_string_tag: impl Fn(&str) -> bool,
    ) -> Option<[Vec<String>; 2]> {
        let expr = parse(query).unwrap();
        let owned = |tags: &[&str]| tags.iter().map(|tag| tag.to_string()).collect::<Vec<_>>();
        let [left, right] =
            native_scan_matchers(&expr, &owned(left_tags), &owned(right_tags), is_string_tag)?;
        Some([left, right].map(|matchers| {
            matchers
                .iter()
                .map(|matcher| matcher.to_string())
                .collect::<Vec<_>>()
        }))
    }

    /// [`native_additions_with`] over tag columns that all hold strings.
    fn native_additions(
        query: &str,
        left_tags: &[&str],
        right_tags: &[&str],
    ) -> Option<[Vec<String>; 2]> {
        native_additions_with(query, left_tags, right_tags, |_| true)
    }

    #[test]
    fn native_grouped_join_adds_only_missing_scan_matchers() {
        let expr = parse(
            r#"(8 * rate(a{cluster="qa",namespace=~"app"}[5m])) * on (cluster, namespace, pod) group_left() topk by (cluster, namespace, pod) (1, max by (cluster, namespace, pod) (b{host_network="false"}))"#,
        )
        .unwrap();
        let names = |tags: &[&str]| tags.iter().map(|tag| tag.to_string()).collect::<Vec<_>>();
        let left = names(&["cluster", "namespace", "pod", "container"]);
        let right = names(&["cluster", "namespace", "pod", "host_network"]);
        let [left_extra, right_extra] =
            native_scan_matchers(&expr, &left, &right, |_| true).unwrap();
        assert!(left_extra.is_empty());
        assert_eq!(
            vec!["cluster", "namespace"],
            right_extra
                .iter()
                .map(|matcher| matcher.name.as_str())
                .collect::<Vec<_>>(),
        );
        assert!(
            native_scan_matchers(&expr, &left, &names(&["cluster", "namespace"]), |_| true)
                .is_none()
        );
    }

    #[test]
    fn native_does_not_copy_a_matcher_on_a_dropped_label() {
        let expr = parse(r#"sum by (zone) (a{host="x"}) / on (host) group_left max by (host) (b)"#)
            .unwrap();
        let tags = ["host".to_string(), "zone".to_string()];
        assert!(native_scan_matchers(&expr, &tags, &tags, |_| true).is_none());
    }

    #[test]
    fn native_scan_matchers_reads_only_the_matched_layer() {
        // The planner hands out the layer whose operands hold the two occurrences, so a statement
        // root above that layer is not this proof's input and is never re-walked.
        for query in [
            r#"count(a{job="x"} * on(job) group_left() max by(job)(b))"#,
            r#"(a{job="x"} * on(job) group_left() max by(job)(b)) / 8"#,
            r#"a{job="x"} * on(job) group_left() max by(job)(b) + 8"#,
        ] {
            assert_eq!(
                None,
                native_additions(query, NATIVE_TAGS, NATIVE_TAGS),
                "{query}"
            );
        }
    }

    #[test]
    fn native_grouped_matching_copies_only_its_keys() {
        let job = vec![r#"job=~"api.*""#.to_string()];
        for query in [
            // Only the matching key crosses; `instance` is not a key of `on(job)`.
            r#"a{job=~"api.*",instance=~"a.*"} * on(job) group_left() max by(job)(b)"#,
            // A scalar operand beside the match leaves the key set alone.
            r#"(a{job=~"api.*",instance=~"a.*"} * 2) * on(job) group_left() max by(job)(b)"#,
            r#"a{job=~"api.*",instance=~"a.*"} * on(job) group_left() max by(job)(b * 2)"#,
            // A ranking one side is unique under the aggregate it ranks.
            r#"a{job=~"api.*",instance=~"a.*"} * on(job) group_left() topk by(job)(1, max by(job)(b))"#,
        ] {
            assert_eq!(
                Some([vec![], job.clone()]),
                native_additions(query, NATIVE_TAGS, NATIVE_TAGS),
                "{query}"
            );
        }
        // A matcher on an empty value is not a match-all matcher.
        assert_eq!(
            Some([vec![], vec![r#"job="""#.to_string()]]),
            native_additions(
                r#"a{job=""} * on(job) group_left() max by(job)(b)"#,
                NATIVE_TAGS,
                NATIVE_TAGS,
            )
        );
    }

    #[test]
    fn native_grouped_matching_copies_a_one_side_constraint() {
        let job = vec![r#"job=~"api.*""#.to_string()];
        // `group_right` puts the one side on the left, so the many side's matcher reaches its scan.
        for query in [
            r#"max by(job)(a) * on(job) group_right() b{job=~"api.*",instance=~"a.*"}"#,
            // A scalar beside the one side leaves its labels and its one series per key alone.
            r#"(max by(job)(a) * 2) * on(job) group_right() b{job=~"api.*",instance=~"a.*"}"#,
        ] {
            assert_eq!(
                Some([job.clone(), vec![]]),
                native_additions(query, NATIVE_TAGS, NATIVE_TAGS),
                "{query}"
            );
        }
        // The one side states the matcher, and the many side takes it.
        assert_eq!(
            Some([job.clone(), vec![]]),
            native_additions(
                r#"a * on(job) group_left() max by(job)(b{job=~"api.*",instance=~"a.*"})"#,
                NATIVE_TAGS,
                NATIVE_TAGS,
            )
        );
    }

    #[test]
    fn native_grouped_matching_crosses_both_operand_aggregations() {
        let job = vec![r#"job=~"api.*""#.to_string()];
        for query in [
            r#"sum by(job)(a{job=~"api.*",instance=~"a.*"}) * on(job) group_left() max by(job)(b)"#,
            r#"count by(job)(a{job=~"api.*",instance=~"a.*"}) * on(job) group_left() max by(job)(b)"#,
        ] {
            assert_eq!(
                Some([vec![], job.clone()]),
                native_additions(query, NATIVE_TAGS, NATIVE_TAGS),
                "{query}"
            );
        }
    }

    #[test]
    fn native_grouped_matching_proves_uniqueness_through_scalar_wrappers() {
        let job = vec![r#"job=~"api.*""#.to_string()];
        for query in [
            r#"a{job=~"api.*",instance=~"a.*"} * on(job) group_left() (max by(job)(b) / 2)"#,
            r#"a{job=~"api.*",instance=~"a.*"} * on(job) group_left() (2 * max by(job)(b))"#,
            r#"a{job=~"api.*",instance=~"a.*"} * on(job) group_left() ((max by(job)(b) * 2) / 8)"#,
        ] {
            assert_eq!(
                Some([vec![], job.clone()]),
                native_additions(query, NATIVE_TAGS, NATIVE_TAGS),
                "{query}"
            );
        }
        for query in [
            // A ranking is unique only under the aggregate it ranks.
            r#"a{job="x"} * on(job) group_left() (topk by(job)(1, b) / 2)"#,
            // The one side's labels must be exactly the matching key.
            r#"a{job="x"} * on(job) group_left() (max by(job, zone)(b) / 2)"#,
            // A bare selector beside a scalar proves nothing.
            r#"a{job="x"} * on(job) group_left() (b / 2)"#,
        ] {
            assert_eq!(
                None,
                native_additions(query, NATIVE_TAGS, NATIVE_TAGS),
                "{query}"
            );
        }
    }

    #[test]
    fn native_grouped_matching_keeps_same_table_occurrences_independent() {
        // Two occurrences of one table: the matching key crosses, a label the matching does not
        // keep stays on the scan that states it.
        assert_eq!(
            Some([vec![], vec![r#"job="x""#.to_string()]]),
            native_additions(
                r#"a{job="x"} * on(job) group_left() max by(job)(a{instance="a1"})"#,
                NATIVE_TAGS,
                NATIVE_TAGS,
            )
        );
        assert_eq!(
            None,
            native_additions(
                r#"a{instance="a1"} * on(job) group_left() max by(job)(a)"#,
                NATIVE_TAGS,
                NATIVE_TAGS,
            )
        );
    }

    #[test]
    fn native_grouped_matching_leaves_unproven_layers_alone() {
        for query in [
            // Grouped matching under `ignoring` has no explicit key set to prove.
            r#"a{job="x"} * ignoring(instance) group_left() max by(job)(b)"#,
            // A match that fills a side expects the other side's holes.
            r#"a{job="x"} * on(job) group_left() fill_right(0) max by(job)(b)"#,
            // One-to-one matching stays on both scans, as it does today.
            r#"a{job="x"} * on(job) b"#,
            // A label rewrite needs its own proof.
            r#"a{job="x"} * on(job) group_left() max by(job)(label_replace(b,"job","y","job",".*"))"#,
            // A global ranking keeps every candidate it ranks.
            r#"topk(1, a) * on(job) group_left() max by(job)(b{job="x"})"#,
            // A matcher on the metric name is not a matching key, so it stays on its own scan.
            r#"{__name__="a"} * on(job) group_left() max by(job)(b)"#,
            // The one side is not provably unique per matching key.
            r#"a{job="x"} * on(job) group_left() b"#,
            r#"a{job="x"} * on(job) group_left() max by(job, zone)(b)"#,
        ] {
            assert_eq!(
                None,
                native_additions(query, NATIVE_TAGS, NATIVE_TAGS),
                "{query}"
            );
        }
    }

    #[test]
    fn native_grouped_matching_requires_a_string_key() {
        // `instance` is a key here, but its column is not a string on every scan.
        let query =
            r#"a{instance=~"a.*"} * on(job, instance) group_left() (max by(job, instance)(b) / 2)"#;
        assert_eq!(
            Some([vec![], vec![r#"instance=~"a.*""#.to_string()]]),
            native_additions(query, NATIVE_TAGS, NATIVE_TAGS)
        );
        assert_eq!(
            None,
            native_additions_with(query, NATIVE_TAGS, NATIVE_TAGS, |label| label == "job")
        );
    }

    #[test]
    fn proves_uniqueness_through_scalar_wrapped_aggregates() {
        let query = r#"a{host="x"} / on(host) group_left() (max by(host)(b) / 2)"#;
        let expected = r#"a{host="x"} / on(host) group_left() (max by(host)(b{host="x"}) / 2)"#;
        assert_eq!(
            rewrite_with(query, &["host", "zone"], &["host"]).unwrap(),
            parse(expected).unwrap()
        );
        assert!(rewrite_with(expected, &["host", "zone"], &["host"]).is_none());
    }

    #[test]
    fn propagates_only_explicit_matching_labels() {
        assert_rewrite(
            r#"a / on(host) b{host="x",zone="y"}"#,
            r#"a{host="x"} / on(host) b{host="x",zone="y"}"#,
        );
    }

    #[test]
    fn propagates_labels_not_named_in_ignoring() {
        assert_rewrite(
            r#"a{zone="y"} / ignoring(zone) b{host="x"}"#,
            r#"a{zone="y",host="x"} / ignoring(zone) b{host="x"}"#,
        );
    }

    #[test]
    fn propagates_default_matching_without_metric_name() {
        assert_rewrite(
            r#"a / {host="x",__name__="b"}"#,
            r#"a{host="x"} / {host="x",__name__="b"}"#,
        );
        assert!(rewrite(r#"a / {__name__="b"}"#).is_none());
    }

    #[test]
    fn propagates_only_names_that_are_tags_on_both_sides() {
        // `value` is a field column of both metrics, even when named in `on(...)`.
        for query in [r#"a / b{value="2"}"#, r#"a / on(host,value) b{value="2"}"#] {
            assert!(rewrite(query).is_none(), "{query}");
        }
        assert_rewrite(
            r#"a / b{host="x",value="2"}"#,
            r#"a{host="x"} / b{host="x",value="2"}"#,
        );
        // `zone` is a tag of the right metric only.
        assert!(rewrite_with(r#"a / b{zone="y"}"#, &["host"], &["host", "zone"]).is_none());
    }

    #[test]
    fn propagates_matchers_the_join_enforces_anyway() {
        for (query, expected) in [
            (
                r#"a / b{host=~"x.*"}"#,
                r#"a{host=~"x.*"} / b{host=~"x.*"}"#,
            ),
            (r#"a / b{host!="x"}"#, r#"a{host!="x"} / b{host!="x"}"#),
            (
                r#"a / b{host!~"x.*"}"#,
                r#"a{host!~"x.*"} / b{host!~"x.*"}"#,
            ),
            (r#"a / b{host=""}"#, r#"a{host=""} / b{host=""}"#),
        ] {
            assert_rewrite(query, expected);
        }
        assert!(rewrite(r#"a / b{host=~".*"}"#).is_none());
        assert!(rewrite(r#"a / b{host=~"(?:.*)"}"#).is_none());
        assert!(rewrite(r#"a / b{host=~"(?:(?:.*))"}"#).is_none());
        assert!(rewrite(r#"a{host=~"(?:.*)"} / on(host) b"#).is_none());
    }

    #[test]
    fn propagates_through_partitioning_aggregations() {
        assert_rewrite(
            r#"sum by(host) (a) / on(host) max by(host) (b{host="x"})"#,
            r#"sum by(host) (a{host="x"}) / on(host) max by(host) (b{host="x"})"#,
        );
        assert_rewrite(
            r#"avg without(zone) (rate(a[5m])) / b{host="x"}"#,
            r#"avg without(zone) (rate(a{host="x"}[5m])) / b{host="x"}"#,
        );
    }

    #[test]
    fn does_not_propagate_grouping_labels_that_are_value_fields() {
        // `status` is a value field of both metrics, though `count by(status)` reports it as a
        // grouping label of the aggregate; its value varies between the samples of one series.
        assert!(
            rewrite_labels_with(
                r#"count by(status) (a) / on(status) count by(status) (b{status="ready"})"#,
                &["status"],
                &["status"],
                &["status"],
                &["status"],
            )
            .is_none()
        );
        // `host` is a tag, `status` is a value field: only the tag may propagate.
        assert!(
            rewrite_labels_with(
                r#"sum by(host, status) (a) / on(status) sum by(host, status) (b{status="ready"})"#,
                &["host", "status"],
                &["status"],
                &["host", "status"],
                &["status"],
            )
            .is_none()
        );
    }

    #[test]
    fn propagates_grouping_labels_of_aggregated_operands() {
        assert_rewrite(
            r#"count by(host) (a) / on(host) count by(host) (b{host="x"})"#,
            r#"count by(host) (a{host="x"}) / on(host) count by(host) (b{host="x"})"#,
        );
        assert_rewrite(
            r#"sum by(host) (rate(a[5m])) / on(host) sum by(host) (b{host="x"})"#,
            r#"sum by(host) (rate(a{host="x"}[5m])) / on(host) sum by(host) (b{host="x"})"#,
        );
    }

    #[test]
    fn keeps_matchers_outside_the_grouping_labels_on_their_own_operand() {
        assert_rewrite(
            r#"sum by(host) (a) / on(host) sum by(host) (b{host="x",status="ready"})"#,
            r#"sum by(host) (a{host="x"}) / on(host) sum by(host) (b{host="x",status="ready"})"#,
        );
        // `without(host)` leaves `host` out of the grouping labels, so nothing may cross it.
        assert!(rewrite(r#"avg without(host) (a) / on(host) b{host="x"}"#).is_none());
        assert_rewrite(
            r#"avg without(zone) (a) / on(host) b{host="x"}"#,
            r#"avg without(zone) (a{host="x"}) / on(host) b{host="x"}"#,
        );
    }

    #[test]
    fn leaves_selecting_aggregations_alone() {
        for query in [
            r#"topk(3, a) / on(host) b{host="x"}"#,
            r#"bottomk(3, a) / on(host) b{host="x"}"#,
            r#"count_values("v", a) / on(host) b{host="x"}"#,
        ] {
            assert!(rewrite(query).is_none(), "{query}");
        }
    }

    #[test]
    fn finds_the_matrix_argument_of_multi_argument_rollups() {
        assert_rewrite(
            r#"quantile_over_time(0.9, a[5m]) / on(host) b{host="x"}"#,
            r#"quantile_over_time(0.9, a{host="x"}[5m]) / on(host) b{host="x"}"#,
        );
        assert_rewrite(
            r#"predict_linear(a[5m], 60) / on(host) b{host="x"}"#,
            r#"predict_linear(a{host="x"}[5m], 60) / on(host) b{host="x"}"#,
        );
        assert_rewrite(
            r#"double_exponential_smoothing(a[5m], 0.5, 0.5) / on(host) b{host="x"}"#,
            r#"double_exponential_smoothing(a{host="x"}[5m], 0.5, 0.5) / on(host) b{host="x"}"#,
        );
    }

    #[test]
    fn preserves_windows_offsets_and_conflicting_matchers() {
        assert_eq!(
            rewrite(
                r#"rate(a{host="x"}[5m] offset 1h) / on(host) count_over_time(b{host="y"}[1m])"#
            )
            .unwrap(),
            parse(
                r#"rate(a{host="x",host="y"}[5m] offset 1h) / on(host) count_over_time(b{host="y",host="x"}[1m])"#
            )
            .unwrap()
        );
    }

    #[test]
    fn propagates_through_scalar_arithmetic_and_ranking() {
        assert_rewrite(
            r#"topk(1, a{host="x"}) / on(host) b"#,
            r#"topk(1, a{host="x"}) / on(host) b{host="x"}"#,
        );
        assert_rewrite(
            r#"a / on(host) bottomk(1, b{host="x"})"#,
            r#"a{host="x"} / on(host) bottomk(1, b{host="x"})"#,
        );
        assert_rewrite(
            r#"(8 * rate(a{host="x"}[5m])) / on(host) topk by(host)(1, b)"#,
            r#"(8 * rate(a{host="x"}[5m])) / on(host) topk by(host)(1, b{host="x"})"#,
        );
        assert_rewrite(
            r#"bottomk without(zone)(2, a / 8) / on(host) b{host="x"}"#,
            r#"bottomk without(zone)(2, a{host="x"} / 8) / on(host) b{host="x"}"#,
        );
    }

    #[test]
    fn propagates_grouped_matching_only_with_a_unique_one_side() {
        let cases = [
            (
                r#"(8 * rate(a{host="x"}[5m])) / on(host) group_left topk by(host)(1, max by(host)(b))"#,
                r#"(8 * rate(a{host="x"}[5m])) / on(host) group_left topk by(host)(1, max by(host)(b{host="x"}))"#,
                vec!["host", "zone"],
                vec!["host"],
            ),
            (
                r#"sum by(host)(a) / on(host) group_right b{host!="x"}"#,
                r#"sum by(host)(a{host!="x"}) / on(host) group_right b{host!="x"}"#,
                vec!["host"],
                vec!["host", "zone"],
            ),
            (
                r#"a{host=""} / on(host) group_left max by(host)(b)"#,
                r#"a{host=""} / on(host) group_left max by(host)(b{host=""})"#,
                vec!["host", "zone"],
                vec!["host"],
            ),
        ];
        for (query, expected, left_tags, right_tags) in cases {
            assert_eq!(
                rewrite_with(query, &left_tags, &right_tags).unwrap(),
                parse(expected).unwrap(),
                "{query}"
            );
            assert!(rewrite_with(expected, &left_tags, &right_tags).is_none());
        }
    }

    #[test]
    fn preserves_ranking_candidates_and_unproven_cardinality() {
        for query in [
            r#"a{host="x"} / on(host) group_left max by(host,zone)(b)"#,
            r#"a{host="x"} / on(host) group_left topk by(host)(1, b)"#,
            r#"a{host="x"} / on(host) group_left topk(1, max by(host)(b))"#,
            r#"topk by(zone)(1, a) / on(host) b{host="x"}"#,
            r#"topk by(host)(1, topk(1, a)) / on(host) b{host="x"}"#,
            r#"topk by(host)(1, sum by(zone)(a)) / on(host) b{host="x"}"#,
            r#"(a + vector(8)) / on(host) b{host="x"}"#,
        ] {
            assert!(rewrite(query).is_none(), "{query}");
        }
        // Even with a unique one-side aggregate, global topk must see every host.
        assert!(
            rewrite_with(
                r#"a{host="x"} / on(host) group_left topk(1, max by(host)(b))"#,
                &["host", "zone"],
                &["host"]
            )
            .is_none()
        );
    }

    #[test]
    fn leaves_unproven_semantics_unchanged() {
        for query in [
            r#"a or on(host) b{host="x"}"#,
            r#"a / on(host) group_left b{host="x"}"#,
            r#"sum by(host,zone)(a) / on(host) group_right b{host="x"}"#,
            r#"label_replace(a,"host","x","zone",".*") / on(host) b{host="x"}"#,
            r#"a > on(host) b{host="x"}"#,
            r#"a / on(host) absent_over_time(b{host="x"}[5m])"#,
            r#"a / on(host) (b{host="x"} + b)"#,
        ] {
            assert!(rewrite(query).is_none(), "{query}");
        }
    }
}
