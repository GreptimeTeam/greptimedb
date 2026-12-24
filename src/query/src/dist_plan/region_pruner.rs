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

//! [`ConstraintPruner`] prunes partition info based on given expressions.

use std::cmp::Ordering;

use ahash::{HashMap, HashSet};
use common_telemetry::debug;
use datatypes::prelude::ConcreteDataType;
use datatypes::value::{OrderedFloat, Value};
use partition::collider::{AtomicExpr, Collider};
use partition::expr::{Operand, PartitionExpr, RestrictedOp};
use partition::function::IcebergHash;
use partition::manager::PartitionInfo;
use partition::overlap::atomic_exprs_overlap;
use store_api::storage::RegionId;

use crate::dist_plan::predicate_extractor::equality_alternatives;
use crate::error::Result;

pub struct ConstraintPruner;

impl ConstraintPruner {
    /// Returns candidate Regions using only the supplied partition constraints.
    ///
    /// This public entry point does not require scan-local predicates. The distributed planner
    /// supplies those separately when inferring constraints on hash dimensions.
    pub fn prune_regions(
        query_expressions: &[PartitionExpr],
        partitions: &[PartitionInfo],
        column_datatypes: HashMap<String, ConcreteDataType>,
    ) -> Result<Vec<RegionId>> {
        Self::prune_regions_with_scan_equalities(
            query_expressions,
            partitions,
            column_datatypes,
            &[],
            None,
        )
    }

    /// Also prunes hash dimensions using equalities that apply directly to the scan.
    ///
    /// Every entry of `scan_equalities` must hold. An entry may list several literals for its
    /// column, joined by OR.
    ///
    /// `always_supplied_column` may be set only when writers always provide a non-NULL
    /// value for that hash input before routing. For ordinary columns that may be omitted
    /// or nullable, pass `None` so the NULL route remains a candidate.
    pub(crate) fn prune_regions_with_scan_equalities(
        query_expressions: &[PartitionExpr],
        partitions: &[PartitionInfo],
        column_datatypes: HashMap<String, ConcreteDataType>,
        scan_equalities: &[PartitionExpr],
        always_supplied_column: Option<&str>,
    ) -> Result<Vec<RegionId>> {
        let start = std::time::Instant::now();
        let all_regions = partitions
            .iter()
            .map(|partition| partition.id)
            .collect::<Vec<_>>();
        if query_expressions.is_empty() || partitions.is_empty() {
            // No constraints, return all regions
            return Ok(all_regions);
        }

        // Collect all partition expressions for unified normalization
        let Some(mut all_partition_expressions) = partitions
            .iter()
            .map(|partition| {
                partition
                    .partition_expr
                    .as_ref()
                    .map(|expr| (**expr).clone())
            })
            .collect::<Option<Vec<_>>>()
        else {
            debug!(
                "Partition metadata contains a missing partition expression, returning all regions conservatively"
            );
            return Ok(all_regions);
        };

        let hash_equalities = Self::iceberg_hash_equalities(
            scan_equalities,
            &all_partition_expressions,
            always_supplied_column,
            &column_datatypes,
        );
        let region_zero_needed =
            !Self::hash_routes_covered(&hash_equalities, &all_regions, &all_partition_expressions);
        let hash_candidates = all_regions
            .iter()
            .zip(&all_partition_expressions)
            .filter(|(region, rule)| {
                // Writes in an uncovered hash route go to region 0.
                (region.region_number() == 0 && region_zero_needed)
                    || hash_equalities.iter().all(|eq| eq.may_match(rule))
            })
            .map(|(region, _)| *region)
            .collect::<HashSet<_>>();
        let mut all_expressions = query_expressions.to_vec();
        if !Self::normalize_datatype(&mut all_expressions, &column_datatypes)
            || !Self::normalize_datatype(&mut all_partition_expressions, &column_datatypes)
        {
            // A hash can still exclude a route even if we cannot compare its timestamp bounds.
            return Ok(hash_candidates.into_iter().collect());
        }

        let partition_expr_offset = all_expressions.len();
        all_expressions.extend(all_partition_expressions);
        let collider = match Collider::new(&all_expressions) {
            Ok(collider) => collider,
            Err(err) => {
                debug!(
                    "Failed to create unified collider: {}, pruning by hash equalities only",
                    err
                );
                return Ok(hash_candidates.into_iter().collect());
            }
        };

        let mut candidate_regions =
            Self::matching_regions(&collider.atomic_exprs, &all_regions, partition_expr_offset);
        candidate_regions.retain(|region| hash_candidates.contains(region));
        debug!(
            "Constraint pruning (cost {}ms): {} -> {} regions",
            start.elapsed().as_millis(),
            partitions.len(),
            candidate_regions.len()
        );
        Ok(candidate_regions)
    }

    fn matching_regions(
        atomics: &[AtomicExpr],
        all_regions: &[RegionId],
        partition_expr_offset: usize,
    ) -> Vec<RegionId> {
        // In partition::collider, Collider::new visits sources in index order and
        // Collider::collide_expr appends each source's OR branches together. Both partition_point
        // and chunk_by below rely on that order.
        let (query_atomics, partition_atomics) = atomics.split_at(
            atomics.partition_point(|atomic| atomic.source_expr_index < partition_expr_offset),
        );
        partition_atomics
            .chunk_by(|lhs, rhs| lhs.source_expr_index == rhs.source_expr_index)
            .filter(|route| Self::atomic_sets_overlap(query_atomics, route))
            .map(|route| all_regions[route[0].source_expr_index - partition_expr_offset])
            .collect()
    }

    fn hash_routes_covered(
        equalities: &[IcebergHashEquality<'_>],
        regions: &[RegionId],
        rules: &[PartitionExpr],
    ) -> bool {
        equalities.iter().any(|equality| {
            equality.routing_values().all(|value| {
                regions.iter().zip(rules).any(|(region, rule)| {
                    region.region_number() != 0 && equality.definitely_matches(rule, &value)
                })
            })
        })
    }

    fn atomic_sets_overlap(lhs: &[AtomicExpr], rhs: &[AtomicExpr]) -> bool {
        lhs.iter()
            .any(|left| rhs.iter().any(|right| atomic_exprs_overlap(left, right)))
    }

    fn iceberg_hash_equalities<'a>(
        scan_equalities: &'a [PartitionExpr],
        partition_expressions: &[PartitionExpr],
        always_supplied_column: Option<&str>,
        column_datatypes: &HashMap<String, ConcreteDataType>,
    ) -> Vec<IcebergHashEquality<'a>> {
        if scan_equalities.is_empty() {
            return Vec::new();
        }
        let mut hash_columns = HashSet::default();
        for expr in partition_expressions {
            Self::collect_hash_columns(expr, &mut hash_columns);
        }
        scan_equalities
            .iter()
            .filter_map(|expr| {
                let (column, literals) = equality_alternatives(expr)?;
                let datatype = column_datatypes.get(column)?;
                if !hash_columns.contains(column) {
                    return None;
                }
                // One literal without a known hash leaves every route possible.
                let hashes = literals
                    .into_iter()
                    .map(|literal| {
                        if datatype != &literal.data_type() {
                            return None;
                        }
                        match IcebergHash::evaluate_value(literal).ok()? {
                            Value::Int32(hash) => Some(hash),
                            _ => None,
                        }
                    })
                    .collect::<Option<Vec<_>>>()?;
                Some(IcebergHashEquality {
                    column,
                    hashes,
                    null_is_candidate: always_supplied_column != Some(column),
                })
            })
            .collect()
    }

    fn collect_hash_columns<'a>(expr: &'a PartitionExpr, columns: &mut HashSet<&'a str>) {
        for operand in [expr.lhs(), expr.rhs()] {
            match operand {
                Operand::IcebergHash(hash) => {
                    columns.insert(hash.column());
                }
                Operand::Expr(expr) => Self::collect_hash_columns(expr, columns),
                Operand::Column(_) | Operand::Value(_) => {}
            }
        }
    }

    fn normalize_datatype(
        all_expressions: &mut Vec<PartitionExpr>,
        column_datatypes: &HashMap<String, ConcreteDataType>,
    ) -> bool {
        for expr in all_expressions {
            if !Self::normalize_expr_datatype(&mut expr.lhs, &mut expr.rhs, column_datatypes) {
                return false;
            }
        }
        true
    }

    fn normalize_expr_datatype(
        lhs: &mut Operand,
        rhs: &mut Operand,
        column_datatypes: &HashMap<String, ConcreteDataType>,
    ) -> bool {
        match (lhs, rhs) {
            (Operand::Expr(lhs_expr), Operand::Expr(rhs_expr)) => {
                Self::normalize_expr_datatype(
                    &mut lhs_expr.lhs,
                    &mut lhs_expr.rhs,
                    column_datatypes,
                ) && Self::normalize_expr_datatype(
                    &mut rhs_expr.lhs,
                    &mut rhs_expr.rhs,
                    column_datatypes,
                )
            }
            (Operand::Column(col_name), Operand::Value(val))
            | (Operand::Value(val), Operand::Column(col_name)) => {
                let Some(datatype) = column_datatypes.get(col_name) else {
                    debug!("Column {} not found from type set, skip pruning", col_name);
                    return false;
                };

                match datatype {
                    ConcreteDataType::Int8(_)
                    | ConcreteDataType::Int16(_)
                    | ConcreteDataType::Int32(_)
                    | ConcreteDataType::Int64(_) => {
                        let Some(new_lit) = val.as_i64() else {
                            debug!("Value {:?} cannot be converted to i64", val);
                            return false;
                        };
                        *val = Value::Int64(new_lit);
                    }

                    ConcreteDataType::UInt8(_)
                    | ConcreteDataType::UInt16(_)
                    | ConcreteDataType::UInt32(_)
                    | ConcreteDataType::UInt64(_) => {
                        let Some(new_lit) = val.as_u64() else {
                            debug!("Value {:?} cannot be converted to u64", val);
                            return false;
                        };
                        *val = Value::UInt64(new_lit);
                    }

                    ConcreteDataType::Float32(_) | ConcreteDataType::Float64(_) => {
                        let Some(new_lit) = val.as_f64_lossy() else {
                            debug!("Value {:?} cannot be converted to f64", val);
                            return false;
                        };

                        *val = Value::Float64(OrderedFloat(new_lit));
                    }

                    ConcreteDataType::String(_) | ConcreteDataType::Boolean(_) => {
                        // no operation needed
                    }

                    ConcreteDataType::Decimal128(_)
                    | ConcreteDataType::Binary(_)
                    | ConcreteDataType::Date(_)
                    | ConcreteDataType::Timestamp(_)
                    | ConcreteDataType::Time(_)
                    | ConcreteDataType::Duration(_)
                    | ConcreteDataType::Interval(_)
                    | ConcreteDataType::List(_)
                    | ConcreteDataType::Dictionary(_)
                    | ConcreteDataType::Struct(_)
                    | ConcreteDataType::Json(_)
                    | ConcreteDataType::Null(_)
                    | ConcreteDataType::Vector(_) => {
                        debug!("Unsupported data type {datatype}");
                        return false;
                    }
                }

                true
            }
            (Operand::IcebergHash(_), Operand::Value(val))
            | (Operand::Value(val), Operand::IcebergHash(_)) => {
                matches!(val, Value::Int32(_) | Value::Null)
            }
            _ => false,
        }
    }
}

/// The hashes a column may take under one scan equality.
struct IcebergHashEquality<'a> {
    column: &'a str,
    hashes: Vec<i32>,
    null_is_candidate: bool,
}

impl IcebergHashEquality<'_> {
    fn routing_values(&self) -> impl Iterator<Item = Value> + '_ {
        self.hashes
            .iter()
            .map(|hash| Value::Int32(*hash))
            .chain(self.null_is_candidate.then_some(Value::Null))
    }

    fn may_match(&self, rule: &PartitionExpr) -> bool {
        self.routing_values()
            .any(|value| self.rule_admits(rule, &value, false))
    }

    fn definitely_matches(&self, rule: &PartitionExpr, routing_value: &Value) -> bool {
        self.rule_admits(rule, routing_value, true)
    }

    fn rule_admits(
        &self,
        rule: &PartitionExpr,
        routing_value: &Value,
        require_known: bool,
    ) -> bool {
        match (rule.lhs(), rule.op(), rule.rhs()) {
            (Operand::Expr(lhs), RestrictedOp::And, Operand::Expr(rhs)) => {
                self.rule_admits(lhs, routing_value, require_known)
                    && self.rule_admits(rhs, routing_value, require_known)
            }
            (Operand::Expr(lhs), RestrictedOp::Or, Operand::Expr(rhs)) => {
                self.rule_admits(lhs, routing_value, require_known)
                    || self.rule_admits(rhs, routing_value, require_known)
            }
            (Operand::IcebergHash(hash), op, Operand::Value(bound))
                if hash.column() == self.column
                    && matches!(bound, Value::Int32(_) | Value::Null) =>
            {
                // Value orders NULL before every non-NULL hash, just as write routing does.
                partition_comparison_matches(op, routing_value.cmp(bound)).unwrap_or(!require_known)
            }
            // Other dimensions and unknown bounds can satisfy this branch.
            _ => !require_known,
        }
    }
}

/// Tests a scalar partition comparison after the operand types have been checked.
pub(crate) fn partition_comparison_matches(op: &RestrictedOp, ordering: Ordering) -> Option<bool> {
    Some(match op {
        RestrictedOp::Eq => ordering.is_eq(),
        RestrictedOp::NotEq => !ordering.is_eq(),
        RestrictedOp::Lt => ordering.is_lt(),
        RestrictedOp::LtEq => ordering.is_le(),
        RestrictedOp::Gt => ordering.is_gt(),
        RestrictedOp::GtEq => ordering.is_ge(),
        RestrictedOp::And | RestrictedOp::Or => return None,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_time::Timestamp;
    use datatypes::value::Value;
    use partition::PartitionRule;
    use partition::expr::{Operand, PartitionExpr, RestrictedOp, col};
    use partition::multi_dim::MultiDimPartitionRule;
    use store_api::storage::RegionId;

    use super::*;

    fn create_test_partition_info(region_id: u64, expr: Option<PartitionExpr>) -> PartitionInfo {
        PartitionInfo {
            id: RegionId::new(1, region_id as u32),
            partition_expr: expr.map(Arc::new),
        }
    }

    #[test]
    fn test_constraint_pruning_equality() {
        let partitions = vec![
            // Region 1: user_id >= 0 AND user_id < 100
            create_test_partition_info(
                1,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(0))
                        .and(col("user_id").lt(Value::Int64(100))),
                ),
            ),
            // Region 2: user_id >= 100 AND user_id < 200
            create_test_partition_info(
                2,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(100))
                        .and(col("user_id").lt(Value::Int64(200))),
                ),
            ),
            // Region 3: user_id >= 200 AND user_id < 300
            create_test_partition_info(
                3,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(200))
                        .and(col("user_id").lt(Value::Int64(300))),
                ),
            ),
        ];

        // Query: user_id = 150 (should only match Region 2)
        let query_exprs = vec![col("user_id").eq(Value::Int64(150))];
        let mut column_datatypes = HashMap::default();
        column_datatypes.insert("user_id".to_string(), ConcreteDataType::int64_datatype());
        let pruned =
            ConstraintPruner::prune_regions(&query_exprs, &partitions, column_datatypes).unwrap();

        // Should include Region 2, and potentially others due to conservative approach
        assert!(pruned.contains(&RegionId::new(1, 2)));
    }

    #[test]
    fn test_hash_equality_prunes_alongside_plain_column() {
        let hash = Operand::IcebergHash(IcebergHash::new("host"));
        let partitions = [
            col("ts")
                .lt(Value::Int64(100))
                .and(hash.clone().lt(Value::Int32(0))),
            col("ts")
                .lt(Value::Int64(100))
                .and(hash.clone().gt_eq(Value::Int32(0))),
            col("ts")
                .gt_eq(Value::Int64(100))
                .and(hash.clone().lt(Value::Int32(0))),
            col("ts")
                .gt_eq(Value::Int64(100))
                .and(hash.gt_eq(Value::Int32(0))),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, expr)| create_test_partition_info(i as u64 + 1, Some(expr)))
        .collect::<Vec<_>>();
        let column_datatypes = HashMap::from_iter([
            ("ts".to_string(), ConcreteDataType::int64_datatype()),
            ("host".to_string(), ConcreteDataType::string_datatype()),
        ]);
        // Both 'b' and a key omitted from a write route to the negative range.
        let host_eq = col("host").eq(Value::String("b".into()));
        let prune = |query: PartitionExpr| {
            let mut regions = ConstraintPruner::prune_regions_with_scan_equalities(
                &[query],
                &partitions,
                column_datatypes.clone(),
                std::slice::from_ref(&host_eq),
                None,
            )
            .unwrap();
            regions.sort();
            regions
        };
        assert_eq!(
            prune(host_eq.clone()),
            vec![RegionId::new(1, 1), RegionId::new(1, 3)]
        );
        assert_eq!(
            prune(host_eq.clone().and(col("ts").gt_eq(Value::Int64(100)))),
            vec![RegionId::new(1, 3)]
        );
    }

    #[test]
    fn test_hash_fallback_checks_each_routing_value_against_the_whole_rule() {
        let cutoff = Value::Timestamp(Timestamp::new_millisecond(100));
        let column_types = HashMap::from_iter([
            ("ts".to_string(), cutoff.data_type()),
            ("host".to_string(), ConcreteDataType::string_datatype()),
        ]);
        let host_eq = [col("host").eq(Value::from("a"))];
        let keeps = |id, rule, scan_equalities: &[PartitionExpr]| {
            let region = create_test_partition_info(id, Some(rule));
            ConstraintPruner::prune_regions_with_scan_equalities(
                &host_eq,
                std::slice::from_ref(&region),
                column_types.clone(),
                scan_equalities,
                None,
            )
            .unwrap()
            .contains(&region.id)
        };

        // The hash of 'a' is above 100, while an omitted key routes as NULL, below zero.
        let hash = Operand::IcebergHash(IcebergHash::new("host"));
        let above = hash.clone().gt_eq(Value::Int32(0));
        let below = hash.lt(Value::Int32(100));
        let middle = above.clone().and(below.clone());
        let before = col("ts").lt(cutoff);
        let and_rule = before.clone().and(middle.clone());
        let or_rule = PartitionExpr::new(
            Operand::Expr(before.clone()),
            RestrictedOp::Or,
            Operand::Expr(middle),
        );

        assert!(keeps(1, before.clone().and(above), &host_eq)); // Literal route.
        assert!(keeps(1, before.and(below), &host_eq)); // NULL route.
        assert!(!keeps(1, and_rule.clone(), &host_eq));
        assert!(keeps(1, or_rule, &host_eq)); // Time alone can match.
        assert!(keeps(0, and_rule.clone(), &host_eq)); // Unmatched writes.
        assert!(keeps(1, and_rule, &[])); // No scan-local equality.
    }

    #[test]
    fn test_hash_coverage_eliminates_region_zero_for_literal_and_null_routes() {
        let host = Value::from("covered");
        let Value::Int32(hash_value) = IcebergHash::evaluate_value(&host).unwrap() else {
            unreachable!()
        };
        let hash = Operand::IcebergHash(IcebergHash::new("host"));
        let partitions = vec![
            create_test_partition_info(
                0,
                Some(hash.clone().eq(Value::Int32(hash_value.wrapping_add(1)))),
            ),
            create_test_partition_info(1, Some(hash.clone().eq(Value::Int32(hash_value)))),
            create_test_partition_info(2, Some(hash.clone().eq(Value::Null))),
        ];
        let host_eq = col("host").eq(host);
        let mut regions = ConstraintPruner::prune_regions_with_scan_equalities(
            std::slice::from_ref(&host_eq),
            &partitions,
            HashMap::from_iter([("host".to_string(), ConcreteDataType::string_datatype())]),
            std::slice::from_ref(&host_eq),
            None,
        )
        .unwrap();
        regions.sort_unstable();
        assert_eq!(regions, [RegionId::new(1, 1), RegionId::new(1, 2)]);

        let unknown_residual_partitions = vec![
            create_test_partition_info(
                0,
                Some(hash.clone().eq(Value::Int32(hash_value.wrapping_add(1)))),
            ),
            create_test_partition_info(
                1,
                Some(
                    hash.clone()
                        .eq(Value::Int32(hash_value))
                        .and(col("residual").eq(Value::Int32(1))),
                ),
            ),
            create_test_partition_info(2, Some(hash.clone().eq(Value::Null))),
        ];
        let mut regions = ConstraintPruner::prune_regions_with_scan_equalities(
            std::slice::from_ref(&host_eq),
            &unknown_residual_partitions,
            HashMap::from_iter([("host".to_string(), ConcreteDataType::string_datatype())]),
            std::slice::from_ref(&host_eq),
            None,
        )
        .unwrap();
        regions.sort_unstable();
        assert_eq!(
            regions,
            [
                RegionId::new(1, 0),
                RegionId::new(1, 1),
                RegionId::new(1, 2)
            ]
        );
    }

    #[test]
    fn test_always_supplied_column_uses_only_literal_and_one_equality_can_prove_coverage() {
        let routing_value = Value::from("covered");
        let Value::Int32(hash_value) = IcebergHash::evaluate_value(&routing_value).unwrap() else {
            unreachable!()
        };
        let hash = Operand::IcebergHash(IcebergHash::new("routing_id"));
        let other = Operand::IcebergHash(IcebergHash::new("other"));
        let partitions = vec![
            create_test_partition_info(
                0,
                Some(
                    hash.clone()
                        .eq(Value::Int32(hash_value.wrapping_add(1)))
                        .and(other.clone().eq(Value::Int32(7))),
                ),
            ),
            create_test_partition_info(1, Some(hash.clone().eq(Value::Int32(hash_value)))),
            create_test_partition_info(2, Some(hash.eq(Value::Null))),
        ];
        let routing_eq = col("routing_id").eq(routing_value);
        let unrelated_eq = col("other").eq(Value::from("x"));
        let types = HashMap::from_iter([
            (
                "routing_id".to_string(),
                ConcreteDataType::string_datatype(),
            ),
            ("other".to_string(), ConcreteDataType::string_datatype()),
        ]);
        let mut regions = ConstraintPruner::prune_regions_with_scan_equalities(
            &[routing_eq.clone(), unrelated_eq.clone()],
            &partitions,
            types,
            &[routing_eq, unrelated_eq],
            Some("routing_id"),
        )
        .unwrap();
        regions.sort_unstable();
        assert_eq!(regions, [RegionId::new(1, 1)]);
    }

    #[test]
    fn test_hash_alternatives_keep_the_region_of_each_literal() {
        let hash_of = |id: u32| match IcebergHash::evaluate_value(&Value::UInt32(id)).unwrap() {
            Value::Int32(hash) => hash,
            other => unreachable!("{other:?}"),
        };
        let hash = Operand::IcebergHash(IcebergHash::new("id"));
        // Regions 1 to 3 each own one ID, and nothing owns ID 4, so its writes go to region 0.
        let partitions = (0..4u32)
            .map(|region| {
                let owned = if region == 0 { 100 } else { region };
                let rule = hash.clone().eq(Value::Int32(hash_of(owned)));
                create_test_partition_info(region as u64, Some(rule))
            })
            .collect::<Vec<_>>();
        let prune = |literals: Vec<Value>| {
            let id_in = literals
                .into_iter()
                .map(|literal| col("id").eq(literal))
                .reduce(|lhs, rhs| {
                    PartitionExpr::new(Operand::Expr(lhs), RestrictedOp::Or, Operand::Expr(rhs))
                })
                .unwrap();
            let prune_with = |query: PartitionExpr| {
                let mut regions = ConstraintPruner::prune_regions_with_scan_equalities(
                    &[query],
                    &partitions,
                    HashMap::from_iter([
                        ("id".to_string(), ConcreteDataType::uint32_datatype()),
                        ("tsid".to_string(), ConcreteDataType::uint64_datatype()),
                    ]),
                    std::slice::from_ref(&id_in),
                    Some("id"),
                )
                .unwrap();
                regions.sort_unstable();
                regions
                    .into_iter()
                    .map(|region| region.region_number())
                    .collect::<Vec<_>>()
            };
            let regions = prune_with(id_in.clone());
            // The collider rejects an OR under AND, which must not discard the hash result.
            let combined = id_in.clone().and(col("tsid").gt_eq(Value::UInt64(100)));
            assert_eq!(prune_with(combined), regions);
            regions
        };

        assert_eq!(prune(vec![Value::UInt32(1), Value::UInt32(3)]), [1, 3]);
        // One uncovered literal is enough to need region 0.
        assert_eq!(prune(vec![Value::UInt32(1), Value::UInt32(4)]), [0, 1]);
        // One literal of another type has no known route.
        assert_eq!(prune(vec![Value::UInt32(1), Value::Int64(3)]), [0, 1, 2, 3]);
    }

    #[test]
    fn test_hash_equality_keeps_null_and_unmatched_write_destinations() {
        let hash = Operand::IcebergHash(IcebergHash::new("host"));
        let exprs = vec![
            hash.clone().gt_eq(Value::Int32(1_073_741_824)),
            hash.clone().lt(Value::Int32(0)),
            hash.eq(Value::Int32(0)),
        ];
        let build_rule = |check_exprs| {
            MultiDimPartitionRule::try_new(
                vec!["host".into()],
                vec![0, 1, 2],
                exprs.clone(),
                check_exprs,
            )
        };
        assert!(matches!(
            build_rule(true),
            Err(partition::error::Error::CheckpointNotCovered { .. })
        ));

        // The metadata loader skips the DDL coverage check. 'a' hashes into the gap.
        let rule = build_rule(false).unwrap();
        let host = Value::from("a");
        assert_eq!(rule.find_region(std::slice::from_ref(&host)).unwrap(), 0);
        assert_eq!(rule.find_region(&[Value::Null]).unwrap(), 1);

        let partitions = exprs
            .into_iter()
            .enumerate()
            .map(|(i, expr)| create_test_partition_info(i as u64, Some(expr)))
            .collect::<Vec<_>>();
        let host_eq = [col("host").eq(host)];
        let mut regions = ConstraintPruner::prune_regions_with_scan_equalities(
            &host_eq,
            &partitions,
            HashMap::from_iter([("host".to_string(), ConcreteDataType::string_datatype())]),
            &host_eq,
            None,
        )
        .unwrap();
        regions.sort_unstable();
        assert_eq!(regions, [RegionId::new(1, 0), RegionId::new(1, 1)]);
    }

    #[test]
    fn test_hash_pruning_keeps_all_regions_for_ineligible_equalities() {
        let tenant_eq = col("tenant_id").eq(Value::Int32(7));
        let hash = Operand::IcebergHash(IcebergHash::new("user_id"));
        let partition_expressions = [
            tenant_eq.clone().and(hash.clone().lt(Value::Int32(0))),
            tenant_eq.clone().and(hash.gt_eq(Value::Int32(0))),
        ];
        let partitions = partition_expressions
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, expr)| create_test_partition_info(i as u64 + 1, Some(expr)))
            .collect::<Vec<_>>();
        let column_datatypes = HashMap::from_iter([
            ("user_id".to_string(), ConcreteDataType::int32_datatype()),
            ("tenant_id".to_string(), ConcreteDataType::int32_datatype()),
        ]);

        // 17_486 hashes below zero, so hashing the mismatched literal would prune region 2.
        for equality in [tenant_eq, col("user_id").eq(Value::Int64(17_486))] {
            let equalities = std::slice::from_ref(&equality);
            // Overlap ignores dimensions absent from the route, so also check the inference.
            assert!(
                ConstraintPruner::iceberg_hash_equalities(
                    equalities,
                    &partition_expressions,
                    None,
                    &column_datatypes,
                )
                .is_empty(),
                "{equality:?} should not produce a hash constraint"
            );
            let mut regions = ConstraintPruner::prune_regions_with_scan_equalities(
                equalities,
                &partitions,
                column_datatypes.clone(),
                equalities,
                None,
            )
            .unwrap();
            regions.sort_unstable();
            assert_eq!(
                regions,
                vec![RegionId::new(1, 1), RegionId::new(1, 2)],
                "{equality:?} should keep both regions"
            );
        }
    }

    #[test]
    fn test_constraint_pruning_in_list() {
        let partitions = vec![
            // Region 1: user_id >= 0 AND user_id < 100
            create_test_partition_info(
                1,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(0))
                        .and(col("user_id").lt(Value::Int64(100))),
                ),
            ),
            // Region 2: user_id >= 100 AND user_id < 200
            create_test_partition_info(
                2,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(100))
                        .and(col("user_id").lt(Value::Int64(200))),
                ),
            ),
            // Region 3: user_id >= 200 AND user_id < 300
            create_test_partition_info(
                3,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(200))
                        .and(col("user_id").lt(Value::Int64(300))),
                ),
            ),
        ];

        // Query: user_id IN (50, 150, 250) - should match all regions
        let query_exprs = vec![PartitionExpr::new(
            Operand::Expr(PartitionExpr::new(
                Operand::Expr(col("user_id").eq(Value::Int64(50))),
                RestrictedOp::Or,
                Operand::Expr(col("user_id").eq(Value::Int64(150))),
            )),
            RestrictedOp::Or,
            Operand::Expr(col("user_id").eq(Value::Int64(250))),
        )];

        let mut column_datatypes = HashMap::default();
        column_datatypes.insert("user_id".to_string(), ConcreteDataType::int64_datatype());
        let pruned =
            ConstraintPruner::prune_regions(&query_exprs, &partitions, column_datatypes).unwrap();

        // Should include regions that can satisfy any of the values
        assert!(!pruned.is_empty());
    }

    #[test]
    fn test_constraint_pruning_range() {
        let partitions = vec![
            // Region 1: user_id >= 0 AND user_id < 100
            create_test_partition_info(
                1,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(0))
                        .and(col("user_id").lt(Value::Int64(100))),
                ),
            ),
            // Region 2: user_id >= 100 AND user_id < 200
            create_test_partition_info(
                2,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(100))
                        .and(col("user_id").lt(Value::Int64(200))),
                ),
            ),
            // Region 3: user_id >= 200 AND user_id < 300
            create_test_partition_info(
                3,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(200))
                        .and(col("user_id").lt(Value::Int64(300))),
                ),
            ),
        ];

        // Query: user_id >= 150 (should include regions that can satisfy this constraint)
        let query_exprs = vec![col("user_id").gt_eq(Value::Int64(150))];
        let mut column_datatypes = HashMap::default();
        column_datatypes.insert("user_id".to_string(), ConcreteDataType::int64_datatype());
        let pruned =
            ConstraintPruner::prune_regions(&query_exprs, &partitions, column_datatypes).unwrap();

        // With constraint-based approach:
        // Region 1: [0, 100) - user_id >= 150 is not satisfiable
        // Region 2: [100, 200) - user_id >= 150 is satisfiable in range [150, 200)
        // Region 3: [200, 300) - user_id >= 150 is satisfiable (all values >= 200 satisfy user_id >= 150)
        // Conservative approach may include more regions, but should at least include regions 2 and 3
        assert!(pruned.len() >= 2);
        assert!(pruned.contains(&RegionId::new(1, 2))); // Region 2 should be included
        assert!(pruned.contains(&RegionId::new(1, 3))); // Region 3 should be included
    }

    #[test]
    fn test_prune_regions_no_constraints() {
        let partitions = vec![
            create_test_partition_info(1, None),
            create_test_partition_info(2, None),
        ];

        let constraints = vec![];
        let column_datatypes = HashMap::default();
        let pruned =
            ConstraintPruner::prune_regions(&constraints, &partitions, column_datatypes).unwrap();

        // No constraints should return all regions
        assert_eq!(pruned.len(), 2);
    }

    #[test]
    fn test_missing_partition_expression_returns_all_regions() {
        let partitions = vec![
            create_test_partition_info(1, Some(col("user_id").lt(Value::Int64(100)))),
            create_test_partition_info(2, None),
            create_test_partition_info(3, Some(col("user_id").gt_eq(Value::Int64(200)))),
        ];
        let query_exprs = vec![col("user_id").eq(Value::Int64(150))];
        let mut column_datatypes = HashMap::default();
        column_datatypes.insert("user_id".to_string(), ConcreteDataType::int64_datatype());

        let pruned =
            ConstraintPruner::prune_regions(&query_exprs, &partitions, column_datatypes).unwrap();

        assert_eq!(
            vec![
                RegionId::new(1, 1),
                RegionId::new(1, 2),
                RegionId::new(1, 3),
            ],
            pruned
        );
    }

    #[test]
    fn test_prune_regions_with_or_constraint() {
        let partitions = vec![
            // Region 1: user_id >= 0 AND user_id < 100
            create_test_partition_info(
                1,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(0))
                        .and(col("user_id").lt(Value::Int64(100))),
                ),
            ),
            // Region 2: user_id >= 100 AND user_id < 200
            create_test_partition_info(
                2,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(100))
                        .and(col("user_id").lt(Value::Int64(200))),
                ),
            ),
            // Region 3: user_id >= 200 AND user_id < 300
            create_test_partition_info(
                3,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(200))
                        .and(col("user_id").lt(Value::Int64(300))),
                ),
            ),
        ];

        // Query: user_id = 50 OR user_id = 150 OR user_id = 250 - should match all 3 regions
        let expr1 = col("user_id").eq(Value::Int64(50));
        let expr2 = col("user_id").eq(Value::Int64(150));
        let expr3 = col("user_id").eq(Value::Int64(250));

        let or_expr = PartitionExpr::new(
            Operand::Expr(PartitionExpr::new(
                Operand::Expr(expr1),
                RestrictedOp::Or,
                Operand::Expr(expr2),
            )),
            RestrictedOp::Or,
            Operand::Expr(expr3),
        );

        let query_exprs = vec![or_expr];
        let mut column_datatypes = HashMap::default();
        column_datatypes.insert("user_id".to_string(), ConcreteDataType::int64_datatype());
        let pruned =
            ConstraintPruner::prune_regions(&query_exprs, &partitions, column_datatypes).unwrap();

        // Should match all 3 regions: 50 matches Region 1, 150 matches Region 2, 250 matches Region 3
        assert_eq!(pruned.len(), 3);
        assert!(pruned.contains(&RegionId::new(1, 1)));
        assert!(pruned.contains(&RegionId::new(1, 2)));
        assert!(pruned.contains(&RegionId::new(1, 3)));
    }

    #[test]
    fn test_constraint_pruning_no_match() {
        let partitions = vec![
            // Region 1: user_id >= 0 AND user_id < 100
            create_test_partition_info(
                1,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(0))
                        .and(col("user_id").lt(Value::Int64(100))),
                ),
            ),
            // Region 2: user_id >= 100 AND user_id < 200
            create_test_partition_info(
                2,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(100))
                        .and(col("user_id").lt(Value::Int64(200))),
                ),
            ),
        ];

        // Query: user_id = 300 (should match no regions)
        let query_exprs = vec![col("user_id").eq(Value::Int64(300))];
        let mut column_datatypes = HashMap::default();
        column_datatypes.insert("user_id".to_string(), ConcreteDataType::int64_datatype());
        let pruned =
            ConstraintPruner::prune_regions(&query_exprs, &partitions, column_datatypes).unwrap();

        // Should match no regions since 300 is outside both partition ranges
        assert_eq!(pruned.len(), 0);
    }

    #[test]
    fn test_constraint_pruning_partial_match() {
        let partitions = vec![
            // Region 1: user_id >= 0 AND user_id < 100
            create_test_partition_info(
                1,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(0))
                        .and(col("user_id").lt(Value::Int64(100))),
                ),
            ),
            // Region 2: user_id >= 100 AND user_id < 200
            create_test_partition_info(
                2,
                Some(
                    col("user_id")
                        .gt_eq(Value::Int64(100))
                        .and(col("user_id").lt(Value::Int64(200))),
                ),
            ),
        ];

        // Query: user_id >= 50 (should match both regions partially)
        let query_exprs = vec![col("user_id").gt_eq(Value::Int64(50))];
        let mut column_datatypes = HashMap::default();
        column_datatypes.insert("user_id".to_string(), ConcreteDataType::int64_datatype());
        let pruned =
            ConstraintPruner::prune_regions(&query_exprs, &partitions, column_datatypes).unwrap();

        // Region 1: [0,100) intersects with [50,∞) -> includes [50,100)
        // Region 2: [100,200) is fully contained in [50,∞)
        assert_eq!(pruned.len(), 2);
        assert!(pruned.contains(&RegionId::new(1, 1)));
        assert!(pruned.contains(&RegionId::new(1, 2)));
    }
}
