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

use std::collections::{BTreeMap, BTreeSet};

use common_meta::rpc::router::RegionRoute;
use datatypes::data_type::ConcreteDataType;
use datatypes::value::Value;
use partition::expr::{Operand, PartitionExpr, RestrictedOp};
use partition::function::IcebergHash;
use store_api::storage::RegionId;

/// Pairs the complete direct range partitions of two different physical tables whose
/// corresponding regions have ordinary healthy leaders on the same node.
///
/// Returns a map from each left [`RegionId`] to the right [`RegionId`] covering the same
/// half-open range. Regions are matched by their partition ranges, not by region id or input
/// order. Unpartitioned routes are supported only when both sides have one region.
pub(crate) fn pair_leaders(
    left: &[RegionRoute],
    right: &[RegionRoute],
    left_key: &str,
    right_key: &str,
    datatype: &ConcreteDataType,
) -> Option<BTreeMap<RegionId, RegionId>> {
    if left.is_empty()
        || right.is_empty()
        || left_key.is_empty()
        || right_key.is_empty()
        || !IcebergHash::accepts(datatype)
    {
        return None;
    }
    if left[0].region.id.table_id() == right[0].region.id.table_id() {
        return None;
    }

    let left = parse_side(left, left_key, datatype)?;
    let right = parse_side(right, right_key, datatype)?;
    if left.len() != right.len() {
        return None;
    }

    let mut pairs = BTreeMap::new();
    for (left, right) in left.into_iter().zip(right) {
        if left.range != right.range || left.leader != right.leader {
            return None;
        }
        pairs.insert(left.region, right.region);
    }
    Some(pairs)
}

#[derive(Debug, PartialEq, Eq)]
struct Range {
    lower: Option<Value>,
    upper: Option<Value>,
}

struct Entry {
    region: RegionId,
    leader: u64,
    range: Range,
}

fn parse_side(
    routes: &[RegionRoute],
    key: &str,
    datatype: &ConcreteDataType,
) -> Option<Vec<Entry>> {
    let table_id = routes.first()?.region.id.table_id();
    let mut region_ids = BTreeSet::new();
    let mut entries = Vec::with_capacity(routes.len());
    for route in routes {
        if route.region.id.table_id() != table_id || !region_ids.insert(route.region.id) {
            return None;
        }
        let leader = ordinary_leader(route)?;
        let range = if routes.len() == 1 && route.region.partition_expr.is_empty() {
            Range {
                lower: None,
                upper: None,
            }
        } else {
            let expr = match PartitionExpr::from_json_str(&route.region.partition_expr) {
                Ok(Some(expr)) => expr,
                _ => return None,
            };
            parse_range(&expr, key, datatype)?
        };
        entries.push(Entry {
            region: route.region.id,
            leader,
            range,
        });
    }

    entries.sort_by(|left, right| left.range.lower.cmp(&right.range.lower));
    validate_complete(&entries)?;
    Some(entries)
}

pub(super) fn ordinary_leader(route: &RegionRoute) -> Option<u64> {
    if route.leader_state.is_some()
        || route.leader_down_since.is_some()
        || route.is_ignore_all_writes()
    {
        return None;
    }
    route.leader_peer.as_ref().map(|peer| peer.id)
}

fn parse_range(expr: &PartitionExpr, key: &str, datatype: &ConcreteDataType) -> Option<Range> {
    let (lower, upper) = match (expr.lhs.as_ref(), &expr.op, expr.rhs.as_ref()) {
        (Operand::Expr(left), RestrictedOp::And, Operand::Expr(right)) => {
            let (left_lower, left_upper) = parse_bound(left, key, datatype)?;
            let (right_lower, right_upper) = parse_bound(right, key, datatype)?;
            match (left_lower, left_upper, right_lower, right_upper) {
                (Some(lower), None, None, Some(upper)) => (Some(lower), Some(upper)),
                (None, Some(upper), Some(lower), None) => (Some(lower), Some(upper)),
                _ => return None,
            }
        }
        _ => parse_bound(expr, key, datatype)?,
    };

    if let (Some(lower), Some(upper)) = (&lower, &upper)
        && lower >= upper
    {
        return None;
    }
    Some(Range { lower, upper })
}

fn parse_bound(
    expr: &PartitionExpr,
    key: &str,
    datatype: &ConcreteDataType,
) -> Option<(Option<Value>, Option<Value>)> {
    let (Operand::Column(column), Operand::Value(value)) = (expr.lhs.as_ref(), expr.rhs.as_ref())
    else {
        return None;
    };
    if column.as_str() != key || value.data_type() != *datatype {
        return None;
    }
    match &expr.op {
        RestrictedOp::GtEq => Some((Some(value.clone()), None)),
        RestrictedOp::Lt => Some((None, Some(value.clone()))),
        _ => None,
    }
}

fn validate_complete(entries: &[Entry]) -> Option<()> {
    let first = entries.first()?;
    let last = entries.last()?;
    if first.range.lower.is_some() || last.range.upper.is_some() {
        return None;
    }
    for pair in entries.windows(2) {
        let upper = pair[0].range.upper.as_ref()?;
        let lower = pair[1].range.lower.as_ref()?;
        if upper != lower {
            return None;
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use common_meta::peer::Peer;
    use common_meta::rpc::router::{LeaderState, Region, RegionRoute};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::value::Value;
    use partition::expr::{Operand, PartitionExpr, RestrictedOp, col};
    use partition::function::IcebergHash;
    use store_api::storage::RegionId;

    use super::pair_leaders;

    const LEFT_TABLE: u32 = 1024;
    const RIGHT_TABLE: u32 = 2048;

    fn route(
        table_id: u32,
        region_number: u32,
        expression: Option<PartitionExpr>,
        leader: u64,
    ) -> RegionRoute {
        RegionRoute {
            region: Region {
                id: RegionId::new(table_id, region_number),
                partition_expr: expression
                    .map(|expr| expr.as_json_str().unwrap())
                    .unwrap_or_default(),
                ..Default::default()
            },
            leader_peer: Some(Peer::new(leader, "node")),
            ..Default::default()
        }
    }

    fn lt(key: &str, bound: impl Into<Value>) -> PartitionExpr {
        let bound: Value = bound.into();
        col(key).lt(bound)
    }

    fn ge(key: &str, bound: impl Into<Value>) -> PartitionExpr {
        let bound: Value = bound.into();
        col(key).gt_eq(bound)
    }

    fn between(key: &str, lower: impl Into<Value>, upper: impl Into<Value>) -> PartitionExpr {
        let lower: Value = lower.into();
        let upper: Value = upper.into();
        col(key).gt_eq(lower).and(col(key).lt(upper))
    }

    fn two_ranges(table_id: u32, key: &str, leaders: (u64, u64)) -> Vec<RegionRoute> {
        vec![
            route(table_id, 1, Some(lt(key, 10i32)), leaders.0),
            route(table_id, 2, Some(ge(key, 10i32)), leaders.1),
        ]
    }

    #[test]
    fn pairs_by_ranges_and_same_node_leaders_not_by_ids_or_order() {
        let left = vec![
            route(LEFT_TABLE, 13, Some(lt("a", 10i32)), 1),
            route(LEFT_TABLE, 12, Some(between("a", 10i32, 20i32)), 2),
            route(LEFT_TABLE, 11, Some(ge("a", 20i32)), 1),
        ];
        let right = vec![
            route(RIGHT_TABLE, 23, Some(ge("b", 20i32)), 1),
            route(RIGHT_TABLE, 21, Some(lt("b", 10i32)), 1),
            route(RIGHT_TABLE, 22, Some(between("b", 10i32, 20i32)), 2),
        ];
        let expected = BTreeMap::from([
            (
                RegionId::new(LEFT_TABLE, 11),
                RegionId::new(RIGHT_TABLE, 23),
            ),
            (
                RegionId::new(LEFT_TABLE, 12),
                RegionId::new(RIGHT_TABLE, 22),
            ),
            (
                RegionId::new(LEFT_TABLE, 13),
                RegionId::new(RIGHT_TABLE, 21),
            ),
        ]);

        assert_eq!(
            Some(expected),
            pair_leaders(&left, &right, "a", "b", &ConcreteDataType::int32_datatype())
        );
    }

    #[test]
    fn pairs_string_ranges_and_single_unpartitioned_region() {
        let left = vec![
            route(LEFT_TABLE, 2, Some(ge("host", "m")), 7),
            route(LEFT_TABLE, 1, Some(lt("host", "m")), 7),
        ];
        let right = vec![
            route(RIGHT_TABLE, 1, Some(lt("site", "m")), 7),
            route(RIGHT_TABLE, 2, Some(ge("site", "m")), 7),
        ];
        let expected = BTreeMap::from([
            (RegionId::new(LEFT_TABLE, 1), RegionId::new(RIGHT_TABLE, 1)),
            (RegionId::new(LEFT_TABLE, 2), RegionId::new(RIGHT_TABLE, 2)),
        ]);
        assert_eq!(
            Some(expected),
            pair_leaders(
                &left,
                &right,
                "host",
                "site",
                &ConcreteDataType::string_datatype()
            )
        );

        let single_left = vec![route(LEFT_TABLE, 0, None, 7)];
        let single_right = vec![route(RIGHT_TABLE, 5, None, 7)];
        assert_eq!(
            Some(BTreeMap::from([(
                RegionId::new(LEFT_TABLE, 0),
                RegionId::new(RIGHT_TABLE, 5),
            )])),
            pair_leaders(
                &single_left,
                &single_right,
                "host",
                "site",
                &ConcreteDataType::string_datatype()
            )
        );
    }

    #[test]
    fn rejects_empty_or_mismatched_table_and_key_inputs() {
        let int = ConcreteDataType::int32_datatype();
        let left = two_ranges(LEFT_TABLE, "a", (1, 1));
        let right = two_ranges(RIGHT_TABLE, "b", (1, 1));

        assert!(pair_leaders(&[], &right, "a", "b", &int).is_none());
        assert!(pair_leaders(&left, &[], "a", "b", &int).is_none());
        assert!(pair_leaders(&left, &right, "", "b", &int).is_none());
        assert!(pair_leaders(&left, &right, "a", "", &int).is_none());
        assert!(
            pair_leaders(&left, &two_ranges(LEFT_TABLE, "b", (1, 1)), "a", "b", &int).is_none()
        );
        let mut mixed_table = left.clone();
        mixed_table[1].region.id = RegionId::new(RIGHT_TABLE, 2);
        assert!(pair_leaders(&mixed_table, &right, "a", "b", &int).is_none());
        assert!(pair_leaders(&[route(LEFT_TABLE, 0, None, 1)], &right, "a", "b", &int).is_none());
        assert!(
            pair_leaders(
                &[route(LEFT_TABLE, 0, None, 1)],
                &[
                    route(RIGHT_TABLE, 0, None, 1),
                    route(RIGHT_TABLE, 1, Some(ge("b", 10i32)), 1),
                ],
                "a",
                "b",
                &int
            )
            .is_none()
        );
        assert!(
            pair_leaders(
                &left,
                &[route(RIGHT_TABLE, 0, Some(lt("b", 10i32)), 1)],
                "a",
                "b",
                &int
            )
            .is_none()
        );
    }

    #[test]
    fn rejects_incomplete_overlapping_or_duplicate_ranges() {
        let int = ConcreteDataType::int32_datatype();
        let right = two_ranges(RIGHT_TABLE, "b", (1, 1));
        let left_cases = vec![
            vec![route(LEFT_TABLE, 1, Some(lt("a", 10i32)), 1)],
            vec![route(LEFT_TABLE, 1, Some(ge("a", 10i32)), 1)],
            vec![
                route(LEFT_TABLE, 1, Some(lt("a", 10i32)), 1),
                route(LEFT_TABLE, 2, Some(ge("a", 20i32)), 1),
            ],
            vec![
                route(LEFT_TABLE, 1, Some(lt("a", 20i32)), 1),
                route(LEFT_TABLE, 2, Some(ge("a", 10i32)), 1),
            ],
            vec![
                route(LEFT_TABLE, 1, Some(lt("a", 10i32)), 1),
                route(LEFT_TABLE, 2, Some(between("a", 10i32, 10i32)), 1),
                route(LEFT_TABLE, 3, Some(ge("a", 10i32)), 1),
            ],
            vec![
                route(LEFT_TABLE, 1, Some(between("a", 20i32, 10i32)), 1),
                route(LEFT_TABLE, 2, Some(ge("a", 20i32)), 1),
            ],
            vec![
                route(LEFT_TABLE, 1, Some(lt("a", 10i32)), 1),
                route(LEFT_TABLE, 1, Some(ge("a", 10i32)), 1),
            ],
            vec![
                route(LEFT_TABLE, 1, Some(lt("a", 10i32)), 1),
                route(LEFT_TABLE, 2, Some(ge("a", 10i32)), 1),
                route(LEFT_TABLE, 3, Some(ge("a", 20i32)), 1),
            ],
            vec![
                route(LEFT_TABLE, 1, Some(lt("a", 10i32)), 1),
                route(LEFT_TABLE, 2, Some(ge("a", 10i32)), 1),
                route(LEFT_TABLE, 3, Some(ge("a", 20i32)), 1),
                route(LEFT_TABLE, 4, Some(ge("a", 30i32)), 1),
            ],
        ];

        for left in left_cases {
            assert!(pair_leaders(&left, &right, "a", "b", &int).is_none());
        }
        assert!(
            pair_leaders(
                &two_ranges(LEFT_TABLE, "a", (1, 1)),
                &[route(RIGHT_TABLE, 1, Some(lt("b", 10i32)), 1)],
                "a",
                "b",
                &int
            )
            .is_none()
        );
        assert!(
            pair_leaders(
                &two_ranges(LEFT_TABLE, "a", (1, 1)),
                &[
                    route(RIGHT_TABLE, 1, Some(lt("b", 10i32)), 1),
                    route(RIGHT_TABLE, 2, Some(ge("b", 20i32)), 1),
                ],
                "a",
                "b",
                &int
            )
            .is_none()
        );
        assert!(
            pair_leaders(
                &two_ranges(LEFT_TABLE, "a", (1, 1)),
                &[
                    route(RIGHT_TABLE, 1, Some(lt("b", 10i32)), 1),
                    route(RIGHT_TABLE, 2, Some(between("b", 10i32, 20i32)), 1),
                    route(RIGHT_TABLE, 3, Some(ge("b", 20i32)), 1),
                ],
                "a",
                "b",
                &int
            )
            .is_none()
        );
    }

    #[test]
    fn validates_expression_shape_and_strict_literal_types() {
        let int = ConcreteDataType::int32_datatype();
        let right = two_ranges(RIGHT_TABLE, "b", (1, 1));
        let with_first = |expr: PartitionExpr| {
            vec![
                route(LEFT_TABLE, 1, Some(expr), 1),
                route(LEFT_TABLE, 2, Some(ge("a", 10i32)), 1),
            ]
        };
        let or = PartitionExpr::new(
            Operand::Expr(lt("a", 10i32)),
            RestrictedOp::Or,
            Operand::Expr(ge("a", 10i32)),
        );
        let hash = Operand::IcebergHash(IcebergHash::new("a")).lt(Value::Int32(0));
        let cases = vec![
            lt("wrong", 10i32),
            col("a").eq(Value::Int32(10)),
            col("a").not_eq(Value::Int32(10)),
            col("a").lt_eq(Value::Int32(10)),
            col("a").gt(Value::Int32(10)),
            or,
            ge("a", 10i32).and(ge("a", 20i32)),
            ge("a", 10i32).and(lt("a", 20i32)).and(ge("a", 5i32)),
            hash,
            lt("a", 10i64),
        ];
        for expr in cases {
            assert!(pair_leaders(&with_first(expr), &right, "a", "b", &int).is_none());
        }

        let mut malformed = two_ranges(LEFT_TABLE, "a", (1, 1));
        malformed[0].region.partition_expr = "{invalid".to_string();
        assert!(pair_leaders(&malformed, &right, "a", "b", &int).is_none());

        let mut mixed_empty = two_ranges(LEFT_TABLE, "a", (1, 1));
        mixed_empty[0].region.partition_expr.clear();
        assert!(pair_leaders(&mixed_empty, &right, "a", "b", &int).is_none());

        assert!(
            pair_leaders(
                &[route(LEFT_TABLE, 0, None, 1)],
                &[route(RIGHT_TABLE, 0, None, 1)],
                "a",
                "b",
                &ConcreteDataType::float64_datatype()
            )
            .is_none()
        );
    }

    #[test]
    fn rejects_unhealthy_transitional_or_misaligned_leaders() {
        let int = ConcreteDataType::int32_datatype();
        let right = two_ranges(RIGHT_TABLE, "b", (1, 1));

        let mut missing = two_ranges(LEFT_TABLE, "a", (1, 1));
        missing[0].leader_peer = None;
        assert!(pair_leaders(&missing, &right, "a", "b", &int).is_none());

        let mut staging = two_ranges(LEFT_TABLE, "a", (1, 1));
        staging[0].leader_state = Some(LeaderState::Staging);
        assert!(pair_leaders(&staging, &right, "a", "b", &int).is_none());

        let mut downgrading = two_ranges(LEFT_TABLE, "a", (1, 1));
        downgrading[0].leader_state = Some(LeaderState::Downgrading);
        assert!(pair_leaders(&downgrading, &right, "a", "b", &int).is_none());

        let mut ignore = two_ranges(LEFT_TABLE, "a", (1, 1));
        ignore[0].set_ignore_all_writes();
        assert!(pair_leaders(&ignore, &right, "a", "b", &int).is_none());

        let mut down_since = two_ranges(LEFT_TABLE, "a", (1, 1));
        down_since[0].leader_down_since = Some(1);
        assert!(pair_leaders(&down_since, &right, "a", "b", &int).is_none());

        assert!(
            pair_leaders(
                &two_ranges(LEFT_TABLE, "a", (1, 1)),
                &two_ranges(RIGHT_TABLE, "b", (1, 2)),
                "a",
                "b",
                &int
            )
            .is_none()
        );
        assert!(
            pair_leaders(
                &[route(LEFT_TABLE, 0, None, 1)],
                &[route(RIGHT_TABLE, 0, None, 2)],
                "a",
                "b",
                &int
            )
            .is_none()
        );
    }
}
