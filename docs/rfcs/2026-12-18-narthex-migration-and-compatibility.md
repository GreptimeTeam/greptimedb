---
Feature Name: Narthex Migration and Compatibility
Date: 2026-12-18
Status: Draft for discussion
---

# Summary

Flat remains the default for new metric physical tables. Narthex is an
experimental format. The two can coexist, but choosing Narthex for a new
physical table does not convert existing Flat data. This RFC makes no
cross-version compatibility guarantee for experimental data.

[PR #11315](https://github.com/GreptimeTeam/greptimedb/pull/11315) proposes
routing PromQL without requiring clients to know a metric's storage format.
The proposal also changes discovery queries on Flat-only deployments. Native
must support discovery across float and native histogram tables before we
can enable that route by default.

# Proposed PromQL routing

Today, `query.experimental_native_promql` is a boolean that defaults to
`false`. A request setting takes precedence over a session setting, which
in turn overrides the global setting. On Prometheus query endpoints,
`experimental_narthex` is a request override for this option.

Under #11315, an explicit request or session value of `false` differs from
leaving both unset. The proposed routes are:

| Winning setting | Route |
| --- | --- |
| Request or session `true`, or global `true` without an override | Native. |
| Request or session `false` | Legacy for Flat. Reject a named or discovery-resolved Narthex target before scanning. |
| No override and global `false` (automatic) | For named metrics, use Native if any physical backing table is Narthex, otherwise Legacy. For discovery, use Native without checking storage formats first. |

The Legacy check and its `Legacy PromQL cannot query Narthex-backed table ...`
error are **new in the proposal**. The current Legacy route does not perform
this check. When Native declines a statement, the proposal returns
`Unsupported` rather than retrying with Legacy.

Routing applies to the whole statement. For example, given one Flat and one
Narthex metric, automatic routing plans
`sum(rate(flat_metric[5m])) + sum(rate(narthex_metric[5m]))` once with Native.
The planner resolves current physical bindings through the catalog, not by
sampling data. The label selector in the second argument of `info()` is not
a discovery target.

## Bare discovery selectors

For HTTP instant and range queries, Native and automatic modes plan the
original expression once, even for a bare selector like `{__name__=~"api_.+"}`
or `{__name__=~"api_.+"}[5m]`. Discovery excludes metrics the caller cannot
read. A bare selector with no readable matches returns an empty result.
Permission checks for explicitly named tables and the operation itself can
still fail the request.

Only explicit Legacy mode expands a bare selector into one query per matching
metric. HTTP authorizes the entire expanded set **before executing any query**,
so a denied table fails the whole request. TQL does not use this expansion.

## Default routing gap on Flat-only deployments

Consider `count({__name__=~"api_.+"})` where the selector finds a float
table and a native histogram table, both Flat. With no options set, the
current Legacy HTTP handler can expand the expression per metric. Under
#11315 automatic routing sends it directly to Native. Native requires the
tables to agree on sample kind and rejects the statement without fallback.

Prometheus allows a vector to contain both float and histogram samples.
Native discovery needs to preserve both kinds and apply the enclosing
operator's semantics to the combined vector. Evaluating `count` separately
for each metric is not equivalent to counting the whole vector.

# Storage and write binding

The SST format is fixed at region creation. All logical metrics sharing a
physical table use its format. Flat and Narthex compute `__tsid` differently;
queries must identify series by metric name and labels, not by comparing
these hashes across formats.

Moving a metric to Narthex requires a new physical table. Existing history
stays in Flat. There is no automatic backfill, dual write, or transparent
union of old and new history under one metric name.

On remote write, `experimental_narthex=true` expresses write-format intent,
not a PromQL setting. A Narthex-intent write to a Flat physical target fails.
Without that intent, auto-creation defaults to Flat, but writes to an existing
logical table follow its catalog binding. An unmarked request does not
guarantee a Flat target if a concurrent creator establishes a Narthex binding
first.

# Future work

Automatic query routing does not unify `/labels`, `/label/<name>/values`,
or `/series`. The Narthex metadata path excludes Flat metrics. A unified
discovery path should authorize targets consistently and return one result
set with common selector and time semantics, while each storage engine reads
its own data.
