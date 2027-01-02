---
Feature Name: PromQL Routing and Narthex Storage Binding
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
Automatic routing also applies to discovery on Flat-only deployments, where
support for mixed sample kinds depends on the operator.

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
or `{__name__=~"api_.+"}[5m]`. Discovery matches only logical metric tables
that the caller can read. A bare HTTP selector with no readable matches
returns an empty result. For example, if `test` is an ordinary time-series
table, `{__name__=~"test"}` returns no series over HTTP, while `test` reads
the table directly.

Permission checks for explicitly named tables and the operation itself can
still fail the request.

Only explicit Legacy mode expands a bare selector into one query per matching
metric. HTTP authorizes the entire expanded set **before executing any query**,
so a denied table fails the whole request. TQL does not use this expansion.

## Mixed sample kinds on Flat-only deployments

Suppose `{__name__=~"api_.+"}` selects two Flat tables, one with float
samples and one with native histograms. Under #11315, automatic routing
uses Native even though neither table uses Narthex. At an evaluation time
with one sample from each table, `count({__name__=~"api_.+"})` returns a
single result of `2`. Counting each metric separately would instead produce
two independent counts.

Support depends on the operator. `count` and `group` only need to know
which samples are present. A window function such as `rate` can process
each series according to its sample kind. Native still rejects mixed input
for `sum`, `avg`, arithmetic and expressions combining multiple selectors
rather than falling back to Legacy.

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
