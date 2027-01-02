# Native PromQL expectations

A partial corpus for the native PromQL route: each case here carries the `.result` the native route
produces, so `sqlness-runner bare -c tests/narthex-native-results --enable-native-promql` compares
against native output without touching `tests/cases`.

`tests/cases` is the corpus the mainline sqlness runs read, and those runs never select the native
route, so a native expectation recorded there fails every one of them. That is why this tree exists
separately: every mainline case with a TQL statement runs here on the native route, so a native
regression in any of them fails this job even when the case agrees with the mainline today. A case
that agrees keeps the mainline expectation; one that differs records the native answer.

## Layout

- `standalone/…` and `distributed/…` mirror the corpus paths. A case that both environments answer
  the same way lives under `standalone/common/…` with a `distributed/common` symlink to it; a case
  whose plan differs per environment is recorded on both sides instead (`standalone/promql/…` and
  `distributed/promql/…`), because one shared `.result` cannot hold both.
- A case's `.sql` is a symlink into `tests/cases` whenever the statements are identical, so a
  statement change on the mainline is picked up here on the next run. A case whose statements need
  a directive the mainline copy does not carry keeps a real file instead, so the mainline corpus
  stays untouched. For example, `promql/regex` uses `SORT_RESULT` for unordered rows and
  `promql/native_time_selection` uses `REPLACE` for variable runtime metrics. Both cases share
  the native SQL through links from `distributed/promql/` to `standalone/promql/`. Their separate
  expectations preserve the time bounds as a single `AND` filter in standalone and separate
  filters in distributed.
- A `.result` is never a symlink. sqlness writes what it produced into the `.result` it compared
  against, so a link would carry the native answer back into `tests/cases`; each expectation is a
  real file here, copied from the mainline one when the two agree.

## Updating a golden

Run the job (or, locally, the same `sqlness-runner` invocation), then read `git diff --
tests/narthex-native-results`: sqlness writes what it produced into the `.result` it compared
against, so the diff is the new expectation. Review it against the plan structure the change
intended, then commit it. A `.sql` edit that adds or changes a `-- SQLNESS …` directive must update
the `.result` too: sqlness echoes the directive line, and a stale echo fails the comparison before
any answer is read.

## Known differences from the legacy route

- A `CREATE FLOW` whose statement publishes `__name__` and an expression-named value column
  (`count_values`, `histogram_quantile`) fails with `Native PromQL columns cannot be published for
  this relation`: the sink schema is persisted with the existing planner's columns, and the native
  answer adds a column and names the value its own way. Recorded as it is; tracked in #10772.
- `{__name__=~"..."}` is answered on this route - the tables it names that a TQL scan can read,
  metric engine's logical tables and ordinary ones alike - while the mainline refuses the matcher
  (`Matcher operator =~ is not supported for __name__`). `{__name__="..."}` answers the same rows.
  A broad selector such as `count({__name__=~".+"})` can now fail with `unsupported field layout`
  if it also matches an ordinary table with multiple numeric fields, such as `cpu(usage_user,
  usage_system)`. Exclude that table or select one field with `__field__`. Tracked in #10772.
- A statement shape this route refuses answers `1001(Unsupported), Native PromQL route declined this
  expression: <reason>` where the mainline planner answers an empty table or a `vector(...)` row.
  The refused shapes and their reasons are listed in #10772; the goldens record the decline.
- An input error reaches the client with a different status and wording than the mainline planner
  (`end < start` becomes `statement_grid_unavailable`; a zero subquery step, an empty `label_join`
  source label and an invalid `label_replace` regex become `Internal error during building DataFusion
  plan`). Tracked in #10772.
- The `scalar` golden drops `cpu2` at `00:03:20` in `count(...) by (cpu)`: on this route an all-NULL
  row shadows the older non-NULL sample inside the lookback, and `count` reads that series as empty.
  A missing sample is what a NULL row means, so the mainline answer (`1`) is the intended one; fixed
  in #11049, which this golden follows once it lands.
- `topk` and `bottomk` select the right series, but return the selected groups in an order that
  changes from run to run; Prometheus orders them by value. The goldens cannot record an order that
  is not fixed, so `topk_bottomk` and the `topk(5, histogram_quantile(0.95, …))` statement of
  `stats_schema_mismatch_regression` are left out of this corpus until the route orders them.

- A source-free statement (`time()`, `label_replace(vector(1), …)`) is planned natively in one
  environment and keeps the existing plan in the other; those cases are recorded per environment.
- Diagnostic text from the native runtime carries the evaluation timestamp (`native.binary at root:
  ... at 0 ms`), while the legacy runtime's wording carries none. The native expectation records the
  native wording.
