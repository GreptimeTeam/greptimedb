# Heavy CI scheduling

Checks, Rust CI, and Integration CI each run the shared GitHub script test
action before expensive builds and tests. A failed, skipped, or cancelled
script-test job blocks those jobs, including manually dispatched runs. Each
workflow runs its own preflight so it does not wait on another workflow run.

Rust CI runs the Windows compilation check on its nightly schedule and on manual dispatch, not on PRs or merge groups. Windows
nextest and Windows SQLness run in the existing Nightly CI workflow, which also
supports manual dispatch. Its existing schedule is Tuesday through Friday at
07:00 Asia/Shanghai, not every day. No new Windows test job is added.

Integration CI admits fuzz when a non-draft PR is opened or marked ready for
review, selecting suites with the existing diff-scope classifier. Its nightly
schedule (23:00 Asia/Shanghai) runs all fuzz suites. Ordinary pushes and reopening do not run fuzz; core
integration checks, including the compatibility test, still run.

Merge groups run Rust CI without unit tests: Clippy, formatting, unused
dependencies, and conflict markers. Clippy catches compile errors caused by
changes that landed on main after the PR's own CI. Integration CI and Checks do
not run in the queue, and coverage runs on the nightly schedule.

A conflict that only a test can detect is not caught before merge. To find it,
Rust CI and Integration CI also run the PR suites on main at 05:00, 11:00, and
17:00 Asia/Shanghai, every day. These batch runs skip fuzz, coverage, and
platform checks. With the nightly run at 23:00, main is tested every six hours.
A failure of the shared suites in any of these runs opens an `O-ci-failure`
issue; the next run in which they all pass closes it. The nightly compatibility
test of older releases reports to an issue of its own. Fuzz, coverage, and platform failures are not reported.

Docs CI reports the required Integration CI checks for merge groups. Keep that
list in sync when a required check is added to or removed from Integration CI.

Re-running an ordinary push-triggered Integration CI run does not enable fuzz.
A new push can cancel an earlier ready-for-review run. Use an explicit fuzz
profile through the CI entry points below when later changes need fuzz coverage.

For a same-repository branch, use **Run workflow** and select `fuzz_profile`
(`standalone`, `distributed`, `chaos`, or `all`). The default `none` runs core
integration without fuzz. The existing `/ci fuzz ...` commands remain available
for same-repository draft PRs with their existing authorization rules.

## Admission of ready PRs

`.github/scripts/ci-admission.py` runs first in the script-test jobs of Rust CI,
Integration CI, and Checks. When it rejects a PR, those jobs fail, no expensive
job in the three workflows starts, and the PR cannot merge. Drafts, docs-only
PRs, merge groups, scheduled runs, and manual runs are not checked. Either rule
rejects a PR:

- **Broken main:** the PR targets `main`, its author is assigned to an open issue
  labeled `main-broken`, and the PR does not link that issue with `Closes #N`.
  Other authors are not affected. After the issue is closed, convert the PR to
  draft and mark it ready again. A re-run reuses the old merge commit, which
  still contains the breakage.
- **Ready PR limit:** the author has more than 10 ready PRs and this one is not
  among the 10 oldest. Approved PRs and bot authors are exempt. After a slot is
  free, re-run the failed jobs of the three workflows. The repository variable
  `MAX_READY_PRS_WITH_CI` overrides the number; `0` disables the rule.

A PR that links the `main-broken` issue, or has the `ci:admit` label, bypasses
both rules. Nothing restarts a rejected PR automatically. If the lookup itself
fails, the PR is admitted with a warning.

## Broken main

1. After confirming that `main` fails a required check, search for an open
   `main-broken` issue and for a PR that already fixes it. If there is no issue,
   open one with that label, the failing log, the failing SHA, and the last known
   good SHA. Do not wait for attribution. Flaky, fuzz, and platform failures do
   not count.
2. The author of the PR that first turned `main` red owns the breakage. If the
   author is a bot, the last approver does. If the author is an external
   contributor, the last approver and the contributor own it together: mention
   the contributor and invite them to fix it, but do not wait for them.
3. Assign the issue to its owners. Until it is closed, CI does not start for
   their other ready PRs.
4. Anyone may open a fix or a revert at any time. Say so in the issue first, so
   that two people do not fix the same thing.
5. The owner makes sure that a fix or revert PR is open within 3 working hours
   of being notified (Monday to Friday, 10:00-19:00 UTC+8).
6. Link the PR with `Closes #N`. A revert is not a judgement on the change;
   reland it with the fix.

Validate job admission with `node --test .github/scripts/heavy-ci-policy.test.cjs`.
These tests verify triggering decisions, not runner availability or performance.
