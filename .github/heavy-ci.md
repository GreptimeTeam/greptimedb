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
17:00 Asia/Shanghai, every day. These batch runs skip fuzz, coverage, platform
checks, and the extended compatibility window. A failed batch opens an
`O-ci-failure` issue; the next successful batch closes it.

Docs CI reports the required Integration CI checks for merge groups. Keep that
list in sync when a required check is added to or removed from Integration CI.

Re-running an ordinary push-triggered Integration CI run does not enable fuzz.
A new push can cancel an earlier ready-for-review run. Use an explicit fuzz
profile through the CI entry points below when later changes need fuzz coverage.

For a same-repository branch, use **Run workflow** and select `fuzz_profile`
(`standalone`, `distributed`, `chaos`, or `all`). The default `none` runs core
integration without fuzz. The existing `/ci fuzz ...` commands remain available
for same-repository draft PRs with their existing authorization rules.

Validate job admission with `node --test .github/scripts/heavy-ci-policy.test.cjs`.
These tests verify triggering decisions, not runner availability or performance.
