I hereby agree to the terms of the [GreptimeDB CLA](https://github.com/GreptimeTeam/.github/blob/main/CLA.md).

## Related issue or discussion

<!-- Link the issue, discussion, RFC, or design doc this PR implements. Write "No prior issue" when there is none. -->

## What's changed and what's your intention?

<!--
Write for a reviewer who has not read the diff. State facts in plain sentences;
skip preamble and marketing language; do not restate the diff file by file. A
small PR can answer each field in one line.

Problem, Change, Non-goals, Constraints, and Verification are always present;
write "None." when a field has nothing. Delete Behavior changes, New
dependencies, and Storage format or public API changes when they do not apply.

Leave out design reasoning: why this approach, rejected alternatives, why it is
safe. It anchors the reviewer to the author's view before they read the code.

These rules do not relax when an agent drafts the text. The author is
accountable for every claim: check it against the diff or the linked issue, and
mark anything unchecked as "not verified".
-->

### Problem

<!-- What is wrong or missing, in one to three sentences. -->

### Change

<!-- What the PR does, grouped by module or behavior. For a large or subtle
diff, end with a "Review focus:" list of three to five places and the invariant
that must hold at each. -->

### Behavior changes

<!-- Delete if nothing a user or operator can observe changes. Describe the
previous behavior too, not only the new one. -->

| Case | Before | After |
| --- | --- | --- |
|  |  |  |

### New dependencies

<!-- Delete if none. One row per new crate, tool, or service. -->

| Dependency | Source (crates.io / git / vendored fork) | Why existing deps don't cover it | Maintenance (last release, recent activity, open issues) | License |
| --- | --- | --- | --- | --- |
|  |  |  |  |  |

### Storage format or public API changes

<!-- Delete if none. Keep the summary line and fill every row, with evidence per
row: a test name, a manual check, or "not verified". State any row that does
not hold. Example summary: "The region manifest gains an optional field. Older
readers ignore it and newer readers default it, so both directions decode the
same manifest." -->

**Storage/API impact:**

| Compatibility | Result | Evidence |
| --- | --- | --- |
| Upgrade: this version reads data written before this PR |  |  |
| Downgrade: the previous version reads data written after this PR |  |  |
| Mixed-version cluster during a rolling upgrade |  |  |
| Wire protocol between old and new components |  |  |
| Public API: SQL, HTTP, gRPC, or configuration surface |  |  |

### Non-goals

<!-- What this PR deliberately leaves out that a reviewer might expect. -->

### Constraints

<!-- Interface contracts and performance requirements the change must hold, and
known limitations. Format and API compatibility goes in the matrix above. -->

### Verification

<!-- What was run and the result, one line each: tests, sqlness cases,
benchmarks, manual scenarios. -->

## PR Checklist
Please convert it to a draft if some of the following conditions are not met.

<!-- Check an item only when you can point to the evidence for it. The
compatibility matrix above is the evidence for the two compatibility items. -->

- [ ] I have written the necessary rustdoc comments.
- [ ] I have added the necessary unit tests and integration tests.
- [ ] This PR requires documentation updates.
- [ ] API changes are backward compatible.
- [ ] Schema or data changes are backward compatible.
- [ ] This PR needs to be backported to release branches, and I have added the `backport-<target>` labels (e.g. `backport-v1.3` targets `release/v1.3`).

## Merge timing

- [ ] Skip nightly merge

<!--
Eligible PRs enter the merge queue hourly from 02:10 through 08:10 Beijing time (UTC+8), up to five per run.
Check to opt out. To resume, uncheck the box and remove any manually applied `skip nightly merge` label.
Maintainers can use **Merge when ready** to merge earlier.
Changing this checkbox does not cancel an existing queue entry or manually enabled auto-merge.
-->
