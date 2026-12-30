I hereby agree to the terms of the [GreptimeDB CLA](https://github.com/GreptimeTeam/.github/blob/main/CLA.md).

## Related issue or discussion

<!-- Link the issue, discussion, RFC, or design doc this PR implements. Write "No prior issue" when there is none. -->

## What's changed and what's your intention?

<!--
Plain facts for a reviewer who will read the diff next. Keep design reasoning
(why this approach, rejected alternatives) in "Why this approach" only. Delete
subsections marked "if any" or "if" when they do not apply. Mark claims you could not
check as "not verified".
-->

### Problem

<!-- What is wrong or missing, in one to three sentences. -->

### Change

<!-- What the PR does, grouped by module or behavior. -->

### Behavior changes

<!-- If any: what a user or operator observes before and after. -->

| Case | Before | After |
| --- | --- | --- |
|  |  |  |

### New dependencies

<!-- If any: one row per new crate, tool, or service. -->

| Dependency | Source (crates.io / git / vendored fork) | Why existing deps don't cover it | Latest release | License |
| --- | --- | --- | --- | --- |
|  |  |  |  |  |

### Storage format or public API changes

<!-- If any: a one-line summary, then every row with evidence (a test, a manual
check, or "not verified"). -->

**Storage/API impact:**

| Compatibility | Result | Evidence |
| --- | --- | --- |
| Upgrade: this version reads data written before this PR |  |  |
| Downgrade: the previous version reads data written after this PR |  |  |
| Mixed-version cluster during a rolling upgrade |  |  |
| Wire protocol between old and new components |  |  |
| Public API: SQL, HTTP, gRPC, or configuration surface |  |  |

### Non-goals

<!-- If any: what this PR leaves out that a reviewer would expect. -->

### Constraints

<!-- If any: contracts and performance requirements the change must hold,
assumptions it relies on for correctness (verified or not), and known
limitations. -->

### Verification

<!-- What was run and the result, one line each. -->

### Why this approach

<!-- If the design choice is not obvious from the diff: the key decisions and
the options dropped, in a few sentences. -->

## PR Checklist
Please convert it to a draft if some of the following conditions are not met.

<!-- Check an item only when you can point to the evidence for it. -->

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
