I hereby agree to the terms of the [GreptimeDB CLA](https://github.com/GreptimeTeam/.github/blob/main/CLA.md).

## Related issue or discussion

<!-- Link the issue, discussion, RFC, or design doc this PR implements. Write "No prior issue" when there is none. -->

## What's changed and what's your intention?

<!--
Write for a reviewer who has not read the diff. Be concise and concrete: state
facts in plain sentences, skip preamble and marketing language, and do not
restate the diff file by file. Small PRs can be brief — two accurate sentences
beat a padded template. Fill the subsections that apply and delete the others;
never leave empty headings or "N/A".

These rules do not relax when an LLM agent drafts the text. The author is
accountable for every claim in the description: verify it against the diff or
the linked issue instead of trusting generated text. Call out assumptions and
unknowns: when you are unsure how a piece works, say so and name what a
reviewer should check instead of presenting it as verified.
-->

### Purpose

<!-- What problem does this PR solve, why is this approach reasonable, and where
does the requirement come from (issue, discussion, RFC, incident, customer
report)? Link it. -->

### Changes

<!-- What the PR does, grouped by module or behavior rather than file by file.
Keep only what a reviewer needs to follow the change. -->

### Behavior changes

<!-- Delete this subsection if nothing observable changes. For each behavior
change give the previous behavior, the new behavior, and the difference a user
or operator will notice. Describing only the new behavior is not enough. -->

| Case | Before | After |
| --- | --- | --- |
|  |  |  |

### New dependencies

<!-- Delete this subsection if none. For each new crate, tool, or service, give
its source, why no existing dependency covers the need, and its maintenance
status. -->

| Dependency | Source (crates.io / git / vendored fork) | Why existing deps don't cover it | Maintenance (last release, recent activity, open issues) | License |
| --- | --- | --- | --- | --- |
|  |  |  |  |  |

### Storage format or public API changes

<!-- Delete this subsection if none. Otherwise keep the bold summary line and
fill every row of the matrix. Cite evidence per row: a test name, a manual
check, or "not verified", and state any row that does not hold. Example
summary: "The region manifest gains an optional field. Older readers ignore it
and newer readers default it, so both directions decode the same manifest." -->

**Storage/API impact:**

| Compatibility | Result | Evidence |
| --- | --- | --- |
| Upgrade: this version reads data written before this PR |  |  |
| Downgrade: the previous version reads data written after this PR |  |  |
| Mixed-version cluster during a rolling upgrade |  |  |
| Wire protocol between old and new components |  |  |
| Public API: SQL, HTTP, gRPC, or configuration surface |  |  |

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
