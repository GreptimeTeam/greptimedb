---
name: greptimedb-review-pr
description: Review a GreptimeDB pull request in two phases - a blind review from the PR description, diff, and documented invariants, then a comparison against the author's rationale when one exists. Drafts inline comments in plain English; posts a pending review only when asked. Use when asked to review a GreptimeDB PR.
argument-hint: "<PR number or URL>"
---

# Review a GreptimeDB PR

**Usage**: `/greptimedb-review-pr <PR number or URL>`

Run inside a GreptimeDB checkout. Requires Python 3.9+, `git`, and `gh`
(authenticated). The script below is `python3` on macOS and Linux, `py -3` or
`python` on Windows.

```
S=.agents/review-context/review_context.py
```

Read-only on the PR: do not push to the PR branch, do not switch the current
branch, and post nothing to GitHub unless the user asks.

Language: everything posted to GitHub (inline comments, review body) is
English. The blind review, the comparison, and the report to the user use the
user's language.

Preferences: a reviewer may keep personal review preferences in
`.local/review.md` (gitignored). `prepare` copies it into the workdir as
`preferences.md`; follow it in every step. It can change focus, severity
thresholds, and style, but not the phase order, the isolation, the evidence
requirement, the output sections, or English on GitHub.

The order of the phases is the point of this skill. The blind phase must form
its findings before anything about the author's reasoning is read; otherwise
the review follows the author's line of thought and inherits its blind spots.
Until `record-blind` succeeds:

- do not run `open`, `fetch`, or any `gh`/`git` command against the
  private review repository;
- do not read PR comments, review threads, or the PR description on GitHub
  (its "Why this approach" section); they carry the author's reasoning;
- do not pass the reviewer anything beyond the workdir path and the language.

## Step 1: Prepare

```
python3 $S prepare --pr <n> [--incremental]
```

It prints `workdir`, `head`, `mode`, `incremental_from`, and `preferences`. The
workdir holds `pr.md` (title and description, without its "Why this approach"
section), `diff.patch` (built from local git, so very large PRs work), `src/`
(a worktree at the PR head), and `criteria.md`, plus `preferences.md` when
`.local/review.md` exists. `mode` is `full` when you can access the private
repository and `blind-only` otherwise (external contributors). In `blind-only`
mode nothing is written to the private repository.

`--incremental` is for a re-review after you recorded a blind review of an
earlier head. It adds `increment.patch` (the changes since that head, limited to
files the PR touches, so merges from the base branch drop out) and
`previous-blind.md` (that blind review). It refuses when the earlier head is not
an ancestor (a force-push); run a full `prepare` then.

## Step 2: Blind review

```
python3 $S blind-run --workdir <workdir> --agent <claude|codex|opencode> --language <user's language>
```

`--agent` is the agent you are running in. It runs
`references/blind-reviewer.md` in a separate process and writes
`<workdir>/blind.md`. The process has no GitHub credentials and does not load
the reviewer's own instructions, memory, or MCP servers, which can carry the
author's reasoning: Claude Code runs as `claude -p` with project settings only
and read-only tools; Codex runs `codex exec` with a fresh `CODEX_HOME` holding
only the login; OpenCode runs with an empty config directory (not yet
verified). Before starting, it checks from `src/` that `gh` and git over HTTPS
cannot reach the private repository, and aborts if either can. Git over SSH is
refused by protocol. Network access stays on, so the reviewer can read public
upstream code. This keeps the reviewer from reading ahead; it is not a
filesystem sandbox.

| `--agent` | `--isolation` for `record-blind` |
|---|---|
| `claude` | `claude-exec` |
| `codex` | `codex-exec` |
| `opencode` | `opencode-run` |

If `blind-run` cannot run, do the blind review yourself following
`references/blind-reviewer.md`, reading only the workdir, and record it with
`--isolation none`. The review file then says the blind phase was not
isolated.

Record it:

```
python3 $S record-blind --workdir <workdir> --isolation <mode>
```

It requires non-empty `## Findings` and `## Reconstructed intent` sections and
accepts one blind review per reviewer per head. In `full` mode it commits the
review to the private repository; that commit is the record that the findings
came before the rationale was read. If the workdir is lost after recording,
run `prepare` again and continue at Step 3; `open` restores the recorded blind
review and ignores any newer local draft.

## Step 3: Compare

```
python3 $S open --workdir <workdir>
```

It prints `rationale` (the published rationale, in `full` mode, if any) and
`why` (the PR description's "Why this approach" section, if any). Read
`references/phase2-compare.md` and follow it with whichever exists. If neither
exists, skip to Step 4. If `rationale_head` differs from `reviewed_head`, the
author republished for a newer head; say so in the comparison. `why_status` is
set when the PR head or description differs from the one the recorded blind
review saw; the section is then withheld, so say so, or run a new review round.
Do not read the section from GitHub yourself.

## Step 4: Verify

Before drafting anything, check every finding yourself against `src/`; the
blind reviewer can be wrong, and some findings rest on facts it did not verify.
Read the cited code, trace the failure path, and reproduce it when a short
script or test can (outside `src/` or in a scratch copy). Mark each finding
confirmed, refuted (drop it and say why in the report), or unverified (keep it
only if the failure is credible, and say what would settle it). Apply
`preferences.md` here as well.

## Step 5: Draft inline comments

Now read existing PR feedback so the drafts do not repeat it:

```
gh api repos/GreptimeTeam/greptimedb/pulls/<n>/comments --paginate
gh api repos/GreptimeTeam/greptimedb/pulls/<n>/reviews --paginate
gh api repos/GreptimeTeam/greptimedb/issues/<n>/comments --paginate
```

For each confirmed finding worth posting, draft one inline comment. For each existing
comment on the same spot: agree, extend, or skip; do not restate it.

Anchoring:

- Anchor on the head revision (`side: RIGHT`), on a line inside a diff hunk.
  If the real problem is outside the hunks, anchor on the nearest changed line
  that causes it and name the other location in the text.
- Multi-line: give `start_line` and `line`.
- Findings with no good line go into the review body.

Use a `suggestion` block only when the fix is local, complete, and replaces
exactly the anchored lines, with the file's indentation, and compiles in
context.

### Voice

English only. The problem, why it breaks, what to do. Nothing else.

- First sentence is the problem. No setup ("I noticed that", "Looking at this").
- Name the concrete failure: input, path, result. Not "this may cause issues".
- Fix in plain imperative: "Drop the permit before the `?`."
- A question only when you do not know the answer, prefixed `question:`.
- `nit:` for trivia. Blocking issues get no label.
- One point per comment, usually one to three sentences.
- No praise, thanks, or softeners; no "ensure", "robust", "leverage",
  "comprehensive", "potentially", "It's worth noting", "Additionally".
- No headers, bold, bullet lists, or emoji inside a comment.
- Identifiers in code spans; locations as `path:line`.
- Comments are public. Nothing from the private rationale or sessions that the
  author has not made public, nothing about people's permissions, internal
  infrastructure, private benchmarks, or customer data.

> Bad: I noticed that in this function, when the flush is cancelled, the permit might not be properly released, which could potentially lead to resource leaks over time.
>
> Good: A cancelled flush returns at the `?` without releasing `permit`. After a few cancellations writes stall. Hold it in a guard.

## Step 6: Report

Report in the user's language; inline comment and review body drafts stay in
English.

1. Introduction: what the PR changes and which problem it solves, in a few
   sentences, from the code and the PR description (and the rationale in full
   mode). Describe, do not judge; a reader who has not opened the PR should
   know what it is about.
2. Conclusion: approve / request changes / comment, and the main reason. Add
   the CI state from `gh pr checks <n>`; for each failing check, say whether
   the PR caused it. When approving an external contributor's PR, remind the user
   that the last approver shares ownership of any breakage of `main` it causes.
3. Findings by severity, each with `path:line`, the problem, the evidence, its
   invariant class, and the Step 4 result. List refuted findings separately in
   one line each.
4. Comparison result (when Step 3 ran): intent mismatches and what they say
   about the code.
5. Proposed invariants: the rule text and target file for each `undocumented`
   finding.
6. Inline comment drafts and, if needed, a two-to-five-line review body draft.
7. Commands you ran beyond this skill's script, and their results.

Then `python3 $S cleanup --workdir <workdir>`.

## Step 7: Post (only when asked)

Create a pending review the user can edit and submit (omit `event`):

```
gh api repos/GreptimeTeam/greptimedb/pulls/<n>/reviews --method POST --input <tmp>/review.json
```

```json
{
  "commit_id": "<head>",
  "body": "<review body, may be empty>",
  "comments": [
    {"path": "src/foo.rs", "line": 42, "side": "RIGHT", "body": "..."},
    {"path": "src/bar.rs", "start_line": 10, "line": 12, "start_side": "RIGHT", "side": "RIGHT", "body": "..."}
  ]
}
```

Write `review.json` outside the repository. If the API rejects a line,
re-anchor it rather than dropping the comment. Submit with an `event` only if
the user says so.

## Re-review

A new head needs a new blind review. Run Step 1 with `--incremental`; it
removes earlier workdirs for the PR, including any downloaded rationale. The
blind reviewer reviews the increment against the full code and says which
earlier findings are fixed. In Step 3, read the rationale's revisions after the
head you last reviewed first.
