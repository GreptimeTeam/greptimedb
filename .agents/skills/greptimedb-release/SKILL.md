---
name: greptimedb-release
description: Runbook for publishing a new GreptimeDB version (tag + GitHub release + docs release-note PR) on the upstream GreptimeTeam/greptimedb repo. Use when asked to "release" / "publish" a GreptimeDB version (e.g. v1.1.0, v1.0.3).
---

# GreptimeDB Release Runbook

Publish a formal GreptimeDB release on **`GreptimeTeam/greptimedb`**. Always operate against
that repo (for `gh`, pass `--repo GreptimeTeam/greptimedb`). Changelog generation is a
separate, involved task — use the **`greptimedb-release-note`** skill for it.

This whole flow touches public infrastructure. Confirm with the user before the
outward-facing step (creating the release, which creates the tag and triggers CI).

## Prerequisites & remote

- Tools: `gh` (check with `gh auth status`) and `git`. Changelog generation additionally
  needs `git cliff` and Python — see the `greptimedb-release-note` skill.
- **Resolve the remote first.** This runbook writes `<remote>` for the git remote pointing
  at `GreptimeTeam/greptimedb`; substitute your actual name (often `upstream`, sometimes
  `origin` on a direct clone):
  ```
  git remote -v | grep -i 'GreptimeTeam/greptimedb' | awk '{print $1}' | head -1
  ```

## 0. Inputs: version and branch

- Ask the user for the **version** to release (e.g. `1.1.0`, `1.0.3`) and, if needed, the
  **branch**.
- **Branch is inferred from version**: `MAJOR.MINOR` → `release/v<MAJOR>.<MINOR>`.
  - `v1.0.0 / v1.0.1 / v1.0.2` live on `release/v1.0`; `v1.1.0` lives on `release/v1.1`.
  - Infer it, then double-check with the user.
- **When `release/vX.Y` is cut.** For `v1.0` the branch was cut at the `.0` bump commit, but
  since `v1.2` it is cut **at the start of the beta phase**: `vX.Y.0-alpha.*` tags live on
  `main`, every later tag (`beta.*`, the `.0`, patches) lives on the branch. Do not assume —
  read the real cut point:
  `gh api repos/GreptimeTeam/greptimedb/compare/main...release/vX.Y -q .merge_base_commit.sha`
  (`v1.2` → `ad2c1bfc59`; `v1.3` → `133296f298` = `chore: bump version to 1.3.0-beta.1 (#9392)`).
  If the branch does not exist yet, confirm with the user which `main` commit to cut from,
  then `git push <remote> <commit>:refs/heads/release/vX.Y`.
- **A release branch is protected and stays linear.** `release/v1.3` is `protected: true`, and
  its 61 branch-specific commits are all single-parent (no merge commits, no `main` sync).
  Land everything as squash-merged PRs from `backport/release-X.Y-*`; never merge `main` back
  into it, never rebase a pushed release branch.
- **Patch (`X.Y.Z`, Z>0)** must use the existing `release/vX.Y` branch (it carries
  cherry-picked commits).
- Check what exists on the remote: `git ls-remote --heads <remote> 'release/*'`.

## 1. Verify the Cargo version

The workspace version on the release branch **must** equal the version being released, or
stop. **Fetch the branch first**, then read `FETCH_HEAD` directly — `git fetch <remote>
release/vX.Y` only *opportunistically* updates the remote-tracking ref
`<remote>/release/vX.Y` (and only when the remote has a matching configured refspec), so it
may be missing or stale (e.g. a custom `<remote>`, or a branch just created in §0). Reading
`FETCH_HEAD` always reflects the tip just fetched:
```
git fetch <remote> release/vX.Y
git show FETCH_HEAD:Cargo.toml | grep -A30 '\[workspace.package\]' | grep -m1 version
```
(For a fresh minor cut from main, `<remote>/main` and `release/vX.Y` are usually the same
commit.)

### How the version gets onto the branch: the release-candidate PR

The workspace version is not edited ad hoc — it arrives in a standalone PR
`chore: prepare vX.Y.Z release candidate` (head `backport/vX.Y.Z-candidate`, base
`release/vX.Y`) that bumps `[workspace.package] version` plus `Cargo.lock` (rebuild once; do
not hand-edit the lockfile) and nothing else. The tag is then created on **that PR's merge
commit**: `v1.3.1` → `602fdd3a27 chore: prepare v1.3.1 release candidate (#10264)`, `v1.3.2` →
#10627. The one cycle it was skipped, the bump rode along inside a backport bundle (`v1.3.0` →
`badceec12a fix: backport selected fixes to v1.3 (#10006)`, `Cargo.toml` +22/−18) and the §1
precondition only held by luck. Never invent your own version commit; if the branch tip is not
the RC PR merge commit, stop and report.

## 2. Generate and curate the changelog

Use the **`greptimedb-release-note`** skill. It produces `CHANGELOG-vX.Y.Z.md` (uncommitted)
and the docs-blog variant. **Review the highlights with the user and iterate** before
publishing.

## 3. Create the GitHub release (creates the tag + triggers CI)

**Do NOT pre-create the tag.** Creating the release creates the tag and fires the tag-push CI
(`.github/workflows/release.yml`), which is the only thing that builds the artifacts. Use the
release-candidate PR merge commit (§1) as `<verified-release-sha>`. A stray tag push has cost a
manual cancel before (`v1.3.0` pushed 2026-09-03T07:42Z, run 33729464358, cancelled), so never
`git push --tags`.

Budget **~3.5 h of active CI**, not wall-clock: `linux-amd64` alone is ~2h15m, and the run can
sit queued before the first job starts (`v1.3.0`: tagged 11:22Z, first job 15:55Z).
Confirm with the user, then:
```
gh release create vX.Y.Z \
  --repo GreptimeTeam/greptimedb \
  --target <verified-release-sha> \
  --title "Release vX.Y.Z" \
  --notes-file CHANGELOG-vX.Y.Z.md \
  --prerelease
```
- Title convention: `Release vX.Y.Z`.
- Always create as **`--prerelease`**: prerelease here is just a "build in progress" marker.
  The CI clears it on success (see §5). (The user creating it on the web works too.)
- Verify: `gh release view vX.Y.Z --repo GreptimeTeam/greptimedb --json name,tagName,isPrerelease,draft,targetCommitish`.

## 4. Open the docs release-note PR (do not wait for CI)

Verify that the remote tag resolves to the verified release SHA and to the release-candidate
PR merge commit: `git ls-remote --tags <remote> refs/tags/vX.Y.Z`. Every tag in this repo is
lightweight (all `v1.*` tags — 75 locally, 76 on the remote — are `commit` objects), so there is
nothing to peel — if the SHA differs, stop. Then open the docs draft PR (see the docs section of the
`greptimedb-release-note` skill). It only needs the finalized changelog.

Then **delete the local `CHANGELOG-vX.Y.Z.md`** (its content now lives in the release body
and the docs blog post).

## 5. After the CI build finishes (~3.5 h active)

`publish-github-release` behaves differently by tag shape
(`.github/actions/publish-github-release/action.yml`):
- tag matches `^vX.Y.Z$` → `prerelease=false`, `makeLatest=true`, `generateReleaseNotes=false`,
  `omitBody=true` (your body is kept, only the flags are finalized), `allowUpdates=true`;
- anything else (pre-release, nightly, build-suffixed) → `prerelease=true`,
  `makeLatest=false`, `generateReleaseNotes=true`, `omitBody=false`.

`makeLatest` comes from `.github/scripts/check-version.sh` comparing against GitHub
`/releases/latest`, so a newer patch on the newest minor becomes latest with no manual step —
`v1.3.1` did. Only a patch released on a **non-newest** minor line needs
`gh release edit vX.Y.Z --latest=false` afterwards.

The same run also does the downstream chores — follow up on them, do not redo them by hand:
`release-cn-artifacts` (ACR + AWS-CN S3, `continue-on-error: true`), `update-compat-versions`
(`tests/compatibility/ci.toml` `from_versions`), `bump-helm-charts-version`,
`bump-homebrew-greptime-version`, `bump-downstream-repo-versions` (`website,docs,demo`).
Verify success:
```
gh release view vX.Y.Z --repo GreptimeTeam/greptimedb --json isPrerelease,assets
```

## 6. Failure handling and rollback

- **A failed pre-release run needs no rollback.** `v1.3.0-beta.1` (run 36519984058) and
  `v1.3.0-beta.2` (run 38751156514) both failed; the tags stayed and the cycle moved on to the
  next pre-release. Fix forward; do not delete already-published tags casually.
- **A failed Linux artifact build means restarting the whole run.** the amd64/arm64 jobs build
  on self-terminating EC2 runners, so a job-level re-run finds no runner — re-run the workflow
  from the start.
- **dev-builder image problems** are fixed in `docker/dev-builder/*`, rebuilt with the manual
  `release-dev-builder-images.yaml` workflow (it publishes `latest`, which the release CI
  consumes), then the release is re-run.
- **Full rollback** — only with explicit human authorization (the release SOP requires a named
  approver), and show exactly what will be removed first:
  ```
  gh release delete vX.Y.Z --repo GreptimeTeam/greptimedb   # remove the release
  git push <remote> :refs/tags/vX.Y.Z                        # remove the tag
  ```
  Afterwards the whole gate sequence starts over: re-inventory the tracking issue, redo the
  checks, re-tag.

## 7. Backports into a release branch

Everything that reaches a release branch after the cut goes through
`.github/workflows/backport.yml` (`pull_request_target: closed`, only when the PR was merged):
it cherry-picks with `-x` onto `backport/release-X.Y-<PR>` and opens a PR titled
`<original title> [Backport release/vX.Y]`.
- The `backport-vX.Y` label must be **on the PR before it is merged** — the workflow reads
  labels from the merge event, so a label added afterwards does nothing.
- Conflicts abort the cherry-pick and open a `Backport failure: PR #N to release/vX.Y` issue.
  Those are real work, and they pile up fast: six were still open on 2026-11-30, all opened in
  the 8 days after `v1.3.1` went out.
- A backport PR is still a normal PR: CI, review, and the author's own EN/ZH docs apply.
- Batch ports are legitimate when one PR carries several picks (e.g. the `v1.3.0`
  release-candidate bundle #10006) — say so in the title and keep the branch linear.

## 8. Nightly builds

`release.yml` also runs on a weekday cron (`0 0 * * 1-5`) and publishes
`vX.Y.0-nightly-<yyyymmdd>` from the default branch. A nightly can be dispatched from a release
branch too, but then the tag must carry that branch's version prefix — `v1.3.0-nightly-20261102`
was cut from `release/v1.3` while `main` was already on `1.4.0-alpha.0`, so the tag name reads
like a main-branch nightly that it is not.

## Conventions / gotchas

- Remotes: `<remote>` is whatever points at `GreptimeTeam/greptimedb` (see Prerequisites).
  `gh` defaults can be unreliable in a repo with many remotes — always pass
  `--repo GreptimeTeam/greptimedb`.
- Release title is always `Release vX.Y.Z`.
- When reasoning about "previous version", skip nightly / build-suffixed tags
  (`*-nightly-*`, `vX.Y.Z-rc.N-<sha>-<date>-*`).
- All `v1.*` tags are lightweight `commit` objects; `gh release view --json` is enough to
  inspect them, no `^{}` peeling is needed anywhere in this runbook.
