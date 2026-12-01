---
name: greptimedb-release
description: Runbook for publishing a new GreptimeDB version (tag + GitHub release + docs release-note PR) on the upstream GreptimeTeam/greptimedb repo. Covers the whole cycle — preparation and backport reconciliation, freezing the release branch, the tag-time gate, post-publish artifact verification and wrap-up. Use when asked to "release" / "publish" a GreptimeDB version (e.g. v1.1.0, v1.0.3).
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

## Prepare: inputs and the tracking record

Publishing starts well before the tag. Collect these from the user and write them down in one
place — a GitHub issue titled `Release vX.Y.Z` in `GreptimeTeam/greptimedb` works as that place,
but any single record the user prefers is fine as long as it holds:

- `VERSION` — the exact tag to publish (e.g. `v1.4.0-beta.1`).
- `CODE_BRANCH` — the user-confirmed source branch: normally `main` for a pre-release published
  before the release branch is cut, otherwise `release/vX.Y`. When a release branch exists,
  record its merge-base with `main` (§0).
- `BACKPORT_LABEL` — `backport-vX.Y`. The backport workflow skips a label whose target branch
  does not exist yet, so a PR merged before the branch is cut never gets an automatic backport;
  put the label on PRs that will merge after the cut, and handle earlier ones by hand.
- The **must-include list**: every change that has to be in this version, each with its
  original PR and the backport PR (or "manual backport pending"). Keep three states apart —
  *candidate*, *backport PR opened*, *merged into `CODE_BRANCH`* — and only mark a row
  *merged* when you can point at the merge commit or the merge comment on the PR.
- The **release date**, and who verifies the artifacts after CI.

Stop and report to the user when a must-include item has no backport PR and no plan; do not
decide on your own to move it to the next version.

## Freeze: confirm the source branch and the release SHA

1. Confirm with the user whether this version is published directly from `main` (for example,
   `v1.2.0-beta.1`) or from `release/vX.Y`, and set `CODE_BRANCH` accordingly. The version bump
   must already be **merged** on that branch — this is the §1 precondition.
2. If publishing from `main`, do not create a release branch just to satisfy the release
   command; record the agreed release SHA. Otherwise confirm the exact cut commit with the user
   and create the branch from it:
   `git push <remote> <commit>:refs/heads/release/vX.Y`. The bump commit is a common cut point,
   not a rule (§0).
3. Record the commit in the tracking record. For version bumps on `release/vX.Y`, follow §1: do
   not push the bump directly; do not merge `main` back into the release branch.

Then reconcile backports (only when `CODE_BRANCH` is a release branch; repeat until every
must-include row is *merged*):

- For every merged PR carrying `BACKPORT_LABEL`, there must be a backport PR or a manual
  backport plan. The workflow (`.github/workflows/backport.yml`) runs on the original PR's
  **merge** event and cherry-picks with `-x` onto `backport/<target>/pr-<N>`, opening a PR titled
  `<original title> [Backport release/vX.Y]`. A label added after merge triggers nothing.
- A conflicted cherry-pick is aborted; the workflow *tries* to open
  `Backport failure: PR #N to release/vX.Y`, but that issue creation can fail silently, so
  search for the backport PR itself, not just for the failure issue.
- Search what exists in two steps. The label query alone is not enough: it defaults to 30
  results and lists the *original* PRs, while the generated backport PRs carry the plain `vX.Y`
  label and are easy to miss.
  ```
  gh pr list --repo GreptimeTeam/greptimedb --state all \
    --label backport-vX.Y --limit 1000 --json number
  gh pr list --repo GreptimeTeam/greptimedb --state all \
    --head backport/vX.Y/pr-<N> --json number,state,mergeCommit,baseRefName
  ```
  Run the second command for each original PR `<N>` to find its generated backport.
- A backport PR is an ordinary PR: CI and review apply before it merges.

## 0. Inputs: version and branch

- Ask the user for the **version** to release (e.g. `1.1.0`, `1.0.3`) and, if needed, the
  **branch**.
- **Branch is inferred from version**: `MAJOR.MINOR` → `release/v<MAJOR>.<MINOR>`.
  - `v1.0.0 / v1.0.1 / v1.0.2` live on `release/v1.0`; `v1.1.0` lives on `release/v1.1`.
  - Infer it, then double-check with the user.
- **Where `release/vX.Y` diverged from `main`.** There is no single rule — read it before
  reasoning about release scope:
  `gh api repos/GreptimeTeam/greptimedb/compare/main...release/vX.Y -q .merge_base_commit.sha`
  gives the common ancestor *now*, not the moment the branch was created; look the commit up to
  see what it is. Observed: `release/v1.0` → `f3dbf34c74` (`chore: bump version to 1.0.0`),
  `release/v1.2` → `ad2c1bfc59` (an ordinary fix, #8707), `release/v1.3` → `133296f298`
  (`chore: bump version to 1.3.0-beta.1`, #9392). If the branch does not exist yet, confirm with
  the user which `main` commit to cut from, then
  `git push <remote> <commit>:refs/heads/release/vX.Y`.
- **Patch (`X.Y.Z`, Z>0)** must use the existing `release/vX.Y` branch (it carries
  cherry-picked commits).
- Check what exists on the remote: `git ls-remote --heads <remote> 'release/*'`.

## 1. Verify the Cargo version

The workspace version on the branch **must** equal the version being released, or stop. Agree
with the user on the exact commit to publish — **the release SHA** — before going further: the
branch tip keeps moving as backports land, and everything below (the changelog range in §2, the
`--target` in §3) must end at that same SHA. Fetch `CODE_BRANCH`, then read the agreed commit:
```
git fetch <remote> "$CODE_BRANCH"
git show <release-sha>:Cargo.toml | grep -A30 '\[workspace.package\]' | grep -m1 version
```
If the version differs, the bump has not landed yet: a version bump has to be merged on
`CODE_BRANCH` first — either a standalone `chore: prepare vX.Y.Z` PR or the last commit of a release PR
(the shape does not matter; #10264 carried hundreds of files and still ended with the `v1.3.1`
bump). Do not assume the release SHA is a particular PR's merge commit, and do not push a
version-bump commit directly to the release branch; wait for it to merge first.

## 2. Generate and curate the changelog

Use the **`greptimedb-release-note`** skill. It produces `CHANGELOG-vX.Y.Z.md` (uncommitted)
and the docs-blog variant. **Review the highlights with the user and iterate** before
publishing.

## 3. Create the GitHub release (creates the tag + triggers CI)

Complete §7 first.

**Do NOT pre-create the tag.** Creating the release creates the tag and fires the
tag-push CI (`.github/workflows/release.yml`) that builds all binaries (**~hours**).
Use the release SHA agreed in §1 as `<release-sha>`. Confirm with the user, then:
```
gh release create vX.Y.Z \
  --repo GreptimeTeam/greptimedb \
  --target <release-sha> \
  --title "Release vX.Y.Z" \
  --notes-file CHANGELOG-vX.Y.Z.md \
  --prerelease
```
- Title convention: `Release vX.Y.Z`.
- Always create as **`--prerelease`**: prerelease here is just a "build in progress" marker.
  The CI clears it on success (see §5). (The user creating it on the web works too.)
- Verify: `gh release view vX.Y.Z --repo GreptimeTeam/greptimedb --json name,tagName,isPrerelease,isDraft,targetCommitish`.

## 4. Open the docs release-note PR (do not wait for CI)

Verify that the remote tag points at the release SHA agreed in §1:
`git ls-remote --tags <remote> refs/tags/vX.Y.Z` prints the commit the ref points at directly —
current upstream `v1.*` tags are lightweight, so there is nothing to peel. Stop if the tag is
missing or points elsewhere. Then open the docs draft PR (see the docs section of the
`greptimedb-release-note` skill). It only needs the finalized changelog.

Then **delete the local `CHANGELOG-vX.Y.Z.md`** (its content now lives in the release body
and the docs blog post).

## 5. After the CI build finishes (~hours)

Two independent things decide what you end up with:

- **The release action's flags**, derived from the tag shape in
  `.github/actions/publish-github-release/action.yml` (it runs `ncipollo/release-action` with
  `allowUpdates: true`). A tag matching `^vX.Y.Z$` gets `prerelease=false`, `makeLatest=true`,
  `generateReleaseNotes=false`, `omitBody=true` — your body is kept, the flags are finalized.
  Anything else (pre-release, nightly, build-suffixed) gets `prerelease=true`,
  `makeLatest=false`, `generateReleaseNotes=true`.
- **Whether a job runs at all**, from `.github/scripts/check-version.sh`, which compares the tag
  with GitHub `/releases/latest` and reports `is-current-version-stable` and
  `is-current-version-latest`. The Docker `latest` tag, `bump-downstream-repo-versions`,
  `bump-helm-charts-version` and `bump-homebrew-greptime-version` additionally require
  `is-current-version-latest == 'true'`, and a manual `workflow_dispatch` on an old stable tag is
  blocked by the same gate.

So publishing an older line (a patch whose line is no longer the newest) still publishes and
still marks that release GitHub Latest — correct that afterwards with
`gh release edit vX.Y.Z --repo GreptimeTeam/greptimedb --latest=false`. The image `latest` tag
and the three downstream bumps are skipped **on purpose**; do not re-run them by hand.
`update-compat-versions` is invoked whenever the publish succeeds; the update itself then checks
the tag is stable. Verify what was actually published:
```
gh release view vX.Y.Z --repo GreptimeTeam/greptimedb --json isPrerelease,assets
```

Then continue with §8.

## 6. Failure handling and rollback

- **Runner-backed jobs need the whole run re-run.** The amd64/arm64 builds run on EC2 runners
  that `stop-linux-amd64-runner` / `stop-linux-arm64-runner` shut down when they finish.
  Re-running only the failed job does not re-run the already-successful `allocate-runners`, so no
  runner comes back; re-run all jobs.
- **Fixing the build image needs a new release SHA.** Release builds use the dev-builder image
  pinned by `DEV_BUILDER_IMAGE_TAG` in the `Makefile` and checked by
  `scripts/check-builder-rust-version.sh`; rebuilding `latest` changes nothing. Bump the pin on
  the release branch, agree the new release SHA, and restart from §1. If the tag/release already
  exists for the version, ask for confirmation to ship a new version number instead, or perform
  the full rollback below to remove the existing release and tag before §3 creates them again.
  Re-running the old run keeps building the old commit, and publishing a new SHA under an
  existing tag does not replace that tag.
- **Full rollback** — only on failure, with double confirmation. Show the user exactly what will
  be removed first; never delete blindly:
  ```
  gh release delete vX.Y.Z --repo GreptimeTeam/greptimedb   # remove the release
  git push <remote> :refs/tags/vX.Y.Z                        # remove the tag
  ```

## 7. Pre-tag gate

Before creating the release in §3, confirm with the user and check each item; stop on any miss:

- The tracking record's must-include list is fully *merged* into `CODE_BRANCH`, with a merge
  commit or merge comment for each row.
- Every merged PR carrying `BACKPORT_LABEL` has a backport PR or an explicit, user-accepted
  deferral.
- The release SHA (§1) is on `CODE_BRANCH` (`main` or `release/vX.Y` as agreed), its
  `Cargo.toml` version equals `VERSION`, and the changelog range ends at that same SHA.
- The changelog's highlights, upgrade notes and breaking-change notes have been reviewed by the
  user.
- The docs release-note PR described in the `greptimedb-release-note` skill has been identified,
  and the user has decided whether it merges before or after the tag.
- The user has explicitly authorized creating the tag/release. An automated check or a summary
  from an agent is not that authorization.

## 8. Verify the published artifacts

CI success means the workflow's jobs passed, not that the binaries behave. After §5:

- Ask the user who should verify the published artifacts, and have that person check them
  against the documentation — binary tarballs and checksums
  (`gh release view vX.Y.Z --repo GreptimeTeam/greptimedb --json assets`), the Docker images, and
  the CN mirrors if that job ran.
- Record the result in the tracking record. Until verification succeeds, do not merge the docs
  release-note PR into docs `main` or publish release communications; ask the user before either
  outward-facing action.
- If verification fails, stop and report; rolling back is §6 and requires the user's explicit
  confirmation. Re-tagging means redoing §7 from scratch.

## 9. Wrap-up

- With the user's approval, merge the docs release-note PR (its CI checks the post against the
  GitHub release body) and record the merge.
- For a tag release, the three downstream bumps require both stable and latest
  (`is-current-version-latest == 'true'`; §5). Check what each job actually opened; review and
  merge any resulting PRs with the user's approval rather than assuming every job opened one.
- When the release workflow invoked `update-compat-versions`, it updates only for a stable tag
  and may open a `chore(ci): update compatibility versions` PR from `ci/update-compat-versions`
  (`.github/workflows/update-compat-versions.yml`). Check for and handle that PR, not just the
  job result.
- Report to the user: tag, release URL, run URL, verification status, docs PR, and anything
  skipped. If the tracking record is a GitHub issue, close it only when the user agrees the
  release is complete.

## Conventions / gotchas

- Remotes: `<remote>` is whatever points at `GreptimeTeam/greptimedb` (see Prerequisites).
  `gh` defaults can be unreliable in a repo with many remotes — always pass
  `--repo GreptimeTeam/greptimedb`.
- Release title is always `Release vX.Y.Z`.
- When reasoning about "previous version", skip nightly / build-suffixed tags
  (`*-nightly-*`, `vX.Y.Z-rc.N-<sha>-<date>-*`).
