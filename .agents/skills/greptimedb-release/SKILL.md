---
name: greptimedb-release
description: Runbook for publishing a new GreptimeDB version (tag + GitHub release + docs release-note PR) on the upstream GreptimeTeam/greptimedb repo. Covers the whole cycle — inputs, backport reconciliation against the exact release SHA, the tag-time gate, post-publish artifact verification and wrap-up. Use when asked to "release" / "publish" a GreptimeDB version (e.g. v1.1.0, v1.0.3).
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

## 0. Inputs: version, source branch, and the must-include list

- Ask the user for the **version** to release (e.g. `1.1.0`, `1.0.3`) and for the **branch** to
  publish it from — `main` or `release/vX.Y`. The version does not decide that (a pre-release can
  ship from either), so agree `CODE_BRANCH` with the user instead of deriving it.
- If `CODE_BRANCH` is a release branch, it is the line's branch: `MAJOR.MINOR` →
  `release/v<MAJOR>.<MINOR>` (`v1.0.0 / v1.0.1 / v1.0.2` live on `release/v1.0`; `v1.1.0` lives
  on `release/v1.1`). A **patch (`X.Y.Z`, Z>0)** always uses the existing `release/vX.Y` branch,
  because it carries cherry-picked commits. A pre-release the user agreed to ship from `main`
  stays on `main`; the version alone does not create a branch.
- Check what exists on the remote: `git ls-remote --heads <remote> 'release/*'`.
- **Where `release/vX.Y` diverged from `main`.** There is no single rule — read it before
  reasoning about release scope:
  `gh api repos/GreptimeTeam/greptimedb/compare/main...release/vX.Y -q .merge_base_commit.sha`
  gives the common ancestor *now*, not the moment the branch was created; look the commit up to
  see what it is. Observed: `release/v1.0` → `f3dbf34c74` (`chore: bump version to 1.0.0`),
  `release/v1.2` → `ad2c1bfc59` (an ordinary fix, #8707), `release/v1.3` → `133296f298`
  (`chore: bump version to 1.3.0-beta.1`, #9392).
- **Create the branch once, and only if it is missing.** For a new `release/vX.Y`, agree the cut
  commit on `main` with the user — a version-bump commit is a common cut point, not a rule — then
  `git push <remote> <commit>:refs/heads/release/vX.Y`. Publishing from `main` needs no release
  branch; do not create one to satisfy the release command.
- `BACKPORT_LABEL` is `backport-vX.Y`. The backport workflow skips a label whose target branch
  does not exist yet, so a PR merged before the cut never gets an automatic backport; only PRs
  merged after the cut do. A pre-cut change already carried in the cut history needs no pick — §1
  checks it against the agreed release SHA and stops there. One that is not carried is an ordinary
  must-include row: reconcile it through §1 (generated backport, bundle, or an explicit
  user-approved deferral) instead of picking it again on sight, which duplicates a change the
  branch may already carry after the agreed SHA.
- The **must-include list**: every change that has to be in this version, with its original PR
  and how it lands on `CODE_BRANCH` (backport PR, manual pick, or an explicit user-approved
  deferral). Track it wherever the user prefers — a local note is fine, and use an existing
  release tracker if there is one. Only two states matter: *not in the release SHA yet* and *in
  the release SHA* (§1).

## 1. Agree the release SHA, verify the version, prove the backports

The workspace version at the commit you publish **must** equal the version being released, or
stop. Agree with the user on the exact commit to publish — **the release SHA** — before going
further: the branch tip keeps moving as backports land, and everything below (the changelog range
in §2, the `--target` in §3) must end at that same SHA. Fetch `CODE_BRANCH`, then read the agreed
commit:
```
git fetch <remote> "$CODE_BRANCH"
git show <release-sha>:Cargo.toml | grep -A30 '\[workspace.package\]' | grep -m1 version
```
If the version differs, the bump has not landed yet. A version bump has to be merged on
`CODE_BRANCH` first — a standalone `chore: prepare vX.Y.Z` PR or the last commit of a release PR,
the shape does not matter (#10264 carried hundreds of files and still ended with the `v1.3.1`
bump); on a branch just cut from `main` it may already be inside the cut history. Do not assume
the release SHA is a particular PR's merge commit, and do not push a version-bump commit directly
to the release branch or merge `main` back into it. Wait for the bump to merge on `CODE_BRANCH`,
then agree the SHA again.

**Backport reconciliation (only when `CODE_BRANCH` is a release branch).** Merged into
`CODE_BRANCH` is not the same as in the release SHA: a backport that lands after the SHA you
agreed is on the branch but not in the tag. Repeat until every must-include row is in the release
SHA:

- The workflow (`.github/workflows/backport.yml`) runs on the original PR's **merge** event,
  cherry-picks with `-x` onto `backport/vX.Y/pr-<N>` and opens a PR titled
  `<original title> [Backport release/vX.Y]`; a label added after merge triggers nothing. A
  conflicted cherry-pick is aborted, and the workflow *tries* to open
  `Backport failure: PR #N to release/vX.Y`, but that issue creation can fail silently, so look
  for the backport PR itself.
- List the originals with
  ```
  gh pr list --repo GreptimeTeam/greptimedb --state all --label backport-vX.Y --limit 1000 --json number
  ```
  The default page is 30, and the label lists the *original* PRs, not the generated backport PRs
  (those carry the plain `vX.Y` label).
- A change gets onto the branch in one of three ways: the PR merged straight into the release
  branch, the generated `-x` backport PR, or a **manual bundle** — upstream prepares those as
  `backport/vX.Y.Z-candidate` PRs against the release branch (#10264, #10627), and a PR merged
  before the cut has no generated branch at all.
- Prove containment against the exact SHA, never against the branch tip:
  ```
  git merge-base --is-ancestor <merge-sha> <release-sha> && echo in-release
  git log <release-sha> -F --grep "cherry picked from commit <merge-sha>" --format='%h %s'
  ```
  `<merge-sha>` is the merge commit of whichever PR landed the change. The first command covers a
  pick that keeps that commit; the second finds the trailer a `-x` pick leaves behind. A trailer
  is a lead, not proof: open the commit it points at and check the change is the one you need (an
  adapted pick still carries it). A miss on both is not yet "missing" — find the generated
  backport PR
  ```
  gh pr list --repo GreptimeTeam/greptimedb --state all --head backport/vX.Y/pr-<N> --json number,state,mergeCommit
  ```
  and check its merge commit the same way. A trailerless **manual bundle** needs both: locate the
  commit in `git log <release-sha>` that actually carries the change, and prove the bundle's merge
  SHA is an ancestor of the exact release SHA
  (`git merge-base --is-ancestor <bundle-merge-sha> <release-sha>`). The bundle's diff and its
  included-PR list are a map to that commit, not proof of it. Ancestry is not proof either when
  the change may have been reverted or reworked after the bundle merged: inspect the change itself
  at the release SHA (`git show <release-sha>:<path>`) and mark the row included only if it is
  really there.
- An open or unmerged backport PR proves nothing either way: it does not put the change in the
  release SHA, and it does not rule out the change landing by another path. Look for landed
  evidence against the exact SHA, or record an explicit, user-approved deferral. Do not cite PR
  bodies, label counts, or a merge into `CODE_BRANCH` as proof.
- A backport PR is an ordinary PR: CI and review apply before it merges.

Stop and report to the user when a must-include item is neither in the release SHA nor covered by
an approved deferral; do not decide on your own to move it to the next version.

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
- Always create as **`--prerelease`**, whatever the version. For a plain `vX.Y.Z` tag the publish
  job clears it when it succeeds (`prerelease=false`; §5), so there it is only a "build in
  progress" marker. A pre-release tag such as `vX.Y.Z-beta.1` is published with
  `prerelease=true` and `makeLatest=false`, so it stays a pre-release and never becomes GitHub
  Latest. (The user creating the release on the web works too.)
- Verify: `gh release view vX.Y.Z --repo GreptimeTeam/greptimedb --json name,tagName,isPrerelease,isDraft,targetCommitish`.

## 4. Open the docs release-note PR (draft, after the release exists)

Verify that the remote tag points at the release SHA agreed in §1:
`git ls-remote --tags <remote> refs/tags/vX.Y.Z` prints the commit the ref points at directly —
current upstream `v1.*` tags are lightweight, so there is nothing to peel. Stop if the tag is
missing or points elsewhere. The tag ref is the proof here; `target_commitish` only echoes what
was passed to `--target`.

Drafting the blog post locally **before** the tag is fine, but the PR itself opens after the
release exists, as a **draft**, built from the finalized changelog (see the docs section of the
`greptimedb-release-note` skill). The post must match the release body, so reconcile the two once
the publish job has run (§5), and do not merge the PR before §8 passes and the user approves
(§9).

Then **delete the local `CHANGELOG-vX.Y.Z.md`** once the release body is final — not before §5
has checked that the body survived the publish job.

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

The release body is a separate question: a tag that is not a plain `vX.Y.Z` gets
`generateReleaseNotes: true` alongside `allowUpdates: true`, so this job can replace your curated
body with generated notes. Check it (`--json body`) and, if it changed, restore it with
`gh release edit vX.Y.Z --repo GreptimeTeam/greptimedb --notes-file CHANGELOG-vX.Y.Z.md` and
re-sync the docs post (§4) before deleting the local changelog.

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

Before creating the release in §3, confirm with the user and check each item; stop on any item
that applies and does not pass. Only the two change-inclusion bullets below may be satisfied by an
explicit, user-approved deferral instead:

- Every must-include row is in the release SHA (§1) — verified against that exact SHA, not the
  branch tip — or is an explicit, user-approved deferral. This holds whether `CODE_BRANCH` is
  `main` or `release/vX.Y`.
- **Release-branch publications only** (`CODE_BRANCH` is `release/vX.Y`): every merged PR carrying
  `BACKPORT_LABEL` is either in the release SHA or has an explicit, user-approved deferral; an
  open backport PR is neither.
- The release SHA (§1) is on `CODE_BRANCH` (`main` or `release/vX.Y` as agreed), its
  `Cargo.toml` version equals `VERSION`, and the changelog range is the one §2 picks for this
  release type and ends at that same SHA.
- The changelog's highlights, upgrade notes and breaking-change notes have been reviewed by the
  user.
- The docs blog draft exists (§4 — local text is enough before the tag) and its PR will open only
  after the release exists and merge only after §8 passes.
- The user has explicitly authorized creating the tag/release. An automated check or a summary
  from an agent is not that authorization.

## 8. Verify the published artifacts

CI success means the workflow's jobs passed, not that the binaries behave. After §5:

- Check the published artifacts against the documentation — binary tarballs and checksums
  (`gh release view vX.Y.Z --repo GreptimeTeam/greptimedb --json assets`), the Docker images, and
  the CN mirrors if that job ran.
- Report the result to the user. Until verification succeeds, do not merge the docs release-note
  PR into docs `main`; ask the user before that outward-facing action.
- If verification fails, stop and report; rolling back is §6 and requires the user's explicit
  confirmation. Re-tagging means redoing §7 from scratch.

## 9. Wrap-up

- Only after §8 passed and with the user's approval, merge the docs release-note PR (its CI checks
  the post against the GitHub release body).
- For a tag release, the three downstream bumps require both stable and latest
  (`is-current-version-latest == 'true'`; §5). Check what each job actually opened; review and
  merge any resulting PRs with the user's approval rather than assuming every job opened one.
- When the release workflow invoked `update-compat-versions`, it updates only for a stable tag
  and may open a `chore(ci): update compatibility versions` PR from `ci/update-compat-versions`
  (`.github/workflows/update-compat-versions.yml`). Check for and handle that PR, not just the
  job result.
- Report to the user: tag, release URL, run URL, verification status, docs PR, and anything
  skipped.

## Conventions / gotchas

- Remotes: `<remote>` is whatever points at `GreptimeTeam/greptimedb` (see Prerequisites).
  `gh` defaults can be unreliable in a repo with many remotes — always pass
  `--repo GreptimeTeam/greptimedb`.
- Release title is always `Release vX.Y.Z`.
- When reasoning about "previous version", skip nightly / build-suffixed tags
  (`*-nightly-*`, `vX.Y.Z-rc.N-<sha>-<date>-*`).
