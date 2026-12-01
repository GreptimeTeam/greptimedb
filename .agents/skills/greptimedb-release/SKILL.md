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
`--target` in §3) must end at that same SHA. Fetch the branch, then read the agreed commit:
```
git fetch <remote> release/vX.Y
git show <release-sha>:Cargo.toml | grep -A30 '\[workspace.package\]' | grep -m1 version
```
If the version differs, the bump has not landed yet: a version bump has to be merged on the
branch first — either a standalone `chore: prepare vX.Y.Z` PR or the last commit of a release PR
(the shape does not matter; #10264 carried hundreds of files and still ended with the `v1.3.1`
bump). Do not assume the release SHA is a particular PR's merge commit, and do not push a
version-bump commit directly to the release branch; wait for it to merge first.

## 2. Generate and curate the changelog

Use the **`greptimedb-release-note`** skill. It produces `CHANGELOG-vX.Y.Z.md` (uncommitted)
and the docs-blog variant. **Review the highlights with the user and iterate** before
publishing.

## 3. Create the GitHub release (creates the tag + triggers CI)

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

## Conventions / gotchas

- Remotes: `<remote>` is whatever points at `GreptimeTeam/greptimedb` (see Prerequisites).
  `gh` defaults can be unreliable in a repo with many remotes — always pass
  `--repo GreptimeTeam/greptimedb`.
- Release title is always `Release vX.Y.Z`.
- When reasoning about "previous version", skip nightly / build-suffixed tags
  (`*-nightly-*`, `vX.Y.Z-rc.N-<sha>-<date>-*`).
