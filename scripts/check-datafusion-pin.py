# Copyright 2023 Greptime Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Verify DataFusion fork pins point at a full commit on an allowed branch.

Usage:
    python3 scripts/check-datafusion-pin.py [Cargo.toml]

Environment:
    DATAFUSION_ALLOWED_BRANCHES  comma/space separated allowed branch names
    DATAFUSION_REPO              GitHub owner/repo of the DataFusion fork
    GITHUB_TOKEN                 token for the GitHub compare API; without it
                                 the local `gh` CLI is used
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from typing import NamedTuple

DEFAULT_REPO = "GreptimeTeam/datafusion"
DEFAULT_ALLOWED_BRANCHES = "greptimedb-55.1-thin-fork"
FULL_REV = re.compile(r"[0-9a-fA-F]{40}")
PASS_STATUSES = frozenset({"ahead", "identical"})


class PinError(ValueError):
    pass


class CompareError(RuntimeError):
    pass


class ForkPin(NamedTuple):
    location: str
    git: str
    rev: object = None
    branch: object = None
    tag: object = None


def normalize_git_url(url):
    normalized = url.strip().rstrip("/")
    if normalized.endswith(".git"):
        normalized = normalized[: -len(".git")]
    return normalized.lower()


def iter_tables(value, path=()):
    if isinstance(value, dict):
        yield path, value
        for key, child in value.items():
            yield from iter_tables(child, path + (str(key),))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from iter_tables(child, path + (str(index),))


def extract_fork_pins(manifest, repo):
    expected = normalize_git_url(f"https://github.com/{repo}")
    pins = []
    for path, table in iter_tables(manifest):
        git = table.get("git")
        if isinstance(git, str) and normalize_git_url(git) == expected:
            pins.append(
                ForkPin(
                    location=".".join(path) or "<root>",
                    git=git,
                    rev=table.get("rev"),
                    branch=table.get("branch"),
                    tag=table.get("tag"),
                )
            )
    return pins


def validate_pins(pins):
    errors = []
    revisions = set()
    for pin in pins:
        if pin.branch is not None:
            errors.append(
                f"{pin.location}: `branch` pins are not allowed; pin a full commit `rev`"
            )
        if pin.tag is not None:
            errors.append(
                f"{pin.location}: `tag` pins are not allowed; pin a full commit `rev`"
            )
        if pin.rev is None:
            errors.append(f"{pin.location}: missing `rev`")
        elif not isinstance(pin.rev, str) or not FULL_REV.fullmatch(pin.rev):
            errors.append(
                f"{pin.location}: `rev` must be a full 40-character commit hash, "
                f"got {pin.rev!r}"
            )
        else:
            revisions.add(pin.rev.lower())
    if errors:
        raise PinError("\n".join(errors))
    if len(revisions) != 1:
        details = "\n".join(f"  {rev}" for rev in sorted(revisions))
        raise PinError(
            f"{len(revisions)} different revisions are pinned:\n{details}\n"
            "All DataFusion pins must move together."
        )
    return revisions.pop()


def parse_allowed_branches(raw):
    value = (raw or "").strip() or DEFAULT_ALLOWED_BRANCHES
    branches = tuple(branch for branch in re.split(r"[,\s]+", value) if branch)
    if not branches:
        raise PinError("no allowed DataFusion branches configured")
    return branches


def compare_api_path(repo, rev, branch):
    return (
        f"repos/{repo}/compare/"
        f"{urllib.parse.quote(rev, safe='')}...{urllib.parse.quote(branch, safe='')}"
    )


def parse_compare_status(body):
    try:
        data = json.loads(body)
    except json.JSONDecodeError as error:
        raise CompareError(f"invalid compare response: {error}") from error
    if isinstance(data, dict):
        status = data.get("status")
        if isinstance(status, str) and status:
            return status
        message = data.get("message", "no status in response")
    else:
        message = "no status in response"
    raise CompareError(f"error:{message}")


def fetch_with_token(repo, rev, branch, token):
    request = urllib.request.Request(
        f"https://api.github.com/{compare_api_path(repo, rev, branch)}",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    try:
        with urllib.request.urlopen(request) as response:
            body = response.read().decode("utf-8")
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", "replace").strip()
        raise CompareError(f"HTTP {error.code}: {detail}") from error
    except (urllib.error.URLError, OSError) as error:
        raise CompareError(f"request failed: {error}") from error
    return parse_compare_status(body)


def fetch_with_gh(repo, rev, branch, executable):
    path = compare_api_path(repo, rev, branch)
    try:
        completed = subprocess.run(
            [executable, "api", path],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as error:
        raise CompareError(f"gh api failed: {error}") from error
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip()
        raise CompareError(f"gh api failed: {detail or completed.returncode}")
    return parse_compare_status(completed.stdout)


def fetch_compare_status(repo, rev, branch):
    token = os.environ.get("GITHUB_TOKEN", "").strip()
    if token:
        return fetch_with_token(repo, rev, branch, token)
    gh = shutil.which("gh")
    if gh:
        return fetch_with_gh(repo, rev, branch, gh)
    raise CompareError("set GITHUB_TOKEN or install gh")


def find_matching_branch(rev, repo, branches, fetch_status, report=print):
    for branch in branches:
        report(f"Checking {rev} against {repo}@{branch}")
        try:
            status = fetch_status(repo, rev, branch)
        except CompareError as error:
            status = f"error:{error}"
        if status in PASS_STATUSES:
            report(f"PASS: {rev} is on {branch}")
            return branch
        if status == "behind":
            report(
                f"  {branch} does not contain {rev} yet (branch is behind the pin)"
            )
        elif status == "diverged":
            report(f"  {branch} and {rev} have diverged")
        else:
            report(f"  {status}")
    return None


def main(argv=None):
    args = sys.argv[1:] if argv is None else list(argv)
    cargo_toml = args[0] if args else "Cargo.toml"
    repo = os.environ.get("DATAFUSION_REPO", "").strip() or DEFAULT_REPO
    if not os.path.isfile(cargo_toml):
        print(f"ERROR: {cargo_toml} not found", file=sys.stderr)
        return 1
    try:
        branches = parse_allowed_branches(os.environ.get("DATAFUSION_ALLOWED_BRANCHES"))
        with open(cargo_toml, "rb") as manifest_file:
            manifest = tomllib.load(manifest_file)
    except (PinError, OSError, tomllib.TOMLDecodeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1

    pins = extract_fork_pins(manifest, repo)
    if not pins:
        print(f"No {repo} pins found in {cargo_toml}; nothing to check.")
        return 0
    try:
        rev = validate_pins(pins)
    except PinError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1

    print(f"DataFusion pin: {rev}")
    print(f"Allowed branches: {', '.join(branches)}")
    if find_matching_branch(rev, repo, branches, fetch_compare_status) is not None:
        return 0

    print(
        f"ERROR: DataFusion pin {rev} is not on any of: {', '.join(branches)}",
        file=sys.stderr,
    )
    print(
        "Pin a commit that is merged into one of those branches. A pin to an",
        file=sys.stderr,
    )
    print(
        "unmerged PR branch head silently drops its content on the next bump.",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
