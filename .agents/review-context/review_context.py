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

"""Private review context for GreptimeDB PRs.

Used by the greptimedb-create-pr and greptimedb-review-pr skills. The author
side publishes rationale.md and agent sessions to the private review-sessions
repo; the reviewer side records a blind review before it may read them.

Requires Python 3.9+, git, gh (authenticated), and gitleaks for `publish`.
"""

import argparse
import gzip
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

UPSTREAM = "GreptimeTeam/greptimedb"
PRIVATE = "GreptimeTeam/review-sessions"
SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
GITLEAKS_CONFIG = SCRIPT_DIR / "gitleaks.toml"
REVIEW_SKILL = REPO_ROOT / ".agents" / "optional-skills" / "greptimedb-review-pr"
BLIND_REVIEWER = REVIEW_SKILL / "references" / "blind-reviewer.md"
REVIEW_CRITERIA = REVIEW_SKILL / "references" / "review-criteria.md"
REVIEW_ROOT = Path(tempfile.gettempdir()) / "greptimedb-review"
GH_CREDENTIAL_HELPER = "!gh auth git-credential"
BLIND_SECTIONS = ("## Findings", "## Reconstructed intent")
ISOLATION_MODES = ("claude-exec", "codex-exec", "opencode-run", "none")
BLIND_TOOLS = "Read,Grep,Glob,WebFetch,WebSearch"
WHY_HEADING = "### Why this approach"
SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")


class Abort(Exception):
    pass


def run(cmd, *, cwd=None, env=None, check=True, timeout=600, binary=False, input=None):
    try:
        proc = subprocess.run(
            cmd,
            cwd=cwd,
            env=env,
            input=input,
            capture_output=True,
            text=not binary,
            timeout=timeout,
        )
    except FileNotFoundError:
        raise Abort(f"command not found: {cmd[0]}")
    if check and proc.returncode != 0:
        stderr = proc.stderr if not binary else proc.stderr.decode(errors="replace")
        raise Abort(f"{' '.join(cmd[:4])} ... failed ({proc.returncode}): {stderr.strip()}")
    return proc


def gh_json(*args):
    return json.loads(run(["gh", *args]).stdout)


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def has_private_access():
    # GitHub answers 404 for a private repo the user cannot see. Any other
    # failure (expired login, rate limit or missing SSO authorization, both
    # 403, network) must not be mistaken for "no access", or publish silently
    # skips and review drops to blind-only.
    proc = run(["gh", "api", f"repos/{PRIVATE}"], check=False, timeout=60)
    if proc.returncode == 0:
        return True
    if "HTTP 404" in proc.stderr:
        return False
    raise Abort(f"cannot determine access to {PRIVATE}: {proc.stderr.strip()}")


def gh_login():
    return run(["gh", "api", "user", "-q", ".login"]).stdout.strip()


def pr_info(pr):
    return gh_json(
        "pr", "view", str(pr), "--repo", UPSTREAM,
        "--json", "number,title,body,headRefOid,baseRefOid,url",
    )


def private_raw(path):
    """Return the file content at `path` in the private repo, or None if absent."""
    proc = run(
        ["gh", "api", "-H", "Accept: application/vnd.github.raw", f"repos/{PRIVATE}/contents/{path}"],
        check=False,
        binary=True,
    )
    if proc.returncode == 0:
        return proc.stdout
    if b"HTTP 404" in proc.stderr:
        return None
    raise Abort(f"reading {path} from {PRIVATE} failed: {proc.stderr.decode(errors='replace').strip()}")


def private_list(path):
    proc = run(["gh", "api", f"repos/{PRIVATE}/contents/{path}"], check=False)
    if proc.returncode != 0:
        if "HTTP 404" in proc.stderr:
            return []
        raise Abort(f"listing {path} in {PRIVATE} failed: {proc.stderr.strip()}")
    files = []
    for entry in json.loads(proc.stdout):
        if entry["type"] == "dir":
            files.extend(private_list(entry["path"]))
        else:
            files.append(entry["path"])
    return files


class PrivateCheckout:
    """A throwaway sparse clone of the private repo limited to one PR directory.

    Nothing is kept on disk afterwards: a lingering clone would let a blind
    reviewer read the rationale through plain file access.
    """

    def __init__(self, pr_dir):
        self.pr_dir = pr_dir
        self.tmp = Path(tempfile.mkdtemp(prefix="review-context-"))
        self.dir = self.tmp / "repo"

    def git(self, *args, check=True, input=None):
        return run(["git", *args], cwd=self.dir, check=check, input=input)

    def blob_of(self, data):
        """The blob id `data` would have in this repository."""
        return self.git("hash-object", "--stdin", input=data.decode("utf-8")).stdout.strip()

    def __enter__(self):
        try:
            return self._checkout()
        except BaseException:
            # `__exit__` does not run when `__enter__` raises, and a sparse
            # checkout may already hold the rationale.
            shutil.rmtree(self.tmp, ignore_errors=True)
            raise

    def _checkout(self):
        url = f"https://github.com/{PRIVATE}.git"
        run([
            "git", "-c", "credential.helper=", "-c", f"credential.helper={GH_CREDENTIAL_HELPER}",
            "clone", "--quiet", "--depth", "1", "--filter=blob:none", "--no-checkout", url, str(self.dir),
        ])
        self.git("config", "--local", "credential.helper", "")
        self.git("config", "--local", "--add", "credential.helper", GH_CREDENTIAL_HELPER)
        self.git("config", "--local", "user.name", gh_login())
        self.git("config", "--local", "user.email", "noreply@greptime.com")
        self.branch = self._default_branch()
        if self.git("ls-remote", "--heads", "origin", check=False).stdout.strip() == "":
            self.git("checkout", "--quiet", "--orphan", self.branch)
        else:
            self.git("sparse-checkout", "set", self.pr_dir)
            self.git("checkout", "--quiet", self.branch)
        return self

    def __exit__(self, *exc):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _default_branch(self):
        ref = self.git("symbolic-ref", "--short", "refs/remotes/origin/HEAD", check=False).stdout.strip()
        return ref.split("/", 1)[1] if ref else "main"

    def path(self, rel):
        return self.dir / self.pr_dir / rel

    def _blob(self, rev, path):
        if rev is None:
            return None
        proc = self.git("rev-parse", "--verify", "--quiet", f"{rev}:{path}", check=False)
        return proc.stdout.strip() or None

    def commit_and_push(self, message, rels, expect=None):
        """Commit and push `rels` under the PR directory.

        `expect` maps a rel to the blob id (None: absent) of the version the
        caller derived the new content from. Content read before this clone
        may already be stale; a mismatch aborts instead of overwriting.
        """
        paths = [f"{self.pr_dir}/{rel}" for rel in rels]
        base = self.git("rev-parse", "--verify", "--quiet", "HEAD", check=False).stdout.strip() or None
        stale = [f"{self.pr_dir}/{rel}" for rel, blob in (expect or {}).items()
                 if self._blob(base, f"{self.pr_dir}/{rel}") != blob]
        if stale:
            raise Abort(f"{', '.join(stale)} changed in {PRIVATE} since it was read; nothing pushed, run it again")
        for _ in range(3):
            self.git("add", "--", *paths)
            if self.git("diff", "--cached", "--quiet", check=False).returncode == 0:
                return None
            self.git("commit", "--quiet", "-m", message)
            if self.git("push", "--quiet", "origin", f"HEAD:refs/heads/{self.branch}", check=False).returncode == 0:
                return self.git("rev-parse", "HEAD").stdout.strip()
            # Someone pushed in between. Our files were built from `base`; if
            # any of them changed upstream, committing them on the new tip would
            # drop that change (a revision, a blind review for the same head).
            self.git("fetch", "--quiet", "--depth", "1", "origin", self.branch)
            changed = [p for p in paths if self._blob(base, p) != self._blob("FETCH_HEAD", p)]
            if changed:
                raise Abort(f"{', '.join(changed)} changed in {PRIVATE} while this ran; nothing pushed, run it again")
            # Only the listed files are ours, so rebuild the commit on the new
            # tip instead of rebasing shallow history.
            self.git("reset", "--quiet", "--mixed", "FETCH_HEAD")
            base = self.git("rev-parse", "FETCH_HEAD").stdout.strip()
        raise Abort(f"push to {PRIVATE} kept failing after 3 attempts")


# ---------------------------------------------------------------- author side


def locate_sessions(agent, session_id):
    """Return [(source, dest_name)] for one session, or raise if it is not on disk."""
    if not SESSION_ID_RE.match(session_id):
        raise Abort(f"invalid session id: {session_id!r}")
    home = Path.home()
    if agent == "claude":
        base = Path(os.environ.get("CLAUDE_CONFIG_DIR", home / ".claude")) / "projects"
        main = sorted(base.glob(f"*/{session_id}.jsonl"))
        if not main:
            raise Abort(f"Claude Code session {session_id} not found under {base}")
        found = [(main[0], f"claude-{session_id}.jsonl")]
        for sub in sorted(main[0].parent.glob(f"{session_id}/subagents/*.jsonl")):
            found.append((sub, f"claude-{session_id}/subagents/{sub.name}"))
        return found
    if agent == "codex":
        base = Path(os.environ.get("CODEX_HOME", home / ".codex"))
        hits = sorted(base.glob(f"sessions/**/rollout-*{session_id}.jsonl"))
        hits += sorted(base.glob(f"archived_sessions/rollout-*{session_id}.jsonl"))
        if not hits:
            raise Abort(f"Codex session {session_id} not found under {base}")
        return [(hits[0], f"codex-{session_id}.jsonl")]
    if agent == "opencode":
        return [(None, f"opencode-{session_id}.json")]
    raise Abort(f"unknown agent: {agent}")


def current_session_id(agent):
    var = {
        "claude": "CLAUDE_CODE_SESSION_ID",
        "codex": "CODEX_THREAD_ID",
        "opencode": "OPENCODE_SESSION_ID",
    }[agent]
    value = os.environ.get(var)
    if not value:
        raise Abort(f"{var} is not set; pass the session explicitly with --session {agent}:<id>")
    return value


def stage_sessions(specs, staging):
    names = []
    for agent, session_id in specs:
        for source, name in locate_sessions(agent, session_id):
            dest = staging / "sessions" / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            if source is None:
                dest.write_bytes(run(["opencode", "export", session_id], binary=True).stdout)
            else:
                shutil.copyfile(source, dest)
            names.append(name)
    return names


# Records and fields with nothing a reviewer can read: UI state, hook output,
# token counters, duplicates of other records, and opaque signatures or
# encrypted reasoning. They are most of a raw session's size.
CLAUDE_DROP_TYPES = {
    "file-history-snapshot", "file-history-delta", "last-prompt", "mode", "permission-mode",
    "atis-latch", "ai-title", "cost-state", "queue-operation",
}
CLAUDE_DROP_ATTACHMENTS = {"hook_success", "total_tokens_reminder"}
CODEX_DROP_TYPES = {"event_msg", "world_state", "token_usage_record", "turn_context"}
CODEX_COMPACTED_KEEP = {"message", "window_number"}


def parse_time(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.astimezone()


def compact_record(agent, record):
    """Return the record with reviewer-irrelevant parts removed, or None to drop it."""
    kind = record.get("type")
    if agent == "claude":
        if kind in CLAUDE_DROP_TYPES:
            return None
        if kind == "attachment" and (record.get("attachment") or {}).get("type") in CLAUDE_DROP_ATTACHMENTS:
            return None
        content = (record.get("message") or {}).get("content")
        if isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and block.get("type") == "thinking":
                    block.pop("signature", None)
    elif agent == "codex":
        if kind in CODEX_DROP_TYPES:
            return None
        payload = record.get("payload")
        if kind == "compacted" and isinstance(payload, dict):
            record["payload"] = {k: v for k, v in payload.items() if k in CODEX_COMPACTED_KEEP}
        if kind == "response_item" and isinstance(payload, dict) and payload.get("type") == "reasoning":
            payload.pop("encrypted_content", None)
    return record


def compact_session(path, agent, since):
    if agent == "opencode":
        if since:
            raise Abort("--since is not supported for OpenCode sessions; leave the session out instead")
        return
    kept = []
    # A session is appended in time order, but metadata records carry no
    # timestamp. Cut by position: drop everything before the first record
    # dated at or after `since`, keep everything from there on.
    started = since is None
    # Split on LF only: U+2028 and friends are legal inside JSON strings.
    with open(path, encoding="utf-8", errors="surrogateescape", newline="\n") as f:
        for lineno, line in enumerate(f, 1):
            try:
                record = json.loads(line)
            except ValueError:
                if started:
                    kept.append(line.rstrip("\n"))
                continue
            if not started:
                stamp = record.get("timestamp") if isinstance(record, dict) else None
                if stamp is None:
                    continue
                try:
                    if parse_time(stamp) < since:
                        continue
                except (TypeError, ValueError):
                    raise Abort(f"{path.name}:{lineno}: cannot parse timestamp {stamp!r} for --since")
                started = True
            record = compact_record(agent, record)
            if record is not None:
                kept.append(json.dumps(record, ensure_ascii=False))
    path.write_text("\n".join(kept) + "\n", encoding="utf-8", errors="surrogateescape")


def truncate_strings(value, limit):
    if isinstance(value, str):
        if len(value) <= limit:
            return value
        head, tail = limit * 3 // 4, limit // 8
        return f"{value[:head]}\n...[truncated {len(value) - head - tail} chars]...\n{value[-tail:]}"
    if isinstance(value, list):
        return [truncate_strings(v, limit) for v in value]
    if isinstance(value, dict):
        return {k: truncate_strings(v, limit) for k, v in value.items()}
    return value


def truncate_session(path, limit):
    text = path.read_text(encoding="utf-8", errors="surrogateescape")
    if path.suffix == ".json":
        out = json.dumps(truncate_strings(json.loads(text), limit), ensure_ascii=False)
    else:
        lines = []
        for line in text.rstrip("\n").split("\n"):
            try:
                lines.append(json.dumps(truncate_strings(json.loads(line), limit), ensure_ascii=False))
            except ValueError:
                lines.append(line[:limit])
        out = "\n".join(lines) + "\n"
    path.write_text(out, encoding="utf-8", errors="surrogateescape")


def gitleaks_findings(target):
    report = Path(tempfile.mkdtemp(prefix="gitleaks-")) / "report.json"
    try:
        run([
            "gitleaks", "dir", str(target), "--config", str(GITLEAKS_CONFIG),
            "--no-banner", "--exit-code", "0", "-f", "json", "-r", str(report),
        ])
        return json.loads(report.read_text(encoding="utf-8") or "[]")
    finally:
        shutil.rmtree(report.parent, ignore_errors=True)


def redact_once(staging, findings):
    by_file = {}
    for f in findings:
        if f["Secret"]:
            by_file.setdefault(Path(f["File"]), []).append(f)
    replaced = []
    for path, hits in by_file.items():
        path = (path if path.is_absolute() else staging / path).resolve()
        # gitleaks counts lines by LF; `splitlines` would also break on U+2028.
        lines = re.split(r"(?<=\n)", path.read_text(encoding="utf-8", errors="surrogateescape"))
        for hit in hits:
            # Replace only inside the reported match on the reported lines. A
            # file-wide replace of a short secret such as `pass` would also
            # rewrite unrelated text and earlier markers.
            start, end = hit["StartLine"] - 1, hit["EndLine"]
            region = "".join(lines[start:end])
            if hit["Match"] not in region:
                # An identical hit on the same lines was already replaced. Any
                # match this misses is caught by the rescan in `redact`.
                continue
            masked = hit["Match"].replace(hit["Secret"], f"[REDACTED:{hit['RuleID']}]")
            lines[start:end] = [region.replace(hit["Match"], masked)] + [""] * (end - start - 1)
            replaced.append(f"{path.relative_to(staging)}:{hit['StartLine']} {hit['RuleID']}")
        path.write_text("".join(lines), encoding="utf-8", errors="surrogateescape")
    return replaced


def redact(staging):
    """Replace every gitleaks hit with a marker until a rescan comes back clean."""
    replaced = []
    findings = gitleaks_findings(staging)
    for _ in range(3):
        if not findings:
            return replaced
        replaced += redact_once(staging, findings)
        findings = gitleaks_findings(staging)
    if not findings:
        return replaced
    left = ", ".join(f"{Path(f['File']).name}:{f['StartLine']} {f['RuleID']}" for f in findings)
    raise Abort(f"gitleaks still reports findings after redaction, nothing pushed: {left}")


def split_front_matter(text):
    """Return ({key: raw value}, body) for a file written by `publish`."""
    if not text.startswith("---\n"):
        return {}, text
    head, _, body = text[4:].partition("\n---\n")
    front = dict(line.split(": ", 1) for line in head.splitlines() if ": " in line)
    return front, body.lstrip("\n")


def cmd_access(args):
    print("full" if has_private_access() else "none")


def cmd_publish(args):
    if not has_private_access():
        print(json.dumps({"status": "skipped", "reason": f"no access to {PRIVATE}"}))
        return
    if shutil.which("gitleaks") is None:
        raise Abort("gitleaks is not installed; refusing to publish unscanned sessions")
    source = Path(args.rationale or args.revision)
    if not source.is_file() or not source.read_text(encoding="utf-8").strip():
        raise Abort(f"file is missing or empty: {source}")

    specs = []
    if not args.no_current_session:
        specs.append((args.agent, current_session_id(args.agent)))
    for spec in args.session:
        agent, _, session_id = spec.partition(":")
        specs.append((agent, session_id))

    since = parse_time(args.since) if args.since else None
    info = pr_info(args.pr)
    pr_dir = f"{args.prefix}/{info['number']}"
    body, previous_sessions = source.read_text(encoding="utf-8"), []
    if args.revision:
        # Append, so a reviewer of an earlier round can read what changed in
        # the reasoning since then.
        existing = private_raw(f"{pr_dir}/rationale.md")
        if existing is None:
            raise Abort("no rationale is published for this PR yet; publish with --rationale first")
        front, previous = split_front_matter(existing.decode("utf-8"))
        previous_sessions = json.loads(front.get("sessions", "[]"))
        round_no = len(re.findall(r"^## Revision \d+", previous, re.M)) + 1
        body = (
            f"{previous.rstrip()}\n\n## Revision {round_no} ({now()[:10]}, head {info['headRefOid'][:7]})\n\n"
            f"{body.strip()}\n"
        )
    staging = Path(tempfile.mkdtemp(prefix="review-context-stage-")).resolve()
    try:
        names = stage_sessions(specs, staging)
        sizes = {}
        for name in names:
            path = staging / "sessions" / name
            sizes[name] = path.stat().st_size
            compact_session(path, name.split("-", 1)[0], since)
        all_sessions = previous_sessions + [n for n in names if n not in previous_sessions]
        header = (
            f"---\npr: {info['number']}\nhead: {info['headRefOid']}\n"
            f"published_at: {now()}\nsessions: {json.dumps(all_sessions)}\n"
            + (f"since: {args.since}\n" if args.since else "")
            + "---\n\n"
        )
        (staging / "rationale.md").write_text(header + body, encoding="utf-8")
        # Redact before truncating: a cut through a secret leaves a fragment
        # too short for gitleaks to recognize.
        replaced = redact(staging)

        packed = staging / "packed"
        for name in names:
            path = staging / "sessions" / name
            truncate_session(path, args.max_string)
            dest = packed / f"{name}.gz"
            dest.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "rb") as src, gzip.open(dest, "wb") as out:
                shutil.copyfileobj(src, out)
            sizes[name] = f"{sizes[name] / 1e6:.1f} MB raw -> {dest.stat().st_size / 1e6:.2f} MB"
        total = sum(p.stat().st_size for p in packed.rglob("*.gz"))
        if total > args.max_mb * 1e6:
            raise Abort(
                f"sessions are {total / 1e6:.1f} MB after compaction, over the {args.max_mb} MB limit "
                f"({json.dumps(sizes)}). Pass --since <time this change started> to drop earlier work, "
                "or leave out a session."
            )

        with PrivateCheckout(pr_dir) as repo:
            # A revision is appended to the text read above; refuse if another
            # revision landed since. A full rationale replaces whatever is there.
            expect = {"rationale.md": repo.blob_of(existing)} if args.revision else None
            rels = ["rationale.md"]
            target = repo.path("rationale.md")
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(staging / "rationale.md", target)
            for name in names:
                dest = repo.path(f"sessions/{name}.gz")
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(packed / f"{name}.gz", dest)
                rels.append(f"sessions/{name}.gz")
            commit = repo.commit_and_push(
                f"greptimedb pr {info['number']}: review context at {info['headRefOid'][:7]}", rels, expect
            )
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    print(json.dumps({
        "status": "published" if commit else "unchanged",
        "path": f"{PRIVATE}/{pr_dir}",
        "commit": commit,
        "sessions": sizes,
        "redacted": replaced,
        "not_scanned_for": "internal hostnames/IPs, customer names, personal data",
    }, indent=2))


# -------------------------------------------------------------- reviewer side


def load_state(workdir):
    path = Path(workdir) / "state.json"
    if not path.is_file():
        raise Abort(f"{workdir} is not a prepared review workdir; run `prepare` first")
    return json.loads(path.read_text(encoding="utf-8"))


def save_state(workdir, state):
    (Path(workdir) / "state.json").write_text(json.dumps(state, indent=2), encoding="utf-8")


def review_rel(state):
    return f"reviews/{state['login']}-{state['head'][:7]}.md"


def remove_workdir(workdir):
    workdir = Path(workdir).resolve()
    # Only <tmp>/greptimedb-review/<pr>/<head7>, as created by `prepare`.
    if not (workdir.parent.parent == REVIEW_ROOT.resolve()
            and workdir.parent.name.isdigit()
            and re.fullmatch(r"[0-9a-f]{7}", workdir.name)):
        raise Abort(f"{workdir} is not a review workdir created by `prepare`; not removing it")
    if (workdir / "src").exists():
        run(["git", "worktree", "remove", "--force", str(workdir / "src")], cwd=REPO_ROOT)
    shutil.rmtree(workdir)


def body_digest(body):
    return hashlib.sha256((body or "").encode("utf-8")).hexdigest()


def split_why(body):
    """Return (body without the "Why this approach" section, that section or None)."""
    body = body.replace("\r\n", "\n")
    match = re.search(rf"^{re.escape(WHY_HEADING)}[ \t]*$(.*?)(?=^#{{1,3}} |\Z)", body, re.M | re.S)
    if not match:
        return body, None
    return body[:match.start()] + body[match.end():], match.group(1).strip() or None


def phase_one(review):
    """The blind review part of a recorded review file."""
    _, body = split_front_matter(review)
    return body.split("\n# Phase 2:", 1)[0].strip()


def previous_blind(state):
    """The reviewer's latest blind review of this PR at another head, or None."""
    pr_dir = f"{state['prefix']}/{state['pr']}"
    latest = None
    for path in private_list(f"{pr_dir}/reviews"):
        if not re.fullmatch(rf"{re.escape(state['login'])}-[0-9a-f]{{7}}\.md", path.rsplit("/", 1)[-1]):
            continue
        text = private_raw(path).decode("utf-8")
        front, _ = split_front_matter(text)
        if front.get("head") == state["head"]:
            continue
        if latest is None or front.get("blind_recorded_at", "") > latest[0].get("blind_recorded_at", ""):
            latest = (front, text)
    return latest


def cmd_prepare(args):
    info = pr_info(args.pr)
    head = info["headRefOid"]
    root = REVIEW_ROOT / str(info["number"])
    # Earlier rounds may have downloaded the rationale; a blind reviewer with
    # plain file access must not find it.
    if root.exists():
        for old in root.iterdir():
            remove_workdir(old)
    workdir = root / head[:7]
    workdir.mkdir(parents=True)
    # `open` and `fetch` download the rationale and sessions here, under a
    # shared temp directory on Linux.
    workdir.chmod(0o700)

    run(["git", "fetch", "--quiet", "--no-tags", f"https://github.com/{UPSTREAM}.git",
         f"pull/{info['number']}/head", info["baseRefOid"]], cwd=REPO_ROOT)
    fetched = run(["git", "rev-parse", "FETCH_HEAD"], cwd=REPO_ROOT).stdout.strip()
    if fetched != head:
        shutil.rmtree(workdir, ignore_errors=True)
        raise Abort(f"PR head moved from {head[:7]} to {fetched[:7]} during prepare; run prepare again")
    # Built locally rather than with `gh pr diff`, which GitHub refuses for very large PRs.
    merge_base = run(["git", "merge-base", info["baseRefOid"], head], cwd=REPO_ROOT).stdout.strip()
    (workdir / "diff.patch").write_bytes(git_diff(merge_base, head))
    # The author's public reasoning is released with the rationale in `open`.
    body, _ = split_why(info["body"] or "")
    (workdir / "pr.md").write_text(f"# {info['title']}\n\n{body}\n", encoding="utf-8")
    run(["git", "worktree", "add", "--quiet", "--detach", str(workdir / "src"), head], cwd=REPO_ROOT)
    shutil.copyfile(REVIEW_CRITERIA, workdir / "criteria.md")
    # Personal review preferences live in the reviewer's own checkout, which
    # is not necessarily where this script is installed.
    toplevel = run(["git", "rev-parse", "--show-toplevel"]).stdout.strip()
    preferences = Path(toplevel) / ".local" / "review.md"
    if preferences.is_file():
        shutil.copyfile(preferences, workdir / "preferences.md")

    mode = "full" if has_private_access() else "blind-only"
    state = {
        "pr": info["number"],
        "head": head,
        "mode": mode,
        "login": gh_login(),
        "prefix": args.prefix,
        # The description `pr.md` came from; `record-blind` persists it so
        # `open` releases the withheld section only from this same version.
        "body_sha256": body_digest(info["body"]),
    }
    if args.incremental:
        state["incremental_from"] = prepare_increment(workdir, state, info["baseRefOid"])
    save_state(workdir, state)
    print(json.dumps({
        "workdir": str(workdir),
        "head": head,
        "mode": mode,
        "incremental_from": state.get("incremental_from"),
        "preferences": str(preferences) if preferences.is_file() else None,
    }, indent=2))


def git_diff(old, new, paths=()):
    cmd = ["git", "-c", "diff.noprefix=false", "diff", "--no-color", "--no-ext-diff", old, new]
    return run(cmd + (["--", *paths] if paths else []), cwd=REPO_ROOT, binary=True).stdout


def pr_files(base, head):
    merge_base = run(["git", "merge-base", base, head], cwd=REPO_ROOT).stdout.strip()
    names = run(["git", "diff", "--name-only", "--no-renames", "-z", merge_base, head], cwd=REPO_ROOT).stdout
    return {n for n in names.split("\0") if n}


def prepare_increment(workdir, state, base):
    """Write the reviewer's previous blind review and the diff since its head."""
    if state["mode"] != "full":
        raise Abort(f"--incremental needs the previous review in {PRIVATE}, which you cannot access")
    previous = previous_blind(state)
    if previous is None:
        raise Abort("no earlier blind review of yours for this PR; run prepare without --incremental")
    front, text = previous
    old = front["head"]
    fetch = run(["git", "fetch", "--quiet", "--no-tags", f"https://github.com/{UPSTREAM}.git", old],
                cwd=REPO_ROOT, check=False)
    ancestor = fetch.returncode == 0 and run(
        ["git", "merge-base", "--is-ancestor", old, state["head"]], cwd=REPO_ROOT, check=False
    ).returncode == 0
    if not ancestor:
        raise Abort(f"the previously reviewed head {old[:7]} is not an ancestor of {state['head'][:7]} "
                    "(force-pushed?); run prepare without --incremental")
    # Only files the PR touches in either round: a merge from the base branch
    # in between would otherwise pull the whole base history into the increment.
    files = sorted(pr_files(base, old) | pr_files(base, state["head"]))
    (workdir / "increment.patch").write_bytes(git_diff(old, state["head"], files))
    (workdir / "previous-blind.md").write_text(phase_one(text) + "\n", encoding="utf-8")
    return old


def credential_free_env(workdir, agent):
    """Environment with no GitHub credentials, but with network access.

    The blind reviewer may read public code (e.g. Prometheus) but must not
    reach the private repo, and must not load the reviewer's own instructions,
    memory, or MCP servers, which can carry the author's reasoning. Every
    credential source gh and git consult is cut here;
    `assert_private_unreachable` verifies the result instead of trusting this
    list. Git over SSH is refused by `GIT_ALLOW_PROTOCOL`; a direct `ssh` call
    with keys on disk is not blocked. This keeps a well-behaved agent from
    reading ahead; it is not a filesystem sandbox.
    """
    home = Path.home()
    fake_home = Path(workdir) / ".blind-home"
    (fake_home / "gh").mkdir(parents=True, exist_ok=True)
    fake_home.chmod(0o700)
    env = dict(os.environ)
    for var in ("GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN",
                "SSH_AUTH_SOCK", "GIT_ASKPASS", "SSH_ASKPASS"):
        env.pop(var, None)
    env.update({
        "HOME": str(fake_home),
        "USERPROFILE": str(fake_home),
        "GH_CONFIG_DIR": str(fake_home / "gh"),
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "credential.helper",
        "GIT_CONFIG_VALUE_0": "",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_ALLOW_PROTOCOL": "https:file",
        "CARGO_HOME": os.environ.get("CARGO_HOME", str(home / ".cargo")),
        "RUSTUP_HOME": os.environ.get("RUSTUP_HOME", str(home / ".rustup")),
    })
    if agent == "claude":
        # Claude Code finds its login through the real home. User instructions,
        # memory, and MCP servers are kept out by the flags in `cmd_blind_run`.
        env["HOME"] = str(home)
        env["USERPROFILE"] = str(home)
    if agent == "codex":
        # `--ignore-user-config` still loads `$CODEX_HOME/AGENTS.md` and
        # memories, so give Codex a fresh home holding only the login.
        real = Path(os.environ.get("CODEX_HOME", home / ".codex"))
        if not (real / "auth.json").is_file():
            raise Abort(f"{real / 'auth.json'} not found; log in to Codex first")
        # The copy holds the login: owner-only, removed by `cmd_blind_run`.
        codex_home = fake_home / "codex"
        codex_home.mkdir(mode=0o700, exist_ok=True)
        codex_home.chmod(0o700)
        fd = os.open(codex_home / "auth.json", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write((real / "auth.json").read_bytes())
        env["CODEX_HOME"] = str(codex_home)
    if agent == "opencode":
        # Login lives in the data dir. The config dir stays in the empty fake
        # home so user instructions and MCP servers are not loaded.
        env["XDG_DATA_HOME"] = os.environ.get("XDG_DATA_HOME", str(home / ".local" / "share"))
        env["XDG_CONFIG_HOME"] = str(fake_home / ".config")
    return env


def assert_private_unreachable(env, cwd):
    probes = {
        "gh api": ["gh", "api", f"repos/{PRIVATE}"],
        "git https": ["git", "ls-remote", f"https://github.com/{PRIVATE}.git"],
    }
    for name, cmd in probes.items():
        try:
            proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, timeout=60)
        except FileNotFoundError:
            continue
        except subprocess.TimeoutExpired:
            raise Abort(f"isolation check `{name}` timed out; cannot confirm the private repo is unreachable")
        if proc.returncode == 0:
            raise Abort(f"isolation check failed: `{name}` can still reach {PRIVATE}; blind review not started")


def blind_prompt(workdir, language):
    text = BLIND_REVIEWER.read_text(encoding="utf-8")
    if text.startswith("---"):
        text = text.split("---", 2)[2]
    return f"{text.strip()}\n\nWorkdir: {workdir}\nLanguage: {language}\n"


def cmd_blind_run(args):
    workdir = Path(args.workdir).resolve()
    load_state(workdir)
    try:
        blind_run(workdir, args)
    finally:
        shutil.rmtree(workdir / ".blind-home" / "codex", ignore_errors=True)


def blind_run(workdir, args):
    env = credential_free_env(workdir, args.agent)
    # Probe where the reviewer runs git: `src/` also reads the repository's
    # own config (url.insteadOf, http.extraheader).
    assert_private_unreachable(env, workdir / "src")
    out = workdir / "blind.md"
    prompt = blind_prompt(workdir, args.language)
    if args.agent == "claude":
        proc = run([
            # `project` leaves out the user's CLAUDE.md and settings; the workdir
            # has no project settings. No Bash, so no gh or git at all.
            "claude", "-p", "--setting-sources", "project", "--strict-mcp-config",
            "--tools", BLIND_TOOLS, "--allowedTools", BLIND_TOOLS, "--no-session-persistence",
        ], cwd=workdir, env=env, timeout=3600, input=prompt)
        out.write_text(proc.stdout, encoding="utf-8")
    elif args.agent == "codex":
        run([
            # The user config and ChatGPT app connectors add MCP tools (session
            # search, GitHub) that can reach the private repo or local sessions.
            "codex", "exec", "--ignore-user-config", "--disable", "apps",
            "--skip-git-repo-check", "-s", "workspace-write",
            "-c", "sandbox_workspace_write.network_access=true",
            "-C", str(workdir), "-o", str(out), prompt,
        ], cwd=workdir, env=env, timeout=3600)
    else:
        proc = run(["opencode", "run", prompt], cwd=workdir, env=env, timeout=3600)
        out.write_text(proc.stdout, encoding="utf-8")
    print(str(out))


def check_blind(text):
    for heading in BLIND_SECTIONS:
        match = re.search(rf"^{re.escape(heading)}\s*$(.*?)(?=^## |\Z)", text, re.M | re.S)
        if not match or not match.group(1).strip():
            raise Abort(f"blind review must have a non-empty `{heading}` section")


def cmd_record_blind(args):
    workdir = Path(args.workdir)
    state = load_state(workdir)
    if state.get("opened_at"):
        raise Abort("the rationale was already opened in this workdir; a blind review can no longer be recorded")
    if not (workdir / "blind.md").is_file():
        raise Abort(f"write the blind review to {workdir / 'blind.md'} first")
    blind = (workdir / "blind.md").read_text(encoding="utf-8")
    check_blind(blind)
    content = (
        f"---\npr: {state['pr']}\nhead: {state['head']}\nbody_sha256: {state['body_sha256']}\n"
        f"reviewer: {state['login']}\nblind_isolation: {args.isolation}\nblind_recorded_at: {now()}\n---\n\n"
        f"# Phase 1: blind review\n\n{blind.strip()}\n"
    )
    if args.isolation == "none":
        content = content.replace("# Phase 1: blind review", "# Phase 1: blind review (blind phase not isolated)")
    if state["mode"] != "full":
        (workdir / "review.md").write_text(content, encoding="utf-8")
        print(json.dumps({"status": "recorded-locally", "file": str(workdir / "review.md")}))
        return
    rel = review_rel(state)
    pr_dir = f"{state['prefix']}/{state['pr']}"
    with PrivateCheckout(pr_dir) as repo:
        target = repo.path(rel)
        if target.exists():
            raise Abort(f"a blind review for this head is already recorded at {pr_dir}/{rel}; continue with "
                        "`open`, which uses the recorded review, not the local blind.md")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
        commit = repo.commit_and_push(f"greptimedb pr {state['pr']}: blind review by {state['login']}", [rel],
                                      expect={rel: None})
    print(json.dumps({"status": "recorded", "path": f"{PRIVATE}/{pr_dir}/{rel}", "commit": commit}))


def cmd_open(args):
    workdir = Path(args.workdir)
    state = load_state(workdir)
    full = state["mode"] == "full"
    pr_dir = f"{state['prefix']}/{state['pr']}"
    # The recorded review is the gate and the reference, not local state or a
    # later local draft: re-running `prepare` for the same head resumes here.
    if full:
        review = private_raw(f"{pr_dir}/{review_rel(state)}")
        review = review.decode("utf-8") if review is not None else None
    else:
        local = workdir / "review.md"
        review = local.read_text(encoding="utf-8") if local.is_file() else None
    if review is None:
        raise Abort("record the blind review for the current head first (`record-blind`)")
    (workdir / "blind.md").write_text(phase_one(review) + "\n", encoding="utf-8")
    private = workdir / "private"
    private.mkdir(exist_ok=True)
    # Release the public reasoning only from the description the recorded
    # review saw. Records without a digest predate this check.
    recorded, _ = split_front_matter(review)
    info = pr_info(state["pr"])
    why, why_status = None, None
    if info["headRefOid"] != state["head"] or body_digest(info["body"]) != recorded.get("body_sha256"):
        why_status = ("the PR head or description differs from the one the recorded blind review saw; "
                      "its \"Why this approach\" is not released")
    else:
        _, why = split_why(info["body"] or "")
        if why:
            (private / "why.md").write_text(why + "\n", encoding="utf-8")
    rationale = private_raw(f"{pr_dir}/rationale.md") if full else None
    files = [p[len(pr_dir) + 1:] for p in private_list(pr_dir)] if full else []
    rationale_head = None
    if rationale is not None:
        (private / "rationale.md").write_bytes(rationale)
        match = re.search(rb"^head: (\w+)$", rationale, re.M)
        rationale_head = match.group(1).decode() if match else None
    state["opened_at"] = now()
    save_state(workdir, state)
    print(json.dumps({
        "rationale": str(private / "rationale.md") if rationale is not None else None,
        "why": str(private / "why.md") if why else None,
        "why_status": why_status,
        "rationale_head": rationale_head,
        "reviewed_head": state["head"],
        "files": [f for f in files if f != "rationale.md"],
    }, indent=2))


def cmd_fetch(args):
    workdir = Path(args.workdir)
    state = load_state(workdir)
    if not state.get("opened_at"):
        raise Abort("open the private context first (`open`)")
    data = private_raw(f"{state['prefix']}/{state['pr']}/{args.name}")
    if data is None:
        raise Abort(f"{args.name} not found")
    dest = workdir / "private" / args.name.removesuffix(".gz")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(gzip.decompress(data) if args.name.endswith(".gz") else data)
    print(str(dest))


def cmd_record_compare(args):
    workdir = Path(args.workdir)
    state = load_state(workdir)
    if not state.get("opened_at"):
        raise Abort("open the private context first (`open`)")
    compare = (workdir / "compare.md").read_text(encoding="utf-8").strip()
    if not compare:
        raise Abort("compare.md is empty")
    rel = review_rel(state)
    pr_dir = f"{state['prefix']}/{state['pr']}"
    with PrivateCheckout(pr_dir) as repo:
        target = repo.path(rel)
        recorded = target.read_text(encoding="utf-8")
        if "\n# Phase 2:" in recorded:
            raise Abort(f"a comparison is already recorded in {pr_dir}/{rel}")
        target.write_text(
            recorded.rstrip()
            + f"\n\n# Phase 2: comparison with rationale\n\n"
            f"Rationale opened at {state['opened_at']}.\n\n"
            + compare + "\n",
            encoding="utf-8",
        )
        commit = repo.commit_and_push(f"greptimedb pr {state['pr']}: comparison by {state['login']}", [rel])
    print(json.dumps({"status": "recorded", "commit": commit}))


def cmd_cleanup(args):
    remove_workdir(args.workdir)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--prefix", default="greptimedb",
                        help="top-level directory in the private repo (change only for testing)")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("access", help="print `full` or `none`").set_defaults(func=cmd_access)

    p = sub.add_parser("publish", help="redact and push rationale.md and sessions for a PR")
    p.add_argument("--pr", type=int, required=True)
    what = p.add_mutually_exclusive_group(required=True)
    what.add_argument("--rationale", help="full rationale; replaces any published one")
    what.add_argument("--revision", help="what changed in this round; appended to the published rationale")
    p.add_argument("--agent", choices=("claude", "codex", "opencode"), required=True,
                   help="the agent running this command; its current session is included")
    p.add_argument("--session", action="append", default=[], metavar="AGENT:ID",
                   help="extra session to include, e.g. codex:019a...")
    p.add_argument("--no-current-session", action="store_true")
    p.add_argument("--since", metavar="ISO8601",
                   help="drop session records before this time, e.g. 2026-10-12T05:40:00Z")
    p.add_argument("--max-string", type=int, default=4000,
                   help="truncate any string longer than this many characters (default 4000)")
    p.add_argument("--max-mb", type=float, default=20,
                   help="refuse to publish when compressed sessions exceed this size (default 20)")
    p.set_defaults(func=cmd_publish)

    p = sub.add_parser("prepare", help="create a review workdir for a PR")
    p.add_argument("--pr", type=int, required=True)
    p.add_argument("--incremental", action="store_true",
                   help="also write the diff since your last recorded blind review and that review")
    p.set_defaults(func=cmd_prepare)

    p = sub.add_parser("blind-run", help="run the blind reviewer in a credential-free subprocess")
    p.add_argument("--workdir", required=True)
    p.add_argument("--agent", choices=("claude", "codex", "opencode"), required=True)
    p.add_argument("--language", default="English", help="language of the blind review, e.g. Chinese")
    p.set_defaults(func=cmd_blind_run)

    p = sub.add_parser("record-blind", help="record <workdir>/blind.md before anything private is read")
    p.add_argument("--workdir", required=True)
    p.add_argument("--isolation", choices=ISOLATION_MODES, required=True)
    p.set_defaults(func=cmd_record_blind)

    p = sub.add_parser("open", help="release the rationale and the withheld section after the blind review is recorded")
    p.add_argument("--workdir", required=True)
    p.set_defaults(func=cmd_open)

    p = sub.add_parser("fetch", help="download one file listed by `open` (sessions are decompressed)")
    p.add_argument("--workdir", required=True)
    p.add_argument("--name", required=True, help="path relative to the PR directory, as listed by `open`")
    p.set_defaults(func=cmd_fetch)

    p = sub.add_parser("record-compare", help="append <workdir>/compare.md to the review file")
    p.add_argument("--workdir", required=True)
    p.set_defaults(func=cmd_record_compare)

    p = sub.add_parser("cleanup", help="remove a review workdir and its worktree")
    p.add_argument("--workdir", required=True)
    p.set_defaults(func=cmd_cleanup)

    args = parser.parse_args()
    try:
        args.func(args)
    except Abort as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
