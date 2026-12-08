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

"""Run with `python3 -m unittest discover -s .agents/review-context`."""

import contextlib
import io
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import review_context as rc


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


class TempDir(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)


class CommitAndPushTest(TempDir):
    def setUp(self):
        super().setUp()
        seed = self.tmp / "seed"
        seed.mkdir()
        git(seed, "init", "--quiet", "-b", "main")
        self._identity(seed)
        (seed / "pr").mkdir()
        (seed / "pr" / "rationale.md").write_text("initial\n")
        git(seed, "add", ".")
        git(seed, "commit", "--quiet", "-m", "seed")
        git(self.tmp, "clone", "--quiet", "--bare", str(seed), "origin.git")

    def _identity(self, repo):
        git(repo, "config", "user.name", "t")
        git(repo, "config", "user.email", "t@example.com")

    def checkout(self, name):
        repo = self.tmp / name
        git(self.tmp, "clone", "--quiet", str(self.tmp / "origin.git"), name)
        self._identity(repo)
        co = rc.PrivateCheckout.__new__(rc.PrivateCheckout)
        co.pr_dir, co.dir, co.branch = "pr", repo, "main"
        return co

    def upstream(self, path):
        return git(self.tmp / "origin.git", "show", f"main:{path}")

    def test_concurrent_append_to_same_file_aborts(self):
        a, b = self.checkout("a"), self.checkout("b")
        a.path("rationale.md").write_text("initial\nrevision A\n")
        self.assertIsNotNone(a.commit_and_push("a", ["rationale.md"]))
        b.path("rationale.md").write_text("initial\nrevision B\n")
        with self.assertRaises(rc.Abort):
            b.commit_and_push("b", ["rationale.md"])
        self.assertEqual(self.upstream("pr/rationale.md"), "initial\nrevision A\n")

    def test_append_derived_before_clone_aborts_when_file_changed(self):
        read_before_clone = b"initial\n"
        a = self.checkout("a")
        a.path("rationale.md").write_text("initial\nrevision A\n")
        a.commit_and_push("a", ["rationale.md"])
        b = self.checkout("b")
        b.path("rationale.md").write_text("initial\nrevision B\n")
        with self.assertRaises(rc.Abort):
            b.commit_and_push("b", ["rationale.md"], expect={"rationale.md": b.blob_of(read_before_clone)})
        self.assertEqual(self.upstream("pr/rationale.md"), "initial\nrevision A\n")

    def test_concurrent_write_to_other_file_is_rebuilt_on_new_tip(self):
        a, b = self.checkout("a"), self.checkout("b")
        a.path("reviews/x.md").parent.mkdir()
        a.path("reviews/x.md").write_text("x\n")
        a.commit_and_push("a", ["reviews/x.md"])
        b.path("reviews/y.md").parent.mkdir()
        b.path("reviews/y.md").write_text("y\n")
        self.assertIsNotNone(b.commit_and_push("b", ["reviews/y.md"]))
        self.assertEqual(self.upstream("pr/reviews/x.md"), "x\n")
        self.assertEqual(self.upstream("pr/reviews/y.md"), "y\n")


class PrepareTest(TempDir):
    def test_workdir_is_owner_only(self):
        info = {"number": 1, "headRefOid": "c" * 40, "baseRefOid": "d" * 40, "title": "t", "body": ""}
        old_umask = os.umask(0o022)
        try:
            with mock.patch.object(rc, "REVIEW_ROOT", self.tmp), \
                 mock.patch.object(rc, "pr_info", return_value=info), \
                 mock.patch.object(rc, "run", side_effect=rc.Abort("stop after mkdir")):
                with self.assertRaises(rc.Abort):
                    rc.cmd_prepare(mock.Mock(pr=1, incremental=False, prefix="p"))
        finally:
            os.umask(old_umask)
        self.assertEqual((self.tmp / "1" / "ccccccc").stat().st_mode & 0o777, 0o700)


class RemoveWorkdirTest(TempDir):
    def test_refuses_directory_not_created_by_prepare(self):
        (self.tmp / "keep").write_text("data")
        with self.assertRaises(rc.Abort):
            rc.remove_workdir(self.tmp)
        self.assertTrue((self.tmp / "keep").exists())


class CodexLoginCopyTest(TempDir):
    def test_copy_is_owner_only(self):
        real = self.tmp / "codex"
        real.mkdir()
        (real / "auth.json").write_text("{}")
        workdir = self.tmp / "w"
        old_umask = os.umask(0o022)
        try:
            with mock.patch.dict(os.environ, {"CODEX_HOME": str(real)}):
                env = rc.credential_free_env(workdir, "codex")
        finally:
            os.umask(old_umask)
        copy = Path(env["CODEX_HOME"])
        self.assertEqual(copy.stat().st_mode & 0o777, 0o700)
        self.assertEqual((copy / "auth.json").stat().st_mode & 0o777, 0o600)


class OpenTest(TempDir):
    HEAD = "a" * 40
    SEEN = "### Why this approach\n\nseen by the blind review\n"
    EDITED = "### Why this approach\n\nedited afterwards\n"

    def open(self, mode, current_head, current_body):
        # State as written by a `prepare` rerun after the edit: it already
        # carries the current digest, so only the record can tell.
        rc.save_state(self.tmp, {"pr": 1, "head": self.HEAD, "mode": mode, "login": "me", "prefix": "p",
                                 "body_sha256": rc.body_digest(current_body)})
        record = (f"---\npr: 1\nhead: {self.HEAD}\nbody_sha256: {rc.body_digest(self.SEEN)}\n---\n\n"
                  "# Phase 1: blind review\n\nx\n")
        if mode != "full":
            (self.tmp / "review.md").write_text(record)
        with mock.patch.object(rc, "private_raw", side_effect=[record.encode(), None]), \
             mock.patch.object(rc, "private_list", return_value=[]), \
             mock.patch.object(rc, "pr_info", return_value={"headRefOid": current_head, "body": current_body}):
            with contextlib.redirect_stdout(io.StringIO()):
                rc.cmd_open(mock.Mock(workdir=str(self.tmp)))
        why = self.tmp / "private" / "why.md"
        return why.read_text() if why.exists() else None

    def test_releases_the_section_the_recorded_review_saw(self):
        for mode in ("full", "blind-only"):
            self.assertEqual(self.open(mode, self.HEAD, self.SEEN), "seen by the blind review\n")

    def test_withholds_after_a_description_edit_or_new_head(self):
        for mode in ("full", "blind-only"):
            self.assertIsNone(self.open(mode, self.HEAD, self.EDITED))
            self.assertIsNone(self.open(mode, "b" * 40, self.SEEN))


class SessionTest(TempDir):
    def write(self, lines):
        path = self.tmp / "s.jsonl"
        path.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
        return path

    def test_since_cuts_by_position_including_undated_records(self):
        path = self.write([
            json.dumps({"type": "session-owner", "secret": "early-undated"}),
            json.dumps({"type": "user", "timestamp": "2026-01-01T00:00:00Z", "text": "early"}),
            "not json early",
            json.dumps({"type": "user", "timestamp": "2026-02-01T00:00:00Z", "text": "late"}),
            json.dumps({"type": "session-owner", "secret": "late-undated"}),
        ])
        rc.compact_session(path, "claude", datetime(2026, 1, 15, tzinfo=timezone.utc))
        text = path.read_text(encoding="utf-8")
        self.assertNotIn("early", text)
        self.assertIn("late-undated", text)

    def test_since_rejects_unparseable_timestamp_before_cutoff(self):
        path = self.write([json.dumps({"type": "user", "timestamp": "yesterday"})])
        with self.assertRaises(rc.Abort):
            rc.compact_session(path, "claude", datetime(2026, 1, 15, tzinfo=timezone.utc))

    def test_line_separator_inside_string_keeps_jsonl_valid(self):
        path = self.write([json.dumps({"type": "user", "text": "a\u2028b"})])
        rc.compact_session(path, "claude", None)
        rc.truncate_session(path, 4000)
        records = [json.loads(line) for line in path.read_text(encoding="utf-8").split("\n") if line]
        self.assertEqual(records, [{"type": "user", "text": "a\u2028b"}])

    def test_redaction_line_numbers_follow_lf_only(self):
        path = self.write(["intro\u2028more", "token=SECRETVALUE"])
        finding = {"File": str(path), "Secret": "SECRETVALUE", "Match": "token=SECRETVALUE",
                   "RuleID": "r", "StartLine": 2, "EndLine": 2}
        self.assertEqual(len(rc.redact_once(self.tmp, [finding])), 1)
        self.assertNotIn("SECRETVALUE", path.read_text(encoding="utf-8"))


class SplitWhyTest(unittest.TestCase):
    def test_removes_section_up_to_next_heading(self):
        body = "### Change\n\nc\n\n### Why this approach\n\nbecause\n\n## PR Checklist\n\n- [ ] x\n"
        for newline in ("\n", "\r\n"):
            rest, why = rc.split_why(body.replace("\n", newline))
            self.assertEqual(why, "because")
            self.assertNotIn("because", rest)
            self.assertIn("## PR Checklist", rest)


if __name__ == "__main__":
    unittest.main()
