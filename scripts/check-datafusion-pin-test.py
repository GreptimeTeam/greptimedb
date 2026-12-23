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

import importlib.util
import io
import json
import os
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest import mock

SCRIPT_PATH = Path(__file__).resolve().parent / "check-datafusion-pin.py"

spec = importlib.util.spec_from_file_location("check_datafusion_pin", SCRIPT_PATH)
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)

REV = "cc5534492d5408831395609cdafb6520c7d514b7"
OTHER_REV = "1a30dcbfc215923ed8de0e80d8d9dbe1fc7917b6"
FORK = "https://github.com/GreptimeTeam/datafusion"
FORK_GIT = f"{FORK}.git"
PATCH = "[patch.crates-io]\ndatafusion = "
TOPIC_PIN = f'{{ git = "{FORK_GIT}", branch = "topic" }}'


def run_cli(source, fetch="ahead", env=None):
    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / "Cargo.toml"
        path.write_text(textwrap.dedent(source).lstrip(), encoding="utf-8")
        stdout, stderr = io.StringIO(), io.StringIO()
        environ = {"DATAFUSION_ALLOWED_BRANCHES": "", "DATAFUSION_REPO": "", "GITHUB_TOKEN": ""}
        environ.update(env or {})
        with mock.patch.dict(os.environ, environ):
            if callable(fetch):
                patcher = mock.patch.object(checker, "fetch_compare_status", side_effect=fetch)
            else:
                patcher = mock.patch.object(checker, "fetch_compare_status", return_value=fetch)
            with patcher as mocked, mock.patch("sys.stdout", stdout), mock.patch("sys.stderr", stderr):
                code = checker.main([str(path)])
        return code, stdout.getvalue(), stderr.getvalue(), mocked


PIN_ERROR_CASES = [
    ("missing-rev", PATCH + f'{{ git = "{FORK_GIT}" }}', "patch.crates-io.datafusion: missing `rev`"),
    ("short-rev", PATCH + f'{{ git = "{FORK_GIT}", rev = "{REV[:12]}" }}', "patch.crates-io.datafusion: `rev` must be a full 40-character commit hash"),
    ("branch-only", PATCH + TOPIC_PIN, "patch.crates-io.datafusion: `branch` pins are not allowed"),
    ("branch-https-port", PATCH + '{ git = "https://github.com:443/GreptimeTeam/datafusion.git", branch = "topic" }', "patch.crates-io.datafusion: `branch` pins are not allowed"),
    ("branch-ssh", PATCH + '{ git = "ssh://git@github.com/GreptimeTeam/datafusion.git", branch = "topic" }', "patch.crates-io.datafusion: `branch` pins are not allowed"),
    ("branch-dot-segment", PATCH + '{ git = "https://github.com/GreptimeTeam/./datafusion.git", branch = "topic" }', "patch.crates-io.datafusion: `branch` pins are not allowed"),
    ("branch-trailing-space", PATCH + '{ git = "https://github.com/GreptimeTeam/datafusion.git ", branch = "topic" }', "patch.crates-io.datafusion: `branch` pins are not allowed"),
    ("tag", PATCH + f'{{ git = "{FORK_GIT}", rev = "{REV}", tag = "v1" }}', "patch.crates-io.datafusion: `tag` pins are not allowed"),
    ("mixed-revisions", PATCH + f'{{ git = "{FORK_GIT}", rev = "{REV}" }}\ndatafusion-common = {{ git = "{FORK}", rev = "{OTHER_REV}" }}', "2 different revisions are pinned"),
]
for table in ("dependencies", "dev-dependencies", "build-dependencies", "dev_dependencies", "build_dependencies"):
    PIN_ERROR_CASES.append((f"table-{table}", f"[{table}]\ndatafusion = {TOPIC_PIN}", f"{table}.datafusion: `branch` pins are not allowed"))
PIN_ERROR_CASES += [
    ("workspace-dependencies", f"[workspace.dependencies]\ndatafusion = {TOPIC_PIN}", "workspace.dependencies.datafusion: `branch` pins are not allowed"),
    ("target-dependencies", f"[target.'cfg(unix)'.dependencies]\ndatafusion = {TOPIC_PIN}", "target.cfg(unix).dependencies.datafusion: `branch` pins are not allowed"),
    ("patch-table", f'[patch.crates-io.datafusion]\ngit = "{FORK_GIT}"\nbranch = "topic"', "patch.crates-io.datafusion: `branch` pins are not allowed"),
    ("replace-table", f'[replace]\n"datafusion:55.1.0" = {TOPIC_PIN}', "replace.datafusion:55.1.0: `branch` pins are not allowed"),
]

VALID_CASES = [
    ("inline-patch", PATCH + f'{{ git = "{FORK_GIT}", rev = "{REV}" }}', "PASS", True),
    ("multiline-patch", f'[patch.crates-io.datafusion]\ngit = "{FORK}"\nrev = "{REV}"', "PASS", True),
    ("metadata-ignored", f'[workspace.metadata.example]\ndatafusion = {{ git = "{FORK_GIT}" }}', "nothing to check", False),
    ("metadata-with-pin", PATCH + f'{{ git = "{FORK}", rev = "{REV}" }}\n[workspace.metadata.example]\ndatafusion = {TOPIC_PIN}', "PASS", True),
    ("no-fork", f'[patch.crates-io]\nsubstrait = {{ git = "https://github.com/GreptimeTeam/substrait-rs.git", rev = "{OTHER_REV}" }}', "nothing to check", False),
]


class PinTest(unittest.TestCase):
    def test_invalid_pins_fail_with_diagnostics_and_no_network(self):
        for label, source, expected in PIN_ERROR_CASES:
            with self.subTest(label=label):
                code, _, err, fetch = run_cli(source)
                self.assertEqual(code, 1)
                self.assertIn(expected, err)
                fetch.assert_not_called()

    def test_valid_and_skipped_manifests(self):
        for label, source, output, fetched in VALID_CASES:
            with self.subTest(label=label):
                code, out, err, fetch = run_cli(source)
                self.assertEqual(code, 0)
                self.assertIn(output, out + err)
                if fetched:
                    fetch.assert_called_once_with("GreptimeTeam/datafusion", REV, checker.DEFAULT_ALLOWED_BRANCHES)
                else:
                    fetch.assert_not_called()


class StatusTest(unittest.TestCase):
    MANIFEST = PATCH + f'{{ git = "{FORK_GIT}", rev = "{REV}" }}'

    def test_statuses(self):
        def fail(repo, rev, branch):
            raise checker.CompareError("boom")

        cases = [
            ("ahead", "ahead", 0, "PASS"),
            ("identical", "identical", 0, "PASS"),
            ("behind", "behind", 1, "does not contain"),
            ("diverged", "diverged", 1, "have diverged"),
            ("unknown", "mystery", 1, "mystery"),
            ("error", fail, 1, "error:boom"),
        ]
        for label, fetch, expected, message in cases:
            with self.subTest(label=label):
                code, out, err, _ = run_cli(self.MANIFEST, fetch=fetch)
                self.assertEqual(code, expected)
                self.assertIn(message, out + err)
                if expected:
                    self.assertIn("not on any of", err)

    def test_retries_later_allowed_branch(self):
        calls = []

        def fetch(repo, rev, branch):
            calls.append(branch)
            return "diverged" if branch == "first" else "ahead"

        code, out, _, _ = run_cli(self.MANIFEST, fetch=fetch, env={"DATAFUSION_ALLOWED_BRANCHES": "first, second"})
        self.assertEqual(code, 0)
        self.assertEqual(calls, ["first", "second"])
        self.assertIn("PASS", out)


class TransportTest(unittest.TestCase):
    def test_token_fetch_uses_compare_api(self):
        response = io.BytesIO(json.dumps({"status": "ahead"}).encode())
        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "secret"}), mock.patch.object(
            checker.urllib.request, "urlopen", return_value=response
        ) as urlopen, mock.patch.object(checker.shutil, "which", return_value=None):
            status = checker.fetch_compare_status("GreptimeTeam/datafusion", REV, "allowed")
        self.assertEqual(status, "ahead")
        request = urlopen.call_args.args[0]
        self.assertEqual(
            request.full_url,
            f"https://api.github.com/repos/GreptimeTeam/datafusion/compare/{REV}...allowed",
        )
        self.assertEqual(request.get_header("Authorization"), "Bearer secret")

    def test_gh_fetch_without_token(self):
        completed = mock.Mock(returncode=0, stdout=json.dumps({"status": "identical"}), stderr="")
        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": ""}), mock.patch.object(
            checker.shutil, "which", return_value="/usr/bin/gh"
        ), mock.patch.object(checker.subprocess, "run", return_value=completed) as run:
            status = checker.fetch_compare_status("GreptimeTeam/datafusion", REV, "allowed")
        self.assertEqual(status, "identical")
        self.assertEqual(
            run.call_args.args[0],
            ["/usr/bin/gh", "api", f"repos/GreptimeTeam/datafusion/compare/{REV}...allowed"],
        )

    def test_missing_transport_and_bad_response_fail_closed(self):
        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": ""}), mock.patch.object(
            checker.shutil, "which", return_value=None
        ):
            with self.assertRaises(checker.CompareError):
                checker.fetch_compare_status("GreptimeTeam/datafusion", REV, "allowed")
        for body in ('{"message": "Not Found"}', "not json", "{}"):
            with self.subTest(body=body):
                with self.assertRaises(checker.CompareError):
                    checker.parse_compare_status(body)


if __name__ == "__main__":
    unittest.main()
