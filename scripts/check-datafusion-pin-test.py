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


def write_manifest(root: Path, source: str) -> Path:
    path = root / "Cargo.toml"
    path.write_text(textwrap.dedent(source).lstrip(), encoding="utf-8")
    return path


def clean_env():
    return mock.patch.dict(
        os.environ,
        {
            "DATAFUSION_ALLOWED_BRANCHES": "",
            "DATAFUSION_REPO": "",
            "GITHUB_TOKEN": "",
        },
    )


class ExtractAndValidateTest(unittest.TestCase):
    def test_extracts_inline_table_with_and_without_dot_git(self):
        manifest = checker.tomllib.loads(
            textwrap.dedent(
                f"""
                [patch.crates-io]
                datafusion = {{ git = "{FORK_GIT}", rev = "{REV}" }}
                datafusion-common = {{ git = "{FORK}", rev = "{REV}" }}
                """
            ).lstrip()
        )

        pins = checker.extract_fork_pins(manifest, "GreptimeTeam/datafusion")

        self.assertEqual(len(pins), 2)
        self.assertEqual({pin.git for pin in pins}, {FORK, FORK_GIT})
        self.assertEqual(checker.validate_pins(pins), REV)

    def test_multiline_table_is_parsed(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = write_manifest(
                Path(temp_dir),
                f"""
                [patch.crates-io.datafusion]
                git = "{FORK_GIT}"
                rev = "{REV}"
                """,
            )
            with clean_env():
                with mock.patch.object(
                    checker, "fetch_compare_status", return_value="ahead"
                ):
                    with mock.patch("sys.stdout", io.StringIO()):
                        self.assertEqual(checker.main([str(path)]), 0)

    def test_no_fork_manifest_skips_without_network(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = write_manifest(
                Path(temp_dir),
                f"""
                [patch.crates-io]
                datafusion = {{ git = "https://github.com/apache/datafusion.git", rev = "{REV}" }}
                substrait = {{ git = "https://github.com/GreptimeTeam/substrait-rs.git", rev = "{OTHER_REV}" }}
                """,
            )
            stdout = io.StringIO()
            with clean_env():
                with mock.patch.object(checker, "fetch_compare_status") as fetch:
                    with mock.patch("sys.stdout", stdout):
                        code = checker.main([str(path)])
            self.assertEqual(code, 0)
            fetch.assert_not_called()
            self.assertIn("nothing to check", stdout.getvalue())


class InvalidPinTest(unittest.TestCase):
    def assert_main_fails(self, source):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = write_manifest(Path(temp_dir), source)
            stderr = io.StringIO()
            with clean_env():
                with mock.patch.object(checker, "fetch_compare_status") as fetch:
                    with mock.patch("sys.stdout", io.StringIO()):
                        with mock.patch("sys.stderr", stderr):
                            code = checker.main([str(path)])
            fetch.assert_not_called()
            self.assertEqual(code, 1)
            return stderr.getvalue()

    def test_missing_rev_fails(self):
        message = self.assert_main_fails(
            f"""
            [patch.crates-io]
            datafusion = {{ git = "{FORK_GIT}" }}
            """
        )
        self.assertIn("missing `rev`", message)

    def test_short_rev_fails(self):
        message = self.assert_main_fails(
            f"""
            [patch.crates-io]
            datafusion = {{ git = "{FORK_GIT}", rev = "{REV[:12]}" }}
            """
        )
        self.assertIn("40-character", message)

    def test_branch_only_pin_fails(self):
        message = self.assert_main_fails(
            f"""
            [patch.crates-io]
            datafusion = {{ git = "{FORK_GIT}", branch = "some-branch" }}
            """
        )
        self.assertIn("`branch` pins are not allowed", message)

    def test_tag_pin_fails(self):
        message = self.assert_main_fails(
            f"""
            [patch.crates-io]
            datafusion = {{ git = "{FORK_GIT}", rev = "{REV}", tag = "v55.1.0" }}
            """
        )
        self.assertIn("`tag` pins are not allowed", message)

    def test_mixed_revisions_fail(self):
        message = self.assert_main_fails(
            f"""
            [patch.crates-io]
            datafusion = {{ git = "{FORK_GIT}", rev = "{REV}" }}
            datafusion-common = {{ git = "{FORK}", rev = "{OTHER_REV}" }}
            """
        )
        self.assertIn("different revisions", message)
        self.assertIn(REV, message)
        self.assertIn(OTHER_REV, message)


class StatusTest(unittest.TestCase):
    def test_accepts_ahead_and_identical(self):
        for status in ("ahead", "identical"):
            reports = []
            matched = checker.find_matching_branch(
                REV,
                "GreptimeTeam/datafusion",
                ("allowed",),
                lambda repo, rev, branch, status=status: status,
                report=reports.append,
            )
            self.assertEqual(matched, "allowed")
            self.assertIn(f"PASS: {REV} is on allowed", reports)

    def test_rejects_behind_diverged_and_unknown_statuses(self):
        for status in ("behind", "diverged", "unexpected", "error:request-failed"):
            matched = checker.find_matching_branch(
                REV,
                "GreptimeTeam/datafusion",
                ("allowed",),
                lambda repo, rev, branch, status=status: status,
                report=lambda line: None,
            )
            self.assertIsNone(matched)

    def test_fetch_error_fails_closed(self):
        def failing_fetch(repo, rev, branch):
            raise checker.CompareError("boom")

        reports = []
        matched = checker.find_matching_branch(
            REV,
            "GreptimeTeam/datafusion",
            ("allowed",),
            failing_fetch,
            report=reports.append,
        )
        self.assertIsNone(matched)
        self.assertTrue(any("error:boom" in line for line in reports))

    def test_falls_through_to_later_allowed_branch(self):
        statuses = iter(["diverged", "ahead"])
        matched = checker.find_matching_branch(
            REV,
            "GreptimeTeam/datafusion",
            ("first", "second"),
            lambda repo, rev, branch: next(statuses),
            report=lambda line: None,
        )
        self.assertEqual(matched, "second")

    def test_compare_path_keeps_pin_before_branch(self):
        self.assertEqual(
            checker.compare_api_path("GreptimeTeam/datafusion", REV, "allowed-branch"),
            f"repos/GreptimeTeam/datafusion/compare/{REV}...allowed-branch",
        )


class FetchTest(unittest.TestCase):
    def test_token_fetch_uses_compare_api_url(self):
        response = io.BytesIO(json.dumps({"status": "ahead"}).encode())
        with mock.patch.object(
            checker.urllib.request, "urlopen", return_value=response
        ) as urlopen:
            status = checker.fetch_with_token(
                "GreptimeTeam/datafusion", REV, "allowed", "secret"
            )
        self.assertEqual(status, "ahead")
        request = urlopen.call_args.args[0]
        self.assertEqual(
            request.full_url,
            f"https://api.github.com/repos/GreptimeTeam/datafusion/compare/"
            f"{REV}...allowed",
        )
        self.assertEqual(request.get_header("Authorization"), "Bearer secret")

    def test_local_fetch_uses_gh_when_token_is_absent(self):
        completed = mock.Mock(
            returncode=0, stdout=json.dumps({"status": "identical"}), stderr=""
        )
        with clean_env():
            with mock.patch.object(checker.shutil, "which", return_value="/usr/bin/gh"):
                with mock.patch.object(
                    checker.subprocess, "run", return_value=completed
                ) as run:
                    status = checker.fetch_compare_status(
                        "GreptimeTeam/datafusion", REV, "allowed"
                    )
        self.assertEqual(status, "identical")
        self.assertEqual(
            run.call_args.args[0],
            [
                "/usr/bin/gh",
                "api",
                f"repos/GreptimeTeam/datafusion/compare/{REV}...allowed",
            ],
        )

    def test_missing_token_and_gh_fails_closed(self):
        with clean_env():
            with mock.patch.object(checker.shutil, "which", return_value=None):
                with self.assertRaises(checker.CompareError):
                    checker.fetch_compare_status(
                        "GreptimeTeam/datafusion", REV, "allowed"
                    )

    def test_compare_response_without_status_fails_closed(self):
        for body in ('{"message": "Not Found"}', "not json", "{}"):
            with self.assertRaises(checker.CompareError):
                checker.parse_compare_status(body)


class MainTest(unittest.TestCase):
    def test_passes_when_default_branch_contains_pin(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = write_manifest(
                Path(temp_dir),
                f"""
                [patch.crates-io]
                datafusion = {{ git = "{FORK_GIT}", rev = "{REV}" }}
                """,
            )
            stdout = io.StringIO()
            with clean_env():
                with mock.patch.object(
                    checker, "fetch_compare_status", return_value="ahead"
                ) as fetch:
                    with mock.patch("sys.stdout", stdout):
                        code = checker.main([str(path)])
            self.assertEqual(code, 0)
            fetch.assert_called_once_with(
                "GreptimeTeam/datafusion", REV, checker.DEFAULT_ALLOWED_BRANCHES
            )
            self.assertIn("PASS", stdout.getvalue())

    def test_fails_closed_when_branch_diverged(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = write_manifest(
                Path(temp_dir),
                f"""
                [patch.crates-io]
                datafusion = {{ git = "{FORK_GIT}", rev = "{REV}" }}
                """,
            )
            stderr = io.StringIO()
            with clean_env():
                with mock.patch.object(
                    checker, "fetch_compare_status", return_value="diverged"
                ):
                    with mock.patch("sys.stdout", io.StringIO()):
                        with mock.patch("sys.stderr", stderr):
                            code = checker.main([str(path)])
            self.assertEqual(code, 1)
            self.assertIn("not on any of", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
