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

import contextlib
import importlib.util
import io
import os
import re
import unittest
from pathlib import Path
from unittest import mock

GITHUB = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("ci_admission", GITHUB / "scripts/ci-admission.py")
admission = importlib.util.module_from_spec(spec)
spec.loader.exec_module(admission)


class CiAdmissionTest(unittest.TestCase):
    def run_check(self, number=30, limit="2", ready=(10, 20, 30), broken=(), owners=("dev",), fixes=(), labels=(),
                  reviews=(), error=None, **pr):
        state = {
            "pullRequest": {
                "state": "OPEN", "isDraft": False, "baseRefName": "main",
                "author": {"login": "dev", "__typename": "User"},
                "labels": {"nodes": [{"name": name} for name in labels]},
                "closingIssuesReferences": {"nodes": [{"id": n, "number": 7} for n in fixes]},
                "latestOpinionatedReviews": {"nodes": [{"state": state} for state in reviews]},
                **pr,
            },
            "issues": {"nodes": [{"id": n, "number": 7, "url": f"https://example/{n}",
                                  "assignees": {"nodes": [{"login": login} for login in owners]}}
                                 for n in broken]},
        }
        # Two pages, plus a draft and another author's PR that must not count.
        nodes = [{"number": n, "isDraft": False, "author": {"login": "dev"}} for n in ready]
        nodes += [{"number": 1, "isDraft": True, "author": {"login": "dev"}},
                  {"number": 2, "isDraft": False, "author": None}]
        pages = {
            None: {"pageInfo": {"hasNextPage": True, "endCursor": "next"}, "nodes": nodes[::2]},
            "next": {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": nodes[1::2]},
        }

        def graphql(query, **variables):
            if error:
                raise error
            if query is admission.STATE_QUERY:
                return state
            return {"pullRequests": pages[variables["cursor"]]}

        env = {"PR_NUMBER": str(number), "MAX_READY_PRS": limit}
        output = io.StringIO()
        with mock.patch.object(admission, "graphql", graphql), mock.patch.dict(os.environ, env), \
                contextlib.redirect_stdout(output):
            return admission.main(), output.getvalue()

    def test_limit_admits_only_the_oldest_ready_prs(self):
        self.assertEqual(self.run_check(number=20)[0], 0)
        code, output = self.run_check(number=30)
        self.assertEqual(code, 1)
        self.assertIn("more than 2 ready PRs", output)
        self.assertEqual(self.run_check(ready=(20, 30))[0], 0)

    def test_limit_exemptions(self):
        self.assertEqual(self.run_check(limit="0")[0], 0)
        self.assertEqual(self.run_check(reviews=["APPROVED"])[0], 0)
        self.assertEqual(self.run_check(reviews=["APPROVED", "CHANGES_REQUESTED"])[0], 1)
        self.assertEqual(self.run_check(labels=["ci:admit"])[0], 0)
        self.assertEqual(self.run_check(author={"login": "app", "__typename": "Bot"})[0], 0)

    def test_broken_main_blocks_its_owner_except_for_the_fix(self):
        code, output = self.run_check(number=10, limit="0", broken=[7], reviews=["APPROVED"])
        self.assertEqual(code, 1)
        self.assertIn("https://example/7", output)
        for owners in ([], ["other"]):
            self.assertEqual(self.run_check(number=10, broken=[7], owners=owners)[0], 0)
        self.assertEqual(self.run_check(number=10, broken=[7], owners=["other", "dev"])[0], 1)
        # Same number, but an issue in another repository.
        self.assertEqual(self.run_check(number=10, broken=[7], fixes=[8])[0], 1)
        # The fix runs even when its author is over the limit.
        self.assertEqual(self.run_check(number=30, broken=[7], fixes=[7])[0], 0)
        self.assertEqual(self.run_check(broken=[7], labels=["ci:admit"])[0], 0)
        self.assertEqual(self.run_check(broken=[7], isDraft=True)[0], 0)
        self.assertEqual(self.run_check(number=10, broken=[7], baseRefName="release/v1.3")[0], 0)

    def test_lookup_failure_admits_with_a_warning(self):
        code, output = self.run_check(broken=[7], error=OSError("unavailable"))
        self.assertEqual(code, 0)
        self.assertIn("::warning", output)

    def test_required_script_jobs_run_admission_themselves(self):
        # In a separate job, a rejection would skip the required job, and GitHub
        # counts a skipped job as passed.
        for name in ("rust", "integration", "checks"):
            text = (GITHUB / f"workflows/{name}.yml").read_text(encoding="utf-8")
            job = re.search(r"^  github-script-tests:\n(.*?)(?=^  \S)", text, re.M | re.S)[1]
            self.assertRegex(job, r"if: \$\{\{ github.event_name == 'pull_request' \}\}\n.*\n?"
                                  r"(?s:.*)run: python3 .github/scripts/ci-admission.py")
            self.assertNotIn("continue-on-error", job)
            self.assertLess(job.index("ci-admission.py"), job.index("actions/github-script-tests"))


if __name__ == "__main__":
    unittest.main()
