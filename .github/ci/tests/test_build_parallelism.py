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

"""Tests for the advisory Cargo dependency report."""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CI_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CI_DIR))

from build_parallelism import compare, local_graph, report


class BuildParallelismTests(unittest.TestCase):
    def test_repeated_subtree_and_external_namesake(self):
        graph = local_graph(
            """0|cmd v1 (/repo/src/cmd)
1|bridge v1 (/repo/src/bridge)
2|servers v1 (/repo/src/servers)
3|metrics v1 (proc-macro) (/repo/src/metrics)
1|frontend v1 (/repo/src/frontend)
2|bridge v1 (/repo/src/bridge) (*)
1|datanode v1 (/repo/src/datanode)
2|servers v2 (https://example.org/servers)
""",
            Path("/repo"),
        )
        self.assertEqual({"metrics"}, graph["servers"])
        self.assertEqual(set(), graph["datanode"])
        base = {**graph, "frontend": set()}
        self.assertIn(("frontend", "bridge", "servers"), compare(base, graph))

    def test_new_crate_links_existing_independent_crates(self):
        base = {"a": set(), "b": set()}
        head = {"a": {"new"}, "new": {"b"}, "b": set()}
        self.assertEqual([("a", "new", "b")], compare(base, head))

    def test_existing_or_reversed_order_is_not_new_serialization(self):
        base = {"a": {"b"}, "b": {"c"}, "c": set()}
        self.assertEqual([], compare(base, {**base, "a": {"c"}}))
        self.assertEqual([], compare(base, {"a": set(), "c": {"a"}}))

    def test_only_new_dependency_is_reported(self):
        base = {"cli": set(), "standalone": set()}
        head = {**base, "cli": {"standalone"}}
        self.assertEqual([("cli", "standalone")], compare(base, head))
        self.assertEqual([], compare(head, head))

    def test_invalid_input_is_not_a_clean_report(self):
        for tree in ("", "0|cmd v1 (/repo/cmd)\n2|child v1 (/repo/child)", "unknown"):
            with self.subTest(tree=tree), self.assertRaises(ValueError):
                local_graph(tree, Path("/repo"))

    def test_output_is_bounded(self):
        summary = report([("source", str(n)) for n in range(23)])
        self.assertIn("3 more pairs omitted", summary)
        self.assertEqual(20, summary.count("source -> "))

    def test_unchanged_graph_has_no_warning(self):
        graph = {"cmd": {"frontend"}, "frontend": {"servers-api"}, "servers-api": set()}
        self.assertEqual([], compare(graph, graph))

    def test_shortest_dependency_path(self):
        base = {"a": set(), "b": set()}
        head = {"a": {"b", "helper"}, "helper": {"b"}, "b": set()}
        self.assertEqual([("a", "b")], compare(base, head))

    def test_warning_exits_successfully(self):
        # Promote a dev dependency to a normal one in a real offline workspace.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("base", "head"):
                workspace = root / name
                workspace.mkdir()
                (workspace / "Cargo.toml").write_text(
                    '[workspace]\nmembers = ["cmd", "cli", "standalone"]\nresolver = "2"\n'
                )
                for package in ("cmd", "cli", "standalone"):
                    crate = workspace / package
                    (crate / "src").mkdir(parents=True)
                    (crate / "src/lib.rs").touch()
                    manifest = f'[package]\nname = "{package}"\nversion = "1.0.0"\nedition = "2021"\n'
                    if package == "cmd":
                        manifest += '[dependencies]\ncli.path = "../cli"\nstandalone.path = "../standalone"\n'
                    if package == "cli":
                        kind = "dev-dependencies" if name == "base" else "dependencies"
                        manifest += f'[{kind}]\nstandalone.path = "../standalone"\n'
                    (crate / "Cargo.toml").write_text(manifest)
                subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=workspace, check=True)

            for base, candidate, warning in [
                ("base", "base", False),
                ("base", "head", True),
                ("head", "head", False),
                ("head", "base", False),
            ]:
                with self.subTest(base=base, candidate=candidate):
                    summary = root / f"{base}-{candidate}.md"
                    result = subprocess.run(
                        [sys.executable, CI_DIR / "build_parallelism.py", root / base, root / candidate],
                        env={
                            **os.environ,
                            "GITHUB_STEP_SUMMARY": str(summary),
                            "CARGO_NET_OFFLINE": "true",
                        },
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(0, result.returncode, result.stderr)
                    self.assertEqual(warning, "::warning::" in result.stdout)
                    self.assertEqual(warning, "cli -> standalone" in summary.read_text())


if __name__ == "__main__":
    unittest.main()
