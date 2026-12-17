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

"""Report new ordering constraints between local crates in the cmd build."""

import os
import subprocess
import sys
from collections import deque
from pathlib import Path


# These paths were removed to let Cargo start the source crate earlier (#11274).
PROTECTED = {
    ("frontend", "servers"),
    ("datanode", "servers"),
    ("servers", "metric-engine"),
    ("servers", "mito2"),
    ("common-function", "catalog"),
    ("cli", "standalone"),
    ("meta-client", "common-options"),
}


def local_graph(tree, root):
    """Read local edges, including repeated (*) nodes whose children appear earlier."""
    graph = {}
    stack = []
    for line in tree.splitlines():
        depth, package = line.split("|", 1)
        depth = int(depth)
        if depth > len(stack):
            raise ValueError("Missing parent in cargo tree")
        del stack[depth:]
        # Registry and git packages can have the same name as a local crate.
        name = package.split()[0] if f" ({root}/" in package else None
        if name:
            graph.setdefault(name, set())
            if stack and stack[-1]:
                graph[stack[-1]].add(name)
        stack.append(name)
    if "cmd" not in graph:
        raise ValueError("Expected a local cmd package in cargo tree")
    return graph


def load_graph(root):
    tree = subprocess.check_output(
        [
            "cargo", "tree", "--locked", "-p", "cmd", "-e", "normal",
            "--prefix", "depth", "--format", "|{p}",
        ],
        cwd=root,
        text=True,
    )
    return local_graph(tree, root.resolve())


def paths(graph):
    """Keep one shortest path per ordered pair, including transitive dependencies."""
    result = {}
    for source in graph:
        queue = deque([(source,)])
        seen = {source}
        while queue:
            path = queue.popleft()
            for target in sorted(graph[path[-1]] - seen):
                seen.add(target)
                result[source, target] = path + (target,)
                queue.append(result[source, target])
    return result


def compare(base, candidate):
    before = paths(base)
    after = paths(candidate)
    protected = sorted(PROTECTED.intersection(after))
    # A new crate has no prior scheduling relationship to compare.
    added = [
        (a, b)
        for a, b in after
        if a in base
        and b in base
        and (a, b) not in PROTECTED
        and (a, b) not in before
        and (b, a) not in before
    ]
    added.sort(key=lambda pair: (len(after[pair]), pair))
    return [after[pair] for pair in protected], [after[pair] for pair in added]


def report(protected, added):
    lines = [
        "## Build parallelism",
        "",
        "Normal dependencies of `cmd` with default features. "
        "Arrows point from a crate to its dependency. Build time was not measured.",
    ]
    for title, group in [
        ("Previously removed paths", protected),
        ("Previously independent crate pairs", added),
    ]:
        if not group:
            continue
        lines.extend(["", f"### {title} ({len(group)})", ""])
        for path in group[:20]:
            lines.append("- `" + " -> ".join(path) + "`")
        if len(group) > 20:
            lines.append(f"- {len(group) - 20} more pairs omitted.")
    if not protected and not added:
        lines.extend(["", "No new dependency paths between previously independent crates."])
    return "\n".join(lines)


if __name__ == "__main__":
    base, candidate = map(Path, sys.argv[1:])
    protected, added = compare(load_graph(base), load_graph(candidate))
    summary = report(protected, added)
    print(summary)
    if protected or added:
        print(
            f"::warning::Build parallelism: {len(protected)} previously removed paths, "
            f"{len(added)} other pairs that can no longer build independently. See the job summary."
        )
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as output:
            print(summary, file=output)
