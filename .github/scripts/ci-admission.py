#!/usr/bin/env python3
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

"""Decide whether a ready pull request may start expensive CI.

Reads live state instead of the event payload, which a re-run would replay.
Policy: .github/heavy-ci.md.
"""
import json
import os
import sys
import urllib.request

BROKEN_LABEL = "main-broken"
BYPASS_LABEL = "ci:admit"

STATE_QUERY = """
query($owner: String!, $repo: String!, $number: Int!, $broken: [String!]) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      state isDraft baseRefName
      author { login __typename }
      labels(first: 100) { nodes { name } }
      closingIssuesReferences(first: 50) { nodes { id } }
      latestOpinionatedReviews(first: 100, writersOnly: true) { nodes { state } }
    }
    issues(first: 20, states: OPEN, labels: $broken) { nodes { id url assignees(first: 20) { nodes { login } } } }
  }
}"""

OPEN_PRS_QUERY = """
query($owner: String!, $repo: String!, $cursor: String) {
  repository(owner: $owner, name: $repo) {
    pullRequests(first: 100, after: $cursor, states: OPEN) {
      pageInfo { hasNextPage endCursor }
      nodes { number isDraft author { login } }
    }
  }
}"""


def graphql(query, **variables):
    owner, repo = os.environ["GITHUB_REPOSITORY"].split("/")
    request = urllib.request.Request(
        os.environ["GITHUB_GRAPHQL_URL"],
        data=json.dumps(
            {"query": query, "variables": {"owner": owner, "repo": repo, **variables}}
        ).encode(),
        headers={"Authorization": "Bearer " + os.environ["GITHUB_TOKEN"]},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        body = json.load(response)
    if body.get("errors"):
        raise RuntimeError(body["errors"])
    return body["data"]["repository"]


def ready_prs(author):
    numbers, cursor = [], None
    while True:
        page = graphql(OPEN_PRS_QUERY, cursor=cursor)["pullRequests"]
        numbers += [
            pr["number"]
            for pr in page["nodes"]
            if not pr["isDraft"] and (pr["author"] or {}).get("login") == author
        ]
        if not page["pageInfo"]["hasNextPage"]:
            return sorted(numbers)
        cursor = page["pageInfo"]["endCursor"]


def approved(pr):
    # reviewDecision is null while a review thread is unresolved, even on an
    # approved PR, so read the reviews themselves.
    states = {review["state"] for review in pr["latestOpinionatedReviews"]["nodes"]}
    return "APPROVED" in states and "CHANGES_REQUESTED" not in states


def rejection(number, limit):
    """Return why the pull request may not run, or None to admit it."""
    state = graphql(STATE_QUERY, number=number, broken=[BROKEN_LABEL])
    pr = state["pullRequest"]
    labels = {label["name"] for label in pr["labels"]["nodes"]}
    if pr["state"] != "OPEN" or pr["isDraft"] or BYPASS_LABEL in labels:
        return None

    broken = state["issues"]["nodes"]
    # Numbers are not enough: a PR can close an issue in another repository.
    fixes = {issue["id"] for issue in pr["closingIssuesReferences"]["nodes"]}
    if any(issue["id"] in fixes for issue in broken):
        return None

    author = pr["author"] or {}
    owned = [
        issue["url"]
        for issue in broken
        if author.get("login") in {user["login"] for user in issue["assignees"]["nodes"]}
    ]
    # A release branch does not contain the breakage.
    if owned and pr["baseRefName"] == "main":
        return (
            f"the author is assigned to a breakage of main: {', '.join(owned)}. After the issue "
            "is closed, convert the PR to draft and mark it ready again; a re-run would test the "
            "old, broken main. A PR that fixes or reverts the breakage must link the issue with "
            "`Closes #N`."
        )

    if limit <= 0 or approved(pr) or author.get("__typename") != "User":
        return None
    if number in ready_prs(author["login"])[:limit]:
        return None
    return (
        f"the author has more than {limit} ready PRs, and CI runs for the {limit} oldest. "
        "Merge, close, or convert one of those to draft, then re-run the failed jobs."
    )


def main():
    try:
        reason = rejection(int(os.environ["PR_NUMBER"]), int(os.environ["MAX_READY_PRS"]))
    except Exception as error:  # Admission saves runners; it is not a quality gate.
        print(f"::warning title=CI admission::Check failed, admitting the PR: {error!r}")
        return 0
    if reason:
        print(f"::error title=CI admission::CI did not start because {reason}")
        return 1
    print("Admitted.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
