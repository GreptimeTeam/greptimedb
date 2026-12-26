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

"""Expand the JSON2 lifecycle literal batches into an independent case file."""

import argparse
import json
import re
import urllib.parse
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib


CASE = Path(__file__).with_name("case.toml")
ROWS_PER_BATCH = 15_000
BATCHES = 4


def expand_case():
    text = CASE.read_text(encoding="utf-8")
    case = tomllib.loads(text)
    scenario = case["scenario"]
    layout = scenario["layout"]
    table = scenario["tables"][0]
    queries = scenario["queries"]
    expected_layout = {
        "rows_per_sst": BATCHES * ROWS_PER_BATCH,
        "sst_count": 1,
        "series_count": 16,
        "series_layout": "round_robin",
        "start_unix_nanos": 1_704_067_200_000_000_000,
        "step_nanos": 1_000_000_000,
    }
    if (
        case["case"]["name"] != "json2_lifecycle"
        or scenario["kind"] != "direct_readable_sst"
        or len(scenario["tables"]) != 1
        or table["name"] != "json2_lifecycle_source"
        or any(layout.get(key) != value for key, value in expected_layout.items())
    ):
        raise ValueError("unexpected source fixture or layout")

    names = [query["name"] for query in queries]
    if len(names) != len(set(names)) or names[0] != "source_count":
        raise ValueError("query names must be unique and start with source_count")
    inserts = [name for name in names if name.startswith("insert_batch_")]
    if inserts != [f"insert_batch_{batch}" for batch in range(1, BATCHES + 1)]:
        raise ValueError("expected four ordered literal insert batches")

    prefix = "INSERT INTO json2_lifecycle_target (host, ts, seq, payload) VALUES\n"
    row = re.compile(r'''\s*\('host(\d+)', (\d+), (\d+), '([^']*)'\)\s*''')
    encoded_sizes = []
    for batch in range(BATCHES):
        name = f"insert_batch_{batch + 1}"
        index = names.index(name)
        query = queries[index]
        if (
            query.get("warmup") != 0
            or query.get("iterations") != 1
            or not query["query"].startswith(prefix)
            or names[index + 1 : index + 2] != [f"flush_batch_{batch + 1}"]
        ):
            raise ValueError(f"unexpected {name} statement or flush")
        rows = query["query"][len(prefix) :].split(",\n")
        matches = [row.fullmatch(value) for value in rows]
        if len(matches) != 2 or any(match is None for match in matches):
            raise ValueError(f"{name} must contain two literal template rows")
        lo = batch * ROWS_PER_BATCH
        for offset, match in enumerate(matches):
            host, timestamp, seq, _ = match.groups()
            expected_seq = lo + offset
            if (
                int(seq) != expected_seq
                or int(host) != expected_seq % 16
                or int(timestamp)
                != layout["start_unix_nanos"] + expected_seq * layout["step_nanos"]
            ):
                raise ValueError(f"unexpected template row in {name}")
        rare, common = (match.group(4) for match in matches)
        rare_object, common_object = (json.loads(payload) for payload in (rare, common))
        if (
            rare_object.get("kind") != "rare"
            or rare_object.get("event", {}).get("code") != 7
            or rare_object.get("detail", {}).get("zone") != "edge"
            or rare_object.get("detail", {}).get("ephemeral")
            != ({"id": 99} if batch < 2 else None)
            or rare_object.get("sparse") != ({"present": 42} if batch == 0 else None)
            or rare_object.get("matrix") != [[1, 2], [3, 4]]
            or common_object.get("kind") != "common"
            or common_object.get("event", {}).get("code") != 1
            or common_object.get("detail", {}).get("zone") != "core"
            or "ephemeral" in common_object.get("detail", {})
            or "sparse" in common_object
            or common_object.get("matrix") != [[10], [20, 21]]
        ):
            raise ValueError(f"unexpected JSON distribution in {name}")
        generated = []
        for seq in range(lo, lo + ROWS_PER_BATCH):
            payload = rare if seq % 1000 == 0 else common
            timestamp = layout["start_unix_nanos"] + seq * layout["step_nanos"]
            generated.append(f"    ('host{seq % 16}', {timestamp}, {seq}, '{payload}')")
        sql = prefix + ",\n".join(generated)
        form = urllib.parse.urlencode({"sql": sql, "db": "public", "format": "json"})
        encoded_sizes.append(len(form.encode()))
        pattern = re.compile(
            rf'(\[\[scenario\.queries\]\]\nname = "{name}"\nkind = "sql"\nquery = """)'
            r'.*?("""\nwarmup = 0\niterations = 1)',
            re.DOTALL,
        )
        text, replaced = pattern.subn(lambda match: match.group(1) + sql + match.group(2), text)
        if replaced != 1:
            raise ValueError(f"expected exactly one TOML block for {name}")

    generated_case = tomllib.loads(text)
    generated_queries = generated_case["scenario"]["queries"]
    for original, expanded in zip(queries, generated_queries):
        if original["name"] not in inserts and original != expanded:
            raise ValueError(f"non-insert query changed: {original['name']}")
    return text, encoded_sizes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new TOML file to create")
    args = parser.parse_args()
    text, sizes = expand_case()
    with args.output.open("x", encoding="utf-8", newline="\n") as output:
        output.write(text)
    print(
        f"Wrote {args.output} ({len(text.encode('utf-8'))} bytes); "
        f"largest form-encoded INSERT: {max(sizes)} bytes"
    )


if __name__ == "__main__":
    main()
