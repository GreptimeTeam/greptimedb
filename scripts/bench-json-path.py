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

"""Compare equivalent SQL and SQL/JSON scans on a running standalone server."""

import argparse
import json
import random
import statistics
import time
import urllib.parse
import urllib.request
import uuid


def measure(sql, table, rows, spans, rounds, phase):
    service = sum(i % 4 == 1 for i in range(rows))
    score = sum(i % 100 >= 50 for i in range(rows))
    both = sum(i % 4 == 1 and i % 100 >= 50 for i in range(rows))
    # These inputs always have non-null scalar members. The predicates are
    # equivalent on this fixture, not interchangeable on arbitrary JSON.
    filters = {
        "column": ("svc = 'svc1'", service),
        "typed": ("j.service = 'svc1'", service),
        "path": ("""j @@ '$.service == "svc1"'""", service),
        "exists": ("""j @? '$.service ? (@ == "svc1")'""", service),
        "variable": (
            """json_path_match(j, '$.service == $name', parse_json('{"name":"svc1"}'))""",
            service,
        ),
        "nested": ("j.meta.name = 'svc1'", service),
        "nested_path": ("""j @@ '$.meta.name == "svc1"'""", service),
        "int_sql": ("j.score >= 50", score),
        "int_path": ("j @@ '$.score >= 50'", score),
        "bool_sql": ("j.active", (rows + 1) // 2),
        "bool_path": ("j @@ '$.active'", (rows + 1) // 2),
        "and_sql": ("j.service = 'svc1' AND j.score >= 50", both),
        "and_path": ("""j @@ '$.service == "svc1" && $.score >= 50'""", both),
    }
    queries = {
        name: (f"SELECT count(*) FROM {table} WHERE {predicate}", expected)
        for name, (predicate, expected) in filters.items()
    }
    for suffix, key in [("", "service"), ("_nested", "meta.name")]:
        queries["get" + suffix] = (f"SELECT count(j.{key}) FROM {table}", rows)
        queries["first" + suffix] = (
            f"SELECT count(json_path_query_first(j, '$.{key}')) FROM {table}",
            rows,
        )
    for kind in ["sql", "path"]:
        predicate, expected = filters["int_" + kind]
        queries["mixed_" + kind] = (
            f"SELECT count(j.service) FROM {table} WHERE {predicate}",
            expected,
        )

    # Reverse the mixed case: SQL filters the rows before JSONPath reads a
    # member. Selecting the large array makes a missing prefilter visible.
    selected = rows // 100
    queries["selective_sql"] = (
        f"SELECT count(j.service) FROM {table} WHERE j.score = 99",
        selected,
    )
    for name, path in [("service", "$.service"), ("spans", "$.spans[0].name")]:
        if name == "spans" and not spans:
            continue
        queries["select_" + name] = (
            f"SELECT count(json_path_query_first(j, '{path}')) FROM {table} WHERE j.score = 99",
            selected,
        )

    for query, _ in queries.values():
        sql("EXPLAIN ANALYZE VERBOSE " + query)
    samples = {name: [] for name in queries}
    rng = random.Random(11)
    for _ in range(rounds):
        for name in rng.sample(list(queries), len(queries)):
            query, expected = queries[name]
            start = time.perf_counter()
            result = sql(query)
            samples[name].append((time.perf_counter() - start) * 1000)
            if result != [[expected]]:
                raise ValueError(f"{query}: expected {expected}, got {result}")
    for name, times in samples.items():
        print(
            f"{phase} {name:14s} {queries[name][1]:7d} {statistics.median(times):8.2f} ms"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:4000/v1/sql")
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--spans", type=int, default=128)
    parser.add_argument("--rounds", type=int, default=7)
    args = parser.parse_args()
    if args.rows < 1 or args.spans < 0 or args.rounds < 1:
        parser.error("rows and rounds must be positive; spans must be nonnegative")

    def sql(statement):
        body = urllib.parse.urlencode({"sql": statement}).encode()
        with urllib.request.urlopen(args.url, data=body, timeout=60) as response:
            result = json.load(response)
        if "error" in result:
            raise RuntimeError(result["error"])
        return result["output"][0].get("records", {}).get("rows", [])

    table = "path_bench_" + uuid.uuid4().hex
    sql(f"""CREATE TABLE {table} (ts TIMESTAMP TIME INDEX,
        j JSON2(max_auto_expanded_paths=0, service STRING, score BIGINT, active BOOLEAN),
        svc STRING, score BIGINT, active BOOLEAN) WITH (append_mode='true')""")
    try:
        spans = [
            dict(name=f"span-{i}", duration=i, status="ok") for i in range(args.spans)
        ]
        for start in range(0, args.rows, 64):
            values = []
            for i in range(start, min(start + 64, args.rows)):
                service, score, active = f"svc{i % 4}", i % 100, i % 2 == 0
                doc = dict(
                    service=service,
                    score=score,
                    active=active,
                    meta={"name": service},
                    spans=spans,
                )
                text = json.dumps(doc, separators=(",", ":"))
                values.append(f"({i},'{text}','{service}',{score},{active})")
            sql(f"INSERT INTO {table} VALUES " + ",".join(values))
        measure(sql, table, args.rows, args.spans, args.rounds, "mem")
        sql(f"ADMIN FLUSH_TABLE('{table}')")
        measure(sql, table, args.rows, args.spans, args.rounds, "sst")
    finally:
        sql(f"DROP TABLE {table}")


if __name__ == "__main__":
    main()
