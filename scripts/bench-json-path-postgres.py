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

# /// script
# requires-python = ">=3.10"
# dependencies = ["psycopg[binary]>=3.2,<4"]
# ///

"""Compare warm JSONPath scans on GreptimeDB JSON2 and PostgreSQL 18 jsonb."""

import argparse
import csv
import json
import math
import os
import random
import statistics
import time
import uuid
from collections import defaultdict
from contextlib import ExitStack
from pathlib import Path

import psycopg


def fixture(i, spans, vary_spans=False):
    service = f"svc{i % 4}"
    if vary_spans:
        # Vary the sorted position of duration and make every array distinct,
        # without changing the expected first/last/missing match positions.
        spans = [
            {**span, ("attempt" if (i + k) % 2 else "worker"): i * len(spans) + k}
            for k, span in enumerate(spans)
        ]
    doc = dict(
        service=service,
        score=i * 37 % 100,
        meta=dict(name=service, region=f"region{i % 7}"),
        day=f"2024-01-{i % 28 + 1:02d}",
        spans=spans,
    )
    # Both paths select the same rows. Unlike a path literal, this requires
    # per-row path parsing and prevents static member pruning in GreptimeDB.
    key = "service" if i % 2 else "meta.name"
    return service, json.dumps(doc, separators=(",", ":")), f'$.{key} == "svc1"'


def load(connections, table, rows, width, vary_spans):
    spans = [dict(name=f"span-{i}", duration=i, status="ok") for i in range(width)]
    batch = max(1, min(256, 256_000 // len(fixture(rows - 1, spans, vary_spans)[1])))
    for start in range(0, rows, batch):
        values = [
            (i, *fixture(i, spans, vary_spans))
            for i in range(start, min(start + batch, rows))
        ]
        params = [v for row in values for v in row]
        for db, conn in connections.items():
            # Both time indexes represent the same millisecond offsets.
            ts = "to_timestamp(%s / 1000.0)" if db == "pg" else "%s"
            tuples = ",".join([f"({ts},%s,%s,%s)"] * len(values))
            conn.execute(f"INSERT INTO {table} VALUES {tuples}", params)


def queries(db, table, rows, width):
    pg = db == "pg"
    service = "j->>'service'" if pg else "j.service"
    score = "(j->>'score')::bigint" if pg else "j.score"
    path = "lookup_path::jsonpath" if pg else "lookup_path"
    func = "jsonb_path" if pg else "json_path"
    variables = """'{"s":"svc1"}'"""
    variables = variables + "::jsonb" if pg else f"parse_json({variables})"
    eq = sum(i % 4 == 1 for i in range(rows))
    both = sum(i * 37 % 100 >= 50 for i in range(1, rows, 4))
    filters = {
        "scalar": ("svc = 'svc1'", eq),
        "member_sql": (f"{service} = 'svc1'", eq),
        "match": ("""j @@ '$.service == "svc1"'""", eq),
        "exists": ("""j @? '$.service ? (@ == "svc1")'""", eq),
        "nested": ("""j @@ '$.meta.name == "svc1"'""", eq),
        "variable": (f"{func}_match(j, '$.service == $s', {variables})", eq),
        "dynamic": (f"j @@ {path}", eq),
        "compound": ("""j @@ '$.service == "svc1" && $.score >= 50'""", both),
        "date": (
            """j @@ '$.day.date() >= "2024-01-15".date()'""",
            sum(i % 28 >= 14 for i in range(rows)),
        ),
    }
    if width:
        for label, pos in [("early", 0), ("late", width - 1), ("miss", width)]:
            filters[label] = (
                f"j @? '$.spans[*] ? (@.duration == {pos})'",
                rows if pos < width else 0,
            )
    cases = {"round_trip": ("SELECT 1", 1)}
    for label, (predicate, expected) in filters.items():
        cases[label] = (f"SELECT count(*) FROM {table} WHERE {predicate}", expected)
    cases["first"] = (
        f"SELECT count({func}_query_first(j, '$.service')) FROM {table}",
        rows,
    )
    # Count expanded items, not input documents or bytes sent to the client.
    for label, expr, size in [
        ("keys", "$.meta.keyvalue().key", 2),
        ("expand", "$.spans[*].name", width),
    ]:
        if size:
            cases[label] = (
                f"SELECT count(item) FROM (SELECT {func}_query(j, '{expr}') AS item FROM {table}) AS items",
                rows * size,
            )
    if width:
        cases["array"] = (
            f"SELECT count({func}_query_array(j, '$.spans[*].name')) FROM {table}",
            rows,
        )
        selected = sum(i * 37 % 100 == 99 for i in range(rows))
        for label, predicate in [
            ("select_sql", f"{score} = 99"),
            ("select_path", "j @@ '$.score == 99'"),
        ]:
            cases[label] = (
                f"SELECT count({func}_query_first(j, '$.spans[0].name')) FROM {table} WHERE {predicate}",
                selected,
            )
    return cases


def measure(connections, cases, phase, args, writer):
    samples = defaultdict(list)
    rng = random.Random(args.seed)
    labels = list(cases["pg"])
    if args.plans:
        args.plans.mkdir(parents=True, exist_ok=True)
        for db, conn in connections.items():
            explain = (
                "EXPLAIN (ANALYZE, BUFFERS) "
                if db == "pg"
                else "EXPLAIN ANALYZE VERBOSE "
            )
            with (args.plans / f"{phase}-{db}.txt").open("w") as f:
                for label in labels:
                    sql, _ = cases[db][label]
                    print(label, sql, file=f)
                    for row in conn.execute(explain + sql):
                        print(*row, file=f)
    for iteration in range(-args.warmup, args.rounds):
        rng.shuffle(labels)
        for label in labels:
            # Adjacent pairs, randomized engine order, one active query at a time.
            for db in rng.sample(list(connections), 2):
                sql, expected = cases[db][label]
                start = time.perf_counter_ns()
                result = connections[db].execute(sql).fetchall()
                ms = (time.perf_counter_ns() - start) / 1e6
                if result != [(expected,)]:
                    raise ValueError(f"{db}: {sql}: expected {expected}, got {result}")
                if iteration >= 0:
                    samples[label, db].append(ms)
                    if writer:
                        writer.writerow([phase, iteration, label, db, expected, ms])

    print(f"{phase}: latency in ms, GT/PG < 1 means GreptimeDB is faster")
    suffix = "   GT p95   PG p95" if args.rounds >= 20 else ""
    print("case               count    GT p50    PG p50    GT/PG" + suffix)
    for label, (_, count) in cases["pg"].items():
        pair = [samples[label, db] for db in ("gt", "pg")]
        gt, pg = map(statistics.median, pair)
        tails = ""
        if args.rounds >= 20:
            tails = "".join(
                f" {sorted(s)[math.ceil(len(s) * .95) - 1]:8.2f}" for s in pair
            )
        print(f"{label:16} {count:7} {gt:9.2f} {pg:9.2f} {gt / pg:7.2f}x{tails}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=8192)
    parser.add_argument("--spans", type=int, default=0)
    parser.add_argument(
        "--vary-spans",
        action="store_true",
        help="vary array payloads and alternate the position of the duration field",
    )
    parser.add_argument("--layout", choices=["typed", "remainder"], default="typed")
    parser.add_argument("--phase", choices=["before", "after", "both"], default="after")
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--rounds", type=int, default=21)
    parser.add_argument("--seed", type=int, default=11)
    parser.add_argument("--cases", nargs="+", help="run only the named workloads")
    parser.add_argument(
        "--pg-gin",
        action="store_true",
        help="add a PostgreSQL jsonb_path_ops GIN index",
    )
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--plans", type=Path)
    args = parser.parse_args()
    if min(args.rows, args.warmup, args.rounds) < 1 or args.spans < 0:
        parser.error(
            "rows, warmup and rounds must be positive; spans must be nonnegative"
        )
    if args.vary_spans and not args.spans:
        parser.error("--vary-spans requires a positive --spans count")
    if not all(os.getenv(k) for k in ("GREPTIME_DSN", "POSTGRES_DSN")):
        parser.error("set GREPTIME_DSN and POSTGRES_DSN to isolated test databases")

    table = "bench_path_" + uuid.uuid4().hex
    cases = {db: queries(db, table, args.rows, args.spans) for db in ("gt", "pg")}
    if args.cases:
        if set(args.cases) - cases["pg"].keys():
            parser.error("available cases for this width: " + ", ".join(cases["pg"]))
        cases = {db: {k: group[k] for k in args.cases} for db, group in cases.items()}
    hints = ", service STRING, score BIGINT" if args.layout == "typed" else ""
    schemas = {
        "gt": f"(ts TIMESTAMP TIME INDEX, svc STRING, j JSON2(max_auto_expanded_paths=0{hints}), lookup_path STRING) WITH (append_mode='true')",
        "pg": "(ts timestamptz, svc text, j jsonb, lookup_path text)",
    }
    with ExitStack() as stack:
        connections = {}
        for db, key in [("gt", "GREPTIME_DSN"), ("pg", "POSTGRES_DSN")]:
            conn = stack.enter_context(
                psycopg.connect(
                    os.environ[key],
                    autocommit=True,
                    cursor_factory=psycopg.ClientCursor,
                )
            )
            version = conn.execute("SELECT version()").fetchone()[0]
            print(db, version)
            if db == "pg" and conn.info.server_version // 10000 != 18:
                parser.error("POSTGRES_DSN must point to PostgreSQL 18")
            if db == "gt" and "GreptimeDB" not in version:
                parser.error("GREPTIME_DSN must point to GreptimeDB")
            connections[db] = conn
        print(
            f"{args.rows} rows, {args.spans} spans, vary_spans={args.vary_spans}, "
            f"{args.layout}, PG GIN={args.pg_gin}, "
            f"{args.warmup} warmups, {args.rounds} rounds, seed {args.seed}"
        )
        for db, conn in connections.items():
            conn.execute(f"CREATE TABLE {table} {schemas[db]}")
            stack.callback(conn.execute, f"DROP TABLE {table}")
        load(connections, table, args.rows, args.spans, args.vary_spans)
        if args.pg_gin:
            connections["pg"].execute(
                f"CREATE INDEX ON {table} USING gin (j jsonb_path_ops)"
            )
        connections["pg"].execute(f"VACUUM ANALYZE {table}")
        writer = None
        if args.csv:
            writer = csv.writer(stack.enter_context(args.csv.open("w", newline="")))
            writer.writerow(["phase", "round", "case", "engine", "count", "ms"])
        if args.phase != "after":
            measure(connections, cases, "before", args, writer)
        if args.phase != "before":
            connections["gt"].execute(f"ADMIN FLUSH_TABLE('{table}')")
            measure(connections, cases, "after", args, writer)


if __name__ == "__main__":
    main()
