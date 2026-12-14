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

# /// script
# requires-python = ">=3.10"
# dependencies = ["boto3>=1.35,<2"]
# ///

"""Control plane, S3 ops, and summary report for the COPY DATABASE S3 benchmark.

Only `probe`, `inventory`, and `cleanup` require boto3 (`uv run`).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.request
from pathlib import Path

ALL_CASES = (
    "explain_physical",
    "packed_p1",
    "packed_p4",
    "packed_p4_c4",
    "metric_plain_p4",
    "per_table_p4",
    "ordinary_p1",
    "ordinary_p4",
)
ORDINARY_CASES = frozenset({"ordinary_p1", "ordinary_p4"})
DEFAULT_CASES = "explain_physical,packed_p1,packed_p4,packed_p4_c4,ordinary_p4"
SMOKE_CASES = "explain_physical,packed_p4,packed_p4_c4,ordinary_p4"

IMAGE_LABEL = re.compile(r"[a-z][a-z0-9]{0,11}")
ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
RESERVED_ENV_PREFIXES = (
    "GREPTIMEDB_STANDALONE__STORAGE__",
    "GREPTIMEDB_DATANODE__STORAGE__",
    "GREPTIMEDB_FRONTEND__STORAGE__",
    "GREPTIMEDB_STANDALONE__WAL__",
    "GREPTIMEDB_DATANODE__WAL__",
    "AWS_",
)
IMAGE_REF = re.compile(
    r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*(?::[0-9]+)?"
    r"(?:/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)+"
    r"(?::[A-Za-z0-9_][A-Za-z0-9_.-]{0,127})?(?:@sha256:[0-9a-f]{64})?"
)
NIGHTLY_TAG = re.compile(r"v\d+\.\d+\.\d+(?:-[0-9A-Za-z.]+)?-nightly-(\d{8})")
TAG_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")
DIGEST_REF = re.compile(r".+@sha256:[0-9a-f]{64}")
MEMORY_SIZE = re.compile(r"[1-9][0-9]*(?:MiB|GiB|MB|GB)")
OWNED_PREFIX = re.compile(r"copy-database-bench/[0-9]+-[0-9]+")

# Parse feat/export-v2-server-timing logs when present in server logs.
TIMING_SUMMARY_RE = re.compile(
    r"COPY DATABASE TO\s+(?P<location>\S+).*?rows=(?P<rows>\d+).*?"
    r"elapsed=(?P<elapsed>[0-9.]+(?:ns|µs|us|ms|s))",
    re.IGNORECASE,
)
TIMING_JOB_RE = re.compile(
    r"(?P<name>[\w.-]+(?:\s+\(\d+\s+logical tables\))?):\s+"
    r"rows=(?P<rows>\d+),\s+elapsed=(?P<elapsed>[0-9.]+(?:ns|µs|us|ms|s)),\s+"
    r"first_batch=(?P<first_batch>none|[0-9.]+(?:ns|µs|us|ms|s)),\s+"
    r"scan_wait=(?P<scan_wait>[0-9.]+(?:ns|µs|us|ms|s)),\s+"
    r"write=(?P<write>[0-9.]+(?:ns|µs|us|ms|s))"
)


def append_github(variable: str, name: str, value: str) -> None:
    if path := os.environ.get(variable):
        with open(path, "a", encoding="utf-8") as output:
            output.write(f"{name}={value}\n")


def int_in_range(name: str, value: str, lower: int, upper: int) -> int:
    if not re.fullmatch(r"[0-9]+", value):
        raise ValueError(f"{name} must be an integer in {lower}..{upper}, got {value!r}")
    parsed = int(value)
    if not lower <= parsed <= upper:
        raise ValueError(f"{name} must be an integer in {lower}..{upper}, got {value!r}")
    return parsed


def validate_budgets(timeout_minutes: str, ttl_hours: str) -> None:
    timeout = int_in_range("benchmark_timeout_minutes", timeout_minutes, 10, 360)
    ttl = int_in_range("janitor_ttl_hours", ttl_hours, 1, 168)
    if ttl * 60 < timeout + 120:
        raise ValueError(
            f"janitor_ttl_hours ({ttl}h) must cover benchmark_timeout_minutes ({timeout}m) + 2h"
        )


def check_regions(bucket: str, runner: str) -> None:
    if not bucket or bucket != runner:
        raise ValueError(
            f"bucket region {bucket!r} differs from runner region {runner!r}; "
            "a cross-region bucket measures the WAN, not S3"
        )


def validate_prefix(prefix: str) -> str:
    cleaned = prefix.rstrip("/")
    if not OWNED_PREFIX.fullmatch(cleaned):
        raise ValueError(
            f"refusing a prefix outside copy-database-bench/<run>-<attempt>: {prefix!r}"
        )
    return cleaned


def full_reference(name: str, image: str) -> str:
    if (
        not isinstance(image, str)
        or not IMAGE_REF.fullmatch(image)
        or not re.search(r"(:[^/]+|@sha256:[0-9a-f]{64})$", image)
    ):
        raise ValueError(f"{name} must be a full reference with a tag or digest: {image!r}")
    return image


def newest_nightly(tags: list[str]) -> str:
    dated = [(match.group(1), tag) for tag in tags if (match := NIGHTLY_TAG.fullmatch(tag))]
    if not dated:
        raise ValueError("no v*-nightly-* tag found on Docker Hub")
    return max(dated)[1]


def resolve_tag(requested: str) -> str:
    if requested != "nightly":
        if not TAG_NAME.fullmatch(requested):
            raise ValueError(f"invalid image tag: {requested!r}")
        return requested
    url = (
        "https://hub.docker.com/v2/repositories/greptime/greptimedb/tags"
        "?page_size=100&name=nightly&ordering=last_updated"
    )
    with urllib.request.urlopen(url, timeout=30) as response:
        return newest_nightly([tag["name"] for tag in json.load(response)["results"]])


def parse_images(text: str) -> list[dict[str, str]]:
    if not text.strip():
        return [{"label": "base", "image": ""}]
    images = json.loads(text)
    if (
        not isinstance(images, list)
        or not 2 <= len(images) <= 4
        or not all(isinstance(i, dict) and set(i) == {"label", "image"} for i in images)
    ):
        raise ValueError(
            "images must be a JSON list of 2..4 objects, each with only `label` and `image`"
        )
    labels = [item["label"] for item in images]
    for item in images:
        if not isinstance(item["label"], str) or not IMAGE_LABEL.fullmatch(item["label"]):
            raise ValueError(
                f"image label must be 1..12 lowercase letters/digits, got {item['label']!r}"
            )
        full_reference("image", item["image"])
    if len(set(labels)) != len(labels):
        raise ValueError(f"image labels must be unique: {labels}")
    return images


def resolve_images(images: str, image: str, tag: str) -> list[dict[str, str]]:
    parsed = parse_images(images)
    if parsed[0]["image"]:
        if image.strip():
            raise ValueError("set either images or greptimedb_image, not both")
        return parsed
    resolved = full_reference("greptimedb_image", image.strip()) if image.strip() else (
        f"greptime/greptimedb:{resolve_tag(tag)}"
    )
    return [{"label": "base", "image": resolved}]


def parse_extra_env(text: str) -> dict[str, str]:
    stripped = text.strip()
    if not stripped:
        return {}
    if stripped.startswith("{"):
        parsed = json.loads(stripped)
        if not isinstance(parsed, dict) or not all(
            isinstance(v, (str, int)) and not isinstance(v, bool) for v in parsed.values()
        ):
            raise ValueError("extra_env JSON values must be strings or integers")
        env = {str(k): str(v) for k, v in parsed.items()}
    else:
        env = {}
        for line in filter(None, (raw.strip() for raw in stripped.splitlines())):
            name, sep, value = line.partition("=")
            if not sep or name.strip() in env:
                raise ValueError(f"extra_env line must be a unique K=V: {line!r}")
            env[name.strip()] = value.strip()
    for name, value in env.items():
        upper = name.upper()
        if (
            not ENV_NAME.fullmatch(name)
            or upper.startswith(RESERVED_ENV_PREFIXES)
            or "\n" in value
        ):
            raise ValueError(f"extra_env may not set {name!r}")
    return env


def parse_cases(text: str, ordinary_tables: int) -> list[str]:
    raw = [item.strip() for item in text.split(",") if item.strip()]
    if not raw:
        raise ValueError("cases must contain at least one case name")
    if len(set(raw)) != len(raw):
        raise ValueError(f"cases contains duplicates: {raw}")
    unknown = [case for case in raw if case not in ALL_CASES]
    if unknown:
        raise ValueError(f"unknown cases {unknown}; allowed: {', '.join(ALL_CASES)}")
    if ordinary_tables == 0:
        selected = [case for case in raw if case not in ORDINARY_CASES]
        if not selected:
            raise ValueError("all selected cases require ordinary_tables > 0")
        return selected
    return raw


def build_plan(
    *,
    smoke: bool,
    topology: str,
    datanodes: str,
    logical_tables: str,
    tag_pool: str,
    tags_per_table: str,
    rows_per_table: str,
    partitions: str,
    partition_by: str,
    ordinary_tables: str,
    ordinary_rows_per_table: str,
    cases: str,
    rounds: str,
    images: str,
    extra_env: str,
    query_parallelism: str,
    memory_pool_size: str,
) -> dict:
    if topology not in ("distributed", "standalone"):
        raise ValueError(f"topology must be distributed or standalone, got {topology!r}")
    if partition_by not in ("table_id", "ts", "none"):
        raise ValueError(f"partition_by must be table_id, ts, or none, got {partition_by!r}")
    if not MEMORY_SIZE.fullmatch(memory_pool_size):
        raise ValueError(f"memory_pool_size must look like 4GiB or 512MiB, got {memory_pool_size!r}")

    dn_count = 1 if topology == "standalone" else int_in_range("datanodes", datanodes, 1, 8)
    lt_count = int_in_range("logical_tables", logical_tables, 16, 20_000)
    pool_size = int_in_range("tag_pool", tag_pool, 16, 1000)
    tpt = int_in_range("tags_per_table", tags_per_table, 2, 64)
    if tpt > pool_size:
        raise ValueError(f"tags_per_table ({tpt}) cannot exceed tag_pool ({pool_size})")
    rpt = int_in_range("rows_per_table", rows_per_table, 10, 500_000)
    part_count = int_in_range("partitions", partitions, 1, 64)
    ord_tables = int_in_range("ordinary_tables", ordinary_tables, 0, 16)
    ord_rows = int_in_range("ordinary_rows_per_table", ordinary_rows_per_table, 0, 50_000_000)
    round_count = int_in_range("rounds", rounds, 1, 5)
    q_par = int_in_range("query_parallelism", query_parallelism, 1, 64)

    if smoke:
        # Keep smoke fast on 4-core ubuntu-latest + MinIO while exercising every code path.
        dn_count = min(dn_count, 2) if topology == "distributed" else 1
        lt_count = min(lt_count, 64)
        pool_size = min(pool_size, 48)
        tpt = min(tpt, 8)
        rpt = min(rpt, 200)
        part_count = min(part_count, 4)
        ord_tables = min(ord_tables, 1)
        ord_rows = min(ord_rows, 2_000)
        round_count = 1
        q_par = min(q_par, 2)
        if not cases.strip() or cases.strip() == DEFAULT_CASES:
            cases = SMOKE_CASES

    effective_partition_by = "none" if part_count == 1 else partition_by
    if topology == "standalone" and effective_partition_by == "table_id":
        raise ValueError(
            "partition_by='table_id' with partitions > 1 requires topology='distributed' "
            "(use partition_by='ts' or partitions=1 for standalone)"
        )

    labels = [item["label"] for item in parse_images(images)]
    selected_cases = parse_cases(cases, ord_tables)
    env = parse_extra_env(extra_env)

    cells = []
    for round_number in range(1, round_count + 1):
        ordered_labels = labels if round_number % 2 == 1 else list(reversed(labels))
        for label in ordered_labels:
            for case in selected_cases:
                cells.append(
                    {
                        "id": f"r{round_number}-{label}-{case}",
                        "round": round_number,
                        "image": label,
                        "case": case,
                    }
                )

    return {
        "smoke": smoke,
        "topology": topology,
        "datanodes": dn_count,
        "query_parallelism": q_par,
        "memory_pool_size": memory_pool_size,
        "rounds": round_count,
        "images": labels,
        "cases": selected_cases,
        "extra_env": env,
        "dataset": {
            "logical_tables": lt_count,
            "tag_pool": pool_size,
            "tags_per_table": tpt,
            "rows_per_table": rpt,
            "total_metric_rows": lt_count * rpt,
            "partitions": part_count,
            "partition_by": effective_partition_by,
            "ordinary_tables": ord_tables,
            "ordinary_rows_per_table": ord_rows if ord_tables > 0 else 0,
            "total_ordinary_rows": ord_tables * ord_rows if ord_tables > 0 else 0,
            # Fixed deterministic 1-hour window so 15m chunks produce 4 equal chunks.
            "start_time": "2026-12-01T00:00:00Z",
            "end_time": "2026-12-01T01:00:00Z",
        },
        "cells": cells,
    }


def build_manifest(
    plan: dict,
    images: list[dict],
    instance_type: str,
    region: str,
    prefix: str,
) -> dict:
    if [item["label"] for item in images] != plan["images"]:
        raise ValueError(
            f"checked images {[i['label'] for i in images]} do not match plan {plan['images']}"
        )
    if not all(DIGEST_REF.fullmatch(item["image"]) for item in images):
        raise ValueError("every GreptimeDB image must be pinned to a sha256 digest")
    return {
        "smoke": plan["smoke"],
        "topology": plan["topology"],
        "datanodes": plan["datanodes"],
        "query_parallelism": plan["query_parallelism"],
        "memory_pool_size": plan["memory_pool_size"],
        "rounds": plan["rounds"],
        "cases": plan["cases"],
        "dataset": plan["dataset"],
        "extra_env": plan["extra_env"],
        "greptimedb_images": images,
        "instance_type": instance_type,
        "region": region,
        "prefix": validate_prefix(prefix),
    }


def s3_client(region: str, endpoint: str):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        region_name=region,
        endpoint_url=endpoint or None,
        config=Config(connect_timeout=10, read_timeout=30, retries={"mode": "standard", "max_attempts": 5}),
    )


def probe(bucket: str, region: str, endpoint: str, prefix: str) -> dict:
    owned = validate_prefix(prefix)
    client = s3_client(region, endpoint)
    key = f"{owned}/_probe/object"
    deadline = time.monotonic() + 60
    while True:
        try:
            client.put_object(Bucket=bucket, Key=key, Body=b"copy-database-bench")
            break
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(3)
    listed = client.list_objects_v2(Bucket=bucket, Prefix=f"{owned}/_probe/")
    keys = [item["Key"] for item in listed.get("Contents", [])]
    if keys != [key]:
        raise RuntimeError(f"listing {owned}/_probe/ returned {keys}, expected {[key]}")
    client.delete_object(Bucket=bucket, Key=key)
    return {"bucket": bucket, "prefix": owned, "status": "ok"}


def inventory(bucket: str, region: str, endpoint: str, prefix: str, subprefix: str = "") -> dict:
    owned = validate_prefix(prefix)
    scoped = f"{owned}/{subprefix.lstrip('/')}" if subprefix else f"{owned}/"
    client = s3_client(region, endpoint)
    objects = 0
    total_bytes = 0
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=scoped):
        for item in page.get("Contents", []):
            if not item["Key"].startswith(scoped):
                raise ValueError(f"S3 returned key outside owned prefix: {item['Key']!r}")
            objects += 1
            total_bytes += int(item["Size"])
    return {"prefix": scoped, "objects": objects, "bytes": total_bytes}


def cleanup(bucket: str, region: str, endpoint: str, prefix: str) -> dict:
    owned = validate_prefix(prefix)
    scoped = f"{owned}/"
    client = s3_client(region, endpoint)
    deleted = 0
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=scoped):
        for item in page.get("Contents", []):
            if not item["Key"].startswith(scoped):
                raise ValueError(f"refusing to delete key outside owned prefix: {item['Key']!r}")
            client.delete_object(Bucket=bucket, Key=item["Key"])
            deleted += 1
    after = inventory(bucket, region, endpoint, owned)
    if after["objects"] != 0:
        raise RuntimeError(f"owned S3 prefix {scoped} still has {after['objects']} objects")
    return {"prefix": scoped, "deleted": deleted}


def scrub(root: Path, env: dict[str, str]) -> None:
    secrets = [
        env[name].encode()
        for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
        if env.get(name)
    ]
    if not secrets:
        return
    overlap = max(len(secret) for secret in secrets) - 1
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        with path.open("rb") as stream:
            tail = b""
            while chunk := stream.read(1024 * 1024):
                window = tail + chunk
                if any(secret in window for secret in secrets):
                    raise ValueError(
                        f"credential detected in {path.relative_to(root)}; artifact upload blocked"
                    )
                tail = window[-overlap:] if overlap else b""


def parse_duration_seconds(token: str) -> float:
    for suffix, scale in (("ns", 1e-9), ("µs", 1e-6), ("us", 1e-6), ("ms", 1e-3), ("s", 1.0)):
        if token.endswith(suffix):
            return float(token[: -len(suffix)]) * scale
    raise ValueError(f"unrecognized duration token: {token!r}")


def parse_export_timing_logs(log_text: str) -> dict:
    """Extract per-job timing lines emitted by feat/export-v2-server-timing when available."""
    jobs = []
    for match in TIMING_JOB_RE.finditer(log_text):
        first_raw = match.group("first_batch")
        jobs.append(
            {
                "name": match.group("name"),
                "rows": int(match.group("rows")),
                "elapsed_s": parse_duration_seconds(match.group("elapsed")),
                "first_batch_s": None if first_raw == "none" else parse_duration_seconds(first_raw),
                "scan_wait_s": parse_duration_seconds(match.group("scan_wait")),
                "write_s": parse_duration_seconds(match.group("write")),
            }
        )
    if not jobs:
        return {}
    return {
        "job_count": len(jobs),
        "total_rows": sum(j["rows"] for j in jobs),
        "sum_scan_wait_s": round(sum(j["scan_wait_s"] for j in jobs), 3),
        "sum_write_s": round(sum(j["write_s"] for j in jobs), 3),
        "max_scan_wait_s": round(max(j["scan_wait_s"] for j in jobs), 3),
        "max_write_s": round(max(j["write_s"] for j in jobs), 3),
        "slowest_jobs": sorted(jobs, key=lambda j: j["elapsed_s"], reverse=True)[:5],
    }


def diagnose_explain_plan(plan_text: str) -> dict:
    """Summarize key physical operators from EXPLAIN ANALYZE output."""
    lines = plan_text.splitlines()
    has_frontend_sort = False
    has_merge_sort = False
    has_series_scan = False
    has_seq_scan = False
    has_unordered_scan = False
    merge_scan_regions = None

    for line in lines:
        if "SortExec:" in line and "SortPreservingMergeExec:" not in line:
            has_frontend_sort = True
        if "MergeSortExec:" in line or "SortPreservingMergeExec:" in line:
            has_merge_sort = True
        if "SeriesScan:" in line:
            has_series_scan = True
        if "SeqScan:" in line:
            has_seq_scan = True
        if "UnorderedScan:" in line:
            has_unordered_scan = True
        if "MergeScanExec:" in line:
            match = re.search(r"regions?=(\d+)", line)
            if match:
                merge_scan_regions = int(match.group(1))
            else:
                peers_match = re.search(r"peers=\[([^\]]+)\]", line)
                if peers_match:
                    peers = [p.strip() for p in peers_match.group(1).split("),") if p.strip()]
                    if peers:
                        merge_scan_regions = len(peers)

    return {
        "has_sort_exec": has_frontend_sort,
        "has_merge_sort": has_merge_sort,
        "has_series_scan": has_series_scan,
        "has_seq_scan": has_seq_scan,
        "has_unordered_scan": has_unordered_scan,
        "merge_scan_regions": merge_scan_regions,
    }


def fmt_num(value: float | int | None, digits: int = 2) -> str:
    if value is None:
        return "-"
    if isinstance(value, int):
        return f"{value:,}"
    return f"{value:,.{digits}f}"


def fmt_mib(byte_count: int | float | None) -> str:
    if byte_count is None:
        return "-"
    return f"{byte_count / (1024 * 1024):.1f}"


def render_summary(results_root: Path) -> str:
    run_path = results_root / "run.json"
    dataset_path = results_root / "dataset.json"
    run = json.loads(run_path.read_text(encoding="utf-8")) if run_path.exists() else {}
    dataset = json.loads(dataset_path.read_text(encoding="utf-8")) if dataset_path.exists() else {}

    cells_dir = results_root / "cells"
    records = []
    if cells_dir.exists():
        for result_file in sorted(cells_dir.glob("*/result.json")):
            records.append(json.loads(result_file.read_text(encoding="utf-8")))

    lines = ["# COPY DATABASE S3 Benchmark", ""]
    if run.get("smoke"):
        lines.append("> **Smoke run (`ubuntu-latest` + MinIO)**: validates workflow & scripts only; timings are not AWS results.")
        lines.append("")

    if run:
        ds = run.get("dataset", {})
        lines.extend(
            [
                f"- **Topology**: `{run.get('topology')}` (datanodes={run.get('datanodes')}, "
                f"query_parallelism={run.get('query_parallelism')}, memory_pool={run.get('memory_pool_size')})",
                f"- **Instance / Region**: `{run.get('instance_type')}` / `{run.get('region')}`",
                f"- **Metric dataset**: 1 physical table (`partitions={ds.get('partitions')}`, "
                f"`partition_by={ds.get('partition_by')}`), `{ds.get('logical_tables')}` logical tables, "
                f"`tag_pool={ds.get('tag_pool')}`, `{ds.get('tags_per_table')}` tags/table, "
                f"`{ds.get('total_metric_rows', 0):,}` total rows",
                f"- **Ordinary dataset**: `{ds.get('ordinary_tables')}` tables, "
                f"`{ds.get('total_ordinary_rows', 0):,}` total rows",
            ]
        )
        for img in run.get("greptimedb_images", []):
            lines.append(
                f"- **Image `{img['label']}`**: `{img['image']}` "
                f"(version `{img.get('version', '?')}`, commit `{img.get('commit', '?')}`)"
            )
        lines.append("")

    if dataset:
        lines.extend(
            [
                "## Dataset Load Summary",
                "",
                f"- Prepare wall time: **{fmt_num(dataset.get('wall_seconds'))}s** "
                f"(create={fmt_num(dataset.get('create_seconds'))}s, "
                f"repartition={fmt_num(dataset.get('repartition_seconds'))}s, "
                f"insert={fmt_num(dataset.get('insert_seconds'))}s, "
                f"flush={fmt_num(dataset.get('flush_seconds'))}s)",
                f"- Physical table regions with rows: `{dataset.get('active_physical_regions', '-')}` / "
                f"`{dataset.get('physical_regions', '-')}`, "
                f"reported `region_rows={fmt_num(dataset.get('physical_region_rows'))}`, "
                f"SST `disk_size={fmt_mib(dataset.get('physical_disk_bytes'))} MiB`",
                "",
            ]
        )

    lines.extend(
        [
            "## Case Results",
            "",
            "| Round | Image | Case | Status | Wall (s) | Rows/s | Exported MiB | MiB/s | S3 Objects | "
            "FE CPU (s) | DN CPU (s) | FE Peak RSS (MiB) | DN Peak RSS (MiB) | scan_wait (s) | write (s) |",
            "| ---: | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )

    for rec in records:
        wall = rec.get("wall_seconds")
        rows = rec.get("rows")
        exp_bytes = (rec.get("s3_inventory") or {}).get("bytes")
        exp_objs = (rec.get("s3_inventory") or {}).get("objects")
        rows_per_s = (rows / wall) if (rows and wall and wall > 0) else None
        mib_per_s = (exp_bytes / (1024 * 1024) / wall) if (exp_bytes and wall and wall > 0) else None
        timing = rec.get("server_timing") or {}
        lines.append(
            f"| {rec.get('round', '-')} | `{rec.get('image', '-')}` | `{rec.get('case', '-')}` | "
            f"{rec.get('outcome', '-')} | {fmt_num(wall)} | {fmt_num(rows_per_s, 0)} | "
            f"{fmt_mib(exp_bytes)} | {fmt_num(mib_per_s)} | {fmt_num(exp_objs)} | "
            f"{fmt_num(rec.get('frontend_cpu_seconds'))} | {fmt_num(rec.get('datanode_cpu_seconds'))} | "
            f"{fmt_mib(rec.get('frontend_peak_rss_bytes'))} | {fmt_mib(rec.get('datanode_peak_rss_bytes'))} | "
            f"{fmt_num(timing.get('sum_scan_wait_s'))} | {fmt_num(timing.get('sum_write_s'))} |"
        )
    lines.append("")

    # Multi-image A/B speedup table when comparing 2..4 images.
    images_meta = run.get("greptimedb_images", [])
    if len(images_meta) >= 2 and records:
        ref_label = images_meta[0]["label"]
        other_labels = [img["label"] for img in images_meta[1:]]
        by_case_img: dict[tuple[str, str], list[float]] = {}
        for rec in records:
            if rec.get("outcome") == "passed" and rec.get("wall_seconds"):
                by_case_img.setdefault((rec["case"], rec["image"]), []).append(rec["wall_seconds"])
        lines.extend(
            [
                f"## A/B Comparison (reference: `{ref_label}`)",
                "",
                "| Case | "
                + f"`{ref_label}` median (s) | "
                + " | ".join(f"`{lbl}` median (s) | `{lbl}` speedup" for lbl in other_labels)
                + " |",
                "| --- | ---: | " + " | ".join("---: | ---:" for _ in other_labels) + " |",
            ]
        )
        for case in run.get("cases", []):
            ref_vals = sorted(by_case_img.get((case, ref_label), []))
            ref_med = ref_vals[len(ref_vals) // 2] if ref_vals else None
            cols = [fmt_num(ref_med)]
            for lbl in other_labels:
                vals = sorted(by_case_img.get((case, lbl), []))
                med = vals[len(vals) // 2] if vals else None
                ratio = (ref_med / med) if (ref_med and med and med > 0) else None
                cols.append(fmt_num(med))
                cols.append(f"**{ratio:.2f}x**" if ratio is not None else "-")
            lines.append(f"| `{case}` | " + " | ".join(cols) + " |")
        lines.append("")

    # EXPLAIN ANALYZE diagnosis highlights.
    explain_records = [r for r in records if r.get("case") == "explain_physical" and r.get("explain_diagnosis")]
    if explain_records:
        lines.extend(["## `EXPLAIN ANALYZE` Physical Scan Diagnosis", ""])
        for rec in explain_records:
            diag = rec["explain_diagnosis"]
            flags = []
            if diag.get("has_sort_exec"):
                flags.append("**SortExec detected (full sort!)**")
            if diag.get("has_merge_sort"):
                flags.append("MergeSort / SortPreservingMerge")
            if diag.get("has_series_scan"):
                flags.append("SeriesScan")
            if diag.get("has_seq_scan"):
                flags.append("SeqScan")
            if diag.get("has_unordered_scan"):
                flags.append("UnorderedScan")
            lines.append(
                f"- `r{rec.get('round')}-{rec.get('image')}` ({rec.get('outcome')}, "
                f"{fmt_num(rec.get('wall_seconds'))}s): {', '.join(flags) or 'no recognized scan markers'}"
            )
        lines.append("")

    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_plan = sub.add_parser("plan")
    p_plan.add_argument("--smoke", choices=("true", "false"), required=True)
    p_plan.add_argument("--topology", required=True)
    p_plan.add_argument("--datanodes", default="2")
    p_plan.add_argument("--logical-tables", default="1600")
    p_plan.add_argument("--tag-pool", default="300")
    p_plan.add_argument("--tags-per-table", default="10")
    p_plan.add_argument("--rows-per-table", default="10000")
    p_plan.add_argument("--partitions", default="16")
    p_plan.add_argument("--partition-by", default="table_id")
    p_plan.add_argument("--ordinary-tables", default="2")
    p_plan.add_argument("--ordinary-rows-per-table", default="2000000")
    p_plan.add_argument("--cases", default=DEFAULT_CASES)
    p_plan.add_argument("--rounds", default="1")
    p_plan.add_argument("--images", default="")
    p_plan.add_argument("--extra-env", default="")
    p_plan.add_argument("--query-parallelism", default="4")
    p_plan.add_argument("--memory-pool-size", default="4GiB")
    p_plan.add_argument("--timeout-minutes")
    p_plan.add_argument("--ttl-hours")
    p_plan.add_argument("--output", type=Path)

    p_image = sub.add_parser("image")
    p_image.add_argument("--tag", required=True)
    p_image.add_argument("--image", default="")
    p_image.add_argument("--images", default="")

    p_regions = sub.add_parser("regions")
    p_regions.add_argument("--bucket", required=True)
    p_regions.add_argument("--runner", required=True)

    p_manifest = sub.add_parser("manifest")
    p_manifest.add_argument("--results", type=Path, required=True)
    p_manifest.add_argument("--images", required=True)
    p_manifest.add_argument("--instance-type", required=True)
    p_manifest.add_argument("--region", required=True)
    p_manifest.add_argument("--prefix", required=True)

    for cmd_name in ("probe", "inventory", "cleanup"):
        p_s3 = sub.add_parser(cmd_name)
        p_s3.add_argument("--bucket", required=True)
        p_s3.add_argument("--region", required=True)
        p_s3.add_argument("--endpoint", default="")
        p_s3.add_argument("--prefix", required=True)
        if cmd_name == "inventory":
            p_s3.add_argument("--subprefix", default="")
            p_s3.add_argument("--output", type=Path)

    p_scrub = sub.add_parser("scrub")
    p_scrub.add_argument("--root", type=Path, required=True)

    p_summary = sub.add_parser("summary")
    p_summary.add_argument("--root", type=Path, required=True)
    p_summary.add_argument("--output", type=Path)

    args = parser.parse_args()

    if args.command == "plan":
        if args.timeout_minutes or args.ttl_hours:
            validate_budgets(args.timeout_minutes or "", args.ttl_hours or "")
        plan = build_plan(
            smoke=args.smoke == "true",
            topology=args.topology,
            datanodes=args.datanodes,
            logical_tables=args.logical_tables,
            tag_pool=args.tag_pool,
            tags_per_table=args.tags_per_table,
            rows_per_table=args.rows_per_table,
            partitions=args.partitions,
            partition_by=args.partition_by,
            ordinary_tables=args.ordinary_tables,
            ordinary_rows_per_table=args.ordinary_rows_per_table,
            cases=args.cases,
            rounds=args.rounds,
            images=args.images,
            extra_env=args.extra_env,
            query_parallelism=args.query_parallelism,
            memory_pool_size=args.memory_pool_size,
        )
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
        append_github("GITHUB_OUTPUT", "smoke", "true" if plan["smoke"] else "false")
        if args.timeout_minutes:
            append_github("GITHUB_OUTPUT", "timeout_minutes", args.timeout_minutes)
        if args.ttl_hours:
            append_github("GITHUB_OUTPUT", "ttl_hours", args.ttl_hours)
        print(
            f"{len(plan['cells'])} cells; topology={plan['topology']} (dn={plan['datanodes']}); "
            f"metric={plan['dataset']['logical_tables']}x{plan['dataset']['rows_per_table']} "
            f"(partitions={plan['dataset']['partitions']}/{plan['dataset']['partition_by']}); "
            f"ordinary={plan['dataset']['ordinary_tables']}x{plan['dataset']['ordinary_rows_per_table']}"
        )
    elif args.command == "image":
        resolved = resolve_images(args.images, args.image, args.tag)
        append_github("GITHUB_OUTPUT", "requested_images", json.dumps(resolved))
        print("GreptimeDB images: " + ", ".join(f"{i['label']}={i['image']}" for i in resolved))
    elif args.command == "regions":
        check_regions(args.bucket, args.runner)
        print(f"bucket and runner both in {args.runner}")
    elif args.command == "manifest":
        plan = json.loads((args.results / "plan.json").read_text(encoding="utf-8"))
        manifest = build_manifest(
            plan,
            json.loads(args.images),
            args.instance_type,
            args.region,
            args.prefix,
        )
        (args.results / "run.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        print("Pinned images: " + ", ".join(f"{i['label']}={i['image']}" for i in manifest["greptimedb_images"]))
    elif args.command == "probe":
        print(json.dumps(probe(args.bucket, args.region, args.endpoint, args.prefix)))
    elif args.command == "inventory":
        result = inventory(args.bucket, args.region, args.endpoint, args.prefix, args.subprefix)
        rendered = json.dumps(result, indent=2) + "\n"
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(rendered, encoding="utf-8")
        print(rendered, end="")
    elif args.command == "cleanup":
        print(json.dumps(cleanup(args.bucket, args.region, args.endpoint, args.prefix)))
    elif args.command == "scrub":
        scrub(args.root, dict(os.environ))
        print(f"credential scrub passed for {args.root}")
    elif args.command == "summary":
        rendered = render_summary(args.root)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(rendered, encoding="utf-8")
        print(rendered, end="")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except ValueError as error:
        print(f"::error::{error}", file=sys.stderr)
        sys.exit(1)
