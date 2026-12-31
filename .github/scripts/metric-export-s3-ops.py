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

"""Dispatch validation and strictly scoped S3 operations for the metric export benchmark."""

import argparse
from decimal import Decimal, InvalidOperation
import http.client
import json
import os
from pathlib import Path
import re
import stat
import sys
import time
import urllib.request

BUDGET_USD = Decimal("25")
OTHER_RESERVE_USD = Decimal("1.50")
PROVISION_MINUTES = 45
QUEUE_MINUTES = 10
CLEANUP_MINUTES = 20
MAX_API_ERRORS = 5
# Local NVMe instance store, GiB.
INSTANCE_DISK_GIB = {"c6id.2xlarge": 441, "c6id.4xlarge": 884}
SPILL_LIMIT_GIB = 200
IMAGE = re.compile(r"(?:docker\.io/)?greptime/greptimedb(?:-nightly|-dev)?"
                   r"(?::[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}|@sha256:[0-9a-f]{64})")
PROBE_BODY = b"metric export benchmark"


def owned_prefix(prefix):
    if not re.fullmatch(r"metric-export-bench/[0-9]+-[0-9]+/", prefix):
        raise ValueError("prefix must be exactly metric-export-bench/<run_id>-<attempt>/")
    return prefix


def boolean(env, name):
    if env[name] not in ("true", "false"):
        raise ValueError(f"{name} must be true or false")
    return env[name] == "true"


def bounded(env, name, low, high):
    value = int(env[name])
    if not low <= value <= high:
        raise ValueError(f"{name} must be {low}..{high}")
    return value


def money(env, name, allow_zero):
    try:
        value = Decimal(env[name])
    except InvalidOperation as error:
        raise ValueError(f"{name} must be a finite USD amount") from error
    if not value.is_finite() or value < 0 or (value == 0 and not allow_zero):
        raise ValueError(f"{name} must be a finite {'nonnegative' if allow_zero else 'positive'} USD amount")
    return value


def benchmark_minutes(env):
    # The teardown watcher is a GitHub-hosted job: timeout + queue + cleanup must fit its 6 hour limit.
    return bounded(env, "BENCHMARK_TIMEOUT_MINUTES", 30, 300)


def plan(env):
    for name in ("BASELINE_IMAGE", "CANDIDATE_IMAGE"):
        if not IMAGE.fullmatch(env[name]):
            raise ValueError(f"{name} must be greptime/greptimedb, greptimedb-nightly or greptimedb-dev "
                             "with a tag or sha256 digest")
    smoke = boolean(env, "SMOKE")
    minutes = benchmark_minutes(env)
    result = {"smoke": smoke, "baseline_image": env["BASELINE_IMAGE"], "candidate_image": env["CANDIDATE_IMAGE"],
              "num_tables": bounded(env, "NUM_TABLES", 10, 10_000), "num_days": bounded(env, "NUM_DAYS", 2, 365),
              "target_gib": bounded(env, "TARGET_GIB", 1, 200),
              "baseline_timeout_minutes": bounded(env, "BASELINE_TIMEOUT_MINUTES", 5, 180),
              "benchmark_timeout_minutes": minutes, "run_s3_restore": boolean(env, "RUN_S3_RESTORE"),
              "prefix": owned_prefix(env["RUN_PREFIX"])}
    if smoke:
        return result
    if env["INSTANCE_TYPE"] not in INSTANCE_DISK_GIB:
        raise ValueError("instance type must be one of " + ", ".join(INSTANCE_DISK_GIB))
    # The disk holds the dataset, one local export and the spill directory at once; ext4 keeps almost 7%.
    if 2 * result["target_gib"] + SPILL_LIMIT_GIB > INSTANCE_DISK_GIB[env["INSTANCE_TYPE"]] * 0.93:
        raise ValueError("target_gib does not fit the instance's NVMe disk")
    ttl = bounded(env, "JANITOR_TTL_HOURS", 2, 24)
    if ttl * 60 < minutes + 120:
        raise ValueError("janitor TTL must be at least the benchmark timeout plus 2 hours")
    if not env["S3_REGION"].strip() or env["S3_REGION"] != env["RUNNER_REGION"]:
        raise ValueError("bucket and runner must use the same nonempty region")
    if not env["S3_BUCKET"].strip():
        raise ValueError("S3 bucket is required")
    prior, hourly = money(env, "PRIOR_SPEND_USD", True), money(env, "EC2_HOURLY_USD", False)
    reservation = hourly * (minutes + PROVISION_MINUTES + QUEUE_MINUTES + CLEANUP_MINUTES) / 60 + OTHER_RESERVE_USD
    if prior + reservation > BUDGET_USD:
        raise ValueError(f"budget exhausted: prior spend {prior} plus this attempt's reserve {reservation} "
                         f"exceeds ${BUDGET_USD}")
    return result | {"instance_type": env["INSTANCE_TYPE"], "janitor_ttl_hours": ttl, "region": env["S3_REGION"],
                     "prior_estimated_usd": str(prior), "attempt_reserve_usd": str(reservation),
                     "ec2_hourly_usd": str(hourly), "other_reserve_usd": str(OTHER_RESERVE_USD),
                     "cost_note": "Estimate, not an AWS billing total or a hard spending cap."}


def client(region, endpoint=None):
    import boto3
    from botocore.config import Config

    if not region.strip():
        raise ValueError("S3 region is required")
    return boto3.client("s3", region_name=region, endpoint_url=endpoint or None, config=Config(
        connect_timeout=10, read_timeout=30, retries={"mode": "standard", "max_attempts": 3}))


def entries(s3, bucket, prefix, scope=""):
    """Every object and every incomplete multipart upload, whose parts no object listing shows."""
    listed = owned_prefix(prefix) + scope

    def collect(operation, field):
        items = [item for page in s3.get_paginator(operation).paginate(Bucket=bucket, Prefix=listed)
                 for item in page.get(field, [])]
        if not all(item["Key"].startswith(listed) for item in items):
            raise ValueError("S3 returned a key outside the owned prefix")
        return items

    return collect("list_objects_v2", "Contents"), collect("list_multipart_uploads", "Uploads")


def inventory(s3, bucket, prefix, cell=None):
    # Each cell's snapshot lives under <run prefix><cell>/.
    if cell is not None and not re.fullmatch(r"[a-z0-9_]+", cell):
        raise ValueError("cell must be lowercase letters, digits and underscores")
    scope = cell + "/" if cell else ""
    objects, uploads = entries(s3, bucket, prefix, scope)
    return {"prefix": prefix + scope, "objects": len(objects), "bytes": sum(item["Size"] for item in objects),
            "incomplete_uploads": len(uploads),
            "measurement": "S3 listing inventory; not request counts or transferred bytes."}


def claim_ownership(path):
    with Path(path).open("a", encoding="utf-8") as stream:
        stream.write("prefix_owned=true\n")
        stream.flush()


def probe(s3, bucket, prefix, on_owned=None):
    before = inventory(s3, bucket, prefix)
    if before["objects"] or before["incomplete_uploads"]:
        raise ValueError("run prefix is already occupied; use a fresh workflow attempt")
    if on_owned is not None:
        on_owned()
    key = prefix + "_probe"
    s3.put_object(Bucket=bucket, Key=key, Body=PROBE_BODY)
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"]
        try:
            if body.read() != PROBE_BODY:
                raise ValueError("S3 probe returned unexpected content")
        finally:
            body.close()
    finally:
        s3.delete_object(Bucket=bucket, Key=key)
    return inventory(s3, bucket, prefix)


def cleanup(s3, bucket, prefix):
    objects, uploads = entries(s3, bucket, prefix)
    for upload in uploads:
        s3.abort_multipart_upload(Bucket=bucket, Key=upload["Key"], UploadId=upload["UploadId"])
    for item in objects:
        s3.delete_object(Bucket=bucket, Key=item["Key"])
    after = inventory(s3, bucket, prefix)
    if after["objects"] or after["incomplete_uploads"]:
        raise RuntimeError("owned S3 prefix is not empty after cleanup")
    return after


def result_files(root):
    def fail(error):
        raise error

    # Unlike Path.rglob, this fails on a missing root or an unreadable directory.
    for parent, directories, files in os.walk(root, onerror=fail):
        for name in directories + files:
            path = Path(parent, name)
            mode = path.lstat().st_mode
            if stat.S_ISREG(mode):
                yield path
            elif not stat.S_ISDIR(mode):
                # The artifact upload follows symlinks, so one could publish a file this scan never read.
                raise ValueError(f"{path} is neither a regular file nor a directory")


def scrub(root, env):
    """Raises unless every result file was read and holds no credential."""
    if not env.get("AWS_ACCESS_KEY_ID") or not env.get("AWS_SECRET_ACCESS_KEY"):
        raise ValueError("credential scan requires both the access key ID and the secret access key")
    secrets = [env[name].encode() for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
               if env.get(name)]
    overlap = max(map(len, secrets)) - 1
    scanned = 0
    for result in result_files(root):
        with result.open("rb") as stream:
            previous = b""
            while chunk := stream.read(1024 * 1024):
                data = previous + chunk
                if any(secret in data for secret in secrets):
                    raise ValueError("credential detected in results; artifact upload is blocked")
                previous = data[-overlap:] if overlap else b""
        scanned += 1
    if not scanned:
        raise ValueError("credential scan found no result files")


def wait_for_benchmark(env, started_at):
    """Bound runner allocation even when the benchmark job never leaves its queue."""
    run_id, attempt = owned_prefix(env["RUN_PREFIX"]).split("/")[1].split("-")
    repo = env["GITHUB_REPOSITORY"]
    if run_id != env["GITHUB_RUN_ID"] or not re.fullmatch(r"[\w.-]+/[\w.-]+", repo):
        raise ValueError("workflow identity does not match its owned resource prefix")
    minutes = benchmark_minutes(env)
    if started_at <= 0:
        raise ValueError("invalid benchmark allocation start")
    # The allocation timestamp keeps a delayed or retried watcher from extending the deadline. This job starts
    # with the benchmark, so counting from now as well leaves time for cleanup within its own limit.
    now = time.time()
    deadline = min(started_at + (PROVISION_MINUTES + minutes + QUEUE_MINUTES) * 60,
                   now + (minutes + QUEUE_MINUTES) * 60)
    queue_deadline = min(deadline, now + QUEUE_MINUTES * 60)
    errors = 0
    request = urllib.request.Request(
        f"https://api.github.com/repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100",
        headers={"Authorization": f"Bearer {env['GH_TOKEN']}", "Accept": "application/vnd.github+json",
                 "X-GitHub-Api-Version": "2022-11-28"})
    while True:
        remaining = deadline - time.time()
        if remaining <= 0:
            raise TimeoutError("benchmark allocation deadline reached; proceeding to resource cleanup")
        delay = 30
        try:
            with urllib.request.urlopen(request, timeout=min(15, remaining)) as response:
                jobs = json.load(response)["jobs"]
        except (OSError, http.client.HTTPException, ValueError) as error:
            errors += 1
            # Failing this step lets the always() steps after it clean up, which ends a healthy benchmark too.
            if errors == MAX_API_ERRORS:
                raise
            delay = 5 * 2 ** errors
            print(f"GitHub API error {errors}/{MAX_API_ERRORS}: {error}", file=sys.stderr)
        else:
            errors = 0
            benchmark = next((job for job in jobs if job["name"] == "benchmark"), {})
            if benchmark.get("status") == "completed":
                return {"benchmark_conclusion": benchmark["conclusion"], "owned_attempt": attempt}
            if benchmark.get("status") != "in_progress" and time.time() >= queue_deadline:
                raise TimeoutError(f"no runner took the benchmark job within {QUEUE_MINUTES} minutes; "
                                   "proceeding to resource cleanup")
        time.sleep(max(0, min(delay, deadline - time.time())))


def cost(env, started_at):
    seconds = max(0, int(time.time()) - started_at)
    hourly = money(env, "EC2_HOURLY_USD", False)
    estimate = hourly * seconds / 3600
    total = money(env, "PRIOR_SPEND_USD", True) + estimate + OTHER_RESERVE_USD
    return {"allocation_window_seconds": seconds, "ec2_hourly_usd": str(hourly),
            "ec2_estimate_usd": str(round(estimate, 4)),
            "campaign_estimate_with_other_reserve_usd": str(round(total, 4)),
            "note": f"Allocation wall-time estimate plus ${OTHER_RESERVE_USD} reserve for S3, disk and IPv4; "
                    "not an AWS bill."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "probe", "inventory", "cleanup", "scrub", "cost",
                                            "wait-for-benchmark"))
    parser.add_argument("--output")
    parser.add_argument("--ownership-output")
    parser.add_argument("--started-at", type=int)
    parser.add_argument("--cell")
    args = parser.parse_args()
    if args.cell is not None and args.command != "inventory":
        parser.error("--cell applies only to inventory")
    if args.ownership_output is not None and args.command != "probe":
        parser.error("--ownership-output applies only to probe")
    if args.command in ("cost", "wait-for-benchmark") and args.started_at is None:
        parser.error(f"{args.command} requires --started-at")
    if args.command == "plan":
        result = plan(os.environ)
    elif args.command == "scrub":
        scrub(os.environ["RESULTS"], os.environ)
        return
    elif args.command == "wait-for-benchmark":
        result = wait_for_benchmark(os.environ, args.started_at)
    elif args.command == "cost":
        result = cost(os.environ, args.started_at)
    else:
        prefix, bucket = owned_prefix(os.environ["RUN_PREFIX"]), os.environ["S3_BUCKET"]
        s3 = client(os.environ["S3_REGION"], os.environ.get("S3_ENDPOINT"))
        if args.command == "inventory":
            result = inventory(s3, bucket, prefix, args.cell)
        elif args.command == "probe":
            on_owned = (lambda: claim_ownership(args.ownership_output)) if args.ownership_output else None
            result = probe(s3, bucket, prefix, on_owned=on_owned)
        else:
            result = cleanup(s3, bucket, prefix)
    rendered = json.dumps(result, indent=2) + "\n"
    if args.output:
        Path(args.output).write_text(rendered)
    print(rendered, end="")


if __name__ == "__main__":
    main()
