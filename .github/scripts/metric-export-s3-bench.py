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

"""Compare Metric Engine export-v2 between two images on one cold dataset, to local disk and S3."""

import argparse
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import http.client
import json
import math
import multiprocessing
import os
from pathlib import Path
import random
import re
import shutil
import signal
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = Path(__file__).resolve().parent
MIB, GIB = 1024 ** 2, 1024 ** 3
DATABASE, PHYSICAL_TABLE = "netdata", "greptime_physical_table"
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
START_MS = int(START.timestamp() * 1000)
DAY_MS = 86_400_000
# Netdata-like skew: a few tables hold most of the series.
SKEWED_TABLES, SKEW = 20, 10
SMOKE_TABLES, SMOKE_DAYS, SMOKE_ROWS_PER_UNIT = 50, 7, 500
# Only shapes the calibration day; the measured value scales the other days.
ESTIMATED_BYTES_PER_ROW = 9
ROWS_PER_REQUEST = 50_000
DDL_BATCH = 100
SPILL_LIMIT_GIB = 200
CREDENTIALS_MOUNT = "/run/secrets/aws"
# One row's hash: the first 17 hex digits of an MD5 over every column, read as decimal so that SQL can sum them.
# `||` turns a NULL column into a NULL hash, which the sum leaves out.
ROW_HASH = ("CAST(translate(substr(md5(CAST(ts AS BIGINT) || '|' || host || '|' || instance || '|' || chart || '|' || "
            "dimension || '|' || greptime_value), 1, 17), 'abcdef', '012345') AS BIGINT)")
LOCAL_REFERENCE, S3_REFERENCE = "baseline_packed_p1_local", "baseline_packed_7d_c4_s3"
RESTORE_SOURCE = "candidate_packed_30d_s3"


class AbortRun(RuntimeError):
    """The next cell's result could not be trusted."""


def command(args, **kwargs):
    result = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, **kwargs)
    if result.returncode:
        raise RuntimeError(f"{args[0]} exited with status {result.returncode}")
    return result.stdout


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


@contextmanager
def aws_credentials_file(env):
    """A 0600 AWS credentials file for the containers: `docker create -e` would keep the values in their config."""
    descriptor, name = tempfile.mkstemp(prefix="metric-export-aws-")
    try:
        with os.fdopen(descriptor, "w") as stream:
            stream.write(f"[default]\naws_access_key_id = {env['AWS_ACCESS_KEY_ID']}\n"
                         f"aws_secret_access_key = {env['AWS_SECRET_ACCESS_KEY']}\n")
            if env.get("AWS_SESSION_TOKEN"):
                stream.write(f"aws_session_token = {env['AWS_SESSION_TOKEN']}\n")
        yield Path(name)
    finally:
        os.unlink(name)


# Dataset generation


def table_weights(num_tables):
    return [SKEW if table < SKEWED_TABLES else 1 for table in range(num_tables)]


def shape_day(rows_per_unit):
    """Splits one weight unit's daily rows into (series, samples per series)."""
    series = max(1, min(40, rows_per_unit // 24))
    return series, max(1, round(rows_per_unit / series))


def calibrated_rows_per_unit(target_bytes, day_bytes, day_rows, num_days, units):
    """Daily rows per weight unit that land the days after the calibration day on target_bytes."""
    if day_bytes <= 0 or day_rows <= 0:
        raise ValueError("calibration day wrote no data")
    return max(1, round((target_bytes - day_bytes) / (num_days - 1) / (day_bytes / day_rows) / units))


def span_rows(spans):
    return sum((stop - start) * (last - first) for _, start, stop, first, last in spans)


def plan_requests(weights, series, samples):
    """Yields lists of (table, series start, series stop, sample start, sample stop), each at most ROWS_PER_REQUEST."""
    step = max(1, ROWS_PER_REQUEST // samples)
    spans, rows = [], 0
    for table, weight in enumerate(weights):
        for start in range(0, weight * series, step):
            stop = min(start + step, weight * series)
            for first in range(0, samples, ROWS_PER_REQUEST):
                span = (table, start, stop, first, min(first + ROWS_PER_REQUEST, samples))
                if spans and rows + span_rows([span]) > ROWS_PER_REQUEST:
                    yield spans
                    spans, rows = [], 0
                spans.append(span)
                rows += span_rows([span])
    yield spans


def varint(value):
    encoded = bytearray()
    while value > 127:
        encoded.append(value & 127 | 128)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


def field(number, payload):
    return bytes([number << 3 | 2]) + varint(len(payload)) + payload


def snappy(payload):
    """Snappy block format holding only literals: valid to decode, and needs no compressor."""
    parts = [varint(len(payload))]
    for start in range(0, len(payload), 65536):
        literal = payload[start:start + 65536]
        parts += [b"\xf4", struct.pack("<H", len(literal) - 1), literal]
    return b"".join(parts)


def labels(table, series):
    subsystem = table % 40
    return {"__name__": f"m_{table:04d}", "chart": f"netdata.subsystem_{subsystem:02d}.metric_{table:04d}",
            "dimension": f"dim_{series:04d}_received",
            "host": f"prod-node-eu-west-{series % 16:02d}.example.internal",
            "instance": f"10.42.{series % 7}.{series % 251}:19999"}


def remote_write_body(day, samples, spans):
    """Prometheus remote write request with each span's series and their share of the day's `samples`."""
    request, window = [], None
    for table, start, stop, first, last in spans:
        if window != (first, last):
            window, count = (first, last), last - first
            stamps = [b"\x10" + varint(START_MS + day * DAY_MS + sample * DAY_MS // samples)
                      for sample in range(first, last)]
            heads = [bytes([0x12, 9 + len(stamp), 0x09]) for stamp in stamps]
        generator = random.Random(f"{day}/{table}/{start}/{first}")
        for series in range(start, stop):
            encoded = b"".join(field(1, field(1, name.encode()) + field(2, value.encode()))
                               for name, value in labels(table, series).items())
            # A gauge quantized to 1/1000 over 24 random bits: its double does not compress away.
            level = generator.randrange(100_000_000)
            noise = struct.unpack(f"<{count}I", generator.randbytes(count * 4))
            values = struct.pack(f"<{count}d", *[(level + (word >> 8)) / 1000 for word in noise])
            request.append(field(1, encoded + b"".join(
                [head + values[at * 8:at * 8 + 8] + stamps[at] for at, head in enumerate(heads)])))
    return snappy(b"".join(request))


def send_request(port, day, samples, spans):
    body = remote_write_body(day, samples, spans)
    # Retrying is safe: the same series and timestamps overwrite themselves, and prepare_dataset counts rows.
    for attempt in range(6):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=600)
        try:
            connection.request("POST", f"/v1/prometheus/write?db={DATABASE}", body, {
                "Content-Encoding": "snappy", "Content-Type": "application/x-protobuf"})
            response = connection.getresponse()
            detail = response.read()
        finally:
            connection.close()
        if response.status < 300:
            return span_rows(spans)
        if response.status < 500 and response.status != 429:
            break
        time.sleep(2 ** attempt)
    raise RuntimeError(f"remote write failed (HTTP {response.status}): {detail[:500]!r}")


def fingerprint_query(table):
    # Offsetting timestamps keeps their sum within 64 bits. The sum of row hashes may wrap: it stays independent of
    # row order, and unlike the other columns it changes when two rows swap their values.
    return ("SELECT count(*), CAST(min(ts) AS BIGINT), CAST(max(ts) AS BIGINT), "
            f"sum(CAST(ts AS BIGINT) - {START_MS}), min(greptime_value), max(greptime_value), sum(greptime_value), "
            f"sum({ROW_HASH}) FROM {table}")


def table_ddl(table):
    return (f"CREATE TABLE m_{table:04d} (ts TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE, host STRING, "
            "instance STRING, chart STRING, dimension STRING, PRIMARY KEY(host, instance, chart, dimension)) "
            f"ENGINE=metric WITH (on_physical_table='{PHYSICAL_TABLE}')")


# Host sampling


def metric_values(text):
    values = {}
    for line in text.splitlines():
        if line and not line.startswith("#"):
            key, value = line.rsplit(" ", 1)
            values[key] = float(value)
    return values


def s3_counter_deltas(before, after):
    before = metric_values(before)
    return {key: value - before.get(key, 0) for key, value in metric_values(after).items()
            if key.startswith("opendal") and 'scheme="s3"' in key and ("_count{" in key or "_sum{" in key)}


def s3_written_bytes(deltas):
    # HTTP request bytes include the finished parts of a multipart upload still in progress.
    return int(sum(value for key, value in deltas.items()
                   if key.startswith("opendal_http_request_bytes_sum{") and 'operation="write"' in key))


def host_memory():
    if not Path("/proc/vmstat").exists():
        return None
    vm = dict(line.split() for line in Path("/proc/vmstat").read_text().splitlines())
    return {"pswpout_pages": int(vm["pswpout"]), "pswpin_pages": int(vm["pswpin"]),
            "oom_kill": int(vm.get("oom_kill", 0))}


def process_usage(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except (OSError, IndexError):
        return {}
    usage = {"cpu_seconds": (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK"),
             "rss_bytes": int(stat[21]) * os.sysconf("SC_PAGE_SIZE")}
    try:
        usage["open_fds"] = len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        pass
    return usage


def directory_bytes(root):
    total = 0
    for parent, _, files in os.walk(root):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(parent, name))
            except OSError:
                pass  # The server deletes files while this walks them.
    return total


class Monitor:
    """Samples the server process and its spill directory every 0.5 s."""

    def __init__(self, pid, spill):
        self.pid, self.spill, self.samples = pid, spill, []
        self.before = host_memory()
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def sample(self):
        self.samples.append({"time": time.time(), "spill_bytes": directory_bytes(self.spill),
                             **process_usage(self.pid)})

    def run(self):
        while not self.done.is_set():
            self.sample()
            self.done.wait(0.5)

    def stop(self):
        self.done.set()
        self.thread.join()
        self.sample()
        after = host_memory()

        def peak(name):
            return max((sample[name] for sample in self.samples if name in sample), default=None)

        cpu = [sample["cpu_seconds"] for sample in self.samples if "cpu_seconds" in sample]
        return {"peak_rss_bytes": peak("rss_bytes"), "peak_fds": peak("open_fds"),
                "peak_spill_bytes": peak("spill_bytes"), "server_cpu_seconds": cpu[-1] - cpu[0] if cpu else None,
                "host_counter_deltas": {key: after[key] - self.before[key] for key in after} if after else None}


# Server log parsing


def parse_size(text):
    number, unit = re.fullmatch(r"([\d.]+)([KMGTPE]i)?B", text).groups()
    return round(float(number) * 1024 ** ("KMGTPE".index(unit[0]) + 1 if unit else 0))


def parse_duration(text):
    number, unit = re.fullmatch(r"([\d.]+)(ns|µs|ms|s)", text).groups()
    return float(number) * {"ns": 1e-9, "µs": 1e-6, "ms": 1e-3, "s": 1}[unit]


JOB = re.compile(r"Export job finished: (?P<name>.+?): rows=(?P<rows>\d+), bytes=(?P<bytes>\S+), "
                 r"elapsed=(?P<elapsed>\S+), throughput=(?P<throughput>\S+)/s, first_batch=(?P<first_batch>\S+), "
                 r"scan_wait=(?P<scan_wait>\S+), write=(?P<write>\S+)")


def parse_export_jobs(log):
    """Stage timings of every export job the server logged; empty for images without those lines."""
    jobs = []
    for match in JOB.finditer(log):
        job = match.groupdict()
        jobs.append({"name": job["name"], "rows": int(job["rows"]), "bytes": parse_size(job["bytes"]),
                     "throughput_bytes_per_second": parse_size(job["throughput"]),
                     "first_batch_seconds": None if job["first_batch"] == "none" else parse_duration(
                         job["first_batch"]),
                     **{name + "_seconds": parse_duration(job[name]) for name in ("elapsed", "scan_wait", "write")}})
    return jobs


# Results


def docker_timestamp(value):
    # Docker emits nanoseconds; datetime accepts at most microseconds.
    return datetime.fromisoformat(re.sub(r"(\.\d{6})\d+", r"\1", value).replace("Z", "+00:00"))


def fingerprint_mismatches(source, target):
    """Tables whose membership, counts, timestamps or values differ. Sums of doubles depend on scan order."""

    def equal(left, right):
        if isinstance(left, float) and isinstance(right, float):
            return math.isclose(left, right, rel_tol=1e-9, abs_tol=1e-2)
        return left == right

    return sorted(table for table in source.keys() | target.keys()
                  if table not in source or table not in target or len(source[table]) != len(target[table])
                  or not all(map(equal, source[table], target[table])))


def dataset_warnings(dataset):
    warnings = []
    if dataset["sst_count"] != dataset["num_days"]:
        warnings.append(f"{dataset['sst_count']} SSTs instead of one for each of {dataset['num_days']} days")
    if dataset["target_ratio"] is not None and abs(dataset["target_ratio"] - 1) > 0.1:
        warnings.append(f"the dataset is {dataset['target_ratio']:.0%} of its target size")
    return warnings


def throughput(cell):
    if not cell.get("output_bytes") or not cell.get("wall_seconds"):
        return None
    return cell["output_bytes"] / MIB / cell["wall_seconds"]


def speedup(cell, reference):
    """Wall time ratio; a reference that timed out only gives a lower bound."""
    if not reference or cell["outcome"] != "passed" or reference["outcome"] not in ("passed", "timed_out"):
        return "n/a"
    bound = "≥" if reference["outcome"] == "timed_out" else ""
    return f"{bound}{reference['wall_seconds'] / cell['wall_seconds']:.2f}x"


def format_bytes(value):
    if value is None:
        return "n/a"
    return f"{value / GIB:.2f} GiB" if value >= GIB else f"{value / MIB:.1f} MiB"


def format_number(value, digits=1):
    return "n/a" if value is None else f"{value:.{digits}f}"


def render_summary(result):
    lines = ["# Metric export cold-disk and S3 benchmark", ""]
    if result["smoke"]:
        lines += ["Smoke run on MinIO without page cache drops: its timings mean nothing.", ""]
    for role, image in result["images"].items():
        lines.append(f"- {role}: `{image['reference']}` ({image['version']}, `{image['digest']}`)")
    dataset = result.get("dataset")
    if dataset:
        target = "" if dataset["target_ratio"] is None else (
            f" ({dataset['target_ratio']:.1%} of the {dataset['target_gib']:.0f} GiB target)")
        lines.append(f"- dataset: {dataset['num_tables']} logical tables, {dataset['row_count']:,} rows, "
                     f"{format_bytes(dataset['disk_bytes'])}{target} in {dataset['sst_count']} SSTs for "
                     f"{dataset['num_days']} days, {dataset['start_time']} to {dataset['end_time']}")
        lines += [f"- **dataset check failed**: {warning}" for warning in dataset_warnings(dataset)]
    cells = result["cells"]
    by_name = {cell["name"]: cell for cell in cells}
    lines += ["", f"| Cell | Result | Wall s | Output | MiB/s | vs `{LOCAL_REFERENCE}` | vs `{S3_REFERENCE}` | "
              "Peak RSS | Peak spill MiB | Peak FDs | Server CPU s | Cold cache |",
              "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |"]
    for cell in cells:
        spill = cell.get("peak_spill_bytes")
        lines.append("| " + " | ".join([
            cell["name"], cell["outcome"], format_number(cell.get("wall_seconds")),
            format_bytes(cell.get("output_bytes")), format_number(throughput(cell)),
            speedup(cell, by_name.get(LOCAL_REFERENCE)), speedup(cell, by_name.get(S3_REFERENCE)),
            format_bytes(cell.get("peak_rss_bytes")), format_number(None if spill is None else spill / MIB),
            str(cell.get("peak_fds") or "n/a"), format_number(cell.get("server_cpu_seconds")),
            cell.get("drop_caches", "n/a")]) + " |")
    lines += ["", "| Cell | Export jobs | Sum scan_wait s | Sum write s | Slowest job | Slowest job MiB/s |",
              "| --- | ---: | ---: | ---: | --- | ---: |"]
    for cell in cells:
        jobs = cell.get("export_jobs")
        if jobs:
            slowest = max(jobs, key=lambda job: job["elapsed_seconds"])
            lines.append(f"| {cell['name']} | {len(jobs)} | {sum(job['scan_wait_seconds'] for job in jobs):.1f} | "
                         f"{sum(job['write_seconds'] for job in jobs):.1f} | {slowest['name']} "
                         f"({slowest['elapsed_seconds']:.1f} s) | "
                         f"{slowest['throughput_bytes_per_second'] / MIB:.1f} |")
        else:
            lines.append(f"| {cell['name']} | n/a | n/a | n/a | n/a | n/a |")
    lines.append("")
    for cell in cells:
        if cell.get("error"):
            lines.append(f"- `{cell['name']}`: {cell['error']}")
        counters = cell.get("host_counter_deltas") or {}
        if counters.get("pswpout_pages") or counters.get("oom_kill"):
            lines.append(f"- `{cell['name']}`: host swapped out {counters['pswpout_pages']} pages and had "
                         f"{counters['oom_kill']} OOM kills; treat its time with care")
    restore = result.get("restore")
    if restore:
        parity = "not checked" if "mismatched_tables" not in restore else (
            f"{len(restore['mismatched_tables'])} of {restore['compared_tables']} tables mismatched, "
            f"{restore['target_rows']:,} of {restore['source_rows']:,} physical rows")
        lines.append(f"- restore of `{RESTORE_SOURCE}` with the baseline image: **{restore['outcome']}**; "
                     f"verify {format_number(restore.get('verify_seconds'))} s, "
                     f"import {format_number(restore.get('import_seconds'))} s; {parity}")
        if restore.get("error"):
            lines.append(f"- restore error: {restore['error']}")
    lines += ["", "A `timed_out` cell reports the bytes its export had written so far, and `≥` marks a ratio against "
              "such a cell. Wall time is the CLI container's run time. RSS, CPU, FDs and spill are 0.5 s samples "
              "of the server, not exact peaks. Each cell starts a new server on the same data directory."]
    return "\n".join(lines) + "\n"


@dataclass(frozen=True)
class Cell:
    name: str
    role: str
    s3: bool
    args: tuple
    timeout_minutes: float = math.inf


def benchmark_cells(smoke, baseline_minutes, start_time, end_time):
    packed = ("--pack-metric-data", "--parallelism", "1")

    def chunked(window, parallelism):
        return (*packed, "--start-time", start_time, "--end-time", end_time, "--chunk-time-window", window,
                "--chunk-parallelism", parallelism)

    # Baseline cells run first: the candidate may write metadata an older image cannot read.
    return [
        Cell("baseline_ordinary_local", "baseline", False, ("--parallelism", "8"), baseline_minutes),
        Cell(LOCAL_REFERENCE, "baseline", False, packed, baseline_minutes * 1.5),
        Cell(S3_REFERENCE, "baseline", True, chunked("2d" if smoke else "7d", "4"), baseline_minutes * 1.5),
        Cell("candidate_packed_p1_local", "candidate", False, packed),
        Cell("candidate_packed_p1_s3", "candidate", True, packed),
        Cell(RESTORE_SOURCE, "candidate", True, chunked("3d" if smoke else "30d", "2")),
    ]


class Benchmark:
    def __init__(self, env, credentials):
        self.credentials = credentials
        self.smoke = env["SMOKE"] == "true"
        self.num_tables = SMOKE_TABLES if self.smoke else int(env["NUM_TABLES"])
        self.num_days = SMOKE_DAYS if self.smoke else int(env["NUM_DAYS"])
        self.target_bytes = int(env["TARGET_GIB"]) * GIB
        self.baseline_minutes = float(env["BASELINE_TIMEOUT_MINUTES"])
        self.run_restore = env["RUN_S3_RESTORE"] == "true"
        self.deadline = float(env["BENCHMARK_DEADLINE"])
        self.prefix = env["RUN_PREFIX"]
        if not re.fullmatch(r"metric-export-bench/[0-9]+-[0-9]+/", self.prefix):
            raise ValueError("RUN_PREFIX must be metric-export-bench/<run>-<attempt>/")
        self.bucket, self.region = env["S3_BUCKET"], env["S3_REGION"]
        self.container_endpoint = env.get("S3_CONTAINER_ENDPOINT", "")
        if self.container_endpoint and not self.smoke:
            raise ValueError("Custom S3 endpoints are restricted to smoke runs")
        self.results = Path(env["RESULTS"]).resolve()
        self.results.mkdir(parents=True, exist_ok=False)
        disk = Path(env["DISK_ROOT"]).resolve()
        self.data, self.restored = disk / "data", disk / "restored"
        self.exports, self.spill = disk / "exports", disk / "spill"
        for path in (self.data, self.restored, self.exports, self.spill):
            path.mkdir(parents=True, exist_ok=False)
        self.port = int(env.get("BENCH_HTTP_PORT", "19410"))
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.network = "metric-export-" + self.prefix.split("/")[1]
        self.server, self.client = self.network + "-db", self.network + "-cli"
        self.server_pid = 0
        self.end_time = (START + timedelta(days=self.num_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.start_time = START.strftime("%Y-%m-%dT%H:%M:%SZ")
        requested = {"baseline": env["BASELINE_IMAGE"], "candidate": env["CANDIDATE_IMAGE"]}
        self.result = {"smoke": self.smoke, "cells": [], "images": {
            role: {"reference": reference, "version": "unknown", "digest": "unknown"}
            for role, reference in requested.items()}}

    def docker(self, *args, **kwargs):
        return command(["docker", *args], **kwargs)

    def remaining(self):
        return self.deadline - time.time()

    def publish(self):
        write_json(self.results / "results.json", self.result)
        (self.results / "summary.md").write_text(render_summary(self.result))

    def prepare_images(self):
        for role, image in self.result["images"].items():
            subprocess.run(["bash", str(HERE / "pull-benchmark-image.sh"), image["reference"]], check=True,
                           stdout=subprocess.DEVNULL)
            inspected = json.loads(self.docker("image", "inspect", image["reference"]))[0]
            # Run by ID, so a tag that moves mid-run changes nothing.
            image.update(id=inspected["Id"], digest=(inspected["RepoDigests"] or ["unknown"])[0],
                         platform=f"{inspected['Os']}/{inspected['Architecture']}")
            version = self.docker("run", "--rm", image["id"], "--version")
            (self.results / f"{role}-version.txt").write_text(version)
            fields = dict(re.findall(r"^(\w+): *(.*)$", version, re.MULTILINE))
            image["version"] = f"{fields.get('version', 'unknown')} {fields.get('commit', '')[:12]}".strip()
            for args, required in ((("export-v2", "create"), "--pack-metric-data"),
                                   (("export-v2", "verify"), "--snapshot"), (("import-v2",), "--task-parallelism")):
                if required not in self.docker("run", "--rm", image["id"], "cli", "data", *args, "--help"):
                    raise RuntimeError(f"{role} image lacks `{' '.join(args)} {required}`")

    def sql(self, query, database=DATABASE, path="/v1/sql"):
        body = urllib.parse.urlencode({"db": database, "sql": query}).encode()
        request = urllib.request.Request(self.base_url + path, body)
        try:
            with urllib.request.urlopen(request, timeout=3600) as response:
                return json.load(response)["output"]
        except urllib.error.HTTPError as error:
            raise RuntimeError(f"SQL failed: {error.read()[:1000]!r}") from error

    def rows(self, query):
        return self.sql(query)[0]["records"]["rows"]

    def metrics(self):
        try:
            with urllib.request.urlopen(self.base_url + "/metrics", timeout=10) as response:
                return response.read().decode()
        except OSError:
            return ""

    def credential_mount(self, s3):
        # Greptime falls back to this file when neither the CLI flags nor the COPY statement carry credentials.
        return ["-v", f"{self.credentials}:{CREDENTIALS_MOUNT}:ro",
                "-e", f"AWS_SHARED_CREDENTIALS_FILE={CREDENTIALS_MOUNT}"] if s3 else []

    def start_server(self, role, data, s3):
        config = data / "config.toml"
        config.write_text(f'''enable_telemetry = false
[http]
addr = "0.0.0.0:4000"
[grpc]
bind_addr = "0.0.0.0:4001"
[mysql]
enable = false
[postgres]
enable = false
[storage]
type = "File"
data_home = "/data/db"
copy_root = "/exports"
[query]
# Without a limit the server never spills. 50% is the example value in config/standalone.example.toml.
memory_pool_size = "50%"
experimental_spill_mode = "custom"
experimental_spill_path = "/spill"
experimental_spill_max_temp_directory_size = "{SPILL_LIMIT_GIB}GiB"
[logging]
dir = "/data/logs"
level = "info"
''')
        self.docker("run", "-d", "--name", self.server, "--network", self.network, "--network-alias", "metric-db",
                    "--user", f"{os.getuid()}:{os.getgid()}", "--add-host", "host.docker.internal:host-gateway",
                    "-p", f"127.0.0.1:{self.port}:4000", "-v", f"{data}:/data", "-v", f"{self.exports}:/exports",
                    "-v", f"{self.spill}:/spill", *self.credential_mount(s3), self.result["images"][role]["id"],
                    "standalone", "start", "-c", "/data/config.toml")
        self.server_pid = int(self.docker("inspect", "-f", "{{.State.Pid}}", self.server))
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(self.base_url + "/v1/capabilities", timeout=2) as response:
                    capabilities = json.load(response)
            except OSError:
                if self.docker("inspect", "-f", "{{.State.Running}}", self.server).strip() != "true":
                    break
                time.sleep(1)
                continue
            for name in ("metric_packed_export", "metric_packed_import", "metric_batch_ddl"):
                if capabilities.get(name) != 1:
                    raise RuntimeError(f"{role} server lacks the {name} capability")
            return
        raise RuntimeError(f"{role} server did not become ready")

    def stop_server(self, log):
        """Stops and removes the server, keeps its log, and returns an error if it did not exit cleanly."""
        self.docker("stop", "-t", "60", self.server)
        state = json.loads(self.docker("inspect", "-f", "{{json .State}}", self.server))
        with log.open("w") as output:
            subprocess.run(["docker", "logs", self.server], stdout=output, stderr=subprocess.STDOUT, check=True)
        self.docker("rm", self.server)
        self.server_pid = 0
        if state["OOMKilled"] or state["ExitCode"]:
            return f"server exited with status {state['ExitCode']}, OOM killed: {state['OOMKilled']}"
        return None

    def run_cli(self, role, args, s3, timeout_seconds, evidence, on_timeout=lambda: None):
        """Runs one CLI container; a timeout is an outcome, not an error."""
        if s3:
            args = [*args, "--s3", "--s3-region", self.region]
            if self.container_endpoint:
                args = [*args, "--s3-endpoint", self.container_endpoint]
        self.docker("create", "--name", self.client, "--network", self.network,
                    "--user", f"{os.getuid()}:{os.getgid()}", "--add-host", "host.docker.internal:host-gateway",
                    *self.credential_mount(s3), "-v", f"{evidence}:/evidence", "-v", f"{self.exports}:/exports",
                    "--entrypoint", "greptime", self.result["images"][role]["id"],
                    "--log-dir", "/evidence/cli-logs", "cli", "data", *args)
        try:
            started = time.monotonic()
            self.docker("start", self.client)
            try:
                self.docker("wait", self.client, timeout=max(1, timeout_seconds))
            except subprocess.TimeoutExpired:
                wall = time.monotonic() - started
                on_timeout()
                # Unlike `docker kill`, this accepts a CLI that has just exited by itself.
                self.docker("stop", "-t", "0", self.client)
                return {"outcome": "timed_out", "wall_seconds": wall,
                        "error": f"stopped at its {timeout_seconds:.0f} s limit"}
            state = json.loads(self.docker("inspect", "-f", "{{json .State}}", self.client))
            wall = (docker_timestamp(state["FinishedAt"]) - docker_timestamp(state["StartedAt"])).total_seconds()
            if state["ExitCode"] or state["OOMKilled"]:
                return {"outcome": "failed", "wall_seconds": wall,
                        "error": f"CLI exited with status {state['ExitCode']}; see {evidence.name}/cli.log"}
            return {"outcome": "passed", "wall_seconds": wall}
        finally:
            with (evidence / "cli.log").open("w") as output:
                subprocess.run(["docker", "logs", self.client], stdout=output, stderr=subprocess.STDOUT)
            self.docker("rm", "-f", self.client)

    def sst_stats(self):
        files, size = self.rows(
            "SELECT count(*), CAST(sum(file_size + COALESCE(index_file_size, 0)) AS BIGINT) "
            "FROM information_schema.ssts_manifest "
            f"WHERE region_group = 0 AND table_dir LIKE '%/{DATABASE}/%'")[0]
        return {"sst_count": files, "disk_bytes": size or 0}

    def ingest_day(self, pool, day, weights, series, samples):
        futures = [pool.submit(send_request, self.port, day, samples, spans)
                   for spans in plan_requests(weights, series, samples)]
        rows = sum(future.result() for future in futures)
        self.sql(f"ADMIN flush_table('{PHYSICAL_TABLE}')")
        return rows

    def check_disk_space(self):
        # The dataset, one local export and the spill directory share the disk.
        needed, free = 2 * self.target_bytes + SPILL_LIMIT_GIB * GIB, shutil.disk_usage(self.data).free
        if not self.smoke and free < needed:
            raise RuntimeError(f"{self.data} has {format_bytes(free)} free; the run needs {format_bytes(needed)}")

    def prepare_dataset(self):
        self.check_disk_space()
        weights = table_weights(self.num_tables)
        self.sql(f"CREATE DATABASE {DATABASE}", "public")
        self.sql(f"CREATE TABLE {PHYSICAL_TABLE} (ts TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE) "
                 "ENGINE=metric WITH (physical_metric_table='', 'compaction.type'='twcs', "
                 "'compaction.twcs.time_window'='1d')")
        for base in range(0, self.num_tables, DDL_BATCH):
            self.sql(";".join(map(table_ddl, range(base, min(base + DDL_BATCH, self.num_tables)))),
                     path="/v1/ddl/logical-tables")
        rows_per_unit = SMOKE_ROWS_PER_UNIT if self.smoke else max(
            1, self.target_bytes // (self.num_days * ESTIMATED_BYTES_PER_ROW * sum(weights)))
        rows = 0
        # Spawn, because this process has threads.
        with ProcessPoolExecutor(max(2, (os.cpu_count() or 2) // 2),
                                 mp_context=multiprocessing.get_context("spawn")) as pool:
            for day in range(self.num_days):
                started = time.monotonic()
                series, samples = shape_day(rows_per_unit)
                rows += self.ingest_day(pool, day, weights, series, samples)
                elapsed = time.monotonic() - started
                if day == 0 and not self.smoke:
                    measured = self.sst_stats()
                    rows_per_unit = calibrated_rows_per_unit(
                        self.target_bytes, measured["disk_bytes"], rows, self.num_days, sum(weights))
                    projected = elapsed * rows_per_unit * sum(weights) / rows * (self.num_days - 1)
                    print(f"Calibrated {measured['disk_bytes'] / rows:.2f} bytes/row; "
                          f"about {projected / 60:.0f} minutes of ingest left", flush=True)
                    if projected > self.remaining():
                        raise RuntimeError(f"Ingest needs about {projected / 60:.0f} more minutes, past the benchmark "
                                           "deadline; lower target_gib or raise benchmark_timeout_minutes")
                print(f"Day {day + 1}/{self.num_days}: {rows:,} rows total, {elapsed:.1f} s", flush=True)
        stats = self.sst_stats()
        for _ in range(10):
            self.sql(f"ADMIN compact_table('{PHYSICAL_TABLE}')")
            previous, stats = stats, self.sst_stats()
            if stats["sst_count"] in (self.num_days, previous["sst_count"]):
                break
        counted = self.rows(f"SELECT count(*) FROM {PHYSICAL_TABLE}")[0][0]
        if counted != rows:
            raise RuntimeError(f"physical table holds {counted} rows, expected {rows}")
        self.result["dataset"] = {
            "num_tables": self.num_tables, "num_days": self.num_days, "row_count": rows,
            "disk_bytes": stats["disk_bytes"], "disk_gib": round(stats["disk_bytes"] / GIB, 3),
            "target_gib": None if self.smoke else self.target_bytes / GIB, "sst_count": stats["sst_count"],
            "target_ratio": None if self.smoke else stats["disk_bytes"] / self.target_bytes,
            "start_time": self.start_time, "end_time": self.end_time}
        print(json.dumps(self.result["dataset"]), flush=True)

    def fingerprints(self):
        """One aggregate row for every logical table the server has, whether or not the benchmark created it."""
        tables = [name for (name,) in self.rows(
            f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{DATABASE}'")
                  if name != PHYSICAL_TABLE]
        with ThreadPoolExecutor(8) as pool:
            return dict(zip(tables, pool.map(lambda table: self.rows(fingerprint_query(table))[0], tables)))

    def drop_caches(self):
        if self.smoke:
            return "not dropped"
        status = subprocess.run(["sudo", "-n", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode
        if status:
            raise AbortRun(f"could not drop the page cache (status {status}); timings would not be cold")
        return "dropped"

    def empty_spill(self):
        for path in self.spill.iterdir():
            shutil.rmtree(path) if path.is_dir() else path.unlink()

    def location(self, cell):
        return f"s3://{self.bucket}/{self.prefix}{cell.name}" if cell.s3 else f"file:///exports/{cell.name}"

    def inventory(self, name, evidence):
        command(["uv", "run", str(HERE / "metric-export-s3-ops.py"), "inventory", "--cell", name,
                 "--output", str(evidence / "s3-inventory.json")])
        return json.loads((evidence / "s3-inventory.json").read_text())["bytes"]

    def export(self, cell, evidence, record):
        """Runs one cell's export on its own server and fills the record."""
        timeout = min(cell.timeout_minutes * 60, self.remaining())
        local = self.exports / cell.name
        partial = {}

        def capture_partial():
            # An unfinished multipart upload is in no S3 listing, so count what the server sent.
            partial["metrics"] = self.metrics()
            partial["bytes"] = directory_bytes(local)

        try:
            self.start_server(cell.role, self.data, cell.s3)
            before = self.metrics()
            monitor = Monitor(self.server_pid, self.spill)
            try:
                record.update(self.run_cli(
                    cell.role, ["export-v2", "create", "--addr", "metric-db:4000", "--to", self.location(cell),
                                "--schemas", DATABASE, *cell.args, "--timeout", f"{int(timeout) + 600}s",
                                "--no-proxy", "--progress", "never"],
                    cell.s3, timeout, evidence, capture_partial))
            finally:
                record.update(monitor.stop())
                write_json(evidence / "samples.json", monitor.samples)
            after = partial["metrics"] if partial else self.metrics()
            (evidence / "before.prom").write_text(before)
            (evidence / "after.prom").write_text(after)
            record["s3_counter_deltas"] = s3_counter_deltas(before, after)
        finally:
            try:
                unclean = self.stop_server(evidence / "server.log")
            except Exception as error:
                unclean = f"could not confirm a clean server exit: {error}"
            if unclean:
                # Every later cell reads the same data directory.
                raise AbortRun("; ".join(filter(None, [unclean, record.get("error")])))
        record["export_jobs"] = parse_export_jobs((evidence / "server.log").read_text(errors="replace"))
        if cell.s3:
            record["output_bytes"] = self.inventory(cell.name, evidence)
            if record["outcome"] == "timed_out":
                record["output_bytes"] = max(record["output_bytes"], s3_written_bytes(record["s3_counter_deltas"]))
        else:
            record["output_bytes"] = partial.get("bytes", directory_bytes(local))

    def run_cell(self, cell):
        record = {"name": cell.name, "image": cell.role, "outcome": "failed", "arguments": list(cell.args)}
        self.result["cells"].append(record)
        if self.remaining() <= 0:
            record.update(outcome="skipped", error="no time left before the benchmark deadline")
            self.publish()
            return
        print(f"Starting {cell.name}", flush=True)
        evidence = self.results / cell.name
        evidence.mkdir()
        self.empty_spill()
        try:
            record["drop_caches"] = self.drop_caches()
            self.export(cell, evidence, record)
        except Exception as error:  # One cell's failure must not lose the other cells.
            record.update(outcome="failed", error=f"{type(error).__name__}: {error}")
            if isinstance(error, AbortRun):
                raise
        finally:
            shutil.rmtree(self.exports / cell.name, ignore_errors=True)
            self.publish()
        print(f"Finished {cell.name}: {record['outcome']}, {format_number(record.get('wall_seconds'))} s", flush=True)

    def restore(self, source):
        record = self.result["restore"] = {"outcome": "failed"}
        exported = next(cell for cell in self.result["cells"] if cell["name"] == RESTORE_SOURCE)
        if exported["outcome"] != "passed":
            record["error"] = f"{RESTORE_SOURCE} did not pass"
            return
        location = f"s3://{self.bucket}/{self.prefix}{RESTORE_SOURCE}"
        steps = (("verify", ["export-v2", "verify", "--snapshot", location]),
                 ("import", ["import-v2", "--addr", "metric-db:4000", "--from", location, "--task-parallelism", "8",
                             "--state-path", "/evidence/import-state.json", "--timeout",
                             f"{max(1, int(self.remaining())) + 600}s", "--no-proxy", "--progress", "never"]))
        server_log = self.results / "restore-server.log"
        self.empty_spill()
        try:
            self.start_server("baseline", self.restored, True)
            for step, args in steps:
                evidence = self.results / f"restore_{step}"
                evidence.mkdir()
                print(f"Starting restore {step}", flush=True)
                outcome = self.run_cli("baseline", args, True, self.remaining(), evidence)
                record[f"{step}_seconds"] = outcome["wall_seconds"]
                if outcome["outcome"] != "passed":
                    record.update(outcome=outcome["outcome"], error=f"{step}: {outcome['error']}")
                    return
            target = self.fingerprints()
            rows = self.rows(f"SELECT count(*) FROM {PHYSICAL_TABLE}")[0][0]
            mismatched = fingerprint_mismatches(source, target)
            write_json(self.results / "fingerprints.json", {"source": source, "target": target})
            record.update(mismatched_tables=mismatched, compared_tables=len(source), target_rows=rows,
                          source_rows=self.result["dataset"]["row_count"])
            if mismatched or rows != record["source_rows"]:
                record["error"] = "restored data differs from the source"
            else:
                record["outcome"] = "passed"
        finally:
            unclean = self.stop_server(server_log)
            if unclean and record["outcome"] == "passed":
                record.update(outcome="failed", error=unclean)

    def run(self):
        self.prepare_images()
        self.docker("network", "create", self.network)
        try:
            self.start_server("baseline", self.data, False)
            self.prepare_dataset()
            source = self.fingerprints() if self.run_restore else None
        finally:
            unclean = self.stop_server(self.results / "setup-server.log")
        if unclean:
            raise RuntimeError(f"setup {unclean}")
        for cell in benchmark_cells(self.smoke, self.baseline_minutes, self.start_time, self.end_time):
            self.run_cell(cell)
        if self.run_restore:
            try:
                self.restore(source)
            except Exception as error:
                self.result["restore"].update(outcome="failed", error=f"{type(error).__name__}: {error}")
        self.publish()
        # A slow baseline is a result. Anything else short of passing is not.
        failed = [cell["name"] for cell in self.result["cells"] if cell["outcome"] != "passed"
                  and not (cell["image"] == "baseline" and cell["outcome"] == "timed_out")]
        if self.run_restore and self.result["restore"]["outcome"] != "passed":
            failed.append("restore")
        if failed:
            raise RuntimeError("did not pass: " + ", ".join(failed))

    def cleanup(self):
        for name in (self.client, self.server):
            subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(["docker", "network", "rm", self.network], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.publish()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["run"])
    parser.parse_args()

    def cancelled(signum, frame):
        # Not an Exception, so a cancelled cell does not let the next one start.
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, cancelled)
    with aws_credentials_file(os.environ) as credentials:
        benchmark = Benchmark(os.environ, credentials)
        try:
            benchmark.run()
        finally:
            benchmark.cleanup()


if __name__ == "__main__":
    main()
