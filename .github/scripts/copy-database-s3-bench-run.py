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

"""Host-side runner for copy-database-s3-bench.yml.

Manages ephemeral GreptimeDB standalone/distributed Docker topologies backed by
S3 (or MinIO in smoke mode), loads the dataset once, and runs all configured
EXPLAIN ANALYZE / COPY DATABASE TO / export-v2 cells across 1..4 pinned images.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import http.client
import importlib.util
import json
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
ETCD_IMAGE = "greptime/etcd:3.6.1-debian-12-r3"
METRIC_DB = "metrics"
ORDINARY_DB = "ordinary"
PHYSICAL_TABLE = "greptime_physical_table"
I32_MIN = -(1 << 31)
I32_SPAN = 1 << 32
LINE_BATCH_SIZE = 4000
PROBE_TABLES = 20
PROFILE_SECONDS = 30
PROFILE_DELAY_SECONDS = 2
COMPACTION_SETTLE_POLLS = 3
COMPACTION_SETTLE_TIMEOUT_SECONDS = 600
HEX = "0123456789abcdef"
ALNUM = "bcdfghjklmnpqrstvwxz2456789"
WORDS = (
    "api", "auth", "billing", "cart", "checkout", "gateway", "ingest", "kafka",
    "ledger", "mysql", "nginx", "orders", "redis", "search", "shipping", "worker",
)
ZONES = ("us-west-2a", "us-west-2b", "us-west-2c", "us-west-2d")


def load_control_module():
    spec = importlib.util.spec_from_file_location(
        "copy_database_s3_bench", HERE / "copy-database-s3-bench.py"
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def run_cmd(args: list[str], *, env: dict[str, str] | None = None, check: bool = True) -> str:
    result = subprocess.run(
        args,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=env,
    )
    if check and result.returncode != 0:
        # Never echo argv or combined output indiscriminately; callers handle logs safely.
        raise RuntimeError(f"{args[0]} failed with exit code {result.returncode}")
    return result.stdout


def write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def iso_to_epoch_ms(value: str) -> int:
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def docker_timestamp(value: str) -> datetime:
    trimmed = re.sub(r"(\.\d{6})\d+", r"\1", value).replace("Z", "+00:00")
    return datetime.fromisoformat(trimmed)


def metric_table_tags(index: int, logical_tables: int, tag_pool: int, tags_per_table: int) -> list[int]:
    stride = 7 if tag_pool % 7 != 0 else 5
    base = (index * stride) % tag_pool
    return sorted((base + offset) % tag_pool for offset in range(tags_per_table))


def build_table_id_hash_partition_sql(database: str, table: str, partitions: int) -> str:
    """Partition a Metric physical table by iceberg_hash(__table_id) over the full i32 range."""
    if partitions < 2:
        raise ValueError("partitions must be >= 2")
    bounds = [I32_MIN + (I32_SPAN * idx) // partitions for idx in range(1, partitions)]
    exprs = [f"iceberg_hash(__table_id) < {bounds[0]}"]
    for low, high in zip(bounds, bounds[1:]):
        exprs.append(f"iceberg_hash(__table_id) >= {low} AND iceberg_hash(__table_id) < {high}")
    exprs.append(f"iceberg_hash(__table_id) >= {bounds[-1]}")
    return (
        f"ALTER TABLE {database}.{table} PARTITION ON COLUMNS (`__table_id`) (\n  "
        + ",\n  ".join(exprs)
        + "\n)"
    )


def epoch_ms_to_sql_ts(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def build_ts_partition_clause(start_ms: int, end_ms: int, partitions: int) -> str:
    if partitions < 2:
        return ""
    bounds = [start_ms + (end_ms - start_ms) * idx // partitions for idx in range(1, partitions)]
    if len(set(bounds)) != len(bounds):
        raise ValueError(f"time window {start_ms}..{end_ms} is too narrow for {partitions} partitions")
    ts_bounds = [epoch_ms_to_sql_ts(bound) for bound in bounds]
    exprs = [f"greptime_timestamp < '{ts_bounds[0]}'"]
    for low, high in zip(ts_bounds, ts_bounds[1:]):
        exprs.append(f"greptime_timestamp >= '{low}' AND greptime_timestamp < '{high}'")
    exprs.append(f"greptime_timestamp >= '{ts_bounds[-1]}'")
    return "PARTITION ON COLUMNS (greptime_timestamp) (\n  " + ",\n  ".join(exprs) + "\n)\n"


def build_metric_columns_sql(tag_ids: list[int]) -> str:
    names = [f"tag_{tag:03d}" for tag in tag_ids]
    return (
        "greptime_timestamp TIMESTAMP(9) TIME INDEX, "
        + ", ".join(f"{name} STRING" for name in names)
        + ", val DOUBLE, PRIMARY KEY ("
        + ", ".join(names)
        + ")"
    )


def build_physical_metric_ddl(
    tag_pool: int,
    partitions: int,
    partition_by: str,
    start_ms: int,
    end_ms: int,
) -> str:
    cols = build_metric_columns_sql(list(range(tag_pool)))
    part_clause = (
        build_ts_partition_clause(start_ms, end_ms, partitions)
        if partitions > 1 and partition_by == "ts"
        else ""
    )
    return (
        f"CREATE TABLE {METRIC_DB}.{PHYSICAL_TABLE} ({cols})\n"
        f"{part_clause}ENGINE=metric WITH(physical_metric_table='true')"
    )


def build_logical_metric_ddl(index: int, tag_ids: list[int]) -> str:
    cols = build_metric_columns_sql(tag_ids)
    return (
        f"CREATE TABLE m{index:06d} ({cols}) "
        f"ENGINE=metric WITH(on_physical_table='{PHYSICAL_TABLE}')"
    )


def build_ordinary_table_ddl(
    index: int,
    partitions: int,
    start_ms: int,
    end_ms: int,
) -> str:
    part_clause = build_ts_partition_clause(start_ms, end_ms, partitions) if partitions > 1 else ""
    return (
        f"CREATE TABLE {ORDINARY_DB}.o{index:02d} (\n"
        "  greptime_timestamp TIMESTAMP(9) TIME INDEX,\n"
        "  svc STRING,\n"
        "  host STRING,\n"
        "  az STRING,\n"
        "  lvl STRING,\n"
        "  status_code BIGINT,\n"
        "  latency_ms DOUBLE,\n"
        "  msg STRING,\n"
        "  PRIMARY KEY (svc, host, az, lvl)\n"
        f")\n{part_clause}ENGINE=mito"
    )


def random_tag_value(rng: random.Random, position: int) -> str:
    """A realistic Prometheus-style label value; the first two positions are high cardinality."""
    kind = position % 8
    if kind == 0:
        port = rng.choice((9100, 9090, 8080, 10250, rng.randrange(1024, 65536)))
        return f"10.{rng.randrange(256)}.{rng.randrange(256)}.{rng.randrange(1, 255)}:{port}"
    if kind == 1:
        return (
            f"{rng.choice(WORDS)}-{rng.choice(WORDS)}-"
            f"{''.join(rng.choices(HEX, k=10))}-{''.join(rng.choices(ALNUM, k=5))}"
        )
    if kind == 2:
        return f"ns-{rng.choice(WORDS)}-{rng.randrange(40)}"
    if kind == 3:
        return f"ip-10-{rng.randrange(256)}-{rng.randrange(256)}-{rng.randrange(256)}.us-west-2.compute.internal"
    if kind == 4:
        return rng.choice(WORDS)
    if kind == 5:
        return f"{rng.choice(WORDS)}-exporter"
    if kind == 6:
        uid = f"{rng.getrandbits(128):032x}"
        return f"{uid[:8]}-{uid[8:12]}-{uid[12:16]}-{uid[16:20]}-{uid[20:]}"
    return rng.choice(ZONES)


class MetricSeriesWalk:
    """The series of one Metric logical table: unique label sets and full-precision random walks.

    Seeded by the table index, so every run builds identical data. `lines` advances the walks,
    so callers must request each table's timestamps once and in order.
    """

    def __init__(self, table_index: int, tag_ids: list[int], series_count: int):
        rng = random.Random(table_index)
        self.prefixes: list[str] = []
        seen: set[str] = set()
        while len(self.prefixes) < series_count:
            tags = ",".join(
                f"tag_{tag:03d}={random_tag_value(rng, pos)}" for pos, tag in enumerate(tag_ids)
            )
            if tags not in seen:
                seen.add(tags)
                self.prefixes.append(f"m{table_index:06d},{tags} val=")
        # Walks start in [10, 1e5) and step by 0.1% of the start, so values stay far from zero
        # and `repr` never switches to exponent notation.
        self.values = [rng.uniform(10.0, 100_000.0) for _ in range(series_count)]
        self.steps = [value * 0.001 for value in self.values]
        self.rng = rng

    def lines(self, timestamps_ms: range) -> list[str]:
        """InfluxDB line protocol rows for every series at each timestamp, in time order."""
        rand = self.rng.random
        prefixes, values, steps = self.prefixes, self.values, self.steps
        out = []
        for ts in timestamps_ms:
            suffix = f" {ts}"
            for series, prefix in enumerate(prefixes):
                value = values[series] + (rand() - 0.5) * steps[series]
                values[series] = value
                out.append(prefix + repr(value) + suffix)
        return out


def flush_wave_point_ranges(ds: dict) -> list[range]:
    """Sample indexes of each flush wave: wave w holds samples in [w, w+1) * flush_every_minutes."""
    interval = ds["scrape_interval_seconds"]
    wave_seconds = ds["flush_every_minutes"] * 60
    bounds = [
        min(ds["points_per_series"], -(-wave * wave_seconds // interval))
        for wave in range(ds["flush_waves"] + 1)
    ]
    return [range(low, high) for low, high in zip(bounds, bounds[1:])]


def format_ordinary_line_batch(
    table_index: int,
    row_start: int,
    row_end: int,
    total_rows: int,
    start_ms: int,
    end_ms: int,
) -> str:
    """Deterministic InfluxDB Line Protocol batch for one ordinary Mito table."""
    span_ms = max(1, end_ms - start_ms)
    measurement = f"o{table_index:02d}"
    regions = ("us-west-2a", "us-west-2b", "us-west-2c", "us-east-1a")
    levels = ("INFO", "WARN", "ERROR", "DEBUG")
    lines = []
    for row_idx in range(row_start, row_end):
        ts = start_ms + (row_idx * span_ms) // max(1, total_rows)
        svc = f"svc-{row_idx % 24:02d}"
        host = f"host-{table_index:02d}-{row_idx % 64:03d}"
        region = regions[row_idx % len(regions)]
        level = levels[row_idx % len(levels)]
        code = 200 if (row_idx % 20) else 500
        latency = 1.5 + (row_idx % 500) * 0.37
        msg = f"request-id-{table_index:02d}-{row_idx:09d}-handled-by-{svc}"
        lines.append(
            f'{measurement},az={region},host={host},lvl={level},svc={svc} '
            f'latency_ms={latency:.2f},msg="{msg}",status_code={code}i {ts}'
        )
    return "\n".join(lines)


def process_usage(pid: int) -> dict[str, float | int] | None:
    if pid <= 0:
        return None
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8").rsplit(")", 1)[1].split()
        return {
            "cpu_seconds": (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK"),
            "rss_bytes": int(stat[21]) * os.sysconf("SC_PAGE_SIZE"),
        }
    except (OSError, IndexError, ValueError):
        return None


def parse_prometheus_metrics(text: str) -> dict[str, float]:
    values: dict[str, float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.rsplit(" ", 1)
        if len(parts) != 2:
            continue
        try:
            values[parts[0]] = float(parts[1])
        except ValueError:
            continue
    return values


def counter_deltas(before: dict[str, float], after: dict[str, float]) -> dict[str, float]:
    keep = ("opendal_http_request_bytes", "opendal_operation_", "greptime_mito_", "greptime_query_memory_")
    deltas = {}
    for key, val in after.items():
        if any(token in key for token in keep):
            delta = val - before.get(key, 0.0)
            if delta != 0.0:
                deltas[key] = round(delta, 4)
    return deltas


class SqlClient:
    def __init__(self, addr: str, timeout: int = 1800):
        self.addr = addr
        self.timeout = timeout
        self._local = threading.local()

    def _conn(self) -> http.client.HTTPConnection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = http.client.HTTPConnection(self.addr, timeout=self.timeout)
            self._local.conn = conn
        return conn

    def _reset(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except OSError:
                pass
            self._local.conn = None

    def sql(
        self,
        query: str,
        database: str = "public",
        *,
        batch_ddl: bool = False,
        redact_error: bool = False,
    ) -> list[dict]:
        body = urllib.parse.urlencode({"db": database, "sql": query})
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        path = "/v1/ddl/logical-tables" if batch_ddl else "/v1/sql"
        conn = self._conn()
        try:
            conn.request("POST", path, body, headers)
            resp = conn.getresponse()
            raw = resp.read()
        except (OSError, http.client.HTTPException):
            self._reset()
            raise
        data = json.loads(raw)
        if resp.status != 200 or "error" in data:
            if redact_error:
                raise RuntimeError(f"SQL request failed (HTTP {resp.status}, error redacted)")
            raise RuntimeError(f"SQL failed (HTTP {resp.status}): {data}")
        return data.get("output", [])

    def influx_write(self, database: str, payload: str) -> None:
        headers = {"Content-Type": "text/plain; charset=utf-8"}
        path = f"/v1/influxdb/write?db={urllib.parse.quote(database)}&precision=ms"
        encoded = payload.encode("utf-8")
        last_err: Exception | None = None
        for attempt in range(3):
            conn = self._conn()
            try:
                conn.request("POST", path, encoded, headers)
                resp = conn.getresponse()
                raw = resp.read()
                if resp.status in (200, 204):
                    return
                last_err = RuntimeError(
                    f"InfluxDB write failed (HTTP {resp.status}): {raw.decode('utf-8', 'replace')[:400]}"
                )
                if resp.status < 500:
                    raise last_err
            except (OSError, http.client.HTTPException) as err:
                self._reset()
                last_err = err
            if attempt < 2:
                time.sleep(1.0 * (attempt + 1))
        assert last_err is not None
        raise last_err


def check_images(requested_json: str) -> None:
    requested = json.loads(requested_json)
    checked = []
    for entry in requested:
        image = entry["image"]
        run_cmd(["bash", str(HERE / "pull-benchmark-image.sh"), image])
        digests = json.loads(run_cmd(["docker", "image", "inspect", "-f", "{{json .RepoDigests}}", image]))
        resolved = next((d for d in (digests or []) if re.search(r"@sha256:[0-9a-f]{64}$", d)), None)
        if not resolved:
            raise RuntimeError(f"{image} has no sha256 repository digest")
        info = run_cmd(["docker", "run", "--rm", "--entrypoint", "greptime", resolved, "--version"])
        ver_m = re.search(r"^version:\s*(.+)$", info, re.MULTILINE)
        sha_m = re.search(r"^commit:\s*(.+)$", info, re.MULTILINE)
        if not ver_m or not sha_m:
            raise RuntimeError(f"{image} did not report version and commit")
        checked.append(
            {
                "label": entry["label"],
                "image": resolved,
                "requested": image,
                "version": ver_m.group(1).strip(),
                "commit": sha_m.group(1).strip(),
            }
        )
        print(f"Checked {entry['label']}: {resolved} (version={ver_m.group(1).strip()}, commit={sha_m.group(1).strip()})")
    if gh_out := os.environ.get("GITHUB_OUTPUT"):
        with open(gh_out, "a", encoding="utf-8") as handle:
            handle.write(f"greptimedb_images={json.dumps(checked)}\n")


def setup_nvme_disk(disk_root: Path, smoke: bool) -> None:
    device = ""
    lsblk = subprocess.run(
        ["lsblk", "-dnpo", "NAME,MODEL"], text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
    )
    if lsblk.returncode == 0:
        for line in lsblk.stdout.splitlines():
            if "Instance Storage" in line:
                device = line.split()[0]
                break
    if not device and not smoke:
        raise RuntimeError("No local NVMe instance store found; choose an instance type with one (e.g. c6id.4xlarge)")
    subprocess.run(["sudo", "-n", "mkdir", "-p", str(disk_root)], check=True)
    if device:
        subprocess.run(["sudo", "-n", "umount", device], check=False, stderr=subprocess.DEVNULL)
        subprocess.run(["sudo", "-n", "mkfs.ext4", "-q", "-F", device], check=True)
        subprocess.run(["sudo", "-n", "mount", "-o", "noatime", device, str(disk_root)], check=True)
    subprocess.run(["sudo", "-n", "chown", f"{os.getuid()}:{os.getgid()}", str(disk_root)], check=True)
    print(f"Prepared disk root {disk_root} (device={device or 'root-fs-smoke'})")


class BenchmarkRunner:
    def __init__(self) -> None:
        self.ctl = load_control_module()
        self.results = Path(os.environ["RESULTS"]).resolve()
        self.disk_root = Path(os.environ["DISK_ROOT"]).resolve()
        self.plan = json.loads((self.results / "plan.json").read_text(encoding="utf-8"))
        self.run_manifest = json.loads((self.results / "run.json").read_text(encoding="utf-8"))
        self.images_by_label = {item["label"]: item["image"] for item in self.run_manifest["greptimedb_images"]}
        self.owner = os.environ["OWNER"]
        self.run_prefix = self.ctl.validate_prefix(os.environ["RUN_PREFIX"])
        self.bucket = os.environ["S3_BUCKET"]
        self.region = os.environ["S3_REGION"]
        self.s3_endpoint = os.environ.get("S3_ENDPOINT", "")
        self.s3_container_endpoint = os.environ.get("S3_CONTAINER_ENDPOINT", "")
        self.network = f"{self.owner}-net"
        self.network_created = False
        self.active_containers: list[str] = []
        self.etcd_container: str | None = None
        self.frontend_port = 19500
        self.etcd_port = 19508
        self.metasrv_port = 19509
        self.datanode_base_port = 19510
        self.cluster_pids: dict[str, int] = {}
        self.container_log_offsets: dict[str, int] = {}
        # Ground-truth row counts of the export windows, set by prepare_dataset.
        self.expected_rows: dict[str, int] = {}

    def pull_all(self) -> None:
        if self.plan["topology"] == "distributed":
            run_cmd(["bash", str(HERE / "pull-benchmark-image.sh"), ETCD_IMAGE])
        for image in dict.fromkeys(self.images_by_label.values()):
            run_cmd(["bash", str(HERE / "pull-benchmark-image.sh"), image])

    def _s3_toml_block(self, data_home: str, root_suffix: str) -> str:
        endpoint_line = f'endpoint = "{self.s3_container_endpoint}"\n' if self.s3_container_endpoint else ""
        return (
            "[storage]\n"
            f'data_home = "{data_home}"\n'
            'type = "S3"\n'
            f'bucket = "{self.bucket}"\n'
            f'region = "{self.region}"\n'
            f'root = "{self.run_prefix}/{root_suffix}"\n'
            f"{endpoint_line}"
        )

    def _extra_env_flags(self) -> list[str]:
        flags: list[str] = []
        for k, v in self.plan.get("extra_env", {}).items():
            flags.extend(["-e", f"{k}={v}"])
        return flags

    def _start_etcd(self) -> None:
        if self.etcd_container:
            return
        etcd_dir = self.disk_root / "etcd"
        etcd_dir.mkdir(parents=True, exist_ok=True)
        name = f"{self.owner}-etcd"
        run_cmd(
            [
                "docker", "run", "-d", "--name", name, "--network", self.network,
                "--network-alias", "etcd",
                "--user", f"{os.getuid()}:{os.getgid()}",
                "-p", f"127.0.0.1:{self.etcd_port}:2379",
                "-v", f"{etcd_dir}:/bitnami/etcd/data",
                "-e", "ALLOW_NONE_AUTHENTICATION=yes",
                "-e", "ETCD_NAME=etcd",
                "-e", "ETCD_DATA_DIR=/bitnami/etcd/data",
                "-e", "ETCD_LISTEN_CLIENT_URLS=http://0.0.0.0:2379",
                "-e", "ETCD_ADVERTISE_CLIENT_URLS=http://etcd:2379",
                "-e", "ETCD_MAX_REQUEST_BYTES=10485760",
                ETCD_IMAGE,
            ]
        )
        self.etcd_container = name
        self._wait_http(f"http://127.0.0.1:{self.etcd_port}/health", timeout=60, container=name)

    def _wait_http(self, url: str, timeout: int = 120, container: str | None = None) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(url, timeout=3) as resp:
                    if resp.status == 200:
                        return
            except OSError:
                pass
            if container is not None:
                inspect = subprocess.run(
                    ["docker", "inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", container],
                    text=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                )
                if inspect.returncode == 0 and inspect.stdout.strip().startswith("false "):
                    tail = subprocess.run(
                        ["docker", "logs", "--tail", "40", container],
                        text=True,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                    ).stdout
                    raise RuntimeError(
                        f"Container {container} exited before {url} became healthy "
                        f"({inspect.stdout.strip()}):\n{tail}"
                    )
            time.sleep(1)
        raise RuntimeError(f"Service did not become healthy at {url}")

    def _render_standalone_toml(self, q_par: int, mem_pool: str) -> str:
        return (
            "enable_telemetry = false\n"
            '[http]\naddr = "0.0.0.0:4000"\ntimeout = "0s"\nbody_limit = "128MB"\n'
            '[grpc]\nbind_addr = "0.0.0.0:4001"\n'
            "[mysql]\nenable = false\n[postgres]\nenable = false\n"
            '[logging]\ndir = "/data/home/logs"\nenable_file_logging = false\n'
            f'[query]\nparallelism = {q_par}\nmemory_pool_size = "{mem_pool}"\n'
            'experimental_spill_mode = "custom"\n'
            'experimental_spill_path = "/data/spill"\n'
            'experimental_spill_max_temp_directory_size = "100GiB"\n'
            '[wal]\nprovider = "raft_engine"\ndir = "/data/wal"\n'
            + self._s3_toml_block("/data/home", "db")
        )

    def _render_metasrv_toml(self) -> str:
        return (
            "enable_telemetry = false\n"
            'data_home = "/data/home"\n'
            'backend = "etcd_store"\n'
            'store_addrs = ["etcd:2379"]\n'
            "[gc]\nenable = true\n"
            '[logging]\ndir = "/data/home/logs"\nenable_file_logging = false\n'
            '[grpc]\nbind_addr = "0.0.0.0:3002"\nserver_addr = "metasrv:3002"\n'
            '[http]\naddr = "0.0.0.0:3000"\n'
        )

    def _render_datanode_toml(self, idx: int, dn_alias: str, q_par: int, mem_pool: str) -> str:
        return (
            f"node_id = {idx}\n"
            "enable_telemetry = false\n"
            f'[grpc]\nbind_addr = "0.0.0.0:3001"\nserver_addr = "{dn_alias}:3001"\n'
            '[http]\naddr = "0.0.0.0:5000"\n'
            '[meta_client]\nmetasrv_addrs = ["metasrv:3002"]\ntimeout = "30s"\nddl_timeout = "120s"\n'
            '[logging]\ndir = "/data/home/logs"\nenable_file_logging = false\n'
            f'[query]\nparallelism = {q_par}\nmemory_pool_size = "{mem_pool}"\n'
            'experimental_spill_mode = "custom"\n'
            'experimental_spill_path = "/data/spill"\n'
            'experimental_spill_max_temp_directory_size = "100GiB"\n'
            '[wal]\nprovider = "raft_engine"\ndir = "/data/wal"\n'
            + self._s3_toml_block("/data/home", "db")
            + "[[region_engine]]\n[region_engine.mito.gc]\nenable = true\n"
            + "[[region_engine]]\n[region_engine.file]\n"
            + "[[region_engine]]\n[region_engine.metric]\n"
        )

    def _render_frontend_toml(self, q_par: int, mem_pool: str) -> str:
        return (
            "enable_telemetry = false\n"
            '[http]\naddr = "0.0.0.0:4000"\ntimeout = "0s"\nbody_limit = "128MB"\n'
            '[grpc]\nbind_addr = "0.0.0.0:4001"\nserver_addr = "frontend:4001"\n'
            "[mysql]\nenable = false\n[postgres]\nenable = false\n"
            '[meta_client]\nmetasrv_addrs = ["metasrv:3002"]\ntimeout = "30s"\nddl_timeout = "120s"\n'
            '[datanode.client]\nconnect_timeout = "10s"\n'
            '[logging]\ndir = "/data/logs"\nenable_file_logging = false\n'
            f'[query]\nparallelism = {q_par}\nmemory_pool_size = "{mem_pool}"\n'
            'experimental_spill_mode = "custom"\n'
            'experimental_spill_path = "/data/spill"\n'
            'experimental_spill_max_temp_directory_size = "100GiB"\n'
        )

    def start_cluster(self, image: str, tag: str) -> None:
        self.stop_greptime_containers(save_prefix=None)
        cfg_dir = self.disk_root / "configs" / tag
        cfg_dir.mkdir(parents=True, exist_ok=True)
        q_par = self.plan["query_parallelism"]
        mem_pool = self.plan["memory_pool_size"]
        env = dict(os.environ)

        if self.plan["topology"] == "standalone":
            data_dir = self.disk_root / "standalone-home"
            wal_dir = self.disk_root / "standalone-wal"
            spill_dir = self.disk_root / "standalone-spill"
            data_dir.mkdir(parents=True, exist_ok=True)
            wal_dir.mkdir(parents=True, exist_ok=True)
            spill_dir.mkdir(parents=True, exist_ok=True)
            cfg = cfg_dir / "standalone.toml"
            cfg.write_text(self._render_standalone_toml(q_par, mem_pool), encoding="utf-8")
            env["GREPTIMEDB_STANDALONE__STORAGE__ACCESS_KEY_ID"] = os.environ["AWS_ACCESS_KEY_ID"]
            env["GREPTIMEDB_STANDALONE__STORAGE__SECRET_ACCESS_KEY"] = os.environ["AWS_SECRET_ACCESS_KEY"]
            name = f"{self.owner}-standalone"
            run_cmd(
                [
                    "docker", "run", "-d", "--name", name, "--network", self.network,
                    "--network-alias", "frontend",
                    "--user", f"{os.getuid()}:{os.getgid()}",
                    "--add-host", "host.docker.internal:host-gateway",
                    "-p", f"127.0.0.1:{self.frontend_port}:4000",
                    "-v", f"{data_dir}:/data/home",
                    "-v", f"{wal_dir}:/data/wal",
                    "-v", f"{spill_dir}:/data/spill",
                    "-v", f"{cfg}:/etc/greptime/config.toml:ro",
                    "-e", "GREPTIMEDB_STANDALONE__STORAGE__ACCESS_KEY_ID",
                    "-e", "GREPTIMEDB_STANDALONE__STORAGE__SECRET_ACCESS_KEY",
                    *self._extra_env_flags(),
                    image, "standalone", "start", "-c", "/etc/greptime/config.toml",
                ],
                env=env,
            )
            self.active_containers = [name]
            self._wait_http(f"http://127.0.0.1:{self.frontend_port}/health", container=name)
            self.cluster_pids = {"frontend": int(run_cmd(["docker", "inspect", "-f", "{{.State.Pid}}", name]).strip())}
            self.container_log_offsets = {name: 0}
            return

        # Distributed topology: etcd + metasrv + N datanodes + frontend.
        self._start_etcd()
        meta_dir = self.disk_root / "metasrv-home"
        meta_dir.mkdir(parents=True, exist_ok=True)
        meta_cfg = cfg_dir / "metasrv.toml"
        meta_cfg.write_text(self._render_metasrv_toml(), encoding="utf-8")
        meta_name = f"{self.owner}-metasrv"
        run_cmd(
            [
                "docker", "run", "-d", "--name", meta_name, "--network", self.network,
                "--network-alias", "metasrv",
                "--user", f"{os.getuid()}:{os.getgid()}",
                "-p", f"127.0.0.1:{self.metasrv_port}:3000",
                "-v", f"{meta_dir}:/data/home",
                "-v", f"{meta_cfg}:/etc/greptime/config.toml:ro",
                *self._extra_env_flags(),
                image, "metasrv", "start", "-c", "/etc/greptime/config.toml",
            ]
        )
        self.active_containers.append(meta_name)
        self._wait_http(f"http://127.0.0.1:{self.metasrv_port}/health", timeout=60, container=meta_name)

        env["GREPTIMEDB_DATANODE__STORAGE__ACCESS_KEY_ID"] = os.environ["AWS_ACCESS_KEY_ID"]
        env["GREPTIMEDB_DATANODE__STORAGE__SECRET_ACCESS_KEY"] = os.environ["AWS_SECRET_ACCESS_KEY"]
        self.cluster_pids = {}
        self.container_log_offsets = {meta_name: 0}

        for idx in range(self.plan["datanodes"]):
            dn_alias = f"datanode{idx}"
            dn_name = f"{self.owner}-{dn_alias}"
            dn_home = self.disk_root / f"{dn_alias}-home"
            dn_wal = self.disk_root / f"{dn_alias}-wal"
            dn_spill = self.disk_root / f"{dn_alias}-spill"
            dn_home.mkdir(parents=True, exist_ok=True)
            dn_wal.mkdir(parents=True, exist_ok=True)
            dn_spill.mkdir(parents=True, exist_ok=True)
            dn_cfg = cfg_dir / f"{dn_alias}.toml"
            dn_cfg.write_text(
                self._render_datanode_toml(idx, dn_alias, q_par, mem_pool),
                encoding="utf-8",
            )
            host_port = self.datanode_base_port + idx
            run_cmd(
                [
                    "docker", "run", "-d", "--name", dn_name, "--network", self.network,
                    "--network-alias", dn_alias,
                    "--user", f"{os.getuid()}:{os.getgid()}",
                    "--add-host", "host.docker.internal:host-gateway",
                    "-p", f"127.0.0.1:{host_port}:5000",
                    "-v", f"{dn_home}:/data/home",
                    "-v", f"{dn_wal}:/data/wal",
                    "-v", f"{dn_spill}:/data/spill",
                    "-v", f"{dn_cfg}:/etc/greptime/config.toml:ro",
                    "-e", "GREPTIMEDB_DATANODE__STORAGE__ACCESS_KEY_ID",
                    "-e", "GREPTIMEDB_DATANODE__STORAGE__SECRET_ACCESS_KEY",
                    *self._extra_env_flags(),
                    image, "datanode", "start", "-c", "/etc/greptime/config.toml",
                ],
                env=env,
            )
            self.active_containers.append(dn_name)
            self._wait_http(f"http://127.0.0.1:{host_port}/health", container=dn_name)
            self.cluster_pids[dn_alias] = int(run_cmd(["docker", "inspect", "-f", "{{.State.Pid}}", dn_name]).strip())
            self.container_log_offsets[dn_name] = 0

        fe_logs = self.disk_root / "frontend-logs"
        fe_spill = self.disk_root / "frontend-spill"
        fe_logs.mkdir(parents=True, exist_ok=True)
        fe_spill.mkdir(parents=True, exist_ok=True)
        fe_cfg = cfg_dir / "frontend.toml"
        fe_cfg.write_text(self._render_frontend_toml(q_par, mem_pool), encoding="utf-8")
        fe_name = f"{self.owner}-frontend"
        run_cmd(
            [
                "docker", "run", "-d", "--name", fe_name, "--network", self.network,
                "--network-alias", "frontend",
                "--user", f"{os.getuid()}:{os.getgid()}",
                "--add-host", "host.docker.internal:host-gateway",
                "-p", f"127.0.0.1:{self.frontend_port}:4000",
                "-v", f"{fe_logs}:/data/logs",
                "-v", f"{fe_spill}:/data/spill",
                "-v", f"{fe_cfg}:/etc/greptime/config.toml:ro",
                *self._extra_env_flags(),
                image, "frontend", "start", "-c", "/etc/greptime/config.toml",
            ]
        )
        self.active_containers.append(fe_name)
        self._wait_http(f"http://127.0.0.1:{self.frontend_port}/health", container=fe_name)
        self.cluster_pids["frontend"] = int(run_cmd(["docker", "inspect", "-f", "{{.State.Pid}}", fe_name]).strip())
        self.container_log_offsets[fe_name] = 0

        # Wait until metasrv sees all datanodes before running DDL/queries.
        client = SqlClient(f"127.0.0.1:{self.frontend_port}")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                out = client.sql(
                    "SELECT COUNT(*) FROM information_schema.cluster_info "
                    "WHERE LOWER(peer_type) = 'datanode'"
                )
                if out and int(out[0]["records"]["rows"][0][0]) >= self.plan["datanodes"]:
                    return
            except Exception:
                pass
            time.sleep(1)
        raise RuntimeError("Frontend did not observe all datanodes in cluster_info")

    def stop_greptime_containers(self, save_prefix: str | None) -> None:
        if not self.active_containers:
            return
        log_dir = self.results / "logs" / save_prefix if save_prefix else None
        if log_dir:
            log_dir.mkdir(parents=True, exist_ok=True)
        for name in reversed(self.active_containers):
            if log_dir:
                logs = subprocess.run(["docker", "logs", name], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                (log_dir / f"{name}.log").write_text(logs.stdout, encoding="utf-8")
            subprocess.run(["docker", "stop", "-t", "30", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.active_containers = []
        self.cluster_pids = {}
        self.container_log_offsets = {}

    def http_addrs(self) -> dict[str, str]:
        """Host address of each role's full HTTP server (metrics, debug)."""
        addrs = {"frontend": f"127.0.0.1:{self.frontend_port}"}
        if self.plan["topology"] == "distributed":
            for idx in range(self.plan["datanodes"]):
                addrs[f"datanode{idx}"] = f"127.0.0.1:{self.datanode_base_port + idx}"
        return addrs

    def scrape_all_metrics(self) -> dict[str, dict[str, float]]:
        scraped = {}
        for role, addr in self.http_addrs().items():
            try:
                with urllib.request.urlopen(f"http://{addr}/metrics", timeout=10) as resp:
                    scraped[role] = parse_prometheus_metrics(resp.read().decode("utf-8"))
            except OSError:
                scraped[role] = {}
        return scraped

    def read_new_frontend_logs(self) -> str:
        fe_name = f"{self.owner}-standalone" if self.plan["topology"] == "standalone" else f"{self.owner}-frontend"
        res = subprocess.run(["docker", "logs", fe_name], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        offset = self.container_log_offsets.get(fe_name, 0)
        new_text = res.stdout[offset:]
        self.container_log_offsets[fe_name] = len(res.stdout)
        return new_text

    def prepare_dataset(self) -> None:
        ds = self.plan["dataset"]
        start_ms = iso_to_epoch_ms(ds["start_time"])
        end_ms = iso_to_epoch_ms(ds["end_time"])
        interval_ms = ds["scrape_interval_seconds"] * 1000
        client = SqlClient(f"127.0.0.1:{self.frontend_port}", timeout=3600)
        total_start = time.monotonic()

        print(
            f"::group::Prepare dataset ({ds['logical_tables']} logical tables x {ds['rows_per_table']} rows "
            f"in {ds['flush_waves']} flush waves)"
        )
        t0 = time.monotonic()
        client.sql(f"CREATE DATABASE IF NOT EXISTS {METRIC_DB}")
        client.sql(
            build_physical_metric_ddl(
                ds["tag_pool"], ds["partitions"], ds["partition_by"], start_ms, end_ms
            ),
            METRIC_DB,
        )

        logical_tags = [
            metric_table_tags(i, ds["logical_tables"], ds["tag_pool"], ds["tags_per_table"])
            for i in range(ds["logical_tables"])
        ]
        for base in range(0, ds["logical_tables"], 128):
            end = min(ds["logical_tables"], base + 128)
            batch_sql = ";".join(build_logical_metric_ddl(i, logical_tags[i]) for i in range(base, end))
            client.sql(batch_sql, METRIC_DB, batch_ddl=True)

        # Logical-table creation expands the physical table's TableInfo with __table_id / __tsid,
        # so repartitioning by __table_id must happen after creating the logical tables and before writes.
        repart_start = time.monotonic()
        if ds["partitions"] > 1 and ds["partition_by"] == "table_id":
            client.sql(
                build_table_id_hash_partition_sql(METRIC_DB, PHYSICAL_TABLE, ds["partitions"]),
                METRIC_DB,
            )
        repart_seconds = time.monotonic() - repart_start

        if ds["ordinary_tables"] > 0:
            client.sql(f"CREATE DATABASE IF NOT EXISTS {ORDINARY_DB}")
            ord_parts = min(ds["partitions"], 4) if self.plan["topology"] == "distributed" else 1
            for idx in range(ds["ordinary_tables"]):
                client.sql(build_ordinary_table_ddl(idx, ord_parts, start_ms, end_ms), ORDINARY_DB)
        create_seconds = time.monotonic() - t0 - repart_seconds

        # Ingest in time order like a live cluster: each wave writes the next flush_every_minutes
        # of samples for every series, then flushes, so SSTs cover successive time ranges.
        walks = [
            MetricSeriesWalk(idx, logical_tags[idx], ds["series_per_table"])
            for idx in range(ds["logical_tables"])
        ]
        t_insert = time.monotonic()
        flush_seconds = 0.0
        waves = flush_wave_point_ranges(ds)
        workers = 4 if self.plan["smoke"] else 16
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            for wave, points in enumerate(waves):
                timestamps = range(
                    start_ms + points.start * interval_ms, start_ms + points.stop * interval_ms, interval_ms
                )
                futures = [pool.submit(self._write_metric_wave, client, walk, timestamps) for walk in walks]
                for idx in range(ds["ordinary_tables"]):
                    r_start = (ds["ordinary_rows_per_table"] * wave) // len(waves)
                    r_end = (ds["ordinary_rows_per_table"] * (wave + 1)) // len(waves)
                    for b_start in range(r_start, r_end, LINE_BATCH_SIZE):
                        b_end = min(r_end, b_start + LINE_BATCH_SIZE)
                        futures.append(
                            pool.submit(
                                self._write_ordinary_slice,
                                client,
                                idx,
                                b_start,
                                b_end,
                                ds["ordinary_rows_per_table"],
                                start_ms,
                                end_ms,
                            )
                        )
                for fut in concurrent.futures.as_completed(futures):
                    fut.result()

                f0 = time.monotonic()
                client.sql(f"ADMIN FLUSH_TABLE('{METRIC_DB}.{PHYSICAL_TABLE}')", METRIC_DB)
                for idx in range(ds["ordinary_tables"]):
                    client.sql(f"ADMIN FLUSH_TABLE('{ORDINARY_DB}.o{idx:02d}')", ORDINARY_DB)
                flush_seconds += time.monotonic() - f0
                print(f"Completed wave {wave + 1}/{len(waves)} + flush", flush=True)
        insert_seconds = time.monotonic() - t_insert - flush_seconds

        stats_before = self._wait_region_stats_settled(client)
        c0 = time.monotonic()
        client.sql(f"ADMIN COMPACT_TABLE('{METRIC_DB}.{PHYSICAL_TABLE}')", METRIC_DB)
        stats_after = self._wait_region_stats_settled(client)
        compact_seconds = time.monotonic() - c0

        def count_rows(lower: str, upper: str) -> int:
            out = client.sql(
                f"SELECT count(*) FROM {METRIC_DB}.{PHYSICAL_TABLE} "
                f"WHERE greptime_timestamp >= '{lower}' AND greptime_timestamp < '{upper}'",
                METRIC_DB,
            )
            return int(out[0]["records"]["rows"][0][0])

        total_rows = count_rows(ds["start_time"], ds["end_time"])
        if total_rows != ds["total_metric_rows"]:
            raise RuntimeError(f"loaded {total_rows} Metric rows, expected {ds['total_metric_rows']}")
        self.expected_rows = {
            "window": count_rows(ds["window_start"], ds["window_end"]),
            "bulk": count_rows(ds["bulk_start"], ds["bulk_end"]),
        }
        for span, counted in self.expected_rows.items():
            if counted != ds[f"planned_{span}_rows"]:
                print(
                    f"::warning::{span} window holds {counted} rows, the plan predicted {ds[f'planned_{span}_rows']}",
                    flush=True,
                )

        regions = stats_after["regions"]
        dataset_summary = {
            "wall_seconds": round(time.monotonic() - total_start, 3),
            "create_seconds": round(create_seconds, 3),
            "repartition_seconds": round(repart_seconds, 3),
            "insert_seconds": round(insert_seconds, 3),
            "insert_rows_per_second": round(ds["total_metric_rows"] / insert_seconds) if insert_seconds > 0 else None,
            "flush_seconds": round(flush_seconds, 3),
            "compact_seconds": round(compact_seconds, 3),
            "compaction_settled": stats_after["settled"],
            "total_rows": total_rows,
            "expected_window_rows": self.expected_rows["window"],
            "expected_bulk_rows": self.expected_rows["bulk"],
            "window_start": ds["window_start"],
            "window_end": ds["window_end"],
            "bulk_start": ds["bulk_start"],
            "bulk_end": ds["bulk_end"],
            "physical_regions": len(regions),
            "active_physical_regions": sum(1 for row in regions if (row.get("region_rows") or 0) > 0),
            "physical_region_rows": sum(int(row.get("region_rows") or 0) for row in regions),
            "physical_disk_bytes": sum(int(row.get("disk_size") or 0) for row in regions),
            "sst_files_before_compaction": stats_before["sst_files"],
            "sst_files_after_compaction": stats_after["sst_files"],
            "regions_before_compaction": stats_before["regions"],
            "regions": regions,
        }
        write_json(self.results / "dataset.json", dataset_summary)
        print(
            "Dataset ready: "
            + json.dumps({k: v for k, v in dataset_summary.items() if not k.startswith("regions")})
        )
        print("::endgroup::", flush=True)

    def _physical_region_stats(self, client: SqlClient) -> list[dict]:
        """Per-region statistics of the physical table, with whatever columns this image reports."""
        out = client.sql(
            "SELECT s.* FROM information_schema.partitions p "
            "JOIN information_schema.region_statistics s ON p.greptime_partition_id = s.region_id "
            f"WHERE p.table_schema = '{METRIC_DB}' AND p.table_name = '{PHYSICAL_TABLE}' "
            "ORDER BY s.region_id"
        )
        records = out[0]["records"]
        names = [column["name"] for column in records["schema"]["column_schemas"]]
        return [dict(zip(names, row)) for row in records["rows"]]

    def _wait_region_stats_settled(self, client: SqlClient) -> dict:
        """Polls region statistics until they report rows and stop changing, or time out.

        Distributed statistics arrive by heartbeat and compaction finishes in the background,
        so a stable SST count over several polls stands in for "compaction is done".
        """
        deadline = time.monotonic() + COMPACTION_SETTLE_TIMEOUT_SECONDS
        previous, stable = None, 0
        while True:
            regions = self._physical_region_stats(client)
            has_sst_num = bool(regions) and "sst_num" in regions[0]
            sst_files = sum(int(row.get("sst_num") or 0) for row in regions) if has_sst_num else None
            rows = sum(int(row.get("region_rows") or 0) for row in regions)
            key = (rows, sst_files, sum(int(row.get("disk_size") or 0) for row in regions))
            stable = stable + 1 if key == previous and rows > 0 else 0
            previous = key
            settled = stable >= COMPACTION_SETTLE_POLLS - 1
            if settled or time.monotonic() >= deadline:
                return {"settled": settled, "sst_files": sst_files, "regions": regions}
            time.sleep(5)

    def _write_metric_wave(self, client: SqlClient, walk: MetricSeriesWalk, timestamps: range) -> None:
        lines = walk.lines(timestamps)
        for b_start in range(0, len(lines), LINE_BATCH_SIZE):
            client.influx_write(METRIC_DB, "\n".join(lines[b_start : b_start + LINE_BATCH_SIZE]))

    def _write_ordinary_slice(
        self,
        client: SqlClient,
        idx: int,
        b_start: int,
        b_end: int,
        total_rows: int,
        start_ms: int,
        end_ms: int,
    ) -> None:
        payload = format_ordinary_line_batch(idx, b_start, b_end, total_rows, start_ms, end_ms)
        client.influx_write(ORDINARY_DB, payload)

    def _run_cli_export(self, image: str, cell_dir: Path, cli_args: list[str]) -> dict:
        cli_name = f"{self.owner}-cli"
        (cell_dir / "cli-logs").mkdir(parents=True, exist_ok=True)
        script = (
            'exec greptime "$@" --s3 --s3-region "$S3_REGION" '
            '--s3-access-key-id "$AWS_ACCESS_KEY_ID" '
            '--s3-secret-access-key "$AWS_SECRET_ACCESS_KEY"'
        )
        args = list(cli_args)
        if self.s3_container_endpoint:
            args += ["--s3-endpoint", self.s3_container_endpoint]
        subprocess.run(["docker", "rm", "-f", cli_name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        run_cmd(
            [
                "docker", "create", "--name", cli_name, "--network", self.network,
                "--user", f"{os.getuid()}:{os.getgid()}",
                "--add-host", "host.docker.internal:host-gateway",
                "-e", "AWS_ACCESS_KEY_ID", "-e", "AWS_SECRET_ACCESS_KEY", "-e", "S3_REGION",
                "-v", f"{cell_dir}:/evidence",
                "--entrypoint", "/bin/sh", image,
                "-c", script, "sh", "--log-dir", "/evidence/cli-logs", "cli", "data", *args,
            ]
        )
        try:
            run_cmd(["docker", "start", cli_name])
            status = int(run_cmd(["docker", "wait", cli_name]).strip())
            state = json.loads(run_cmd(["docker", "inspect", "-f", "{{json .State}}", cli_name]))
            logs = subprocess.run(["docker", "logs", cli_name], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            (cell_dir / "cli.log").write_text(logs.stdout, encoding="utf-8")
            write_json(cell_dir / "cli-state.json", state)
            if status != 0 or state.get("ExitCode", 1) != 0 or state.get("OOMKilled"):
                raise RuntimeError(f"export-v2 CLI exited with status {status}")
            cli_wall = (
                docker_timestamp(state["FinishedAt"]) - docker_timestamp(state["StartedAt"])
            ).total_seconds()
            return {"cli_wall_seconds": round(cli_wall, 3)}
        finally:
            subprocess.run(["docker", "rm", "-f", cli_name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def _run_sql_copy(self, database: str, export_uri: str, with_clauses: list[str]) -> int:
        # Credentials exist ONLY in memory for this HTTP POST and are never logged or written.
        ak = os.environ["AWS_ACCESS_KEY_ID"].replace("'", "''")
        sk = os.environ["AWS_SECRET_ACCESS_KEY"].replace("'", "''")
        conn_parts = [
            f"region='{self.region}'",
            f"access_key_id='{ak}'",
            f"secret_access_key='{sk}'",
        ]
        if self.s3_container_endpoint:
            conn_parts.append(f"endpoint='{self.s3_container_endpoint}'")
        sql = (
            f"COPY DATABASE {database} TO '{export_uri}' "
            f"WITH ({', '.join(with_clauses)}) "
            f"CONNECTION ({', '.join(conn_parts)})"
        )
        client = SqlClient(f"127.0.0.1:{self.frontend_port}", timeout=3600)
        out = client.sql(sql, database, redact_error=True)
        return int(out[0].get("affectedrows", 0)) if out else 0

    def _window_probe(self, cell_dir: Path) -> dict:
        """EXPLAIN ANALYZE one narrow-window logical-table scan, then time the same scan on evenly spaced tables."""
        ds = self.plan["dataset"]
        client = SqlClient(f"127.0.0.1:{self.frontend_port}", timeout=1800)
        where = f"greptime_timestamp >= '{ds['window_start']}' AND greptime_timestamp < '{ds['window_end']}'"
        count = ds["logical_tables"]
        tables = sorted({i * count // PROBE_TABLES for i in range(PROBE_TABLES)})
        out = client.sql(f"EXPLAIN ANALYZE SELECT * FROM {METRIC_DB}.m{tables[0]:06d} WHERE {where}", METRIC_DB)
        plan_text = "\n".join(" | ".join(str(v) for v in row) for row in out[0]["records"]["rows"]) + "\n"
        (cell_dir / "explain_analyze.txt").write_text(plan_text, encoding="utf-8")
        latencies, rows = [], []
        for table in tables:
            started = time.monotonic()
            out = client.sql(f"SELECT * FROM {METRIC_DB}.m{table:06d} WHERE {where}", METRIC_DB)
            latencies.append(time.monotonic() - started)
            rows.append(len(out[0]["records"]["rows"]))
        return {
            "explain_diagnosis": self.ctl.diagnose_explain_plan(plan_text),
            "probe": {
                "tables": [f"m{table:06d}" for table in tables],
                "latencies_s": [round(v, 6) for v in latencies],
                "rows": rows,
                "total_rows": sum(rows),
                "latency_s": self.ctl.distribution(latencies),
            },
        }

    def _start_cpu_profiles(self, cell_dir: Path) -> tuple[threading.Thread, dict]:
        """Starts flamegraph captures on every node after a short delay; join the thread for results."""
        results: dict[str, dict] = {}

        def capture(role: str, addr: str) -> None:
            url = f"http://{addr}/debug/prof/cpu?seconds={PROFILE_SECONDS}&frequency=499&output=flamegraph"
            path = cell_dir / f"profile-{role}.svg"
            try:
                request = urllib.request.Request(url, data=b"", method="POST")
                with urllib.request.urlopen(request, timeout=PROFILE_SECONDS + 60) as resp:
                    body = resp.read()
                # An idle node collects no samples and returns an empty body.
                if not body:
                    raise RuntimeError("empty flamegraph: no CPU samples")
                path.write_bytes(body)
                results[role] = {"svg": path.name}
            except Exception as err:
                results[role] = {"error": str(err)}

        def run() -> None:
            time.sleep(PROFILE_DELAY_SECONDS)
            workers = [threading.Thread(target=capture, args=item) for item in self.http_addrs().items()]
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join()

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        return thread, results

    def run_cell(self, cell: dict, image: str) -> bool:
        cell_id = cell["id"]
        case = cell["case"]
        ds = self.plan["dataset"]
        cell_dir = self.results / "cells" / cell_id
        cell_dir.mkdir(parents=True, exist_ok=True)
        export_subprefix = f"exports/{cell_id}/"
        export_uri = f"s3://{self.bucket}/{self.run_prefix}/{export_subprefix}"

        # Flush prior log offset so we capture ONLY logs emitted during this cell.
        _ = self.read_new_frontend_logs()
        metrics_before = self.scrape_all_metrics()
        cpu_before = {role: process_usage(pid) for role, pid in self.cluster_pids.items()}
        peak_rss = {role: (usage["rss_bytes"] if usage else 0) for role, usage in cpu_before.items()}

        stop_sampling = threading.Event()

        def sampler() -> None:
            while not stop_sampling.is_set():
                for role, pid in self.cluster_pids.items():
                    usage = process_usage(pid)
                    if usage and usage["rss_bytes"] > peak_rss.get(role, 0):
                        peak_rss[role] = usage["rss_bytes"]
                stop_sampling.wait(0.5)

        thread = threading.Thread(target=sampler, daemon=True)
        thread.start()

        start = time.monotonic()
        outcome = "passed"
        error_msg = None
        rows = None
        extra: dict = {}

        try:
            if case == "window_probe":
                extra.update(self._window_probe(cell_dir))
                rows = extra["probe"]["total_rows"]
            elif (window_case := self.ctl.window_export_case(case)) is not None:
                span, parallelism, chunks, profiled = window_case
                chunk_args = []
                if chunks > 1:
                    span_seconds = (
                        iso_to_epoch_ms(ds[f"{span}_end"]) - iso_to_epoch_ms(ds[f"{span}_start"])
                    ) // 1000
                    chunk_args = [
                        "--chunk-time-window", f"{-(-span_seconds // chunks)}s",
                        "--chunk-parallelism", str(chunks),
                    ]
                profiler = self._start_cpu_profiles(cell_dir) if profiled else None
                try:
                    extra.update(
                        self._run_cli_export(
                            image,
                            cell_dir,
                            [
                                "export-v2", "create", "--addr", "frontend:4000",
                                "--to", export_uri.rstrip("/"), "--schemas", METRIC_DB,
                                "--format", "parquet", "--parallelism", str(parallelism),
                                "--start-time", ds[f"{span}_start"], "--end-time", ds[f"{span}_end"],
                                *chunk_args,
                                "--timeout", "6h", "--no-proxy", "--progress", "always",
                            ],
                        )
                    )
                finally:
                    if profiler is not None:
                        profiler[0].join()
                        extra["profiles"] = profiler[1]
                extra["expected_rows"] = self.expected_rows[span]
            elif case == "explain_physical":
                client = SqlClient(f"127.0.0.1:{self.frontend_port}", timeout=1800)
                sql = (
                    f"EXPLAIN ANALYZE SELECT * FROM {METRIC_DB}.{PHYSICAL_TABLE} "
                    f"WHERE greptime_timestamp >= '{ds['start_time']}' AND greptime_timestamp < '{ds['end_time']}' "
                    "ORDER BY __table_id"
                )
                out = client.sql(sql, METRIC_DB)
                plan_lines = []
                for row in out[0]["records"]["rows"]:
                    plan_lines.append(" | ".join(str(v) for v in row))
                plan_text = "\n".join(plan_lines) + "\n"
                (cell_dir / "explain_analyze.txt").write_text(plan_text, encoding="utf-8")
                extra["explain_diagnosis"] = self.ctl.diagnose_explain_plan(plan_text)
                rows = ds["total_metric_rows"]
            elif case == "packed_p1":
                extra.update(
                    self._run_cli_export(
                        image,
                        cell_dir,
                        [
                            "export-v2", "create", "--addr", "frontend:4000",
                            "--to", export_uri.rstrip("/"), "--schemas", METRIC_DB,
                            "--pack-metric-data", "--format", "parquet",
                            "--parallelism", "1", "--chunk-parallelism", "1",
                            "--start-time", ds["start_time"], "--end-time", ds["end_time"],
                            "--timeout", "1h", "--no-proxy", "--progress", "always",
                        ],
                    )
                )
                rows = ds["total_metric_rows"]
            elif case == "packed_p4":
                extra.update(
                    self._run_cli_export(
                        image,
                        cell_dir,
                        [
                            "export-v2", "create", "--addr", "frontend:4000",
                            "--to", export_uri.rstrip("/"), "--schemas", METRIC_DB,
                            "--pack-metric-data", "--format", "parquet",
                            "--parallelism", "4", "--chunk-parallelism", "1",
                            "--start-time", ds["start_time"], "--end-time", ds["end_time"],
                            "--timeout", "1h", "--no-proxy", "--progress", "always",
                        ],
                    )
                )
                rows = ds["total_metric_rows"]
            elif case == "packed_p4_c4":
                extra.update(
                    self._run_cli_export(
                        image,
                        cell_dir,
                        [
                            "export-v2", "create", "--addr", "frontend:4000",
                            "--to", export_uri.rstrip("/"), "--schemas", METRIC_DB,
                            "--pack-metric-data", "--format", "parquet",
                            "--parallelism", "4", "--chunk-time-window", "15m",
                            "--chunk-parallelism", "4",
                            "--start-time", ds["start_time"], "--end-time", ds["end_time"],
                            "--timeout", "1h", "--no-proxy", "--progress", "always",
                        ],
                    )
                )
                rows = ds["total_metric_rows"]
            elif case == "per_table_p4":
                extra.update(
                    self._run_cli_export(
                        image,
                        cell_dir,
                        [
                            "export-v2", "create", "--addr", "frontend:4000",
                            "--to", export_uri.rstrip("/"), "--schemas", METRIC_DB,
                            "--format", "parquet",
                            "--parallelism", "4", "--chunk-parallelism", "1",
                            "--start-time", ds["start_time"], "--end-time", ds["end_time"],
                            "--timeout", "1h", "--no-proxy", "--progress", "always",
                        ],
                    )
                )
                rows = ds["total_metric_rows"]
            elif case == "metric_plain_p4":
                rows = self._run_sql_copy(
                    METRIC_DB,
                    export_uri,
                    [
                        "FORMAT='parquet'",
                        "experimental_metric_export='true'",
                        "PARALLELISM=4",
                        f"START_TIME='{ds['start_time']}'",
                        f"END_TIME='{ds['end_time']}'",
                    ],
                )
            elif case == "ordinary_p1":
                rows = self._run_sql_copy(
                    ORDINARY_DB,
                    export_uri,
                    [
                        "FORMAT='parquet'",
                        "PARALLELISM=1",
                        f"START_TIME='{ds['start_time']}'",
                        f"END_TIME='{ds['end_time']}'",
                    ],
                )
            elif case == "ordinary_p4":
                rows = self._run_sql_copy(
                    ORDINARY_DB,
                    export_uri,
                    [
                        "FORMAT='parquet'",
                        "PARALLELISM=4",
                        f"START_TIME='{ds['start_time']}'",
                        f"END_TIME='{ds['end_time']}'",
                    ],
                )
            else:
                raise ValueError(f"unsupported case: {case}")
        except Exception as err:
            outcome = "failed"
            error_msg = str(err)
            print(f"::error::Cell {cell_id} failed: {error_msg}", flush=True)
        finally:
            wall = round(time.monotonic() - start, 3)
            stop_sampling.set()
            thread.join()

        cpu_after = {role: process_usage(pid) for role, pid in self.cluster_pids.items()}
        metrics_after = self.scrape_all_metrics()
        fe_logs = self.read_new_frontend_logs()
        (cell_dir / "frontend-delta.log").write_text(fe_logs, encoding="utf-8")

        def cpu_delta(role: str) -> float | None:
            a, b = cpu_before.get(role), cpu_after.get(role)
            if a and b:
                return round(max(0.0, b["cpu_seconds"] - a["cpu_seconds"]), 3)
            return None

        dn_cpus = [c for role, c in ((r, cpu_delta(r)) for r in self.cluster_pids if r.startswith("datanode")) if c is not None]
        dn_rss = [v for role, v in peak_rss.items() if role.startswith("datanode")]

        s3_inv = None
        if case not in ("explain_physical", "window_probe") and outcome == "passed":
            inv_json = run_cmd(
                [
                    "uv", "run", str(HERE / "copy-database-s3-bench.py"), "inventory",
                    "--bucket", self.bucket, "--region", self.region,
                    "--endpoint", self.s3_endpoint, "--prefix", self.run_prefix,
                    "--subprefix", export_subprefix,
                ]
            )
            s3_inv = json.loads(inv_json)

        server_timing = self.ctl.parse_export_timing_logs(fe_logs)
        if self.ctl.window_export_case(case) is not None and outcome == "passed":
            expected = extra["expected_rows"]
            rows, extra["rows_check"] = self.ctl.export_rows_check(server_timing, expected)
            if extra["rows_check"] is False:
                outcome = "failed"
                error_msg = f"exported {rows} rows, but the export window holds {expected}"
                print(f"::error::Cell {cell_id} failed: {error_msg}", flush=True)

        result = {
            **cell,
            "outcome": outcome,
            "error": error_msg,
            "wall_seconds": wall,
            "rows": rows,
            "frontend_cpu_seconds": cpu_delta("frontend"),
            "datanode_cpu_seconds": round(sum(dn_cpus), 3) if dn_cpus else None,
            "frontend_peak_rss_bytes": peak_rss.get("frontend"),
            "datanode_peak_rss_bytes": max(dn_rss) if dn_rss else None,
            "s3_inventory": s3_inv,
            "server_timing": server_timing,
            "metric_deltas": {
                role: counter_deltas(metrics_before.get(role, {}), metrics_after.get(role, {}))
                for role in metrics_after
            },
            **extra,
        }
        write_json(cell_dir / "result.json", result)
        print(
            f"Finished {cell_id}: outcome={outcome}, wall={wall}s, rows={rows}, "
            f"s3_objs={(s3_inv or {}).get('objects')}, s3_bytes={(s3_inv or {}).get('bytes')}",
            flush=True,
        )
        return outcome == "passed"

    def run_all(self) -> int:
        run_cmd(["docker", "network", "create", self.network])
        self.network_created = True
        self.pull_all()

        # Load the dataset once with the reference image (images[0]).
        ref_label = self.plan["images"][0]
        self.start_cluster(self.images_by_label[ref_label], "prepare")
        self.prepare_dataset()
        self.stop_greptime_containers(save_prefix="prepare")

        all_ok = True
        current_key: tuple[int, str] | None = None
        for cell in self.plan["cells"]:
            key = (cell["round"], cell["image"])
            if key != current_key:
                if current_key is not None:
                    self.stop_greptime_containers(save_prefix=f"r{current_key[0]}-{current_key[1]}")
                self.start_cluster(self.images_by_label[cell["image"]], f"r{cell['round']}-{cell['image']}")
                current_key = key
            print(f"::group::cell {cell['id']}", flush=True)
            ok = self.run_cell(cell, self.images_by_label[cell["image"]])
            print("::endgroup::", flush=True)
            all_ok = all_ok and ok

        if current_key is not None:
            self.stop_greptime_containers(save_prefix=f"r{current_key[0]}-{current_key[1]}")
        return 0 if all_ok else 1

    def cleanup(self) -> None:
        self.stop_greptime_containers(save_prefix="teardown")
        if self.etcd_container:
            subprocess.run(["docker", "rm", "-f", self.etcd_container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self.etcd_container = None
        if self.network_created:
            subprocess.run(["docker", "network", "rm", self.network], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self.network_created = False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_check = sub.add_parser("check-images")
    p_check.add_argument("requested_images")

    p_disk = sub.add_parser("disk")
    p_disk.add_argument("--root", type=Path, required=True)
    p_disk.add_argument("--smoke", choices=("true", "false"), required=True)

    sub.add_parser("run")

    args = parser.parse_args()
    if args.command == "check-images":
        check_images(args.requested_images)
        return 0
    if args.command == "disk":
        setup_nvme_disk(args.root, args.smoke == "true")
        return 0

    runner = BenchmarkRunner()

    def handle_sigterm(_signum, _frame):
        raise RuntimeError("Received SIGTERM")

    signal.signal(signal.SIGTERM, handle_sigterm)
    try:
        return runner.run_all()
    finally:
        runner.cleanup()


if __name__ == "__main__":
    sys.exit(main())
