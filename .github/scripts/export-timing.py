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

"""Run sequential export trials against a fresh instance and an owned S3 prefix."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import threading
import time
import traceback
import urllib.parse
import urllib.request

import numpy as np
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

fixture = import_module("metric-snapshot-fixture")
ops = import_module("metric-snapshot-s3-ops")
out = Path(os.environ["RESULTS"])
disk = Path(os.environ["DISK_ROOT"])
bucket = os.environ["S3_BUCKET"]
region = os.environ["S3_REGION"]
prefix = ops.owned_prefix(os.environ["RUN_PREFIX"])
s3 = ops.client(region)
iface = subprocess.check_output(["ip", "route", "show", "default"], text=True).split("dev ")[1].split()[0]
addr = "127.0.0.1:4000"
block = 1_800_000
fields = [f"v{i}" for i in range(12)]
failures = []


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Capture(BaseHTTPRequestHandler):
    """Keep only COPY response times, row counts and chunk IDs. All requests stay on loopback."""
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def forward(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        headers = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "accept-encoding", "connection")}
        conn = http.client.HTTPConnection(addr, timeout=3600)
        try:
            conn.request(self.command, self.path, body, headers)
            response = conn.getresponse()
            data = response.read()
            sql = urllib.parse.parse_qs(body.decode()).get("sql", [""])[0].encode()
            if sql.startswith(b"COPY DATABASE"):
                chunk = re.search(rb"/data/[^/]+/(\d+)/", sql)
                doc = json.loads(data)
                self.server.copies.append(dict(chunk=int(chunk[1]) if chunk else None,
                    status=response.status, execution_time_ms=doc.get("execution_time_ms"),
                    rows=[v.get("affectedrows") for v in doc.get("output", [])]))
            self.send_response(response.status)
            self.send_header("Content-Type", response.getheader("Content-Type", "application/json"))
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        finally:
            conn.close()

    do_GET = do_POST = forward


def wait_ready(port, process, path="/health"):
    for _ in range(120):
        if process.poll() is not None:
            raise RuntimeError(f"server exited with {process.returncode} on {port}")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=2) as r:
                if path == "/health" or json.load(r):
                    return
        except OSError:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"not ready: {port}")


class Cluster:
    def __init__(self, name, dist=False, remote=False, version="timing"):
        self.dist, self.remote, self.version = dist, remote, version
        self.home = disk / "data" / name
        self.home.mkdir(exist_ok=True)
        self.logs = out / "servers" / name
        self.logs.mkdir(parents=True, exist_ok=True)
        self.root = prefix + "stores/" + name + "/"
        self.procs = {}
        self.config = self.logs / "db.toml"
        conf = f'[storage]\ntype = "File"\ndata_home = "{self.home}/db"\n'
        if remote:
            conf += f'''[[storage.providers]]
name = "coldstore"
type = "S3"
bucket = "{bucket}"
region = "{region}"
root = "{self.root}"
enable_read_cache = false
[[region_engine]]
[region_engine.mito]
enable_write_cache = false
enable_refill_cache_on_read = false
preload_index_cache = false
sst_meta_cache_size = "0"
vector_cache_size = "0"
page_cache_size = "0"
range_result_cache_size = "0"
selector_result_cache_size = "0"
prefilter_result_cache_size = "0"
schedule_compaction_after_edit = false
'''
        self.config.write_text(conf)

    def start(self, role, port, *options):
        with (self.logs / (role + ".log")).open("ab") as log:
            p = subprocess.Popen([disk / self.version, role, "start", "--http-addr", f"127.0.0.1:{port}",
                "--log-dir", self.logs / role, *options], stdout=log, stderr=subprocess.STDOUT, cwd=self.home)
        self.procs[role] = p
        wait_ready(port, p)
        if role == "datanode":
            wait_ready(4102, p, "/admin/node-lease")

    def serve(self):
        self.client = fixture.Client(addr)
        if self.dist:
            meta = "127.0.0.1:3002"
            if "metasrv" not in self.procs:
                self.start("metasrv", 4102, "--backend", "memory-store", "--enable-region-failover", "false",
                           "--grpc-bind-addr", meta, "--grpc-server-addr", meta, "--data-home", self.home / "meta")
            self.start("datanode", 4101, "--node-id", "1", "--metasrv-addrs", meta,
                       "--grpc-bind-addr", "127.0.0.1:3001", "--grpc-server-addr", "127.0.0.1:3001",
                       "--config-file", self.config)
            self.start("frontend", 4000, "--metasrv-addrs", meta, "--grpc-bind-addr", "127.0.0.1:4001",
                       "--grpc-server-addr", "127.0.0.1:4001")
        else:
            self.start("standalone", 4000, "--config-file", self.config)
        self.client.values("SELECT 1", "public")

    def stop(self, keep_meta=False):
        for role in reversed(list(self.procs)):
            if keep_meta and role == "metasrv":
                continue
            p = self.procs.pop(role)
            p.send_signal(signal.SIGINT)
            try:
                p.wait(timeout=90)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
                failures.append(f"{role} shutdown timeout")
            with (self.logs / "lifecycle.log").open("a") as log:
                print(role, p.pid, p.returncode, time.time(), file=log)

    def restart(self):
        self.stop(keep_meta=True)
        self.serve()

    def counts(self, schema, names, end):
        def count(name):
            return self.client.values(f"SELECT count(*) FROM {name} WHERE ts < '{iso(end)}'", schema)[0][0]
        with ThreadPoolExecutor(8) as pool:
            counts = dict(zip(names, pool.map(count, names)))
        save(self.logs / f"{schema}-{end}-counts.json", counts)
        return sum(counts.values())

    def load(self, first, last):
        sql = self.client.sql
        if not first:
            sql("CREATE DATABASE series", "public")
            ddl = "CREATE TABLE samples (ts TIMESTAMP(3) TIME INDEX, " + ", ".join(f"{f} DOUBLE" for f in fields) + ")"
            if self.remote:
                ddl += " ENGINE=mito WITH(storage='coldstore')"
            sql(ddl, "series")
            save(self.logs / "table.json", self.client.values("SHOW CREATE TABLE samples", "series"))
        for i in range(first, last):
            key = prefix + f"inputs/{i}.parquet"
            file = disk / f"input-{i}.parquet"
            if not file.exists():
                rng = np.random.default_rng(i)
                cols = {"ts": pa.array(np.arange(i * block, (i + 1) * block).astype("datetime64[ms]"))}
                cols.update({f: rng.random(block) for f in fields})
                pq.write_table(pa.table(cols), file, compression="snappy", row_group_size=65536, use_dictionary=False)
                s3.upload_file(str(file), bucket, key)
            sql(f"COPY samples FROM 's3://{bucket}/{key}' WITH (FORMAT='parquet') CONNECTION (REGION='{region}')", "series")
            sql("ADMIN FLUSH_TABLE('series.samples')", "series")
            print("loaded", self.home.name, i + 1, flush=True)
        if self.remote:
            save(self.logs / "sst.json", inventory(self.root))
        assert self.counts("series", ["samples"], last * block) == last * block

    def prepare_small(self):
        self.client.sql("CREATE DATABASE tiny", "public")
        names = [f"t{i:04d}" for i in range(1000)]

        def create(name):
            self.client.sql(f"CREATE TABLE {name} (ts TIMESTAMP TIME INDEX, val DOUBLE)", "tiny")
            data = ",".join(f"({i},{v})" for i, v in enumerate(np.random.default_rng(int(name[1:])).random(1024)))
            self.client.sql(f"INSERT INTO {name} VALUES {data}", "tiny")
            self.client.sql(f"ADMIN FLUSH_TABLE('tiny.{name}')", "tiny")

        with ThreadPoolExecutor(6) as pool:
            list(pool.map(create, names))
        return self.counts("tiny", names, 2000)


def inventory(root):
    assert root.startswith(prefix)
    return {item["Key"][len(root):]: item["Size"] for page in
            s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=root)
            for item in page.get("Contents", [])}


def counters(db):
    net = psutil.net_io_counters(pernic=True)
    return dict(cpu={role: psutil.Process(p.pid).cpu_times()[:2] for role, p in db.procs.items()},
                tx=net[iface].bytes_sent, rx=net[iface].bytes_recv, loop=net["lo"].bytes_sent,
                load=os.getloadavg(), swap=psutil.swap_memory().sout, host=psutil.cpu_times()._asdict())


def metrics(db, folder, suffix):
    for port in ([4000, 4101] if db.dist else [4000]):
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as r:
            (folder / f"{port}-{suffix}.prom").write_bytes(r.read())


def trial(db, label, schema, end, rows, parallel=1, chunks=1, packed=False):
    print("export", label, flush=True)
    folder = out / "runs" / label
    folder.mkdir(parents=True)
    dest = prefix + "exports/" + label + "/"
    flags = ["--parallelism", str(parallel), "--chunk-parallelism", str(chunks)]
    if chunks > 1:
        flags.extend(["--chunk-time-window", "30m"])
    if packed:
        flags.append("--pack-metric-data")
    args = [disk / db.version, "--log-dir", folder / "logs", "cli", "data", "export-v2", "create",
            "--addr", "127.0.0.1:4300", "--to", f"s3://{bucket}/{dest.rstrip('/')}", "--schemas", schema,
            "--start-time", iso(0), "--end-time", iso(end), "--timeout", "1h", "--no-proxy",
            "--progress", "always", "--s3", "--s3-region", region, *flags]
    info = dict(version=db.version, deployment="distributed" if db.dist else "standalone", flags=flags,
                rows=rows, schema=schema, end=end, pids={k: v.pid for k, v in db.procs.items()})
    metrics(db, folder, "before")
    recording.copies = []
    logs = {role: db.logs / (role + ".log") for role in db.procs}
    offsets = {role: path.stat().st_size for role, path in logs.items()}
    info["before"] = counters(db)
    with (folder / "cli.log").open("wb") as log:
        start = time.monotonic()
        p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
        _, status, usage = os.wait4(p.pid, 0)
        info["seconds"] = time.monotonic() - start
        p.returncode = os.waitstatus_to_exitcode(status)
        info.update(exit=p.returncode, cli_cpu=usage.ru_utime + usage.ru_stime)
    info.update(after=counters(db), copies=recording.copies)
    save(folder / "trial.json", info)
    time.sleep(0.3)
    for role, path in logs.items():
        with path.open("rb") as log:
            log.seek(offsets[role])
            (folder / (role + ".log")).write_bytes(log.read())
    metrics(db, folder, "after")
    objects = inventory(dest)
    save(folder / "inventory.json", objects)
    print(label, info["seconds"], p.returncode, len(objects), sum(objects.values()))
    if p.returncode or not objects or not any(k.startswith("data/") for k in objects):
        raise RuntimeError(f"export failed: {label}")
    return info["seconds"]


@contextmanager
def throttle(name):
    # This runner is dedicated to one benchmark. Loopback is unaffected.
    command = ["sudo", "-n", "tc", "qdisc"]
    with (out / (name + "-tc.log")).open("w") as log:
        def tc(*args):
            print(*args, file=log, flush=True)
            subprocess.run(command + list(args), stdout=log, stderr=subprocess.STDOUT, check=True)
        tc("show", "dev", iface)
        tc("replace", "dev", iface, "root", "handle", "71:", "tbf", "rate", "12mbit",
           "burst", "128kb", "latency", "500ms")
        try:
            yield
        finally:
            try:
                subprocess.run(["sudo", "-n", "tc", "-s", "qdisc", "show", "dev", iface], stdout=log)
            finally:
                tc("del", "dev", iface, "root", "handle", "71:")


@contextmanager
def limit_input(name, network):
    # Separate HTTPS replies from local RPC and leave small ACK packets alone.
    with (out / (name + "-tc.log")).open("a") as log:
        def call(*args):
            print(*args, file=log, flush=True)
            subprocess.run(["sudo", "-n", *args], stdout=log, stderr=subprocess.STDOUT, check=True)

        dev = "benchifb" if network else "lo"
        if network:
            call("ip", "link", "add", dev, "type", "ifb")
            call("ip", "link", "set", dev, "up")
        try:
            call("tc", "qdisc", "replace", "dev", dev, "root", "handle", "72:", "tbf",
                 "rate", "240mbit", "burst", "512kb", "latency", "200ms")
            if network:
                call("tc", "qdisc", "add", "dev", iface, "ingress")
                call("tc", "filter", "add", "dev", iface, "parent", "ffff:", "protocol", "ip",
                     "prio", "1", "u32", "match", "u16", "0x0000", "0xfc00", "at", "2", "action", "pass")
                call("tc", "filter", "add", "dev", iface, "parent", "ffff:", "protocol", "ip",
                     "prio", "2", "u32", "match", "ip", "protocol", "6", "0xff",
                     "match", "ip", "sport", "443", "0xffff", "action", "mirred", "egress", "redirect", "dev", dev)
            yield
        finally:
            call("tc", "-s", "qdisc", "show", "dev", dev)
            if network:
                call("tc", "qdisc", "del", "dev", iface, "ingress")
                call("ip", "link", "del", dev)
            else:
                call("tc", "qdisc", "del", "dev", dev, "root", "handle", "72:")


def isolate(db):
    end = block * 8
    db.load(0, 8)
    mode = "dist" if db.dist else "solo"
    for i in range(5):
        variants = [("native", 1), ("ingress", 1), ("ingress", 4)] if db.remote else [("disk", 1), ("rpc", 1)]
        for kind, chunks in (variants if i % 2 == 0 else reversed(variants)):
            db.restart()
            label = f"test-{kind}-{mode}-c{chunks}-{i}"
            with limit_input(label, db.remote) if kind in ("rpc", "ingress") else nullcontext():
                trial(db, label, "series", end, end, chunks=chunks)


def overhead(db):
    db.load(0, 4)
    pilot = trial(db, "pilot", "series", 4 * block, 4 * block)
    blocks = min(96, max(8, math.ceil(4 * 95 / pilot)))
    db.load(4, blocks)
    end = blocks * block
    save(db.logs / "scale.json", dict(pilot=pilot, blocks=blocks, rows=end))
    db.stop()
    for i, order in enumerate([("base", "timing", "main"), ("main", "timing", "base"),
                               ("timing", "main", "base"), ("base", "main", "timing"),
                               ("main", "base", "timing")]):
        for version in order:
            db.version = version
            db.serve()
            assert db.counts("series", ["samples"], end) == end
            trial(db, f"R1-A-{version}-{i}", "series", end, end)
            db.stop()


def large(db):
    end = block * 8
    db.load(0, 8)
    mode = "dist" if db.dist else "solo"
    for i in range(5):
        for chunks in ((1, 4) if i % 2 == 0 else (4, 1)) if db.remote else (1,):
            db.restart()
            trial(db, f"R{2 if db.remote else 1}-{mode}-A-c{chunks}-{i}", "series", end, end, chunks=chunks)
    if not db.remote:
        short = 300_000
        assert db.counts("series", ["samples"], short) == short
        for i in range(5):
            trial(db, f"control-{mode}-A-{i}", "series", short, short)
        with throttle(mode):
            for i in range(5):
                for p in ([1] if db.dist else ([1, 8] if i % 2 == 0 else [8, 1])):
                    trial(db, f"R3-{mode}-A-p{p}-{i}", "series", short, short, p)


def small(db):
    rows = db.prepare_small()
    assert rows == 1024000
    for name in ("R1", "R3"):
        with throttle("small") if name == "R3" else nullcontext():
            for i in range(5):
                for p in ([1, 8] if i % 2 == 0 else [8, 1]):
                    trial(db, f"{name}-B-p{p}-{i}", "tiny", 2000, rows, p)


def metric(db):
    groups = int(os.environ["LOGICAL_TABLES_PER_GROUP"])
    save(db.logs / "fixture.json", fixture.prepare(db.client, groups))
    names = [f"m{i:06d}" for i in range(fixture.GROUPS * groups)]
    rows = db.counts("metrics", names, 1000)
    assert rows == len(names) * fixture.ROWS
    for i in range(5):
        trial(db, f"R4-{db.home.name}-{i}", "metrics", 1000, rows, 4, packed=True)


def run(name, task, **kwargs):
    db = Cluster(name, **kwargs)
    try:
        db.serve()
        task(db)
    except Exception:
        failures.append(name)
        (db.logs / "failure.log").write_text(traceback.format_exc())
        print(f"{name} failed, see logs")
    finally:
        db.stop()
        save(out / "failures.json", failures)


if __name__ == "__main__":
    with ThreadingHTTPServer(("127.0.0.1", 4300), Capture) as recording:
        threading.Thread(target=recording.serve_forever, daemon=True).start()
        if os.environ.get("ISOLATE_SCAN") == "true":
            run("limited-dist", isolate, dist=True, remote=True)
            run("limited-solo", isolate, remote=True)
            run("transfer", isolate, dist=True)
        else:
            run("overhead", overhead)
            run("local-dist", large, dist=True)
            run("cold-dist", large, dist=True, remote=True)
            run("local", large)
            run("cold", large, remote=True)
            run("small", small)
            run("metric", metric)
            run("metric-dist", metric, dist=True)
        recording.shutdown()
    if failures:
        raise SystemExit(f"Failed groups: {failures}")
