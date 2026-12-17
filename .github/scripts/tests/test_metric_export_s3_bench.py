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

"""Offline checks for the metric export benchmark's plan, cleanup, dataset and reporting."""

import importlib.util
import io
import json
from pathlib import Path
import struct
import subprocess
import tempfile
import time
import unittest
from unittest import mock

SCRIPTS = Path(__file__).resolve().parents[1]


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ops, bench = load("metric-export-s3-ops"), load("metric-export-s3-bench")
PREFIX = "metric-export-bench/123-1/"
DIGEST = "@sha256:" + "a" * 64


def dispatch(**changes):
    return dict(SMOKE="false", BASELINE_IMAGE="greptime/greptimedb:v1.3.2",
                CANDIDATE_IMAGE="greptime/greptimedb-dev" + DIGEST, INSTANCE_TYPE="c6id.4xlarge",
                NUM_TABLES="739", NUM_DAYS="183", TARGET_GIB="64", BASELINE_TIMEOUT_MINUTES="20",
                RUN_S3_RESTORE="true", BENCHMARK_TIMEOUT_MINUTES="240", JANITOR_TTL_HOURS="6",
                EC2_HOURLY_USD="0.9408", PRIOR_SPEND_USD="0", S3_BUCKET="bucket", S3_REGION="ap-southeast-1",
                RUNNER_REGION="ap-southeast-1", RUN_PREFIX=PREFIX) | changes


class PlanTest(unittest.TestCase):
    def rejected(self, **changes):
        with self.subTest(changes=changes), self.assertRaises(ValueError):
            ops.plan(dispatch(**changes))

    def test_images(self):
        for image in ("greptime/greptimedb:latest", "greptime/greptimedb" + DIGEST,
                      "greptime/greptimedb-nightly:nightly-20261217-15f84c43a",
                      "docker.io/greptime/greptimedb-dev:dev-20261217-1797486862-a1585878",
                      "docker.io/greptime/greptimedb-nightly" + DIGEST):
            with self.subTest(image=image):
                self.assertEqual(ops.plan(dispatch(CANDIDATE_IMAGE=image))["candidate_image"], image)
        for image in ("", "greptime/greptimedb", "greptimedb:latest", "evil/greptimedb:latest",
                      "greptime/greptimedb-enterprise:v1", "ghcr.io/greptime/greptimedb:v1",
                      "greptime/greptimedb@sha256:" + "a" * 63, "greptime/greptimedb@sha256:" + "A" * 64,
                      "greptime/greptimedb:-v1", "greptime/greptimedb:v1 --privileged", "greptime/greptimedb:v1\n"):
            self.rejected(BASELINE_IMAGE=image)
            self.rejected(CANDIDATE_IMAGE=image)

    def test_bounds(self):
        for name, low, high in (("NUM_TABLES", 10, 10_000), ("NUM_DAYS", 2, 365), ("TARGET_GIB", 1, 200),
                                ("BASELINE_TIMEOUT_MINUTES", 5, 180), ("BENCHMARK_TIMEOUT_MINUTES", 30, 300)):
            for value in (low, high):
                ops.plan(dispatch(**{"JANITOR_TTL_HOURS": "24", name: str(value)}))
            for value in (low - 1, high + 1, "many"):
                self.rejected(**{"JANITOR_TTL_HOURS": "24", name: str(value)})
        self.rejected(SMOKE="yes")
        self.rejected(RUN_PREFIX="metric-snapshot-bench/123-1/")

    def test_janitor_cannot_expire_a_running_benchmark(self):
        ops.plan(dispatch(BENCHMARK_TIMEOUT_MINUTES="300", JANITOR_TTL_HOURS="7"))
        self.rejected(BENCHMARK_TIMEOUT_MINUTES="300", JANITOR_TTL_HOURS="6")
        self.rejected(JANITOR_TTL_HOURS="25")

    def test_instance_must_have_room_for_the_dataset(self):
        ops.plan(dispatch(INSTANCE_TYPE="c6id.2xlarge", TARGET_GIB="109"))
        self.rejected(INSTANCE_TYPE="c6id.2xlarge", TARGET_GIB="110")
        self.rejected(INSTANCE_TYPE="c7i.4xlarge")

    def test_region_and_bucket(self):
        for region in ("us-east-1", "ap-southeast-1"):
            self.assertEqual(ops.plan(dispatch(S3_REGION=region, RUNNER_REGION=region))["region"], region)
        self.rejected(S3_REGION="us-east-1")
        self.rejected(S3_REGION="", RUNNER_REGION="")
        self.rejected(S3_REGION=" ", RUNNER_REGION=" ")
        self.rejected(S3_BUCKET="")

    def test_cumulative_budget(self):
        # 240 benchmark + 75 provision, queue and cleanup minutes at the hourly rate, plus $1.50.
        self.assertEqual(ops.plan(dispatch())["attempt_reserve_usd"], "6.4392")
        ops.plan(dispatch(PRIOR_SPEND_USD="18.5608"))
        self.rejected(PRIOR_SPEND_USD="18.5609")
        self.rejected(EC2_HOURLY_USD="4.5")
        for amount in ("NaN", "Infinity", "-1", "", "free"):
            self.rejected(PRIOR_SPEND_USD=amount)
            self.rejected(EC2_HOURLY_USD=amount)
        self.rejected(EC2_HOURLY_USD="0")

    def test_smoke_needs_no_aws_configuration(self):
        smoke = dict(SMOKE="true", S3_REGION="us-west-2", RUNNER_REGION="", PRIOR_SPEND_USD="100")
        self.assertTrue(ops.plan(dispatch(**smoke))["smoke"])
        self.rejected(**smoke, BASELINE_IMAGE="evil/greptimedb:latest")


class FakeS3:
    def __init__(self, *keys):
        self.objects = {key: size for size, key in enumerate(keys, 1)}
        self.deleted = []

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, **kwargs):
        assert kwargs["Bucket"] == "bucket" and kwargs["Prefix"].startswith(PREFIX)
        # Keys outside the run prefix model a misbehaving listing and are always returned.
        return [{"Contents": [{"Key": key, "Size": size} for key, size in self.objects.items()
                              if key.startswith(kwargs["Prefix"]) or not key.startswith(PREFIX)]}]

    def put_object(self, **kwargs):
        self.objects[kwargs["Key"]] = kwargs["Body"]

    def get_object(self, **kwargs):
        return {"Body": io.BytesIO(self.objects[kwargs["Key"]])}

    def delete_object(self, **kwargs):
        self.deleted.append(kwargs["Key"])
        del self.objects[kwargs["Key"]]


class StorageTest(unittest.TestCase):
    def test_only_the_owned_prefix_is_accepted(self):
        self.assertEqual(ops.owned_prefix(PREFIX), PREFIX)
        for prefix in ("", "/", "metric-export-bench/", "metric-export-bench/123-1", PREFIX + "../", PREFIX + "x/",
                       "metric-snapshot-bench/123-1/", "metric-export-bench/a-1/"):
            s3 = FakeS3(PREFIX + "data")
            with self.subTest(prefix=prefix), self.assertRaises(ValueError):
                ops.cleanup(s3, "bucket", prefix)
            self.assertEqual(s3.deleted, [])

    def test_cleanup_covers_every_cell_and_refuses_foreign_keys(self):
        s3 = FakeS3(PREFIX + "cell_a/data", PREFIX + "cell_b/data")
        self.assertEqual(ops.cleanup(s3, "bucket", PREFIX)["objects"], 0)
        self.assertEqual(s3.deleted, [PREFIX + "cell_a/data", PREFIX + "cell_b/data"])
        s3 = FakeS3("other-run/data", PREFIX + "cell_a/data")
        with self.assertRaises(ValueError):
            ops.cleanup(s3, "bucket", PREFIX)
        self.assertEqual(s3.deleted, [])

    def test_inventory_separates_cells_that_share_a_name_prefix(self):
        s3 = FakeS3(PREFIX + "cell/data", PREFIX + "cell_b/data")
        self.assertEqual(ops.inventory(s3, "bucket", PREFIX, "cell")["bytes"], 1)
        self.assertEqual(ops.inventory(s3, "bucket", PREFIX)["bytes"], 3)
        for cell in ("", "../cell", "cell/"):
            with self.subTest(cell=cell), self.assertRaises(ValueError):
                ops.inventory(s3, "bucket", PREFIX, cell)

    def test_probe_refuses_an_occupied_prefix_and_removes_its_object(self):
        with self.assertRaisesRegex(ValueError, "already occupied"):
            ops.probe(FakeS3(PREFIX + "data"), "bucket", PREFIX)
        s3 = FakeS3()
        self.assertEqual(ops.probe(s3, "bucket", PREFIX)["objects"], 0)
        self.assertEqual(s3.deleted, [PREFIX + "_probe"])

    def test_scrub_finds_a_credential_across_a_read_boundary(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "cell" / "server.log"
            log.parent.mkdir()
            log.write_bytes(b"a" * (1024 * 1024 - 4) + b"private-key" + b"tail")
            env = {"AWS_ACCESS_KEY_ID": "id", "AWS_SECRET_ACCESS_KEY": "private-key"}
            with self.assertRaisesRegex(ValueError, "upload is blocked"):
                ops.scrub(directory, env)
            log.write_text("safe log\n")
            ops.scrub(directory, env)
            with self.assertRaises(ValueError):
                ops.scrub(directory, {})


class WatcherTest(unittest.TestCase):
    ENV = dispatch(GITHUB_REPOSITORY="GreptimeTeam/greptimedb", GITHUB_RUN_ID="123", GH_TOKEN="token",
                   BENCHMARK_TIMEOUT_MINUTES="30")

    def wait(self, now, started_at, status):
        clock = [now]
        jobs = json.dumps({"jobs": [{"name": "benchmark", "status": status, "conclusion": "failure"}]}).encode()

        def sleep(seconds):
            clock[0] += seconds

        with mock.patch.object(ops.urllib.request, "urlopen", side_effect=lambda *a, **k: io.BytesIO(jobs)) as fetch, \
                mock.patch.object(ops.time, "time", side_effect=lambda: clock[0]), \
                mock.patch.object(ops.time, "sleep", side_effect=sleep):
            try:
                return ops.wait_for_benchmark(self.ENV, started_at), fetch.call_args.args[0].full_url
            except TimeoutError:
                return clock[0]

    def test_returns_as_soon_as_the_job_completes(self):
        result, url = self.wait(1005, 1000, "completed")
        self.assertEqual(result, {"benchmark_conclusion": "failure", "owned_attempt": "1"})
        self.assertIn("/runs/123/attempts/1/jobs?", url)

    def test_a_queued_job_cannot_outlast_the_allocation_or_this_job(self):
        # A fast provision is bounded from the watcher's start, a retried watcher from the allocation.
        self.assertEqual(self.wait(1005, 1000, "queued"), 1005 + 40 * 60)
        self.assertEqual(self.wait(1000 + 80 * 60, 1000, "queued"), 1000 + 85 * 60)

    def test_api_error_fails_at_once_for_cleanup(self):
        with mock.patch.object(ops.urllib.request, "urlopen", side_effect=OSError("down")), \
                mock.patch.object(ops.time, "sleep") as sleep, self.assertRaises(OSError):
            ops.wait_for_benchmark(self.ENV, int(time.time()))
        sleep.assert_not_called()

    def test_cost_adds_prior_spend_and_the_reserve(self):
        with mock.patch.object(ops.time, "time", return_value=4600):
            cost = ops.cost(dispatch(EC2_HOURLY_USD="2", PRIOR_SPEND_USD="3"), 1000)
        self.assertEqual(cost["ec2_estimate_usd"], "2.0000")
        self.assertEqual(cost["campaign_estimate_with_other_reserve_usd"], "6.5000")


class WorkflowTest(unittest.TestCase):
    def test_teardown_starts_beside_the_benchmark_and_always_cleans_up(self):
        workflow = (SCRIPTS.parent / "workflows/metric-export-s3-bench.yml").read_text()
        header, steps = workflow.split("\n  teardown:\n", 1)[1].split("    steps:\n", 1)
        self.assertNotIn("- benchmark", header)
        self.assertIn("if: ${{ always() && !inputs.smoke && needs.validate.outputs.run_id != '' }}", header)
        steps = {step.splitlines()[0]: step for step in steps.split("    - name: ")}
        delete = steps["Delete EC2, its temporary disks and runner registration"]
        self.assertIn("if: ${{ always() && needs.provision.result != 'skipped' }}", delete)
        self.assertIn("aws-ec2-runner-teardown.py", delete)
        remove = steps["Remove and verify only this run's S3 prefix"]
        self.assertIn("if: always()\n", remove)
        self.assertIn("metric-export-s3-ops.py cleanup", remove)


class DatasetTest(unittest.TestCase):
    def test_calibration_lands_on_the_target(self):
        target, units, days, bytes_per_row = 64 * bench.GIB, sum(bench.table_weights(739)), 183, 12.5
        self.assertEqual(units, 919)
        day_rows = 1_000_000
        rows = bench.calibrated_rows_per_unit(target, day_rows * bytes_per_row, day_rows, days, units)
        series, samples = bench.shape_day(rows)
        written = (day_rows + (days - 1) * units * series * samples) * bytes_per_row
        self.assertAlmostEqual(written / target, 1, delta=0.02)

    def test_calibration_edges(self):
        with self.assertRaises(ValueError):
            bench.calibrated_rows_per_unit(100, 0, 10, 2, 10)
        # A calibration day already past the target still leaves every other day with data.
        self.assertEqual(bench.calibrated_rows_per_unit(100, 200, 10, 2, 10), 1)

    def test_day_shape_stays_close_for_any_size(self):
        for rows in (1, 23, 25, 36, 500, 43_210, 5_000_000):
            series, samples = bench.shape_day(rows)
            self.assertLessEqual(abs(series * samples - rows) / rows, 0.05)

    def test_requests_cover_every_series_once(self):
        weights, series, samples = bench.table_weights(50), 5, 4000
        requests = list(bench.plan_requests(weights, series, samples))
        covered = [(table, at) for spans in requests for table, start, stop in spans for at in range(start, stop)]
        self.assertEqual(covered, [(table, at) for table, weight in enumerate(weights)
                                   for at in range(weight * series)])
        for spans in requests:
            self.assertLessEqual(sum(stop - start for _, start, stop in spans) * samples, bench.ROWS_PER_REQUEST)
        # A single series larger than a request still goes out.
        self.assertEqual(len(list(bench.plan_requests([1], 2, 200_000))), 2)

    def test_remote_write_body_decodes_to_the_series_and_samples(self):
        def read_varint(data, at):
            value = shift = 0
            while True:
                byte = data[at]
                value, shift, at = value | (byte & 127) << shift, shift + 7, at + 1
                if byte < 128:
                    return value, at

        def fields(data):
            at, found = 0, []
            while at < len(data):
                tag, at = read_varint(data, at)
                if tag & 7 == 1:
                    value, at = struct.unpack_from("<d", data, at)[0], at + 8
                elif tag & 7 == 2:
                    size, at = read_varint(data, at)
                    value, at = data[at:at + size], at + size
                else:
                    value, at = read_varint(data, at)
                found.append((tag >> 3, value))
            return found

        body = bench.remote_write_body(2, 1500, [(3, 4, 6), (7, 0, 1)])
        size, at = read_varint(body, 0)
        raw = b""
        while at < len(body):
            self.assertEqual(body[at], 0xF4)
            length = struct.unpack_from("<H", body, at + 1)[0] + 1
            raw += body[at + 3:at + 3 + length]
            at += 3 + length
        self.assertEqual(len(raw), size)
        self.assertGreater(size, 65536)
        series = [fields(payload) for _, payload in fields(raw)]
        self.assertEqual(len(series), 3)
        names = [{key.decode(): value.decode() for key, value in (
            [item for _, item in fields(payload)] for number, payload in one if number == 1)} for one in series]
        self.assertEqual(names, [bench.labels(3, 4), bench.labels(3, 5), bench.labels(7, 0)])
        samples = [dict(fields(payload)) for number, payload in series[0] if number == 2]
        self.assertEqual(len(samples), 1500)
        self.assertEqual(samples[0][2], bench.START_MS + 2 * bench.DAY_MS)
        self.assertLess(samples[-1][2], bench.START_MS + 3 * bench.DAY_MS)
        self.assertEqual(len({sample[2] for sample in samples}), 1500)
        self.assertGreater(len({sample[1] for sample in samples}), 1490)


JOB_LOG = (
    "2026-12-17T11:40:04Z  INFO operator::statement::export_database: Export job finished: greptime_physical_table "
    "(739 logical tables): rows=225706400, bytes=1.6GiB, elapsed=29.200s, throughput=55.6MiB/s, first_batch=12.500ms, "
    "scan_wait=0.200s, write=29.000s (Metric group: write includes demux, conversion and write-budget waits)\n"
    "unrelated line\n"
    "INFO operator::statement::copy_database: Export job finished: greptime.netdata.m_0001: rows=0, bytes=0B, "
    "elapsed=850.000µs, throughput=0B/s, first_batch=none, scan_wait=40.000ns, write=849.960µs\n")


class ParserTest(unittest.TestCase):
    def test_export_jobs(self):
        packed, ordinary = bench.parse_export_jobs(JOB_LOG)
        self.assertEqual(packed["name"], "greptime_physical_table (739 logical tables)")
        self.assertEqual((packed["rows"], packed["bytes"]), (225_706_400, round(1.6 * bench.GIB)))
        self.assertEqual((packed["scan_wait_seconds"], packed["write_seconds"]), (0.2, 29.0))
        self.assertEqual(packed["throughput_bytes_per_second"], round(55.6 * bench.MIB))
        self.assertAlmostEqual(packed["first_batch_seconds"], 0.0125)
        self.assertEqual((ordinary["name"], ordinary["bytes"]), ("greptime.netdata.m_0001", 0))
        self.assertIsNone(ordinary["first_batch_seconds"])
        self.assertAlmostEqual(ordinary["elapsed_seconds"], 0.00085)
        self.assertEqual(bench.parse_export_jobs("a server from before the timing lines\n"), [])

    def test_s3_counters_ignore_local_files_and_buckets(self):
        def text(written):
            return ("# TYPE opendal_http_request_bytes histogram\n"
                    'opendal_http_request_bytes_bucket{scheme="s3",operation="write",le="1"} 9\n'
                    f'opendal_http_request_bytes_sum{{scheme="s3",operation="write"}} {written}\n'
                    'opendal_http_request_bytes_sum{scheme="s3",operation="read"} 7\n'
                    'opendal_http_request_bytes_sum{scheme="fs",operation="write"} 100\n')

        deltas = bench.s3_counter_deltas(text(5), text(45))
        self.assertEqual(sorted(deltas.values()), [0, 40])
        self.assertEqual(bench.s3_written_bytes(deltas), 40)
        self.assertEqual(bench.s3_written_bytes(bench.s3_counter_deltas("", text(45))), 45)

    def test_docker_nanosecond_timestamps(self):
        start = bench.docker_timestamp("2026-10-14T06:06:44.72000818Z")
        end = bench.docker_timestamp("2026-10-14T06:06:46.123456789Z")
        self.assertAlmostEqual((end - start).total_seconds(), 1.403448)

    def test_fingerprints(self):
        row = [10, 1, 9, 50, 0.5, 99.5, 5e9]
        source = {"m_0000": row, "m_0001": row}
        self.assertEqual(bench.fingerprint_mismatches(source, {"m_0000": row, "m_0001": row[:6] + [5e9 + 1e-3]}), [])
        for at, value in ((0, 11), (1, 2), (3, 51), (4, 0.6), (5, None), (6, 5e9 + 50)):
            with self.subTest(column=at):
                changed = row[:at] + [value] + row[at + 1:]
                self.assertEqual(bench.fingerprint_mismatches(source, {"m_0000": row, "m_0001": changed}), ["m_0001"])
        self.assertEqual(bench.fingerprint_mismatches(source, {"m_0000": row, "m_0002": row}), ["m_0001", "m_0002"])


class RunTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.env = dispatch(RESULTS=str(self.root / "results"), DISK_ROOT=str(self.root / "disk"),
                            BENCHMARK_DEADLINE=str(time.time() + 3600), S3_CONTAINER_ENDPOINT="")

    def benchmark(self, **changes):
        benchmark = bench.Benchmark(self.env | changes)
        for role in benchmark.result["images"].values():
            role["id"] = "sha256:test"
        return benchmark

    def run_cell(self, benchmark, name, cli, metrics=("", "")):
        """Runs one cell against a fake server whose CLI behaves like `cli(on_timeout)`."""
        cell = next(cell for cell in bench.benchmark_cells(False, 20, "start", "end") if cell.name == name)

        def run_cli(role, args, s3, timeout, evidence, on_timeout):
            self.assertIn(benchmark.location(cell), args)
            if not s3:
                (benchmark.exports / name).mkdir()
                (benchmark.exports / name / "part").write_bytes(b"x" * 3 * bench.MIB)
            return cli(on_timeout)

        def stop_server(log):
            log.write_text(JOB_LOG)

        with mock.patch("builtins.print"), mock.patch.object(benchmark, "start_server"), \
                mock.patch.object(benchmark, "run_cli", run_cli), \
                mock.patch.object(benchmark, "stop_server", stop_server), \
                mock.patch.object(benchmark, "drop_caches", return_value="dropped"), \
                mock.patch.object(benchmark, "metrics", side_effect=metrics), \
                mock.patch.object(benchmark, "inventory", return_value=bench.MIB):
            benchmark.run_cell(cell)
        self.assertFalse((benchmark.exports / name).exists())
        return benchmark.result["cells"][-1]

    @staticmethod
    def timed_out(on_timeout):
        on_timeout()
        return {"outcome": "timed_out", "wall_seconds": 30.0, "error": "stopped at its 30 s limit"}

    def test_local_timeout_keeps_partial_bytes(self):
        cell = self.run_cell(self.benchmark(), bench.LOCAL_REFERENCE, self.timed_out)
        self.assertEqual((cell["outcome"], cell["output_bytes"]), ("timed_out", 3 * bench.MIB))
        self.assertAlmostEqual(bench.throughput(cell), 0.1)
        self.assertEqual(len(cell["export_jobs"]), 2)

    def test_s3_timeout_counts_parts_missing_from_the_listing(self):
        written = f'opendal_http_request_bytes_sum{{scheme="s3",operation="write"}} {60 * bench.MIB}\n'
        cell = self.run_cell(self.benchmark(), bench.S3_REFERENCE, self.timed_out, ("", written))
        self.assertEqual(cell["output_bytes"], 60 * bench.MIB)

    def test_a_failed_cell_is_recorded_without_stopping_the_run(self):
        def crash(on_timeout):
            raise RuntimeError("docker exited with status 1")

        benchmark = self.benchmark()
        cell = self.run_cell(benchmark, bench.LOCAL_REFERENCE, crash)
        self.assertEqual(cell["outcome"], "failed")
        self.assertIn("docker exited", cell["error"])
        cell = self.run_cell(benchmark, "candidate_packed_p1_local",
                             lambda _: {"outcome": "passed", "wall_seconds": 3.0})
        self.assertEqual(cell["outcome"], "passed")
        self.assertIn("docker exited", (benchmark.results / "summary.md").read_text())

    def test_no_cell_starts_after_the_deadline(self):
        benchmark = self.benchmark(BENCHMARK_DEADLINE=str(time.time() - 1))
        cell = bench.benchmark_cells(False, 20, "start", "end")[0]
        with mock.patch.object(benchmark, "start_server") as start:
            benchmark.run_cell(cell)
        start.assert_not_called()
        self.assertEqual(benchmark.result["cells"][-1]["outcome"], "skipped")

    def run_outcomes(self, benchmark, outcomes):
        def run_cell(cell):
            benchmark.result["cells"].append(
                {"name": cell.name, "image": cell.role, "outcome": outcomes.get(cell.name, "passed"),
                 "wall_seconds": 1.0})

        with mock.patch.multiple(benchmark, prepare_images=mock.DEFAULT, docker=mock.DEFAULT, start_server=mock.DEFAULT,
                                 prepare_dataset=mock.DEFAULT, stop_server=mock.Mock(return_value=None),
                                 run_cell=run_cell):
            benchmark.run()

    def test_only_a_slow_baseline_may_stop_short(self):
        self.run_outcomes(self.benchmark(RUN_S3_RESTORE="false"), {"baseline_ordinary_local": "timed_out"})
        for name, outcome in (("baseline_ordinary_local", "failed"), ("candidate_packed_p1_s3", "timed_out"),
                              ("candidate_packed_30d_s3", "skipped")):
            self.env["RESULTS"], self.env["DISK_ROOT"] = (str(self.root / name / part) for part in ("out", "disk"))
            with self.subTest(name=name), self.assertRaisesRegex(RuntimeError, name):
                self.run_outcomes(self.benchmark(RUN_S3_RESTORE="false"), {name: outcome})

    def test_cli_timeout_kills_the_container_after_capturing_output(self):
        benchmark, calls = self.benchmark(), []

        def docker(*args, **kwargs):
            calls.append(args[0])
            if args[0] == "wait":
                raise subprocess.TimeoutExpired("docker", kwargs["timeout"])
            return ""

        with mock.patch.object(benchmark, "docker", docker), mock.patch.object(bench.subprocess, "run"):
            outcome = benchmark.run_cli("baseline", ["export-v2"], True, 5, self.root, lambda: calls.append("capture"))
        self.assertEqual(outcome["outcome"], "timed_out")
        self.assertEqual(calls, ["create", "start", "wait", "capture", "kill", "rm"])

    def test_credentials_never_reach_host_arguments(self):
        benchmark, calls = self.benchmark(), []
        state = json.dumps({"StartedAt": "2026-01-01T00:00:00Z", "FinishedAt": "2026-01-01T00:00:02Z",
                            "ExitCode": 0, "OOMKilled": False})

        def docker(*args, **kwargs):
            calls.append(" ".join(args))
            return state

        with mock.patch.dict(bench.os.environ, {"AWS_ACCESS_KEY_ID": "hidden-id", "AWS_SECRET_ACCESS_KEY": "hidden"}), \
                mock.patch.object(benchmark, "docker", docker), mock.patch.object(bench.subprocess, "run"):
            outcome = benchmark.run_cli("baseline", ["export-v2"], True, 5, self.root)
        self.assertEqual(outcome, {"outcome": "passed", "wall_seconds": 2.0})
        self.assertIn("$AWS_SECRET_ACCESS_KEY", calls[0])
        self.assertNotIn("hidden", " ".join(calls))

    def test_custom_endpoints_are_for_smoke_runs_only(self):
        with self.assertRaisesRegex(ValueError, "restricted to smoke"):
            self.benchmark(S3_CONTAINER_ENDPOINT="http://minio:9000")
        smoke = self.benchmark(S3_CONTAINER_ENDPOINT="http://minio:9000", SMOKE="true")
        self.assertEqual((smoke.num_tables, smoke.num_days, smoke.end_time), (50, 7, "2026-01-08T00:00:00Z"))


class SummaryTest(unittest.TestCase):
    def cell(self, name, outcome="passed", wall=60.0, **fields):
        return {"name": name, "image": name.split("_")[0], "outcome": outcome, "wall_seconds": wall,
                "output_bytes": 6 * bench.GIB, "peak_rss_bytes": 2 * bench.GIB, "peak_spill_bytes": 512 * bench.MIB,
                "peak_fds": 88, "server_cpu_seconds": 12.34, "drop_caches": "dropped"} | fields

    def test_table_ratios_stages_and_restore(self):
        image = {"reference": "greptime/greptimedb:v1", "version": "1.4.0 abc",
                 "digest": "greptime/greptimedb" + DIGEST}
        summary = bench.render_summary({
            "smoke": False, "images": {"baseline": image, "candidate": image},
            "dataset": {"num_tables": 739, "row_count": 1_000_000, "disk_bytes": 64 * bench.GIB, "sst_count": 183,
                        "start_time": "2026-01-01T00:00:00Z", "end_time": "2026-07-03T00:00:00Z"},
            "cells": [
                self.cell(bench.LOCAL_REFERENCE, "timed_out", 1800.0, error="stopped at its 1800 s limit"),
                self.cell(bench.S3_REFERENCE, wall=600.0, host_counter_deltas={"pswpout_pages": 4, "oom_kill": 0}),
                self.cell("candidate_packed_p1_local", wall=120.0, export_jobs=bench.parse_export_jobs(JOB_LOG)),
                {"name": "candidate_packed_30d_s3", "image": "candidate", "outcome": "failed", "error": "boom"}],
            "restore": {"outcome": "passed", "verify_seconds": 1.0, "import_seconds": 300.0, "mismatched_tables": [],
                        "compared_tables": 739, "source_rows": 1_000_000, "target_rows": 1_000_000}})
        self.assertIn("| candidate_packed_p1_local | passed | 120.0 | 6.00 GiB | 51.2 | ≥15.00x | 5.00x | "
                      "2.00 GiB | 512.0 | 88 | 12.3 | dropped |", summary)
        self.assertIn("| baseline_packed_p1_local | timed_out | 1800.0 | 6.00 GiB | 3.4 | n/a | n/a |", summary)
        self.assertIn("| candidate_packed_30d_s3 | failed | n/a | n/a | n/a | n/a | n/a |", summary)
        self.assertIn("| candidate_packed_p1_local | 2 | 0.2 | 29.0 | greptime_physical_table (739 logical tables) "
                      "(29.2 s) | 55.6 |", summary)
        self.assertIn("swapped out 4 pages", summary)
        self.assertIn("`candidate_packed_30d_s3`: boom", summary)
        self.assertIn("**passed**; verify 1.0 s, import 300.0 s; 0 of 739 tables mismatched", summary)
        self.assertNotIn("Smoke run", summary)

    def test_a_failed_reference_gives_no_ratio(self):
        self.assertEqual(bench.speedup(self.cell("a"), self.cell("b", "failed")), "n/a")
        self.assertEqual(bench.speedup(self.cell("a"), None), "n/a")


if __name__ == "__main__":
    unittest.main()
