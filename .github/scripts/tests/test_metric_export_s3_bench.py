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

import contextlib
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import sqlite3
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
        ops.plan(dispatch(INSTANCE_TYPE="c6id.2xlarge", TARGET_GIB="105"))
        self.rejected(INSTANCE_TYPE="c6id.2xlarge", TARGET_GIB="106")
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
    def __init__(self, *keys, uploads=()):
        self.objects = {key: size for size, key in enumerate(keys, 1)}
        self.uploads = {f"upload-{at}": key for at, key in enumerate(uploads)}
        self.deleted, self.aborted = [], []

    def get_paginator(self, operation):
        def paginate(**kwargs):
            assert kwargs["Bucket"] == "bucket" and kwargs["Prefix"].startswith(PREFIX)
            field, items = {
                "list_objects_v2": ("Contents", [{"Key": key, "Size": size} for key, size in self.objects.items()]),
                "list_multipart_uploads": ("Uploads", [{"Key": key, "UploadId": upload}
                                                       for upload, key in self.uploads.items()])}[operation]
            # Keys outside the run prefix model a misbehaving listing and are always returned. One item per page.
            return [{}] + [{field: [item]} for item in items
                           if item["Key"].startswith(kwargs["Prefix"]) or not item["Key"].startswith(PREFIX)]

        return mock.Mock(paginate=paginate)

    def abort_multipart_upload(self, **kwargs):
        assert kwargs["Bucket"] == "bucket" and self.uploads[kwargs["UploadId"]] == kwargs["Key"]
        self.aborted.append(kwargs["Key"])
        del self.uploads[kwargs["UploadId"]]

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

    def test_cleanup_aborts_incomplete_multipart_uploads(self):
        # The same key can have several uploads, and a cell can have uploads but no object.
        uploads = [PREFIX + "cell_a/pack", PREFIX + "cell_a/pack", PREFIX + "cell_b/pack"]
        s3 = FakeS3(PREFIX + "cell_a/data", uploads=uploads)
        self.assertEqual(ops.inventory(s3, "bucket", PREFIX)["incomplete_uploads"], 3)
        self.assertEqual(ops.inventory(s3, "bucket", PREFIX, "cell_b")["incomplete_uploads"], 1)
        after = ops.cleanup(s3, "bucket", PREFIX)
        self.assertEqual((after["objects"], after["incomplete_uploads"]), (0, 0))
        self.assertEqual((s3.aborted, s3.deleted), (uploads, [PREFIX + "cell_a/data"]))

    def test_cleanup_fails_if_an_upload_or_object_remains(self):
        for method, s3 in (("abort_multipart_upload", FakeS3(uploads=[PREFIX + "cell/pack"])),
                           ("delete_object", FakeS3(PREFIX + "cell/data"))):
            with self.subTest(method=method), mock.patch.object(s3, method), \
                    self.assertRaisesRegex(RuntimeError, "not empty"):
                ops.cleanup(s3, "bucket", PREFIX)

    def test_a_foreign_upload_stops_cleanup_before_any_change(self):
        s3 = FakeS3(PREFIX + "data", uploads=[PREFIX + "pack", "other-run/pack"])
        with self.assertRaisesRegex(ValueError, "outside the owned prefix"):
            ops.cleanup(s3, "bucket", PREFIX)
        self.assertEqual((s3.aborted, s3.deleted), ([], []))

    def test_inventory_separates_cells_that_share_a_name_prefix(self):
        s3 = FakeS3(PREFIX + "cell/data", PREFIX + "cell_b/data")
        self.assertEqual(ops.inventory(s3, "bucket", PREFIX, "cell")["bytes"], 1)
        self.assertEqual(ops.inventory(s3, "bucket", PREFIX)["bytes"], 3)
        for cell in ("", "../cell", "cell/"):
            with self.subTest(cell=cell), self.assertRaises(ValueError):
                ops.inventory(s3, "bucket", PREFIX, cell)

    def test_probe_refuses_an_occupied_prefix_and_removes_its_object(self):
        for occupied in (FakeS3(PREFIX + "data"), FakeS3(uploads=[PREFIX + "pack"])):
            claimed = []
            with self.assertRaisesRegex(ValueError, "already occupied"):
                ops.probe(occupied, "bucket", PREFIX, on_owned=lambda: claimed.append(True))
            self.assertEqual(claimed, [])
        s3 = FakeS3()
        claimed = []
        self.assertEqual(ops.probe(s3, "bucket", PREFIX, on_owned=lambda: claimed.append(True))["objects"], 0)
        self.assertEqual(claimed, [True])
        self.assertEqual(s3.deleted, [PREFIX + "_probe"])

    def test_probe_records_ownership_before_writing_probe_object(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "github_output"
            s3 = FakeS3()
            with mock.patch.object(s3, "delete_object", side_effect=RuntimeError("delete failed")), \
                    self.assertRaisesRegex(RuntimeError, "delete failed"):
                ops.probe(s3, "bucket", PREFIX, on_owned=lambda: ops.claim_ownership(output))
            self.assertEqual(output.read_text(), "prefix_owned=true\n")
            self.assertIn(PREFIX + "_probe", s3.objects)

            output.unlink()
            occupied = FakeS3(PREFIX + "existing")
            with self.assertRaisesRegex(ValueError, "already occupied"):
                ops.probe(occupied, "bucket", PREFIX, on_owned=lambda: ops.claim_ownership(output))
            self.assertFalse(output.exists())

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
            with self.assertRaisesRegex(ValueError, "upload is blocked"):
                ops.scrub(directory, env | {"AWS_SESSION_TOKEN": "safe"})

    def test_scrub_needs_both_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "log").write_text("safe log\n")
            for env in ({}, {"AWS_ACCESS_KEY_ID": "id"}, {"AWS_SECRET_ACCESS_KEY": "key"},
                        {"AWS_ACCESS_KEY_ID": "id", "AWS_SECRET_ACCESS_KEY": ""},
                        {"AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "key"}):
                with self.subTest(env=env), self.assertRaisesRegex(ValueError, "requires both"):
                    ops.scrub(directory, env)

    def test_scrub_fails_if_it_cannot_read_everything(self):
        env = {"AWS_ACCESS_KEY_ID": "id", "AWS_SECRET_ACCESS_KEY": "private-key"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "results"
            with self.assertRaises(FileNotFoundError):
                ops.scrub(root, env)
            root.write_text("a file\n")
            with self.assertRaises(NotADirectoryError):
                ops.scrub(root, env)
            root.unlink()
            (root / "cell").mkdir(parents=True)
            with self.assertRaisesRegex(ValueError, "no result files"):
                ops.scrub(root, env)
            log = root / "cell" / "log"
            log.write_text("safe log\n")
            ops.scrub(root, env)
            for unreadable in (log, log.parent):
                mode = unreadable.stat().st_mode
                unreadable.chmod(0)
                try:
                    with self.subTest(path=unreadable.name), self.assertRaises(PermissionError):
                        ops.scrub(root, env)
                finally:
                    unreadable.chmod(mode)
            (root / "link").symlink_to("/")
            with self.assertRaisesRegex(ValueError, "neither a regular file"):
                ops.scrub(root, env)


class WatcherTest(unittest.TestCase):
    ENV = dispatch(GITHUB_REPOSITORY="GreptimeTeam/greptimedb", GITHUB_RUN_ID="123", GH_TOKEN="token",
                   BENCHMARK_TIMEOUT_MINUTES="30")

    def wait(self, now, started_at, *replies):
        """Polls a fake API that repeats its last reply: a job status, or an error to raise."""
        clock, replies = [now], list(replies)

        def sleep(seconds):
            clock[0] += seconds

        def reply(*args, **kwargs):
            status = replies.pop(0) if len(replies) > 1 else replies[0]
            if isinstance(status, Exception):
                raise status
            return io.BytesIO(json.dumps({"jobs": [
                {"name": "benchmark", "status": status, "conclusion": "failure"}]}).encode())

        with contextlib.redirect_stderr(io.StringIO()), \
                mock.patch.object(ops.urllib.request, "urlopen", side_effect=reply) as fetch, \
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

    def test_a_running_job_cannot_outlast_the_allocation_or_this_job(self):
        # A fast provision is bounded from the watcher's start, a retried watcher from the allocation.
        self.assertEqual(self.wait(1005, 1000, "in_progress"), 1005 + 40 * 60)
        self.assertEqual(self.wait(1000 + 80 * 60, 1000, "in_progress"), 1000 + 85 * 60)

    def test_a_queued_job_is_given_only_the_queue_allowance(self):
        self.assertEqual(self.wait(1005, 1000, "queued"), 1005 + 10 * 60)
        self.assertEqual(self.wait(1000 + 80 * 60, 1000, "queued"), 1000 + 85 * 60)
        # Time spent in the queue does not count against a job that then starts.
        self.assertEqual(self.wait(1005, 1000, *["queued"] * 15, "in_progress"), 1005 + 40 * 60)

    def test_transient_api_errors_are_retried(self):
        down = OSError("down")
        for errors in ([down] * 4, [down] * 4 + ["in_progress"] + [down] * 4,
                       [ValueError("truncated JSON"), ops.http.client.IncompleteRead(b"")]):
            with self.subTest(errors=errors):
                result, _ = self.wait(1005, 1000, *errors, "completed")
                self.assertEqual(result["benchmark_conclusion"], "failure")
        with self.assertRaisesRegex(OSError, "down"):
            self.wait(1005, 1000, *[down] * 5, "completed")

    def test_cost_adds_prior_spend_and_the_reserve(self):
        with mock.patch.object(ops.time, "time", return_value=4600):
            cost = ops.cost(dispatch(EC2_HOURLY_USD="2", PRIOR_SPEND_USD="3"), 1000)
        self.assertEqual(cost["ec2_estimate_usd"], "2.0000")
        self.assertEqual(cost["campaign_estimate_with_other_reserve_usd"], "6.5000")


class WorkflowTest(unittest.TestCase):
    WORKFLOW = (SCRIPTS.parent / "workflows/metric-export-s3-bench.yml").read_text()

    def test_teardown_starts_beside_the_benchmark_and_always_cleans_up(self):
        header, steps = self.WORKFLOW.split("\n  teardown:\n", 1)[1].split("    steps:\n", 1)
        self.assertNotIn("- benchmark", header)
        self.assertIn("if: ${{ always() && !inputs.smoke && needs.validate.outputs.run_id != '' }}", header)
        steps = {step.splitlines()[0]: step for step in steps.split("    - name: ")}
        delete = steps["Delete EC2, its temporary disks and runner registration"]
        self.assertIn("if: ${{ always() && needs.provision.result != 'skipped' }}", delete)
        self.assertIn("aws-ec2-runner-teardown.py", delete)
        remove = steps["Remove and verify only this run's S3 prefix"]
        self.assertIn("if: ${{ always() && needs.validate.outputs.prefix_owned == 'true' }}\n", remove)
        self.assertIn("metric-export-s3-ops.py cleanup", remove)

    def test_the_prefix_is_owned_by_the_probe_before_writing(self):
        validate = self.WORKFLOW.split("\n  validate:\n", 1)[1].split("\n  provision:\n", 1)[0]
        self.assertIn("prefix_owned: ${{ steps.probe.outputs.prefix_owned }}\n", validate)
        probe = validate.split("      id: probe\n", 1)[1].split("    - name: ", 1)[0]
        self.assertTrue(
            probe.endswith(
                "      run: uv run greptimedb/.github/scripts/metric-export-s3-ops.py probe "
                "--ownership-output \"$GITHUB_OUTPUT\"\n"
            ),
            probe,
        )
        self.assertEqual(self.WORKFLOW.count("--ownership-output"), 1)
        self.assertNotIn("prefix_owned=true", self.WORKFLOW)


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

    def test_requests_cover_every_sample_once(self):
        # Many samples per series, a day split into uneven windows, and one sample per series.
        for tables, series, samples in ((50, 5, 4000), (3, 2, 120_001), (30, 40, 1)):
            weights = bench.table_weights(tables)
            covered = {}
            for spans in bench.plan_requests(weights, series, samples):
                self.assertLessEqual(bench.span_rows(spans), bench.ROWS_PER_REQUEST)
                for table, start, stop, first, last in spans:
                    for at in range(start, stop):
                        windows = covered.setdefault((table, at), [0])
                        self.assertEqual(windows[-1], first)
                        windows.append(last)
            with self.subTest(samples=samples):
                self.assertEqual(list(covered), [(table, at) for table, weight in enumerate(weights)
                                                 for at in range(weight * series)])
                self.assertEqual({windows[-1] for windows in covered.values()}, {samples})

    def test_extreme_inputs_keep_every_request_small(self):
        def rows_per_unit(tables, days, gib):
            # As in prepare_dataset. The calibrated later days can hold more, so allow for 3 bytes per row.
            return gib * bench.GIB // (days * 3 * sum(bench.table_weights(tables)))

        for tables, days, gib in ((10, 2, 200), (10_000, 365, 1)):
            weights = bench.table_weights(tables)
            series, samples = bench.shape_day(rows_per_unit(tables, days, gib))
            largest, total = [], 0
            for spans in bench.plan_requests(weights, series, samples):
                rows = bench.span_rows(spans)
                self.assertLessEqual(rows, 50_000)
                total += rows
                # Labels repeat for every series, so the request with the most series is the biggest.
                largest = max(largest, spans, key=lambda spans: (
                    bench.span_rows(spans) + 10 * sum(stop - start for _, start, stop, _, _ in spans)))
            with self.subTest(tables=tables, samples=samples):
                self.assertEqual(total, sum(weights) * series * samples)
                self.assertLess(len(bench.remote_write_body(days - 1, samples, largest)), 16 * bench.MIB)
        self.assertGreater(bench.shape_day(rows_per_unit(10, 2, 200))[1], 50_000)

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

        body = bench.remote_write_body(2, 1500, [(3, 4, 6, 0, 1500), (7, 0, 1, 500, 1500)])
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
        window = [dict(fields(payload))[2] for number, payload in series[2] if number == 2]
        self.assertEqual(window, [sample[2] for sample in samples[500:]])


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
        row = [10, 1, 9, 50, 0.5, 99.5, 5e9, 1234]
        source = {"m_0000": row, "m_0001": row}
        rounded = row[:6] + [5e9 + 1e-3, 1234]
        self.assertEqual(bench.fingerprint_mismatches(source, {"m_0000": row, "m_0001": rounded}), [])
        for at, value in ((0, 11), (1, 2), (3, 51), (4, 0.6), (5, None), (6, 5e9 + 50), (7, 1235)):
            with self.subTest(column=at):
                changed = row[:at] + [value] + row[at + 1:]
                self.assertEqual(bench.fingerprint_mismatches(source, {"m_0000": row, "m_0001": changed}), ["m_0001"])
        self.assertEqual(bench.fingerprint_mismatches(source, {"m_0000": row, "m_0002": row}), ["m_0001", "m_0002"])
        self.assertEqual(bench.fingerprint_mismatches(source, source | {"extra": row}), ["extra"])

    def test_row_digest_binds_every_column_of_a_row(self):
        # SQLite runs the benchmark's own SQL; GreptimeDB has the two functions it lacks.
        database = sqlite3.connect(":memory:")
        self.addCleanup(database.close)
        database.create_function("md5", 1, lambda text: text and hashlib.md5(text.encode()).hexdigest())
        database.create_function("translate", 3,
                                 lambda text, old, new: text and text.translate(str.maketrans(old, new)))

        def fingerprint(*rows):
            database.execute("CREATE TABLE m (ts, host, instance, chart, dimension, greptime_value)")
            database.executemany("INSERT INTO m VALUES (?, ?, ?, ?, ?, ?)", rows)
            result = database.execute(bench.fingerprint_query("m")).fetchone()
            database.execute("DROP TABLE m")
            return list(result[:-1]), result[-1]

        first, second = (bench.START_MS, "h1", "i", "c", "d", 1.5), (bench.START_MS + 1, "h2", "i", "c", "d", 2.5)
        aggregates, digest = fingerprint(first, second)
        self.assertEqual(fingerprint(second, first), (aggregates, digest))
        # Only the digest sees two rows swap their values, timestamps or tags.
        for at in (0, 1, 5):
            swapped = fingerprint(first[:at] + second[at:at + 1] + first[at + 1:],
                                  second[:at] + first[at:at + 1] + second[at + 1:])
            with self.subTest(column=at):
                self.assertEqual(swapped[0], aggregates)
                self.assertNotEqual(swapped[1], digest)
        for at in range(1, 5):
            for value in ("other", None):
                with self.subTest(column=at, value=value):
                    self.assertNotEqual(fingerprint(first[:at] + (value,) + first[at + 1:], second)[1], digest)


class RunTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.env = dispatch(RESULTS=str(self.root / "results"), DISK_ROOT=str(self.root / "disk"),
                            BENCHMARK_DEADLINE=str(time.time() + 3600), S3_CONTAINER_ENDPOINT="")

    def benchmark(self, **changes):
        benchmark = bench.Benchmark(self.env | changes, Path("/credentials"))
        for role in benchmark.result["images"].values():
            role["id"] = "sha256:test"
        return benchmark

    def run_cell(self, benchmark, name, cli, metrics=("", ""), unclean=None):
        """Runs one cell against a fake server whose CLI behaves like `cli(on_timeout)`; see stop_server for unclean."""
        cell = next(cell for cell in bench.benchmark_cells(False, 20, "start", "end") if cell.name == name)

        def run_cli(role, args, s3, timeout, evidence, on_timeout):
            self.assertIn(benchmark.location(cell), args)
            if not s3:
                (benchmark.exports / name).mkdir()
                (benchmark.exports / name / "part").write_bytes(b"x" * 3 * bench.MIB)
            return cli(on_timeout)

        def stop_server(log):
            log.write_text(JOB_LOG)
            return unclean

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

    def run_until_abort(self, name, docker, server_log=""):
        """Runs every cell until one aborts the run; returns that cell after checking that no other cell started."""
        benchmark, ran = self.benchmark(RUN_S3_RESTORE="false", RESULTS=str(self.root / name / "results"),
                                        DISK_ROOT=str(self.root / name / "disk")), []

        def run_cli(role, args, s3, timeout, evidence, on_timeout):
            ran.append(evidence.name)
            return self.timed_out(on_timeout)

        def docker_logs(args, stdout, **kwargs):
            if server_log is None:
                raise subprocess.CalledProcessError(1, "docker logs")
            stdout.write(server_log)

        # The setup server ran before this and stopped cleanly.
        stop_server = benchmark.stop_server
        with mock.patch("builtins.print"), mock.patch.multiple(
                benchmark, prepare_images=mock.DEFAULT, start_server=mock.DEFAULT, prepare_dataset=mock.DEFAULT,
                stop_server=mock.Mock(side_effect=lambda log: ran and stop_server(log)), docker=docker,
                run_cli=run_cli, metrics=mock.Mock(return_value=""),
                drop_caches=mock.Mock(return_value="dropped")), \
                mock.patch.object(bench.subprocess, "run", docker_logs), self.assertRaises(bench.AbortRun):
            benchmark.run()
        self.assertEqual(ran, ["baseline_ordinary_local"])
        cell, = benchmark.result["cells"]
        self.assertEqual(cell["outcome"], "failed")
        self.assertIn(cell["error"], (benchmark.results / "summary.md").read_text())
        return cell

    def test_a_damaged_data_directory_stops_the_run(self):
        # A timed out baseline is a result only if its server then exits cleanly.
        truncated = JOB_LOG.rstrip()[:-2]
        with self.assertRaises(AttributeError):
            bench.parse_export_jobs(truncated)
        for name, state, log in (("oom", {"OOMKilled": True, "ExitCode": 137}, ""),
                                 ("crash", {"OOMKilled": False, "ExitCode": 139}, ""),
                                 ("oom-truncated-log", {"OOMKilled": True, "ExitCode": 137}, truncated)):
            def docker(*args, **kwargs):
                return json.dumps(state) if args[0] == "inspect" else ""

            with self.subTest(name=name):
                error = self.run_until_abort(name, docker, log)["error"]
                self.assertIn(f"status {state['ExitCode']}, OOM killed: {state['OOMKilled']}; stopped at", error)

    def test_an_unconfirmed_server_exit_stops_the_run(self):
        for failing in ("stop", "inspect"):
            def docker(*args, **kwargs):
                if args[0] == failing:
                    raise RuntimeError(f"docker {failing} failed")
                return ""

            with self.subTest(failing=failing):
                error = self.run_until_abort(failing, docker)["error"]
                self.assertIn(f"clean server exit: docker {failing} failed; stopped at its 30 s limit", error)

    def test_an_unreadable_log_after_an_oom_kill_stops_the_run(self):
        def docker(*args, **kwargs):
            return json.dumps({"OOMKilled": True, "ExitCode": 137}) if args[0] == "inspect" else ""

        self.assertIn("could not confirm a clean server exit", self.run_until_abort("logs", docker, None)["error"])

    def test_a_warm_page_cache_stops_a_cloud_run(self):
        cells = bench.benchmark_cells(False, 20, "start", "end")
        benchmark = self.benchmark()
        with mock.patch("builtins.print"), mock.patch.object(benchmark, "start_server") as start, \
                mock.patch.object(bench.subprocess, "run", return_value=mock.Mock(returncode=1)) as sudo, \
                self.assertRaisesRegex(RuntimeError, "page cache"):
            benchmark.run_cell(cells[0])
        start.assert_not_called()
        self.assertEqual(sudo.call_args.args[0][:2], ["sudo", "-n"])
        self.assertEqual(benchmark.result["cells"][-1]["outcome"], "failed")
        with mock.patch.object(bench.subprocess, "run", return_value=mock.Mock(returncode=0)):
            self.assertEqual(benchmark.drop_caches(), "dropped")
        smoke = self.benchmark(SMOKE="true", RESULTS=str(self.root / "smoke"), DISK_ROOT=str(self.root / "smoke-disk"))
        with mock.patch.object(bench.subprocess, "run", side_effect=AssertionError):
            self.assertEqual(smoke.drop_caches(), "not dropped")

    def test_restore_reads_the_chunked_candidate_snapshot(self):
        cell = next(cell for cell in bench.benchmark_cells(False, 20, "start", "end")
                    if cell.name == bench.RESTORE_SOURCE)
        self.assertEqual((cell.role, cell.s3), ("candidate", True))
        self.assertEqual(cell.args[cell.args.index("--chunk-time-window") + 1], "30d")

    def test_disk_space_is_checked_before_ingest(self):
        # 2 x 64 GiB for the dataset and one export, plus 200 GiB of spill.
        benchmark = self.benchmark()
        with mock.patch.object(benchmark, "sql") as sql:
            with mock.patch.object(bench.shutil, "disk_usage", return_value=mock.Mock(free=327 * bench.GIB)), \
                    self.assertRaisesRegex(RuntimeError, "327.00 GiB free; the run needs 328.00 GiB"):
                benchmark.prepare_dataset()
            sql.assert_not_called()
            with mock.patch.object(bench.shutil, "disk_usage", return_value=mock.Mock(free=328 * bench.GIB)):
                benchmark.check_disk_space()

    def test_fingerprints_cover_the_tables_the_server_has(self):
        benchmark = self.benchmark()

        def rows(query):
            if "information_schema.tables" in query:
                return [["m_0000"], [bench.PHYSICAL_TABLE], ["unexpected"]]
            return [[query.rsplit(" ", 1)[1]]]

        with mock.patch.object(benchmark, "rows", rows):
            self.assertEqual(benchmark.fingerprints(), {"m_0000": ["m_0000"], "unexpected": ["unexpected"]})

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

    def test_cli_timeout_stops_the_container_after_capturing_output(self):
        benchmark, calls = self.benchmark(), []

        def docker(*args, **kwargs):
            calls.append(args[0])
            if args[0] == "wait":
                raise subprocess.TimeoutExpired("docker", kwargs["timeout"])
            return ""

        with mock.patch.object(benchmark, "docker", docker), mock.patch.object(bench.subprocess, "run"):
            outcome = benchmark.run_cli("baseline", ["export-v2"], True, 5, self.root, lambda: calls.append("capture"))
        self.assertEqual(outcome["outcome"], "timed_out")
        self.assertEqual(calls, ["create", "start", "wait", "capture", "stop", "rm"])

    SECRETS = {"AWS_ACCESS_KEY_ID": "hidden-id", "AWS_SECRET_ACCESS_KEY": "hidden-key"}

    def test_credentials_never_reach_docker_arguments(self):
        benchmark, calls = self.benchmark(), []
        state = json.dumps({"StartedAt": "2026-01-01T00:00:00Z", "FinishedAt": "2026-01-01T00:00:02Z",
                            "ExitCode": 0, "OOMKilled": False})

        def docker(*args, **kwargs):
            calls.append(args)
            return "1" if "{{.State.Pid}}" in args else state

        ready = json.dumps({"metric_packed_export": 1, "metric_packed_import": 1, "metric_batch_ddl": 1}).encode()
        with mock.patch.dict(bench.os.environ, self.SECRETS | {"AWS_SESSION_TOKEN": "hidden-token"}), \
                mock.patch.object(benchmark, "docker", docker), mock.patch.object(bench.subprocess, "run"), \
                mock.patch.object(bench.urllib.request, "urlopen", side_effect=lambda *a, **k: io.BytesIO(ready)):
            for s3 in (True, False):
                outcome = benchmark.run_cli("baseline", ["export-v2"], s3, 5, self.root)
                self.assertEqual(outcome, {"outcome": "passed", "wall_seconds": 2.0})
                benchmark.start_server("baseline", benchmark.data, s3)
        containers = [args for args in calls if args[0] in ("create", "run")]
        self.assertEqual([args[0] for args in containers], ["create", "run"] * 2)
        for args in containers:
            environment = [args[at + 1] for at, arg in enumerate(args) if arg in ("-e", "--env", "--env-file")]
            mounted = "/credentials:/run/secrets/aws:ro" in args
            # Only the containers of an S3 cell see the file, and Docker stores just its path.
            self.assertEqual(mounted, args in containers[:2])
            self.assertEqual(environment, ["AWS_SHARED_CREDENTIALS_FILE=/run/secrets/aws"] if mounted else [])
        everything = " ".join(arg for args in calls for arg in args)
        for leak in ("hidden", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "access-key"):
            self.assertNotIn(leak, everything)
        self.assertNotIn("hidden", (benchmark.data / "config.toml").read_text())

    def test_the_credentials_file_is_private_and_does_not_outlive_the_run(self):
        expected = "[default]\naws_access_key_id = hidden-id\naws_secret_access_key = hidden-key\n"
        for env, content in ((self.SECRETS, expected), (self.SECRETS | {"AWS_SESSION_TOKEN": ""}, expected),
                             (self.SECRETS | {"AWS_SESSION_TOKEN": "t"}, expected + "aws_session_token = t\n")):
            for failure in (RuntimeError, SystemExit):
                with self.subTest(env=env, failure=failure):
                    with self.assertRaises(failure), bench.aws_credentials_file(env) as path:
                        self.assertEqual((path.stat().st_mode & 0o777, path.read_text()), (0o600, content))
                        raise failure
                    self.assertFalse(path.exists())
        with mock.patch.object(tempfile, "tempdir", str(self.root)), self.assertRaises(KeyError), \
                bench.aws_credentials_file({"AWS_ACCESS_KEY_ID": "hidden-id"}):
            pass
        self.assertEqual(list(self.root.glob("metric-export-aws-*")), [])

    def test_main_deletes_the_credentials_file_when_the_run_fails(self):
        seen = []

        def run(benchmark):
            seen.append(benchmark.credentials)
            self.assertTrue(benchmark.credentials.exists())
            raise RuntimeError("boom")

        with mock.patch.dict(bench.os.environ, self.env | self.SECRETS), mock.patch("sys.argv", ["bench", "run"]), \
                mock.patch.object(bench.signal, "signal"), mock.patch.object(bench.Benchmark, "run", run), \
                mock.patch.object(bench.subprocess, "run"), self.assertRaisesRegex(RuntimeError, "boom"):
            bench.main()
        self.assertFalse(seen[0].exists())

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
                        "num_days": 183, "target_gib": 64.0, "target_ratio": 1.0,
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
        self.assertIn("64.00 GiB (100.0% of the 64 GiB target) in 183 SSTs for 183 days", summary)
        self.assertNotIn("dataset check failed", summary)
        self.assertNotIn("Smoke run", summary)

    def test_dataset_warnings(self):
        dataset = {"num_days": 7, "sst_count": 7, "target_ratio": 0.95}
        self.assertEqual(bench.dataset_warnings(dataset), [])
        self.assertEqual(bench.dataset_warnings(dataset | {"target_ratio": None}), [])
        self.assertEqual(bench.dataset_warnings(dataset | {"sst_count": 9, "target_ratio": 0.5}),
                         ["9 SSTs instead of one for each of 7 days", "the dataset is 50% of its target size"])

    def test_a_failed_reference_gives_no_ratio(self):
        self.assertEqual(bench.speedup(self.cell("a"), self.cell("b", "failed")), "n/a")
        self.assertEqual(bench.speedup(self.cell("a"), None), "n/a")


if __name__ == "__main__":
    unittest.main()
