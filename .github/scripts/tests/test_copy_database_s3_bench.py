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

"""Unit tests for the COPY DATABASE S3 benchmark scripts and workflow."""

from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS = Path(__file__).resolve().parents[1]
WORKFLOW = SCRIPTS.parent / "workflows" / "copy-database-s3-bench.yml"


def load_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / filename)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


ctl = load_module("copy_database_s3_bench", "copy-database-s3-bench.py")
runner = load_module("copy_database_s3_bench_run", "copy-database-s3-bench-run.py")


def default_plan_kwargs(**overrides):
    kwargs = dict(
        smoke=False,
        topology="distributed",
        datanodes="2",
        logical_tables="1634",
        tag_pool="300",
        tags_per_table="10",
        series_per_table="100",
        time_layout="",
        partitions="16",
        partition_by="table_id",
        ordinary_tables="0",
        ordinary_rows_per_table="2000000",
        cases=ctl.DEFAULT_CASES,
        rounds="1",
        images="",
        extra_env="",
        query_parallelism="4",
        memory_pool_size="4GiB",
    )
    kwargs.update(overrides)
    return kwargs


class TestControlPlane(unittest.TestCase):
    def test_default_distributed_plan(self):
        plan = ctl.build_plan(**default_plan_kwargs())
        ds = plan["dataset"]
        self.assertEqual(plan["topology"], "distributed")
        self.assertEqual(plan["datanodes"], 2)
        self.assertEqual(ds["logical_tables"], 1634)
        # 100 series x (120 min of 15 s samples) per table.
        self.assertEqual(ds["rows_per_table"], 48_000)
        self.assertEqual(ds["total_metric_rows"], 78_432_000)
        self.assertEqual(ds["planned_window_rows"], 653_600)
        self.assertEqual(ds["planned_bulk_rows"], 19_608_000)
        self.assertEqual(ds["flush_waves"], 12)
        self.assertEqual((ds["start_time"], ds["end_time"]), ("2026-12-01T00:00:00Z", "2026-12-01T02:00:00Z"))
        self.assertEqual((ds["window_start"], ds["window_end"]), ("2026-12-01T01:00:00Z", "2026-12-01T01:01:00Z"))
        self.assertEqual((ds["bulk_start"], ds["bulk_end"]), ("2026-12-01T01:00:00Z", "2026-12-01T01:30:00Z"))
        self.assertEqual(ds["partitions"], 16)
        self.assertEqual(ds["partition_by"], "table_id")
        self.assertEqual(ds["total_ordinary_rows"], 0)
        self.assertEqual(
            [c["id"] for c in plan["cells"]],
            [
                "r1-base-window_probe",
                "r1-base-window_p1",
                "r1-base-window_p8",
                "r1-base-bulk_p8",
                "r1-base-window_p8_prof",
            ],
        )

    def test_smoke_overrides_scale_down(self):
        plan = ctl.build_plan(**default_plan_kwargs(smoke=True, rounds="3", datanodes="4", ordinary_tables="2"))
        ds = plan["dataset"]
        self.assertTrue(plan["smoke"])
        self.assertEqual(plan["rounds"], 1)
        self.assertEqual(plan["datanodes"], 2)
        self.assertEqual(ds["logical_tables"], 64)
        self.assertEqual(ds["series_per_table"], 4)
        self.assertEqual(ds["history_minutes"], 30)
        self.assertEqual(ds["total_metric_rows"], 64 * 4 * 120)
        self.assertEqual((ds["window_start"], ds["window_end"]), ("2026-12-01T00:15:00Z", "2026-12-01T00:16:00Z"))
        self.assertEqual(ds["bulk_end"], "2026-12-01T00:30:00Z")
        self.assertEqual(ds["flush_waves"], 3)
        self.assertEqual(ds["partitions"], 4)
        self.assertEqual(ds["ordinary_tables"], 1)
        self.assertEqual(ds["ordinary_rows_per_table"], 2000)
        self.assertEqual(plan["cases"], ctl.DEFAULT_CASES.split(","))

    def test_time_layout_overrides_and_bounds(self):
        plan = ctl.build_plan(
            **default_plan_kwargs(time_layout='{"scrape_interval_seconds": 60, "window_minutes": 5}')
        )
        ds = plan["dataset"]
        self.assertEqual(ds["history_minutes"], 120)
        self.assertEqual(ds["total_metric_rows"], 1634 * 100 * 120)
        self.assertEqual(ds["planned_window_rows"], 1634 * 100 * 5)
        self.assertEqual(ds["window_end"], "2026-12-01T01:05:00Z")
        for bad, message in (
            ('{"rows_per_table": 10}', "time_layout must be a JSON object"),
            ('{"window_offset_minutes": 100}', "exceeds history_minutes"),
            ('{"scrape_interval_seconds": 0}', "time_layout.scrape_interval_seconds"),
            ('{"flush_every_minutes": 121}', "flush_every_minutes cannot exceed"),
        ):
            with self.assertRaisesRegex(ValueError, message):
                ctl.build_plan(**default_plan_kwargs(time_layout=bad))
        with self.assertRaisesRegex(ValueError, "Metric rows"):
            ctl.build_plan(
                **default_plan_kwargs(
                    logical_tables="10000", series_per_table="100", time_layout='{"history_minutes": 240}'
                )
            )
        with self.assertRaisesRegex(ValueError, "series"):
            ctl.build_plan(**default_plan_kwargs(logical_tables="20000", series_per_table="51"))

    def test_grid_points_counts_samples_in_half_open_ranges(self):
        # Samples every 15 s: [60 s, 120 s) holds 60, 75, 90, 105.
        self.assertEqual(ctl.grid_points(60, 120, 15, 480), 4)
        # Samples every 7 s: [10 s, 30 s) holds 14, 21, 28.
        self.assertEqual(ctl.grid_points(10, 30, 7, 100), 3)
        # Stops at the last sample of the history.
        self.assertEqual(ctl.grid_points(0, 3600, 15, 10), 10)

    def test_window_export_cases_parse_parallelism(self):
        self.assertEqual(ctl.window_export_case("window_p1"), ("window", 1, 1, False))
        self.assertEqual(ctl.window_export_case("bulk_p64"), ("bulk", 64, 1, False))
        self.assertEqual(ctl.window_export_case("bulk_p16_c2"), ("bulk", 16, 2, False))
        self.assertEqual(ctl.window_export_case("bulk_p32_prof"), ("bulk", 32, 1, True))
        for bad in ("window_p0", "window_p", "bulk_p1000", "packed_p4", "window_p8_x", "bulk_p8_c0"):
            self.assertIsNone(ctl.window_export_case(bad), bad)
        plan = ctl.build_plan(**default_plan_kwargs(cases="window_p8,window_p64,bulk_p32_prof"))
        self.assertEqual(plan["cases"], ["window_p8", "window_p64", "bulk_p32_prof"])
        with self.assertRaises(ValueError):
            ctl.build_plan(**default_plan_kwargs(cases="window_p0"))

    def test_standalone_rejects_table_id_partitions(self):
        with self.assertRaisesRegex(ValueError, "requires topology='distributed'"):
            ctl.build_plan(**default_plan_kwargs(topology="standalone", partitions="4", partition_by="table_id"))
        ok_single = ctl.build_plan(**default_plan_kwargs(topology="standalone", partitions="1", partition_by="table_id"))
        self.assertEqual(ok_single["dataset"]["partition_by"], "none")
        ok_ts = ctl.build_plan(**default_plan_kwargs(topology="standalone", partitions="4", partition_by="ts"))
        self.assertEqual(ok_ts["dataset"]["partition_by"], "ts")

    def test_ab_images_alternate_rounds(self):
        images = json.dumps(
            [
                {"label": "base", "image": "greptime/greptimedb:v1.0.0"},
                {"label": "opt", "image": "greptime/greptimedb:v1.0.1"},
            ]
        )
        plan = ctl.build_plan(**default_plan_kwargs(images=images, rounds="2", cases="explain_physical,packed_p4"))
        self.assertEqual(
            [(c["round"], c["image"], c["case"]) for c in plan["cells"]],
            [
                (1, "base", "explain_physical"),
                (1, "base", "packed_p4"),
                (1, "opt", "explain_physical"),
                (1, "opt", "packed_p4"),
                (2, "opt", "explain_physical"),
                (2, "opt", "packed_p4"),
                (2, "base", "explain_physical"),
                (2, "base", "packed_p4"),
            ],
        )

    def test_zero_ordinary_tables_filters_ordinary_cases(self):
        plan = ctl.build_plan(**default_plan_kwargs(ordinary_tables="0", cases="window_p1,ordinary_p4"))
        self.assertEqual(plan["cases"], ["window_p1"])
        self.assertEqual(plan["dataset"]["total_ordinary_rows"], 0)

    def test_extra_env_blocks_reserved_storage_and_aws_keys(self):
        self.assertEqual(ctl.parse_extra_env("RUST_LOG=info\nFOO=bar"), {"RUST_LOG": "info", "FOO": "bar"})
        self.assertEqual(ctl.parse_extra_env('{"RUST_LOG": "debug", "N": 4}'), {"RUST_LOG": "debug", "N": "4"})
        for bad in (
            "GREPTIMEDB_DATANODE__STORAGE__BUCKET=evil",
            "GREPTIMEDB_STANDALONE__WAL__DIR=/tmp",
            "AWS_SECRET_ACCESS_KEY=leak",
        ):
            with self.assertRaises(ValueError):
                ctl.parse_extra_env(bad)

    def test_budgets_regions_and_prefix_guards(self):
        ctl.validate_budgets("180", "6")
        with self.assertRaises(ValueError):
            ctl.validate_budgets("180", "4")
        ctl.check_regions("us-west-2", "us-west-2")
        with self.assertRaises(ValueError):
            ctl.check_regions("us-west-2", "us-east-1")
        self.assertEqual(ctl.validate_prefix("copy-database-bench/12345-1/"), "copy-database-bench/12345-1")
        for bad in ("", "oswal-bench/1-1", "copy-database-bench/1-1/../x", "copy-database-bench/abc-1"):
            with self.assertRaises(ValueError):
                ctl.validate_prefix(bad)

    def test_newest_nightly_picks_latest_date(self):
        tag = ctl.newest_nightly(
            [
                "latest",
                "v1.3.0-nightly-20261201",
                "v1.4.0-alpha.1-nightly-20261214",
                "v1.3.0-nightly-20261210",
            ]
        )
        self.assertEqual(tag, "v1.4.0-alpha.1-nightly-20261214")

    def test_parse_export_timing_logs(self):
        # Lines as operator::statement::export_timing formats them, with s/ms/µs/ns durations.
        sample_log = (
            "2026-12-15T00:00:01.000Z INFO operator::statement::copy_database: Export job finished: m000001: "
            "rows=400, bytes=12.5KiB, elapsed=1.500s, throughput=8.3KiB/s, first_batch=900.000ms, "
            "scan_wait=1.200s, write=300.000ms\n"
            "2026-12-15T00:00:01.100Z INFO operator::statement::copy_database: Export job finished: m000002: "
            "rows=400, bytes=12.5KiB, elapsed=500.000ms, throughput=25.0KiB/s, first_batch=none, "
            "scan_wait=450.000ms, write=50.000ms\n"
            "2026-12-15T00:00:01.200Z INFO operator::statement::copy_database: Export job finished: m000003: "
            "rows=0, bytes=0B, elapsed=950.000µs, throughput=0B/s, first_batch=none, "
            "scan_wait=900.000µs, write=50.000ns\n"
            "2026-12-15T00:00:02.000Z INFO operator::statement::copy_database: Export to s3://b/p/ finished: "
            "jobs=3, parallelism=8, rows=800, bytes=25.0KiB, wall=2.000s, throughput=12.5KiB/s, "
            "sum_elapsed=2.001s, avg_busy_workers=1.00, utilization=12.5%, sum_scan_wait=1.651s, "
            "sum_write=350.000ms, slowest=[m000001: rows=400, bytes=12.5KiB, elapsed=1.500s, "
            "throughput=8.3KiB/s, first_batch=900.000ms, scan_wait=1.200s, write=300.000ms]\n"
        )
        timing = ctl.parse_export_timing_logs(sample_log)
        self.assertEqual(timing["requests"], 1)
        self.assertEqual(timing["jobs"], 3)
        self.assertEqual(timing["rows"], 800)
        self.assertEqual(timing["bytes"], 25 * 1024)
        self.assertAlmostEqual(timing["wall_s"], 2.0)
        self.assertAlmostEqual(timing["sum_scan_wait_s"], 1.651)
        self.assertAlmostEqual(timing["sum_write_s"], 0.35)
        self.assertAlmostEqual(timing["utilization_pct"], 12.5)
        # The slowest=[...] entry repeats m000001 without the prefix and must not count again.
        self.assertEqual(timing["job_lines"], 3)
        self.assertEqual(timing["job_elapsed_s"], {"median": 0.5, "p90": 1.5, "max": 1.5})
        self.assertEqual(timing["job_scan_wait_s"]["median"], 0.45)
        self.assertEqual(timing["job_write_s"]["median"], 0.05)
        self.assertAlmostEqual(timing["job_scan_wait_s"]["p90"], 1.2)
        self.assertEqual(timing["job_first_batch_s"], {"median": 0.9, "p90": 0.9, "max": 0.9})
        self.assertEqual(ctl.parse_duration_seconds("950.000µs"), 950e-6)
        self.assertAlmostEqual(ctl.parse_duration_seconds("50.000ns"), 50e-9)
        self.assertIsNone(ctl.parse_export_timing_logs("INFO Copy table(1/3): greptime.metrics.m000001\n"))

    def test_export_rows_check(self):
        self.assertEqual(ctl.export_rows_check({"rows": 653_600}, 653_600), (653_600, True))
        self.assertEqual(ctl.export_rows_check({"rows": 653_000}, 653_600), (653_000, False))
        self.assertEqual(ctl.export_rows_check(None, 653_600), (653_600, None))

    def test_explain_diagnosis(self):
        plan_text = (
            "0 | SortPreservingMergeExec: [__table_id@0 ASC NULLS LAST]\n"
            "0 |   SortExec: expr=[__table_id@0 ASC NULLS LAST]\n"
            "0 |     MergeScanExec: regions=16\n"
            "1 |       SeriesScan: region=123\n"
        )
        diag = ctl.diagnose_explain_plan(plan_text)
        self.assertTrue(diag["has_sort_exec"])
        self.assertTrue(diag["has_merge_sort"])
        self.assertTrue(diag["has_series_scan"])
        self.assertFalse(diag["has_seq_scan"])
        self.assertEqual(diag["merge_scan_regions"], 16)

        peers_diag = ctl.diagnose_explain_plan(
            "0 | MergeScanExec: peers=[4398046511104(1024, 0), 4398046511105(1024, 1), 4398046511106(1024, 2), 4398046511107(1024, 3), ]"
        )
        self.assertEqual(peers_diag["merge_scan_regions"], 4)

    def test_scrub_detects_secret_and_allows_clean_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "ok.txt").write_text("clean log output\n", encoding="utf-8")
            env = {"AWS_ACCESS_KEY_ID": "AKIA_FAKE_KEY", "AWS_SECRET_ACCESS_KEY": "SECRET_FAKE_VAL"}
            ctl.scrub(root, env)
            (root / "leak.log").write_text("oops SECRET_FAKE_VAL here\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "credential detected"):
                ctl.scrub(root, env)

    def test_render_summary_with_ab_speedup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            digest_a = "greptime/greptimedb@sha256:" + "a" * 64
            digest_b = "greptime/greptimedb@sha256:" + "b" * 64
            plan = ctl.build_plan(**default_plan_kwargs(cases="window_probe,window_p8,window_p8_prof"))
            (root / "run.json").write_text(
                json.dumps(
                    {
                        "smoke": False,
                        "topology": "distributed",
                        "datanodes": 2,
                        "query_parallelism": 4,
                        "memory_pool_size": "4GiB",
                        "instance_type": "c6id.4xlarge",
                        "region": "us-west-2",
                        "cases": plan["cases"],
                        "dataset": plan["dataset"],
                        "greptimedb_images": [
                            {"label": "base", "image": digest_a, "version": "1.0", "commit": "1" * 40},
                            {"label": "opt", "image": digest_b, "version": "1.0", "commit": "2" * 40},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            (root / "dataset.json").write_text(
                json.dumps({"wall_seconds": 400.0, "total_rows": 78_432_000, "expected_window_rows": 653_600}),
                encoding="utf-8",
            )

            def timing(wall):
                return {"rows": 653_600, "wall_s": wall, "utilization_pct": 50.0, "job_elapsed_s": {"p90": wall / 10}}

            cells = [
                # base: rounds of 100 s, 300 s and 120 s -> median 120 s.
                ("r1-base-window_p8", "base", "window_p8", 100.0, {"rows_check": True, "server_timing": timing(99.0)}),
                ("r2-base-window_p8", "base", "window_p8", 300.0, {"rows_check": True, "server_timing": timing(299.0)}),
                ("r3-base-window_p8", "base", "window_p8", 120.0, {"rows_check": True, "server_timing": timing(119.0)}),
                ("r1-opt-window_p8", "opt", "window_p8", 12.0, {"rows_check": True, "server_timing": timing(11.0)}),
                ("r2-opt-window_p8", "opt", "window_p8", 13.0, {"rows_check": False, "server_timing": None}),
                ("r1-base-window_p8_prof", "base", "window_p8_prof", 999.0, {"profiles": {"frontend": {"svg": "profile-frontend.svg"}, "datanode0": {"error": "HTTP 500"}}}),
                ("r1-opt-window_p8_prof", "opt", "window_p8_prof", 1.0, {}),
                ("r1-base-window_probe", "base", "window_probe", 3.0, {"probe": {"tables": ["m000000"] * 20, "total_rows": 8000, "latency_s": {"median": 0.1, "p90": 0.2, "max": 0.3}}}),
            ]
            for cid, img, case, wall, extra in cells:
                cdir = root / "cells" / cid
                cdir.mkdir(parents=True)
                (cdir / "result.json").write_text(
                    json.dumps(
                        {
                            "id": cid,
                            "round": int(cid[1]),
                            "image": img,
                            "case": case,
                            "outcome": "failed" if extra.get("rows_check") is False else "passed",
                            "wall_seconds": wall,
                            "rows": 653_600,
                            **extra,
                        }
                    ),
                    encoding="utf-8",
                )
            md = ctl.render_summary(root)
            self.assertIn("## A/B Comparison (median wall, reference: `base`)", md)
            # Medians: base 120 s, opt 12 s (the failed round is excluded).
            self.assertIn("| `window_p8` | 120.00 | 12.00 | **10.00x** |", md)
            self.assertIn("| `window_p8` | `base` | 3/3 | 120.00 | 100.00-300.00 | ok | 653,600 | 119.00 |", md)
            self.assertIn("| `window_p8` | `opt` | 1/2 | 12.00 | 12.00-12.00 | **MISMATCH** |", md)
            # The profiled case stays out of the timing tables but its flamegraphs are listed.
            self.assertNotIn("| `window_p8_prof` | `base` | 1/1", md)
            self.assertNotIn("| `window_p8_prof` | 999.00", md)
            self.assertIn("| 1 | `base` | `window_p8_prof` | passed | 999.00 |", md)
            self.assertIn("frontend: `cells/r1-base-window_p8_prof/profile-frontend.svg`", md)
            self.assertIn("datanode0: failed (HTTP 500)", md)
            self.assertIn("| `r1-base-window_probe` | 20 | 8,000 | 0.100 | 0.200 | 0.300 |", md)


class TestRunnerHelpers(unittest.TestCase):
    def test_table_id_hash_partitions_stay_within_i32(self):
        sql = runner.build_table_id_hash_partition_sql("metrics", "greptime_physical_table", 16)
        self.assertIn("PARTITION ON COLUMNS (`__table_id`)", sql)
        self.assertEqual(sql.count("iceberg_hash(__table_id) <"), 15)
        self.assertEqual(sql.count("iceberg_hash(__table_id) >="), 15)
        for num in [int(m) for m in __import__("re").findall(r"-?\d+", sql)]:
            self.assertGreaterEqual(num, -(1 << 31))
            self.assertLess(num, 1 << 31)

    def test_metric_and_ordinary_ddl_and_ts_partitions_use_greptime_timestamp_nanos(self):
        start_ms = runner.iso_to_epoch_ms("2025-01-01T00:00:00Z")
        end_ms = runner.iso_to_epoch_ms("2025-01-01T01:00:00Z")
        phy = runner.build_physical_metric_ddl(10, 4, "ts", start_ms, end_ms)
        self.assertIn("greptime_timestamp TIMESTAMP(9) TIME INDEX", phy)
        self.assertIn("PARTITION ON COLUMNS (greptime_timestamp)", phy)
        self.assertIn("greptime_timestamp < '2025-01-01 00:15:00.000'", phy)
        logical = runner.build_logical_metric_ddl(0, [0, 1])
        self.assertIn("greptime_timestamp TIMESTAMP(9) TIME INDEX", logical)
        ordinary = runner.build_ordinary_table_ddl(0, 4, start_ms, end_ms)
        self.assertIn("greptime_timestamp TIMESTAMP(9) TIME INDEX", ordinary)
        self.assertIn("PARTITION ON COLUMNS (greptime_timestamp)", ordinary)

    def test_cluster_toml_configs_enable_gc_and_disable_file_logging(self):
        try:
            import tomllib
        except ModuleNotFoundError:
            tomllib = None

        fake = object.__new__(runner.BenchmarkRunner)
        fake.bucket = "b"
        fake.region = "us-west-2"
        fake.run_prefix = "copy-database-bench/1-1"
        fake.s3_container_endpoint = ""

        fe_raw = fake._render_frontend_toml(4, "4GiB")
        meta_raw = fake._render_metasrv_toml()
        dn_raw = fake._render_datanode_toml(0, "datanode0", 4, "4GiB")
        st_raw = fake._render_standalone_toml(4, "4GiB")

        self.assertIn("enable_file_logging = false", fe_raw)
        self.assertIn('experimental_spill_mode = "custom"', fe_raw)
        self.assertIn('experimental_spill_path = "/data/spill"', fe_raw)
        self.assertIn("[gc]\nenable = true", meta_raw)
        self.assertIn("[[region_engine]]\n[region_engine.mito.gc]\nenable = true", dn_raw)
        self.assertIn("enable_file_logging = false", st_raw)

        if tomllib is not None:
            fe = tomllib.loads(fe_raw)
            self.assertFalse(fe["logging"]["enable_file_logging"])
            self.assertEqual(fe["logging"]["dir"], "/data/logs")

            meta = tomllib.loads(meta_raw)
            self.assertTrue(meta["gc"]["enable"])
            self.assertFalse(meta["logging"]["enable_file_logging"])

            dn = tomllib.loads(dn_raw)
            self.assertIsInstance(dn["region_engine"], list)
            self.assertTrue(dn["region_engine"][0]["mito"]["gc"]["enable"])
            self.assertIn("metric", dn["region_engine"][2])
            self.assertFalse(dn["logging"]["enable_file_logging"])
            self.assertEqual(dn["storage"]["bucket"], "b")

            st = tomllib.loads(st_raw)
            self.assertFalse(st["logging"]["enable_file_logging"])

    def test_metric_series_walk_is_deterministic_high_entropy_line_protocol(self):
        tags = runner.metric_table_tags(5, 1634, 300, 10)
        self.assertEqual(len(tags), 10)
        first = runner.MetricSeriesWalk(5, tags, 100)
        whole = first.lines(range(0, 40 * 15_000, 15_000))
        self.assertEqual(len(whole), 4000)
        # Rebuilding the table reproduces it, also when the timestamps arrive in two waves.
        again = runner.MetricSeriesWalk(5, tags, 100)
        self.assertEqual(again.lines(range(0, 20 * 15_000, 15_000)) + again.lines(range(20 * 15_000, 40 * 15_000, 15_000)), whole)
        self.assertNotEqual(runner.MetricSeriesWalk(6, tags, 100).lines(range(0, 15_000, 15_000)), whole[:100])

        series, values, timestamps = set(), set(), []
        for line in whole:
            head, field, ts = line.split(" ")
            self.assertTrue(head.startswith("m000005,tag_"))
            self.assertEqual(len(head.split(",")), 11)
            self.assertTrue(field.startswith("val="))
            value = field[len("val="):]
            self.assertNotIn("e", value)
            self.assertEqual(repr(float(value)), value)
            series.add(head)
            values.add(value)
            timestamps.append(int(ts))
        self.assertEqual(len(series), 100)
        self.assertEqual(len(values), 4000)
        self.assertEqual(timestamps, sorted(timestamps))

        ord_batch = runner.format_ordinary_line_batch(0, 0, 3, 100, 1_700_000_000_000, 1_700_003_600_000)
        ord_lines = ord_batch.splitlines()
        self.assertEqual(len(ord_lines), 3)
        self.assertTrue(all(line.startswith("o00,az=") and "status_code=" in line for line in ord_lines))

    def test_flush_waves_cover_history_in_order(self):
        ds = ctl.build_plan(**default_plan_kwargs())["dataset"]
        waves = runner.flush_wave_point_ranges(ds)
        self.assertEqual(len(waves), 12)
        self.assertEqual([len(w) for w in waves], [40] * 12)
        uneven = ctl.build_plan(
            **default_plan_kwargs(time_layout=json.dumps(
                    {
                        "scrape_interval_seconds": 7,
                        "history_minutes": 25,
                        "window_offset_minutes": 5,
                        "bulk_window_minutes": 20,
                        "flush_every_minutes": 10,
                    }
                ))
        )["dataset"]
        waves = runner.flush_wave_point_ranges(uneven)
        self.assertEqual(len(waves), 3)
        self.assertEqual([i for w in waves for i in w], list(range(uneven["points_per_series"])))

    def test_s3_cleanup_refuses_foreign_keys(self):
        fake_paginator = mock.MagicMock()
        fake_paginator.paginate.return_value = [
            {"Contents": [{"Key": "other-prefix/secret.parquet", "Size": 10}]}
        ]
        fake_client = mock.MagicMock()
        fake_client.get_paginator.return_value = fake_paginator
        with mock.patch.object(ctl, "s3_client", return_value=fake_client):
            with self.assertRaisesRegex(ValueError, "outside owned prefix"):
                ctl.cleanup("bucket", "us-west-2", "", "copy-database-bench/1-1")

    def test_workflow_references_expected_scripts_and_checks(self):
        text = WORKFLOW.read_text(encoding="utf-8")
        self.assertIn("copy-database-s3-bench.py", text)
        self.assertIn("copy-database-s3-bench-run.py", text)
        self.assertIn("test_copy_database_s3_bench.py", text)
        self.assertIn("aws-ec2-runner-provision.py", text)
        self.assertIn("aws-ec2-runner-teardown.py", text)
        self.assertIn("scrub", text)


if __name__ == "__main__":
    unittest.main()
