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
        logical_tables="1600",
        tag_pool="300",
        tags_per_table="10",
        rows_per_table="10000",
        partitions="16",
        partition_by="table_id",
        ordinary_tables="2",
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
        self.assertEqual(plan["topology"], "distributed")
        self.assertEqual(plan["datanodes"], 2)
        self.assertEqual(plan["dataset"]["logical_tables"], 1600)
        self.assertEqual(plan["dataset"]["total_metric_rows"], 16_000_000)
        self.assertEqual(plan["dataset"]["partitions"], 16)
        self.assertEqual(plan["dataset"]["partition_by"], "table_id")
        self.assertEqual(plan["dataset"]["total_ordinary_rows"], 4_000_000)
        self.assertEqual(
            [c["id"] for c in plan["cells"]],
            [
                "r1-base-explain_physical",
                "r1-base-packed_p1",
                "r1-base-packed_p4",
                "r1-base-packed_p4_c4",
                "r1-base-ordinary_p4",
            ],
        )

    def test_smoke_overrides_scale_down(self):
        plan = ctl.build_plan(**default_plan_kwargs(smoke=True, rounds="3", datanodes="4"))
        self.assertTrue(plan["smoke"])
        self.assertEqual(plan["rounds"], 1)
        self.assertEqual(plan["datanodes"], 2)
        self.assertEqual(plan["dataset"]["logical_tables"], 64)
        self.assertEqual(plan["dataset"]["rows_per_table"], 200)
        self.assertEqual(plan["dataset"]["partitions"], 4)
        self.assertEqual(plan["dataset"]["ordinary_tables"], 1)
        self.assertEqual(plan["dataset"]["ordinary_rows_per_table"], 2000)
        self.assertEqual(plan["cases"], ctl.SMOKE_CASES.split(","))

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
        plan = ctl.build_plan(**default_plan_kwargs(ordinary_tables="0"))
        self.assertNotIn("ordinary_p4", plan["cases"])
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

    def test_parse_export_timing_logs_and_explain_diagnosis(self):
        sample_log = (
            "INFO operator::statement::export_timing: greptime_physical_table (1600 logical tables): "
            "rows=16000000, elapsed=42.500s, first_batch=1.250s, scan_wait=30.100s, write=12.400s\n"
            "INFO operator::statement::export_timing: o00: "
            "rows=2000000, elapsed=5.000s, first_batch=200ms, scan_wait=1.500s, write=3.500s\n"
        )
        timing = ctl.parse_export_timing_logs(sample_log)
        self.assertEqual(timing["job_count"], 2)
        self.assertEqual(timing["total_rows"], 18_000_000)
        self.assertAlmostEqual(timing["sum_scan_wait_s"], 31.6)
        self.assertAlmostEqual(timing["sum_write_s"], 15.9)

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
                        "cases": ["explain_physical", "packed_p4"],
                        "dataset": {
                            "logical_tables": 1600,
                            "tag_pool": 300,
                            "tags_per_table": 10,
                            "partitions": 16,
                            "partition_by": "table_id",
                            "total_metric_rows": 16_000_000,
                            "ordinary_tables": 2,
                            "total_ordinary_rows": 4_000_000,
                        },
                        "greptimedb_images": [
                            {"label": "base", "image": digest_a, "version": "1.0", "commit": "1" * 40},
                            {"label": "opt", "image": digest_b, "version": "1.0", "commit": "2" * 40},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            (root / "dataset.json").write_text(
                json.dumps(
                    {
                        "wall_seconds": 65.2,
                        "create_seconds": 8.1,
                        "repartition_seconds": 1.2,
                        "insert_seconds": 50.0,
                        "flush_seconds": 5.9,
                        "physical_regions": 16,
                        "active_physical_regions": 16,
                        "physical_region_rows": 16_000_000,
                        "physical_disk_bytes": 512 * 1024 * 1024,
                    }
                ),
                encoding="utf-8",
            )
            cells = [
                ("r1-base-explain_physical", 1, "base", "explain_physical", 120.0, None, {"has_sort_exec": True}),
                ("r1-opt-explain_physical", 1, "opt", "explain_physical", 12.0, None, {"has_sort_exec": False, "has_seq_scan": True}),
                ("r1-base-packed_p4", 1, "base", "packed_p4", 200.0, {"objects": 2, "bytes": 400 * 1024 * 1024}, None),
                ("r1-opt-packed_p4", 1, "opt", "packed_p4", 20.0, {"objects": 8, "bytes": 400 * 1024 * 1024}, None),
            ]
            for cid, rnd, img, case, wall, inv, diag in cells:
                cdir = root / "cells" / cid
                cdir.mkdir(parents=True)
                (cdir / "result.json").write_text(
                    json.dumps(
                        {
                            "id": cid,
                            "round": rnd,
                            "image": img,
                            "case": case,
                            "outcome": "passed",
                            "wall_seconds": wall,
                            "rows": 16_000_000,
                            "frontend_cpu_seconds": wall * 2,
                            "datanode_cpu_seconds": wall * 3,
                            "frontend_peak_rss_bytes": 1024 * 1024 * 1024,
                            "datanode_peak_rss_bytes": 512 * 1024 * 1024,
                            "s3_inventory": inv,
                            "server_timing": {"sum_scan_wait_s": wall * 0.7, "sum_write_s": wall * 0.3},
                            "explain_diagnosis": diag,
                        }
                    ),
                    encoding="utf-8",
                )
            md = ctl.render_summary(root)
            self.assertIn("## A/B Comparison (reference: `base`)", md)
            self.assertIn("**10.00x**", md)
            self.assertIn("**SortExec detected (full sort!)**", md)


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

    def test_metric_and_ordinary_line_protocol_format(self):
        tags = runner.metric_table_tags(5, 1600, 300, 10)
        self.assertEqual(len(tags), 10)
        batch = runner.format_metric_line_batch(5, tags, 0, 5, 100, 1_700_000_000_000, 1_700_003_600_000)
        lines = batch.splitlines()
        self.assertEqual(len(lines), 5)
        self.assertTrue(all(line.startswith("m000005,tag_") and " val=" in line for line in lines))

        ord_batch = runner.format_ordinary_line_batch(0, 0, 3, 100, 1_700_000_000_000, 1_700_003_600_000)
        ord_lines = ord_batch.splitlines()
        self.assertEqual(len(ord_lines), 3)
        self.assertTrue(all(line.startswith("o00,az=") and "status_code=" in line for line in ord_lines))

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
