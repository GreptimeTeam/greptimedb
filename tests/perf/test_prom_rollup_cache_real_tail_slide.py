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

"""Coverage for the real-tail sliding rollup-cache perf case driver."""

from __future__ import annotations

import importlib.util
import io
import json
import sys
import tempfile
import tomllib
import types
import unittest
from pathlib import Path
from unittest.mock import patch

DRIVER_PATH = Path(__file__).resolve().parent / "query_cases/prom_rollup_cache_real_tail_slide/run.py"
SPEC = importlib.util.spec_from_file_location("prom_rollup_cache_slide_driver", DRIVER_PATH)
assert SPEC is not None and SPEC.loader is not None
driver = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = driver
SPEC.loader.exec_module(driver)

MINUTE = (1_700_000_000 // 60 + 100) * 60
M = MINUTE + 57
PRIME_START, MEASURED_START = M - 3600, M - 3540
START_CLOCK = MINUTE + 58.312
EXIT_CLOCK = MINUTE + 63.0
FIRST_RAW = ((M - 3900 + 59) // 60) * 60
LAST_RAW = (M // 60) * 60
TARGETS = [types.SimpleNamespace(name="base", datanode_http_port=4001),
           types.SimpleNamespace(name="candidate", datanode_http_port=4002)]
NORMAL_METRICS = (0, 0, 393216, 280576)


def metric_streams(*values):
    streams = []
    for value in values:
        if isinstance(value, Exception):
            streams.append(value)
        else:
            body = value if isinstance(value, str) else f"# TYPE {driver.METRIC} counter\n{driver.METRIC} {value}\n"
            streams.append(io.BytesIO(body.encode()))
    return streams


def make_prepare_report(base_value: object = "true", candidate_value: object = "true") -> dict:
    def target(name: str, value: object) -> dict:
        return {
            "name": name,
            "status": "ok",
            "setup_sql": [{
                "sql": driver.NATIVE_OPTION_QUERY,
                "ok": True,
                "response": {"data": [{driver.NATIVE_OPTION_KEY: value}]},
            }],
        }

    return {"status": "ok", "base": target("base", base_value), "candidate": target("candidate", candidate_value)}


def response(start: int) -> dict:
    result = [{
        "metric": {"__name__": "prom_rollup_cache_real_tail_slide", "host": f"host{index % 1024:04d}", "instance": f"instance{index:06d}"},
        "values": [[float(start + step * 60), "1.0"] for step in range(60)],
    } for index in range(2048)]
    return {"status": "success", "data": {"resultType": "matrix", "result": result}}


def make_report(m_s: int = M, measured: dict | None = None) -> dict:
    prime, measured = response(m_s - 3600), measured or response(m_s - 3540)

    def target(name: str) -> dict:
        return {
            "name": name, "status": "measured", "validation_errors": [],
            "validation": [{"ok": True, "status": 200, "query": driver.QUERY, "latency_ms": 1.0, "response": prime}],
            "measurements": [
                {"name": driver.PRIME_NAME, "iterations": 0, "samples": [], "status": "ok", "latency_ms_median": None, "latency_ms_p95": None},
                {"name": driver.MEASURED_NAME, "iterations": 1, "status": "ok", "latency_ms_median": 2.0, "latency_ms_p95": 2.0,
                 "samples": [{"ok": True, "status": 200, "query": driver.QUERY, "latency_ms": 2.0, "response": measured}]},
                {"name": driver.PROBE_NAME, "iterations": 0, "samples": [], "status": "ok", "latency_ms_median": None, "latency_ms_p95": None},
            ],
        }

    return {"status": "ok", "queries": [
        {"name": driver.PRIME_NAME, "kind": "prom_http", "query": driver.QUERY, "start": str(m_s - 3600), "end": str(m_s - 60),
         "step": "60s", "warmup": 0, "iterations": 0},
        {"name": driver.MEASURED_NAME, "kind": "prom_http", "query": driver.QUERY, "start": str(m_s - 3540), "end": str(m_s),
         "step": "60s", "warmup": 0, "iterations": 1},
        {"name": driver.PROBE_NAME, "kind": "sql", "query": driver.probe_query(m_s), "start": None, "end": None, "step": None,
         "warmup": 0, "iterations": 0, "require_native": True},
    ], "targets": [target("base"), target("candidate")]}


def varied(resp: dict) -> dict:
    data = resp["data"]
    last = dict(data["result"][-1])
    last["values"] = [list(pair) for pair in last["values"]]
    last["values"][0][1] = "2.0"
    return {**resp, "data": {**data, "result": data["result"][:-1] + [last]}}


class RealTailSlideCaseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.report = make_report()

    def test_valid_report_passes_and_bad_results_fail(self) -> None:
        driver.validate_report(self.report, M)
        base, candidate = self.report["targets"]
        measured = candidate["measurements"][1]
        sample = measured["samples"][0]
        probe = candidate["measurements"][2]
        bad_measured = {**candidate, "measurements": [
            candidate["measurements"][0],
            {**measured, "samples": [{**sample, "response": varied(sample["response"])}]},
            probe,
        ]}
        bad_reports = [
            ({**self.report, "targets": [base, bad_measured]}, "differ"),
            ({**self.report, "status": "failed"}, "not successful"),
            ({**self.report, "targets": [base, {**candidate, "measurements": [
                candidate["measurements"][0],
                {**measured, "latency_ms_median": 0},
                probe,
            ]}]}, "positive timing"),
            ({**self.report, "targets": [base, {**candidate, "measurements": [
                candidate["measurements"][0], measured, {**probe, "iterations": 1},
            ]}]}, "probe must be untimed"),
            ({**self.report, "targets": [base, {**candidate, "validation_errors": [{"error": "legacy route"}]}]}, "not successful"),
            ({**self.report, "queries": [
                self.report["queries"][0], self.report["queries"][1],
                {k: v for k, v in self.report["queries"][2].items() if k != "require_native"},
            ]}, "native_route_plan_probe"),
        ]
        for bad, message in bad_reports:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                driver.validate_report(bad, M)

    def test_measure_window_phase_and_off_grid_fixture_coverage(self) -> None:
        first_raw, last_raw = FIRST_RAW, LAST_RAW
        self.assertLess(last_raw, M)
        with tempfile.TemporaryDirectory() as tmp:
            runtime, report_path = Path(tmp) / "case.runtime.toml", Path(tmp) / "report.json"
            template = driver.TEMPLATE.read_text(encoding="utf-8")

            def run(wall, mono, body, raw_start=first_raw, raw_end=last_raw) -> None:
                ticks, mono_ticks = iter(wall), iter(mono)
                with patch.object(driver.urllib.request, "urlopen", side_effect=metric_streams(*NORMAL_METRICS)):
                    with driver.measure_window(
                        TARGETS, runtime, template, raw_start, raw_end, report_path,
                        lambda: next(ticks), monotonic=lambda: next(mono_ticks),
                    ):
                        report_path.write_text(json.dumps(body), encoding="utf-8")

            elapsed = EXIT_CLOCK - START_CLOCK
            run([START_CLOCK, EXIT_CLOCK], [10.0, 10.0 + elapsed], self.report)
            text = runtime.read_text(encoding="utf-8")
            self.assertIn(f'start = "{PRIME_START}"', text)
            self.assertIn(f'start = "{MEASURED_START}"', text)
            for wall, mono in (
                ([START_CLOCK, MINUTE + 118.0], [10.0, 69.688]),
                ([START_CLOCK, EXIT_CLOCK], [10.0, 70.0]),
            ):
                with self.subTest(wall=wall), self.assertRaisesRegex(RuntimeError, "phase window"):
                    run(wall, mono, {"status": "ok"})
                self.assertEqual(json.loads(report_path.read_text(encoding="utf-8"))["status"], "failed")
            report_path.unlink()
            with self.assertRaisesRegex(RuntimeError, "does not cover"):
                run([START_CLOCK], [10.0], {"status": "ok"}, raw_start=first_raw + 60)
            self.assertEqual(json.loads(report_path.read_text(encoding="utf-8"))["status"], "failed")
            report_path.unlink()
            with self.assertRaisesRegex(RuntimeError, "does not cover"):
                run([START_CLOCK], [10.0], {"status": "ok"}, raw_end=last_raw - 60)
            self.assertEqual(json.loads(report_path.read_text(encoding="utf-8"))["status"], "failed")
            with self.assertRaises(KeyError):
                with patch.object(driver.urllib.request, "urlopen", side_effect=metric_streams(*NORMAL_METRICS)):
                    with driver.measure_window(
                        TARGETS, runtime, template, MINUTE - 3960, MINUTE - 3960 + 119 * 60, report_path,
                        lambda: float(MINUTE), monotonic=lambda: 0.0,
                    ):
                        raise KeyError("entered")
            self.assertIn(f'start = "{MINUTE - 1 - 3600}"', runtime.read_text(encoding="utf-8"))
            rendered = tomllib.loads(runtime.read_text(encoding="utf-8"))
            self.assertEqual(rendered["scenario"]["queries"][2]["query"], driver.probe_query(MINUTE - 1))

    def test_validate_report_failure_uses_short_error_or_status(self) -> None:
        for report, message in (
            ({"status": "failed", "error": "boom", "targets": [{"detail": "x" * 100}]}, "measure report is not successful: boom"),
            ({"status": "failed"}, "measure report is not successful: failed"),
            (None, "measure report is not successful: NoneType"),
        ):
            with self.subTest(message=message), self.assertRaises(ValueError) as context:
                driver.validate_report(report, M)
            self.assertEqual(str(context.exception), message)

    def test_metric_scrape_requires_single_finite_unlabeled_sample(self) -> None:
        target = types.SimpleNamespace(name="base", datanode_http_port=4321)
        with patch.object(driver.urllib.request, "urlopen",
                          side_effect=[io.BytesIO(f"{driver.METRIC} 42\n".encode())]) as urlopen:
            self.assertEqual(driver.read_rows_return(target), 42.0)
        self.assertEqual(urlopen.call_args.args[0], "http://127.0.0.1:4321/metrics")
        self.assertTrue(0 < urlopen.call_args.kwargs["timeout"] <= 10)
        labeled = f'{driver.METRIC}{{host="a"}} 1\n# TYPE {driver.METRIC} counter\n'
        for body, message in (
            ("", "missing"),
            (labeled, "missing"),
            (f"{driver.METRIC} nan\n", "non-finite"),
            (f"{driver.METRIC} +Inf\n", "non-finite"),
            (f"{driver.METRIC} nope\n", "malformed"),
            (f"{driver.METRIC} 1\n{driver.METRIC} 2\n", "expected one"),
            (f"{driver.METRIC} -1\n", "negative"),
        ):
            with self.subTest(message=message), \
                    patch.object(driver.urllib.request, "urlopen", side_effect=[io.BytesIO(body.encode())]), \
                    self.assertRaisesRegex(ValueError, message):
                driver.read_rows_return(target)
        with patch.object(driver.urllib.request, "urlopen", side_effect=OSError("refused")), \
                self.assertRaisesRegex(ValueError, "cannot read"):
            driver.read_rows_return(target)

    def test_scan_witness_accepts_savings_and_rejects_full_recompute_or_partial_counts(self) -> None:
        before = {"base": 0, "candidate": 0}
        self.assertEqual(driver.validate_scan_witness(before, {"base": 393216, "candidate": 280576}),
                         {"base": 393216.0, "candidate": 280576.0})
        for accepted in ({"base": 393216, "candidate": 262145}, {"base": 393216, "candidate": 336896}):
            driver.validate_scan_witness(before, accepted)
        for before_values, after_values, message in (
            (before, {"base": 393216, "candidate": 393216}, "saving below 56320"),
            (before, {"base": 393216, "candidate": 336897}, "saving below 56320"),
            (before, {"base": 393216, "candidate": 262144}, r"candidate <= 262144"),
            (before, {"base": 393216, "candidate": 196608}, r"candidate <= 262144"),
            (before, {"base": 449536, "candidate": 393216}, "candidate > 336896"),
            (before, {"base": 449536, "candidate": 336897}, "candidate > 336896"),
            ({"base": 100, "candidate": 100}, {"base": 90, "candidate": 200}, "reset"),
            ({"base": 100, "candidate": 100}, {"base": 100, "candidate": 200}, "non-positive delta"),
            ({"base": float("nan"), "candidate": 0}, {"base": 393216, "candidate": 280576}, "non-finite"),
            (before, {"base": 393216, "candidate": float("inf")}, "non-finite"),
        ):
            with self.subTest(after=after_values, message=message), self.assertRaisesRegex(ValueError, message):
                driver.validate_scan_witness(before_values, after_values)

    def test_measure_window_wraps_measure_with_scan_witness(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            runtime, report_path = Path(tmp) / "case.runtime.toml", Path(tmp) / "report.json"
            template = driver.TEMPLATE.read_text(encoding="utf-8")

            def run(body, streams, calls=None) -> None:
                ticks, mono = iter([START_CLOCK, EXIT_CLOCK]), iter([10.0, 10.0 + EXIT_CLOCK - START_CLOCK])
                with patch.object(driver.urllib.request, "urlopen", side_effect=metric_streams(*streams)) as urlopen:
                    try:
                        with driver.measure_window(
                            TARGETS, runtime, template, FIRST_RAW, LAST_RAW, report_path,
                            lambda: next(ticks), monotonic=lambda: next(mono),
                        ):
                            report_path.write_text(json.dumps(body), encoding="utf-8")
                    finally:
                        if calls is not None:
                            calls.extend((call.args[0], call.kwargs["timeout"]) for call in urlopen.call_args_list)

            calls = []
            with self.assertRaisesRegex(RuntimeError, "saving below 56320"):
                run(self.report, (0, 0, 393216, 393216), calls)
            self.assertEqual([url for url, _ in calls],
                             ["http://127.0.0.1:4001/metrics", "http://127.0.0.1:4002/metrics"] * 2)
            self.assertTrue(all(0 < timeout <= 10 for _, timeout in calls))
            failed = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertEqual(failed["status"], "failed")
            for needle in ("before=0/0", "after=393216/393216", "candidate=393216", "saving=0"):
                self.assertIn(needle, failed["error"])

            with self.assertRaisesRegex(RuntimeError, "cannot read"):
                run(self.report, (0, 0, 393216, OSError("timeout")))
            self.assertEqual(json.loads(report_path.read_text(encoding="utf-8"))["status"], "failed")

            original = {"status": "failed", "error": "measurement exploded"}
            with self.assertRaisesRegex(RuntimeError, "measurement exploded"):
                run(original, NORMAL_METRICS)
            self.assertEqual(json.loads(report_path.read_text(encoding="utf-8"))["error"], "measurement exploded")

    def test_native_default_and_plan_probe_are_verified_before_measure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            prepare = Path(tmp) / "prepare-remote.json"
            prepare.write_text(json.dumps(make_prepare_report()), encoding="utf-8")
            driver.validate_native_default(prepare)
            for bad, message in (
                (make_prepare_report(base_value="false"), "base target does not default to Native PromQL"),
                (make_prepare_report(candidate_value=False), "candidate target does not default to Native PromQL"),
                ({"status": "ok", "base": {"status": "ok", "setup_sql": []}, "candidate": make_prepare_report()["candidate"]},
                 "base prepare target lacks one"),
                ({"status": "failed"}, "prepare report is not successful"),
            ):
                with self.subTest(message=message):
                    prepare.write_text(json.dumps(bad), encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, message):
                        driver.validate_native_default(prepare)

            runtime, report_path = Path(tmp) / "case.runtime.toml", Path(tmp) / "report.json"
            template = driver.TEMPLATE.read_text(encoding="utf-8")
            prepare.write_text(json.dumps(make_prepare_report(base_value="false")), encoding="utf-8")
            entered = False
            with self.assertRaisesRegex(RuntimeError, "native|Native PromQL"):
                with driver.measure_window(
                    TARGETS, runtime, template, FIRST_RAW, LAST_RAW, report_path,
                    lambda: float(START_CLOCK), monotonic=lambda: 10.0, prepare_path=prepare,
                ):
                    entered = True
            self.assertFalse(entered)
            self.assertEqual(json.loads(report_path.read_text(encoding="utf-8"))["status"], "failed")
            prepare.unlink()
            with self.assertRaisesRegex(RuntimeError, "cannot read native-route prepare report"):
                with driver.measure_window(
                    TARGETS, runtime, template, FIRST_RAW, LAST_RAW, report_path,
                    lambda: float(START_CLOCK), monotonic=lambda: 10.0, prepare_path=prepare,
                ):
                    entered = True
            self.assertFalse(entered)

    def test_outer_hooks_only_the_measure_subprocess(self) -> None:
        outer, events, seen = driver.load_outer(), [], []

        class Hook:
            def __enter__(self): events.append("hook-enter")
            def __exit__(self, *_): events.append("hook-exit")

        def factory(targets):
            seen.append(targets)
            return Hook()

        def run(command, **kwargs):
            phase = command[1]
            events.append(phase)
            if phase == "measure":
                Path(command[command.index("--output") + 1]).write_text(json.dumps({"status": "ok", "targets": [], "thresholds": []}), encoding="utf-8")
            return types.SimpleNamespace(returncode=0)

        with (tempfile.TemporaryDirectory() as tmp, patch.object(outer, "allocate_ports", return_value=list(range(10000, 10016))),
              patch.object(outer, "start_component"), patch.object(outer, "stop_component"), patch.object(outer.subprocess, "run", side_effect=run)):
            status = outer.run_remote_case(types.SimpleNamespace(http_timeout="1"), Path("case.toml"), Path(tmp), Path("base"), Path("candidate"), Path("fixture"), Path("runner"), measure_context=factory)
        self.assertEqual(status, 0)
        self.assertEqual([(t.name, t.datanode_http_port) for t in seen[0]], [("base", 10003), ("candidate", 10011)])
        measure = events.index("measure")
        self.assertEqual(events[measure - 1 : measure + 2], ["hook-enter", "measure", "hook-exit"])
        self.assertNotIn("hook-enter", events[: measure - 1])
        self.assertNotIn("hook-exit", events[measure + 2 :])
        self.assertIn("finalize-remote", events[measure + 2 :])

    def test_outer_appends_case_frontend_config_only_when_opted_in(self) -> None:
        outer = driver.load_outer()
        for extra in (None, driver.NATIVE_FRONTEND_CONFIG):
            with self.subTest(extra=bool(extra)), tempfile.TemporaryDirectory() as tmp:
                def run(command, **kwargs):
                    phase = command[1]
                    if phase == "render-remote-config":
                        Path(command[command.index("--output") + 1]).write_text("[prom_store]\nenable = true\n", encoding="utf-8")
                    if phase == "measure":
                        Path(command[command.index("--output") + 1]).write_text(
                            json.dumps({"status": "ok", "targets": [], "thresholds": []}), encoding="utf-8")
                    return types.SimpleNamespace(returncode=0)

                args = types.SimpleNamespace(http_timeout="1")
                if extra is not None:
                    args.remote_frontend_config_extra = extra
                with (patch.object(outer, "allocate_ports", return_value=list(range(10000, 10016))),
                      patch.object(outer, "start_component"), patch.object(outer, "stop_component"),
                      patch.object(outer.subprocess, "run", side_effect=run)):
                    status = outer.run_remote_case(args, Path("case.toml"), Path(tmp), Path("base"), Path("candidate"),
                                                   Path("fixture"), Path("runner"))
                self.assertEqual(status, 0)
                expected = "[prom_store]\nenable = true\n" + (extra or "")
                for target in ("base", "candidate"):
                    self.assertEqual((Path(tmp) / target / "frontend-prom-store.toml").read_text(encoding="utf-8"), expected)

    def test_run_case_returns_nonzero_and_failed_report_outside_phase(self) -> None:
        now, test, outer = [START_CLOCK], self, types.SimpleNamespace()

        def run_remote_case(args, case, work_dir, *binaries, measure_context=None):
            case_path, work = Path(case), Path(work_dir)
            test.assertEqual(case_path.read_text(encoding="utf-8").count("__PRIME_START__"), 1)
            (work / "prepare-remote.json").write_text(json.dumps(make_prepare_report()), encoding="utf-8")
            with measure_context(TARGETS):
                (work / "query-regression-report.json").write_text(json.dumps({"status": "ok", "targets": [], "thresholds": []}), encoding="utf-8")
                now[0] = float(MINUTE + 118.0)
            return 0

        outer.run_remote_case = run_remote_case
        with tempfile.TemporaryDirectory() as tmp:
            args = types.SimpleNamespace(work_dir=Path(tmp), http_timeout="300", base_bin=Path("base"),
                                         candidate_bin=Path("candidate"), fixture_generator=Path("fixture"), runner=Path("runner"),
                                         summary_script=Path(tmp) / "missing.py", summary_output=None)
            with patch.object(driver.urllib.request, "urlopen", side_effect=metric_streams(*NORMAL_METRICS)):
                self.assertEqual(driver.run_case(args, outer, clock=lambda: float(now[0])), 1)
            failed = json.loads((Path(tmp) / "query-regression-report.json").read_text(encoding="utf-8"))
            self.assertEqual(failed["status"], "failed")
            self.assertIn("phase window", failed["error"])

    def test_run_case_preserves_original_failure_diagnostic(self) -> None:
        for mode in ("exception", "status"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                work_dir, outer = Path(tmp) / "work", types.SimpleNamespace()

                def run_remote_case(args, case, work, *binaries, measure_context=None, mode=mode):
                    (Path(work) / "query-regression-report.json").write_text(
                        json.dumps({"status": "failed", "error": "original diagnostic"}), encoding="utf-8")
                    if mode == "exception":
                        raise RuntimeError("outer boom")
                    return 7

                outer.run_remote_case = run_remote_case
                args = types.SimpleNamespace(work_dir=work_dir, http_timeout="300", base_bin=Path("base"),
                                             candidate_bin=Path("candidate"), fixture_generator=Path("fixture"), runner=Path("runner"),
                                             summary_script=Path(tmp) / "missing.py", summary_output=None)
                self.assertEqual(driver.run_case(args, outer, clock=lambda: float(START_CLOCK)), 1 if mode == "exception" else 7)
                failed = json.loads((work_dir / "query-regression-report.json").read_text(encoding="utf-8"))
                self.assertEqual(failed["status"], "failed")
                self.assertEqual(failed["error"], "original diagnostic")

    def test_run_case_rejects_occupied_work_dir_on_rerun_without_writes(self) -> None:
        outer, calls = types.SimpleNamespace(), []

        def run_remote_case(args, case, work_dir, *binaries, measure_context=None):
            calls.append(Path(case))
            (Path(work_dir) / "query-regression-report.json").write_text(
                json.dumps({"status": "ok", "targets": [], "thresholds": []}), encoding="utf-8")
            return 0

        outer.run_remote_case = run_remote_case
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = Path(tmp) / "existing-empty"
            work_dir.mkdir()
            summary_script = Path(tmp) / "summary.py"
            summary_script.write_text(
                "import pathlib, sys\npathlib.Path(sys.argv[sys.argv.index('--output') + 1]).write_text('summary\\n')\n",
                encoding="utf-8",
            )
            args = types.SimpleNamespace(work_dir=work_dir, http_timeout="300", base_bin=Path("base"),
                                         candidate_bin=Path("candidate"), fixture_generator=Path("fixture"), runner=Path("runner"),
                                         summary_script=summary_script, summary_output=None)
            self.assertEqual(driver.run_case(args, outer, clock=lambda: float(START_CLOCK)), 0)
            artifacts = [work_dir / name for name in
                         ("query-regression-report.json", "case.runtime.toml", "query-regression-summary.md")]
            before = {path: path.read_bytes() for path in artifacts}
            with self.assertRaisesRegex(RuntimeError, "non-empty"):
                driver.run_case(args, outer, clock=lambda: float(EXIT_CLOCK))
            self.assertEqual(len(calls), 1)
            for path in artifacts:
                self.assertEqual(path.read_bytes(), before[path], path.name)

    def test_run_case_requests_native_engine_default_for_both_targets(self) -> None:
        outer, seen = types.SimpleNamespace(), []

        def run_remote_case(args, case, work_dir, *binaries, measure_context=None):
            seen.append(getattr(args, "remote_frontend_config_extra", None))
            (Path(work_dir) / "query-regression-report.json").write_text(
                json.dumps({"status": "ok", "targets": [], "thresholds": []}), encoding="utf-8")
            return 0

        outer.run_remote_case = run_remote_case
        with tempfile.TemporaryDirectory() as tmp:
            args = types.SimpleNamespace(work_dir=Path(tmp), http_timeout="300", base_bin=Path("base"),
                                         candidate_bin=Path("candidate"), fixture_generator=Path("fixture"), runner=Path("runner"),
                                         summary_script=Path(tmp) / "missing.py", summary_output=None)
            self.assertEqual(driver.run_case(args, outer, clock=lambda: float(START_CLOCK)), 0)
        self.assertEqual(seen, [driver.NATIVE_FRONTEND_CONFIG])

    def test_shipped_template_pins_candidate_only_5m_tail_and_native_route(self) -> None:
        scenario = tomllib.loads(driver.TEMPLATE.read_text(encoding="utf-8"))["scenario"]
        remote_write = scenario["remote_write"]
        prom_store = remote_write["prom_store"]
        self.assertNotIn("promql_rollup_cache", prom_store)
        self.assertEqual(prom_store["candidate_promql_rollup_cache"]["tail"], "5m")
        self.assertEqual(remote_write["base_setup_sql"], [driver.NATIVE_OPTION_QUERY])
        self.assertEqual(remote_write["candidate_setup_sql"], [driver.NATIVE_OPTION_QUERY])
        queries = scenario["queries"]
        self.assertEqual([query["name"] for query in queries],
                         [driver.PRIME_NAME, driver.MEASURED_NAME, driver.PROBE_NAME])
        for query in queries[:2]:
            self.assertEqual(query["kind"], "prom_http")
            self.assertNotIn("require_native", query)
        probe = queries[2]
        self.assertEqual(probe["kind"], "sql")
        self.assertIs(probe["require_native"], True)
        self.assertEqual((probe["warmup"], probe["iterations"]), (0, 0))
        self.assertEqual(probe["query"],
                         "TQL ANALYZE FORMAT JSON (__MEASURED_START__, __MEASURED_END__, '60s') " + driver.QUERY)


if __name__ == "__main__":
    unittest.main()
