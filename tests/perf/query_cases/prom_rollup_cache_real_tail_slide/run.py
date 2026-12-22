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

"""Local driver for the real-tail sliding frontend rollup-cache perf case."""

from __future__ import annotations

import argparse
import importlib.util
import json
import math
import os
import subprocess
import sys
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path

CASE_DIR = Path(__file__).resolve().parent
REPO_ROOT = CASE_DIR.parents[3]
TEMPLATE = CASE_DIR / "case.toml.in"
OUTER_SCRIPT = REPO_ROOT / ".github/scripts/query-regression-run.py"
SUMMARY_SCRIPT = REPO_ROOT / ".github/scripts/query-regression-summary.py"
CASE_NAME = "prom_rollup_cache_real_tail_slide"
QUERY = 'rate(prom_rollup_cache_real_tail_slide{host=~"host.*"}[5m])'
NATIVE_OPTION_QUERY = "SHOW query.experimental_native_promql"
NATIVE_OPTION_KEY = "query.experimental_native_promql"
NATIVE_FRONTEND_CONFIG = "[query]\nexperimental_native_promql = true\n"
PRIME_NAME, MEASURED_NAME, PROBE_NAME = "prime_prev_step", "slide_refresh_real_tail", "native_route_plan_probe"
STEP_S, POINTS, SERIES = 60, 60, 2048
RAW_PAST_S, RAW_SAMPLES = 3960, 120
METRIC = "greptime_mito_read_rows_return_sum"
METRIC_TIMEOUT_S = 5.0
EXPECTED_SAVING_ROWS = 55 * SERIES
MIN_SAVING_ROWS = EXPECTED_SAVING_ROWS // 2
FULL_READ_ROWS = (POINTS + 5 - 1) * SERIES
TWO_READ_ROWS = 2 * FULL_READ_ROWS
MAX_CANDIDATE_ROWS = 3 * FULL_READ_ROWS - MIN_SAVING_ROWS


def probe_query(m_s: int) -> str:
    return f"TQL ANALYZE FORMAT JSON ({m_s - 3540}, {m_s}, '60s') {QUERY}"


def _require(condition: object, message: str) -> None:
    if not condition:
        raise ValueError(message)


def render_case(template: str, raw_start_s: int, m_s: int | None = None) -> str:
    _require("start_unix_millis = 0" in template and f"samples_per_series = {RAW_SAMPLES}" in template, "template placeholders")
    text = template.replace("start_unix_millis = 0", f"start_unix_millis = {raw_start_s * 1000}")
    if m_s is None:
        return text
    windows = {"__PRIME_START__": m_s - 3600, "__PRIME_END__": m_s - 60, "__MEASURED_START__": m_s - 3540, "__MEASURED_END__": m_s}
    for token, value in windows.items():
        quoted = f'"{token}"'
        _require(quoted in text or token in text, f"template missing {token}")
        if quoted in text:
            text = text.replace(quoted, f'"{value}"')
        text = text.replace(token, str(value))
    return text


def mark_failed(report_path: Path, error: object, report: object = None) -> None:
    if not isinstance(report, dict):
        try:
            loaded = json.loads(report_path.read_text(encoding="utf-8")) if report_path.exists() else {}
        except (OSError, ValueError):
            loaded = {}
        report = loaded if isinstance(loaded, dict) else {}
    if report.get("status") == "failed" and report.get("error"):
        return
    report.update(status="failed", error=str(error))
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _fail(report_path: Path, error: object, report: object = None) -> RuntimeError:
    mark_failed(report_path, error, report)
    return RuntimeError(str(error))


def _positive(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0


def read_rows_return(target: object) -> float:
    port = target.datanode_http_port
    url = f"http://127.0.0.1:{port}/metrics"
    try:
        with urllib.request.urlopen(url, timeout=METRIC_TIMEOUT_S) as response:
            text = response.read().decode("utf-8", errors="replace")
    except Exception as error:
        raise ValueError(f"cannot read {METRIC} from {getattr(target, 'name', port)} ({url}): {error}") from error
    values = []
    for raw in text.splitlines():
        fields = raw.split()
        if len(fields) < 2 or fields[0] != METRIC:
            continue
        try:
            value = float(fields[1])
        except ValueError as error:
            raise ValueError(f"malformed {METRIC} sample {raw!r}") from error
        if not math.isfinite(value):
            raise ValueError(f"non-finite {METRIC} sample {raw!r}")
        values.append(value)
    if not values:
        raise ValueError(f"missing unlabeled {METRIC} in {url}")
    if len(values) != 1:
        raise ValueError(f"expected one unlabeled {METRIC} in {url}, got {len(values)}")
    if values[0] < 0:
        raise ValueError(f"negative {METRIC} in {url}: {values[0]:g}")
    return values[0]


def _scan_summary(before: dict[str, float], after: dict[str, float], deltas: dict[str, float]) -> str:
    return (
        f"before={float(before['base']):g}/{float(before['candidate']):g} "
        f"after={float(after['base']):g}/{float(after['candidate']):g} "
        f"base={deltas['base']:g} candidate={deltas['candidate']:g} "
        f"saving={deltas['base'] - deltas['candidate']:g}"
    )


def validate_scan_witness(before: dict[str, float], after: dict[str, float]) -> dict[str, float]:
    deltas = {}
    for name in ("base", "candidate"):
        _require(name in before and name in after, f"scan witness lacks {name} {METRIC} sample")
        start, end = float(before[name]), float(after[name])
        _require(math.isfinite(start) and math.isfinite(end),
                 f"{name} {METRIC} non-finite: {start} -> {end}")
        if end < start:
            raise ValueError(f"{name} {METRIC} reset: {start:g} -> {end:g}")
        delta = end - start
        if not math.isfinite(delta) or delta <= 0:
            raise ValueError(f"{name} {METRIC} non-positive delta: {start:g} -> {end:g}, delta={delta:g}")
        deltas[name] = delta
    saving = deltas["base"] - deltas["candidate"]
    candidate = deltas["candidate"]
    summary = _scan_summary(before, after, deltas)
    if saving < MIN_SAVING_ROWS:
        raise ValueError(f"scan witness saving below {MIN_SAVING_ROWS}: {summary}")
    if candidate <= TWO_READ_ROWS:
        raise ValueError(f"scan witness candidate <= {TWO_READ_ROWS} (third full read missing): {summary}")
    if candidate > MAX_CANDIDATE_ROWS:
        raise ValueError(f"scan witness candidate > {MAX_CANDIDATE_ROWS} (saving not observed): {summary}")
    return deltas


def _normalize(response: object, start_s: int) -> dict:
    _require(isinstance(response, dict) and response.get("status") == "success", "query response is not successful")
    data = response.get("data")
    _require(isinstance(data, dict) and data.get("resultType") == "matrix" and isinstance(data.get("result"), list), "query response is not a matrix result")
    times = tuple(float(start_s + index * STEP_S) for index in range(POINTS))
    normalized = {}
    for series in data["result"]:
        metric = series.get("metric") if isinstance(series, dict) else None
        _require(isinstance(metric, dict), "matrix series has no metric labels")
        key = tuple(sorted((str(name), str(value)) for name, value in metric.items()))
        _require(key not in normalized, f"duplicate labels {key}")
        values = series.get("values")
        _require(isinstance(values, list) and len(values) == POINTS, f"series {key} does not hold {POINTS} timestamps")
        points = []
        for pair in values:
            _require(isinstance(pair, list) and len(pair) == 2, f"series {key} has a malformed value")
            timestamp, value = float(pair[0]), float(pair[1])
            _require(math.isfinite(timestamp) and math.isfinite(value), f"series {key} has a non-finite sample")
            points.append((timestamp, value))
        _require(tuple(timestamp for timestamp, _ in points) == times, f"series {key} timestamps do not match the window")
        normalized[key] = tuple(points)
    _require(len(normalized) == SERIES, f"expected {SERIES} unique label sets, got {len(normalized)}")
    return normalized


def validate_native_default(prepare_path: Path) -> None:
    try:
        report = json.loads(prepare_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError(f"cannot read native-route prepare report {prepare_path}: {error}") from error
    _require(isinstance(report, dict) and report.get("status") == "ok", "prepare report is not successful")
    for target_name in ("base", "candidate"):
        target = report.get(target_name)
        _require(isinstance(target, dict) and target.get("status") == "ok", f"{target_name} prepare target is not successful")
        setup = target.get("setup_sql")
        _require(isinstance(setup, list), f"{target_name} prepare target lacks setup SQL results")
        matches = [entry for entry in setup if isinstance(entry, dict) and entry.get("sql") == NATIVE_OPTION_QUERY]
        _require(len(matches) == 1, f"{target_name} prepare target lacks one {NATIVE_OPTION_QUERY} result")
        entry = matches[0]
        _require(entry.get("ok") is True, f"{target_name} {NATIVE_OPTION_QUERY} did not succeed")
        response = entry.get("response")
        data = response.get("data") if isinstance(response, dict) else None
        _require(isinstance(data, list) and len(data) == 1 and isinstance(data[0], dict),
                 f"{target_name} {NATIVE_OPTION_QUERY} response has no single row")
        values = [value for key, value in data[0].items() if str(key).lower() == NATIVE_OPTION_KEY]
        _require(len(values) == 1, f"{target_name} {NATIVE_OPTION_QUERY} response names no option")
        value = values[0]
        _require(value is True or (isinstance(value, str) and value.lower() == "true"),
                 f"{target_name} target does not default to Native PromQL (got {value!r})")


def validate_report(report: object, m_s: int) -> None:
    if not isinstance(report, dict) or report.get("status") != "ok":
        detail = report.get("status") if isinstance(report, dict) else type(report).__name__
        if isinstance(report, dict) and report.get("error"):
            detail = report["error"]
        raise ValueError(f"measure report is not successful: {detail}")
    prime_start, prime_end, measured_start, measured_end = m_s - 3600, m_s - 60, m_s - 3540, m_s
    expected = [
        (PRIME_NAME, "prom_http", QUERY, str(prime_start), str(prime_end), "60s", 0, 0, False),
        (MEASURED_NAME, "prom_http", QUERY, str(measured_start), str(measured_end), "60s", 0, 1, False),
        (PROBE_NAME, "sql", probe_query(m_s), None, None, None, 0, 0, True),
    ]
    queries = report.get("queries")
    _require(isinstance(queries, list) and len(queries) == 3, "report must hold the prime, measured and native-route probe queries")
    for query, expectation in zip(queries, expected):
        actual = (
            query.get("name"), query.get("kind"), query.get("query"), query.get("start"), query.get("end"),
            query.get("step"), query.get("warmup"), query.get("iterations"), bool(query.get("require_native", False)),
        ) if isinstance(query, dict) else None
        _require(actual == expectation, f"report query {expectation[0]} does not match minute {m_s}")
    targets = report.get("targets")
    _require(isinstance(targets, list) and [t.get("name") for t in targets if isinstance(t, dict)] == ["base", "candidate"], "report must hold base and candidate targets")
    normalized = {}
    for target in targets:
        name = target["name"]
        _require(target.get("status") == "measured" and target.get("validation_errors") == [], f"{name} target is not successful")
        validations = [v for v in target.get("validation") or [] if isinstance(v, dict) and v.get("query") == QUERY]
        _require(len(validations) == 1, f"{name} target lacks one actual prime validation")
        prime = validations[0]
        _require(prime.get("ok") is True and prime.get("status") == 200 and _positive(prime.get("latency_ms")), f"{name} prime validation did not succeed")
        measurements = target.get("measurements")
        _require(isinstance(measurements, list) and [m.get("name") for m in measurements if isinstance(m, dict)] == [PRIME_NAME, MEASURED_NAME, PROBE_NAME], f"{name} target lacks prime, measured and probe shapes")
        prime_measure, measured, probe = measurements
        _require(prime_measure.get("iterations") == 0 and prime_measure.get("samples") == [] and prime_measure.get("status") == "ok", f"{name} prime query was not untimed")
        samples = measured.get("samples")
        _require(measured.get("iterations") == 1 and measured.get("status") == "ok" and isinstance(samples, list) and len(samples) == 1, f"{name} target must measure exactly one slide")
        sample = samples[0]
        _require(sample.get("ok") is True and sample.get("status") == 200 and sample.get("query") == QUERY
                 and _positive(sample.get("latency_ms")) and _positive(measured.get("latency_ms_median"))
                 and _positive(measured.get("latency_ms_p95")), f"{name} measured slide is not a successful positive timing")
        _require(probe.get("iterations") == 0 and probe.get("samples") == [] and probe.get("status") == "ok"
                 and probe.get("latency_ms_median") is None and probe.get("latency_ms_p95") is None,
                 f"{name} native-route probe must be untimed")
        normalized[name] = (_normalize(prime.get("response"), m_s - 3600), _normalize(sample.get("response"), m_s - 3540))
    _require(normalized["base"] == normalized["candidate"], "base and candidate results differ for the prime or measured window")


@contextmanager
def measure_window(
    targets, runtime_case: Path, template: str, raw_start_s: int, raw_end_s: int, report_path: Path, clock,
    monotonic=None, prepare_path: Path | None = None,
):
    monotonic = monotonic or time.monotonic
    targets = list(targets)
    started = clock()
    started_mono = monotonic()
    m_s = int(started) - 1
    first_raw_s = ((m_s - 3900 + 59) // 60) * 60
    last_raw_s = (m_s // 60) * 60
    start_phase = started - m_s
    try:
        if (
            not 0 < start_phase < 60
            or raw_start_s % 60 != 0
            or raw_end_s % 60 != 0
            or raw_start_s > first_raw_s
            or raw_end_s < last_raw_s
        ):
            raise ValueError(f"fixture [{raw_start_s}, {raw_end_s}] does not cover the window from M={m_s}")
        if prepare_path is not None:
            validate_native_default(Path(prepare_path))
        before = {target.name: read_rows_return(target) for target in targets}
    except Exception as error:
        raise _fail(report_path, error) from error
    runtime_case.write_text(render_case(template, raw_start_s, m_s), encoding="utf-8")
    yield
    report = None
    try:
        ended = clock()
        elapsed = monotonic() - started_mono
        if elapsed < 0 or ended < started or not 0 < ended - m_s < 60 or not 0 < start_phase + elapsed < 60:
            raise ValueError(f"measurement left the 60s phase window from M={m_s}")
        report = json.loads(report_path.read_text(encoding="utf-8"))
        validate_report(report, m_s)
        after = {target.name: read_rows_return(target) for target in targets}
        deltas = validate_scan_witness(before, after)
        print(f"scan witness {METRIC}: {_scan_summary(before, after, deltas)}", flush=True)
    except Exception as error:
        raise _fail(report_path, error, report) from error


def load_outer(path: Path = OUTER_SCRIPT):
    spec = importlib.util.spec_from_file_location("prom_rollup_cache_slide_outer", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def run_case(args: argparse.Namespace, outer, *, clock=time.time) -> int:
    work_dir = Path(args.work_dir)
    if work_dir.exists():
        if not work_dir.is_dir():
            raise RuntimeError(f"work dir is not a directory: {work_dir}")
        if any(work_dir.iterdir()):
            raise RuntimeError(f"work dir exists and is non-empty: {work_dir}")
    else:
        work_dir.mkdir(parents=True)
    runtime_case, report_path = work_dir / "case.runtime.toml", work_dir / "query-regression-report.json"
    template = TEMPLATE.read_text(encoding="utf-8")
    raw_start_s = (int(clock()) // 60) * 60 - RAW_PAST_S
    raw_end_s = raw_start_s + (RAW_SAMPLES - 1) * STEP_S
    runtime_case.write_text(render_case(template, raw_start_s), encoding="utf-8")
    status, error = 1, None
    args.remote_frontend_config_extra = NATIVE_FRONTEND_CONFIG
    try:
        status = outer.run_remote_case(
            args, runtime_case, work_dir,
            Path(args.base_bin), Path(args.candidate_bin), Path(args.fixture_generator), Path(args.runner),
            measure_context=lambda targets: measure_window(
                targets, runtime_case, template, raw_start_s, raw_end_s, report_path, clock,
                prepare_path=work_dir / "prepare-remote.json",
            ),
        )
    except Exception as exc:
        print(f"error: {exc}", flush=True)
        error = exc
    if status != 0:
        mark_failed(report_path, error if error is not None else f"query regression failed with status {status}")
    summary = Path(args.summary_script)
    if status == 0 and report_path.exists() and summary.exists():
        output = Path(args.summary_output) if args.summary_output else work_dir / "query-regression-summary.md"
        status = subprocess.run(
            [sys.executable, str(summary), "--report", str(report_path), "--case-name", CASE_NAME, "--output", str(output)],
            check=False,
        ).returncode
    return int(status)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    env = lambda name: Path(value) if (value := os.environ.get(name)) else None
    parser.add_argument("--base-bin", type=Path, default=env("BASE_BIN"))
    parser.add_argument("--candidate-bin", type=Path, default=env("CANDIDATE_BIN"))
    parser.add_argument("--fixture-generator", type=Path, default=env("FIXTURE_GENERATOR"))
    parser.add_argument("--runner", type=Path, default=env("QUERY_REGRESSION_RUNNER"))
    parser.add_argument("--work-dir", type=Path, default=Path("query-regression-work/prom_rollup_cache_real_tail_slide"))
    parser.add_argument("--http-timeout", default=os.environ.get("HTTP_TIMEOUT", "300"))
    parser.add_argument("--summary-script", type=Path, default=SUMMARY_SCRIPT)
    parser.add_argument("--summary-output", type=Path, default=None)
    args = parser.parse_args(argv)
    missing = [name for name in ("base_bin", "candidate_bin", "fixture_generator", "runner") if getattr(args, name) is None]
    if missing:
        parser.error("missing required paths: " + ", ".join("--" + name.replace("_", "-") for name in missing))
    return args


if __name__ == "__main__":
    raise SystemExit(run_case(parse_args(), load_outer()))
