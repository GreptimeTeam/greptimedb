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

"""Format tests/perf query regression JSON reports as GitHub Markdown."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


def fmt_ms(value: Any) -> str:
    if value is None:
        return "N/A"
    try:
        return f"{float(value):.2f}"
    except (TypeError, ValueError):
        return "N/A"


def fmt_pct(value: Any) -> str:
    formatted = fmt_ms(value)
    return formatted if formatted == "N/A" else f"{formatted}%"


def esc(value: Any) -> str:
    text = "N/A" if value is None else str(value)
    return text.replace("|", "\\|").replace("\n", " ")


def status_emoji(status: str | None) -> str:
    return {
        "ok": "✅",
        "passed": "✅",
        "measured": "✅",
        "failed": "❌",
        "planned": "📝",
        "fixture-ready": "🧪",
    }.get(status or "", "⚠️")


def measurement_map(target: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {m.get("name") or f"query-{i}": m for i, m in enumerate(target.get("measurements", []))}


def regression_pct(base: Any, candidate: Any) -> str:
    try:
        b = float(base)
        c = float(candidate)
    except (TypeError, ValueError):
        return "N/A"
    if b == 0:
        return "N/A"
    return f"{(c - b) / b * 100:+.1f}%"


def threshold_status(thresholds: list[dict[str, Any]], query: str) -> str:
    hits = [t for t in thresholds if t.get("query") == query]
    if not hits:
        return "N/A"
    return ", ".join(f"{t.get('threshold')}: {t.get('status')}" for t in hits)


def iteration_cache_pairs(measurement: dict[str, Any]) -> list[str] | None:
    """The hit/miss pair of every iteration, or None when none was measured."""
    cache = measurement.get("range_cache")
    if not isinstance(cache, dict):
        return None
    hits = cache.get("hits_per_iteration") or []
    misses = cache.get("misses_per_iteration") or []
    pairs = []
    for index in range(max(len(hits), len(misses))):
        hit = hits[index] if index < len(hits) else None
        miss = misses[index] if index < len(misses) else None
        pairs.append("?" if hit is None or miss is None else f"{hit}/{miss}")
    return pairs


def cache_totals_cell(measurement: dict[str, Any]) -> str:
    cache = measurement.get("range_cache")
    if not isinstance(cache, dict):
        return "N/A"
    cell = f"{esc(cache.get('total_hits'))}/{esc(cache.get('total_misses'))}"
    unmeasured = cache.get("unmeasured_iterations")
    if isinstance(unmeasured, int) and unmeasured > 0:
        cell += f" ({unmeasured} without counters)"
    return cell


def target_table(targets: list[dict[str, Any]]) -> str:
    rows = ["| Target | Status | Validation errors | Region | Datanode data home |", "| --- | --- | ---: | --- | --- |"]
    for target in targets:
        errors = len(target.get("validation_errors") or [])
        discovered = target.get("discovered") or {}
        if isinstance(discovered, list):
            region = ", ".join(str(item.get("region_id")) for item in discovered)
        else:
            region = discovered.get("region_id")
        rows.append(
            "| {name} | {status} {raw} | {errors} | {region} | `{data}` |".format(
                name=esc(target.get("name")),
                status=status_emoji(target.get("status")),
                raw=esc(target.get("status")),
                errors=errors,
                region=esc(region),
                data=esc(target.get("datanode_data_home") or target.get("data_dir")),
            )
        )
    return "\n".join(rows)


def comparison_table(targets: list[dict[str, Any]], thresholds: list[dict[str, Any]]) -> str:
    if len(targets) < 2:
        return "No base/candidate measurements found."
    base = measurement_map(targets[0])
    candidate = measurement_map(targets[1])
    names = sorted(set(base) | set(candidate))
    rows = [
        "| Query | Base median ms | Base p95 ms | Base hit/miss | Candidate median ms | Candidate p95 ms | Candidate hit/miss | Regression | Threshold |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for name in names:
        bm = base.get(name, {})
        cm = candidate.get(name, {})
        rows.append(
            "| {q} | {bm} | {bp} | {bc} | {cm} | {cp} | {cc} | {reg} | {th} |".format(
                q=esc(name),
                bm=fmt_ms(bm.get("latency_ms_median")),
                bp=fmt_ms(bm.get("latency_ms_p95")),
                bc=cache_totals_cell(bm),
                cm=fmt_ms(cm.get("latency_ms_median")),
                cp=fmt_ms(cm.get("latency_ms_p95")),
                cc=cache_totals_cell(cm),
                reg=regression_pct(bm.get("latency_ms_median"), cm.get("latency_ms_median")),
                th=esc(threshold_status(thresholds, name)),
            )
        )
    return "\n".join(rows)


def iteration_cache_table(targets: list[dict[str, Any]]) -> str:
    """Per-iteration range cache hits/misses of both targets, one row per target."""
    maps = [(target, measurement_map(target)) for target in targets]
    names = sorted({name for _, measurements in maps for name in measurements})
    rows = ["| Query | Target | hit/miss per iteration |", "| --- | --- | --- |"]
    for name in names:
        for target, measurements in maps:
            pairs = iteration_cache_pairs(measurements.get(name, {}))
            if pairs is None:
                continue
            rows.append(
                "| {q} | {t} | {pairs} |".format(
                    q=esc(name),
                    t=esc(target.get("name")),
                    pairs=" ".join(pairs),
                )
            )
    return "\n".join(rows) if len(rows) > 2 else ""


def otlp_comparison_table(targets: list[dict[str, Any]], thresholds: list[dict[str, Any]]) -> str:
    rows = [
        "| Target | Accepted spans | Table rows | Spans/s | Mean HTTP latency ms | Failures |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for target in targets:
        metrics = target.get("metrics") or {}
        visibility = target.get("visibility") or {}
        rows.append(
            "| {target} | {accepted} | {stored} | {rate} | {latency} | {failures} |".format(
                target=esc(target.get("name")),
                accepted=esc(metrics.get("accepted_spans")),
                stored=esc(visibility.get("observed_rows")),
                rate=fmt_ms(metrics.get("accepted_spans_per_second")),
                latency=fmt_ms(metrics.get("mean_http_latency_ms")),
                failures=esc(metrics.get("failure_count")),
            )
        )

    rows.extend(
        [
            "",
            "| Threshold | Scope | Actual | Limit | Status | Reason |",
            "| --- | --- | ---: | ---: | --- | --- |",
        ]
    )
    for threshold in thresholds:
        is_pct = "actual_pct" in threshold or "limit_pct" in threshold
        actual = fmt_pct(threshold.get("actual_pct")) if is_pct else esc(threshold.get("actual"))
        limit = fmt_pct(threshold.get("limit_pct")) if is_pct else esc(threshold.get("limit"))
        rows.append(
            "| {threshold} | {scope} | {actual} | {limit} | {status} {raw} | {reason} |".format(
                threshold=esc(threshold.get("threshold")),
                scope=esc(threshold.get("target") or "base vs candidate"),
                actual=actual,
                limit=limit,
                status=status_emoji(threshold.get("status")),
                raw=esc(threshold.get("status")),
                reason=esc(threshold.get("reason")),
            )
        )
    return "\n".join(rows)


def build_markdown(
    report: dict[str, Any],
    report_path: Path,
    run_url: str | None,
    case_name: str | None,
    base_ref: str | None,
    candidate_ref: str | None,
) -> str:
    status = report.get("status", "missing")
    case = report.get("case") or {}
    title_case = case_name or case.get("name") or report_path.name
    lines = [f"## {status_emoji(status)} Query regression report: `{esc(title_case)}`", ""]
    lines.append(f"- **Status:** `{esc(status)}`")
    lines.append(f"- **Case path:** `{esc(report.get('case_path'))}`")
    lines.append(f"- **Query mode:** `{esc(report.get('query_mode'))}`")
    if base_ref:
        lines.append(f"- **Base ref:** `{esc(base_ref)}`")
    if candidate_ref:
        lines.append(f"- **Candidate ref:** `{esc(candidate_ref)}`")
    if run_url:
        lines.append(f"- **Workflow run:** {run_url}")
    if report.get("error"):
        lines.append(f"- **Error:** `{esc(report.get('error'))}`")
    lines.append("- **Artifacts:** query-regression-work logs, fixture metadata, and JSON report are uploaded with this run.")

    targets = report.get("targets") or []
    lines.extend(["", "### Targets", "", target_table(targets)])
    if (report.get("scenario") or {}).get("kind") == "otlp_trace_load":
        lines.extend(
            ["", "### OTLP trace comparison", "", otlp_comparison_table(targets, report.get("thresholds") or [])]
        )
    else:
        lines.extend(["", "### Query comparison", "", comparison_table(targets, report.get("thresholds") or [])])
        per_iteration = iteration_cache_table(targets)
        if per_iteration:
            lines.extend(
                [
                    "",
                    "### Range cache per iteration",
                    "",
                    "`hit/miss` is the range result cache state the verbose plan reported for that "
                    "iteration; a mismatch between the two targets means they were not comparing the "
                    "same cache state.",
                    "",
                    per_iteration,
                ]
            )

    not_enforced = [t for t in report.get("thresholds") or [] if t.get("status") == "not_enforced"]
    if not_enforced:
        lines.extend(["", "### Not enforced thresholds", ""])
        for item in not_enforced:
            lines.append(f"- `{esc(item.get('query'))}` / `{esc(item.get('threshold'))}`: {esc(item.get('reason'))}")

    return "\n".join(lines) + "\n"


def build_combined_markdown(
    reports: list[tuple[Path, dict[str, Any]]],
    run_url: str | None,
    case_name: str | None,
    base_ref: str | None,
    candidate_ref: str | None,
) -> str:
    if len(reports) == 1:
        path, report = reports[0]
        return build_markdown(report, path, run_url, case_name, base_ref, candidate_ref)

    overall = "failed" if any(report.get("status") != "ok" for _, report in reports) else "ok"
    lines = [f"## {status_emoji(overall)} Query regression report: `{esc(case_name or 'multiple cases')}`", ""]
    lines.append(f"- **Status:** `{esc(overall)}`")
    if base_ref:
        lines.append(f"- **Base ref:** `{esc(base_ref)}`")
    if candidate_ref:
        lines.append(f"- **Candidate ref:** `{esc(candidate_ref)}`")
    if run_url:
        lines.append(f"- **Workflow run:** {run_url}")
    lines.append("- **Artifacts:** query-regression-work logs, fixture metadata, and JSON reports are uploaded with this run.")

    lines.extend(["", "### Cases", "", "| Case | Status | Report |", "| --- | --- | --- |"])
    for path, report in reports:
        case = report.get("case") or {}
        name = case.get("name") or path.parent.name
        status = report.get("status", "missing")
        lines.append(f"| `{esc(name)}` | {status_emoji(status)} `{esc(status)}` | `{esc(path)}` |")

    for path, report in reports:
        case = report.get("case") or {}
        name = case.get("name") or path.parent.name
        lines.extend(["", "---", ""])
        lines.append(build_markdown(report, path, None, name, None, None).rstrip())
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", required=True, type=Path, action="append")
    parser.add_argument("--run-url")
    parser.add_argument("--case-name")
    parser.add_argument("--base-ref")
    parser.add_argument("--candidate-ref")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    reports = []
    for report_path in args.report:
        if report_path.exists():
            report = json.loads(report_path.read_text())
        else:
            report = {"status": "failed", "error": f"report not found: {report_path}", "targets": []}
        reports.append((report_path, report))
    markdown = build_combined_markdown(
        reports,
        args.run_url,
        args.case_name,
        args.base_ref,
        args.candidate_ref,
    )
    if args.output:
        args.output.write_text(markdown)
    else:
        print(markdown, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
