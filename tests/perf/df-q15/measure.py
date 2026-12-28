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

"""Paired tls-vs-manual timing of the DataFusion group_memory q15 workload.

usage: measure.py <binary-dir> <input-dir> <absolute sql path> <absolute results dir>

<binary-dir> holds tls.bin and manual.bin; a sample is one fresh process with a
warmup plus a phase=measure elapsed_ns from planning through collect. Both arms
are verified first, then ROUNDS paired rounds alternate order.
"""

import json, os, re, statistics, subprocess, sys, time
from pathlib import Path

PARTITIONS, ROUNDS, ARMS = 8, 8, ("tls", "manual")
SOURCE_ROWS, GROUPED_ROWS = 99_997_497, 17_630_976
NODE = re.compile(r"^node path=(\S+) name=(\w+) output_rows=Some\((\d+)\) ")
SPILL = re.compile(r"spill_(?:count|rows|bytes)(?:\{[^}]*\})?=(?:Some\()?([0-9.]+)\)?")
FORMATTED = re.compile(r"^[1-9]\d*(?:\.\d+)? [KMG]$")
RESULT = re.compile(r'^result_rows=1\nresult_column index=0 name="max\(c\)" type=Float64'
                    r'\nresult_value row=0 column=0 value="10344973\.33333333[24]"$', re.M)
USAGE = "usage: measure.py <binary-dir> <input-dir> <absolute sql path> <absolute results dir>"

def need(ok, message):
    return [] if ok else [message]

def validate(text, verify):
    """Return (problems, elapsed_ns, physical_plan) for one invocation."""
    lines, problems = text.splitlines(), []
    first = lines.index("physical_plan:") if "physical_plan:" in lines else len(lines)
    end = next((i for i in range(first, len(lines)) if not lines[i].strip()), len(lines))
    plan = "\n".join(lines[first:end]) or None
    problems += need(plan, "missing physical_plan: block")
    problems += [f"phase {phase} status={status}" for phase, status
                 in re.findall(r"^phase=(\w+) status=(\w+)$", text, re.M) if status != "ok"]
    for phase in ("verify",) if verify else ("warmup", "measure"):
        problems += need(re.search(rf"^phase={phase} status=ok$", text, re.M),
                         f"missing phase={phase} status=ok")
    for zero in (r"pool_reserved_after_bytes=0$", r"pool_reserved_after_shutdown_bytes=0$"):
        problems += need(re.search(zero, text, re.M), f"pool not zero: {zero.split('=')[0]}")
    problems += [f"spill: {hit[0]}" for hit in SPILL.finditer(text) if hit[1] != "0"]
    counts = {node[2]: int(node[3]) for node in map(NODE.match, lines) if node}
    for what, name, rows in (("source", "DataSourceExec", SOURCE_ROWS),
                             ("grouped", "ProjectionExec", GROUPED_ROWS)):
        problems += need(counts.get(name) == rows, f"{what} rows {counts.get(name)} != {rows}")
    problems += need(RESULT.search(text), "result not one max(c) Float64 10344973.333333332|334")

    if verify:
        exprs = [line for line in lines if line.startswith("aggregate_expr ")
                 and 'function="covar_samp"' in line]
        metrics = next((line for line in lines if line.strip().startswith(
            "AggregateExec: mode=FinalPartitioned") and "metrics=[" in line), "")
        labels = dict(re.findall(r"output_rows\{partition=(\d+)\}=([^,\]]+)", metrics))
        problems += need(exprs and all("groups_accumulator_supported=false" in line
                                       for line in exprs),
                         "covar_samp missing or native, want the non-native aggregate")
        problems += need(sorted(map(int, labels)) == list(range(PARTITIONS)),
                         f"grouped partition labels {sorted(labels)}")
        problems += [f"partition {part} output_rows={value.strip()!r} not formatted"
                     for part, value in labels.items() if not FORMATTED.match(value.strip())]

    elapsed = None if verify else re.search(r"^phase=measure elapsed_ns=([1-9]\d*)$", text, re.M)
    problems += need(elapsed or verify, f"elapsed_ns={elapsed[1] if elapsed else 'missing'}")
    return problems, int(elapsed[1]) if elapsed else None, plan

def invoke(label, binary, paths, out_dir, verify):
    cmd = [str(binary), *paths, "--partitions", str(PARTITIONS), *(["--verify"] if verify else [])]
    started, done = time.monotonic(), subprocess.run(cmd, capture_output=True, text=True)
    for suffix in ("stdout", "stderr"):
        (out_dir / f"{label}.{suffix}.log").write_text(getattr(done, suffix), encoding="utf-8")
    return {"label": label, "cmd": cmd, "rc": done.returncode,
            "wall_s": round(time.monotonic() - started, 3),
            "stdout": str(out_dir / f"{label}.stdout.log"),
            "stderr": str(out_dir / f"{label}.stderr.log")}, done.stdout

def main(argv):
    if len(argv) != 5:
        sys.exit(USAGE)
    binary_dir, input_dir, sql, out_dir = (Path(arg).resolve() for arg in argv[1:])
    binaries = {arm: binary_dir / f"{arm}.bin" for arm in ARMS}
    broken = [path.name for path in binaries.values()
              if not path.is_file() or not os.access(path, os.X_OK)]
    if broken:
        sys.exit(f"measure: not an executable file: {', '.join(broken)}")
    out_dir.mkdir(parents=True, exist_ok=True)
    jobs = [(f"verify-p{PARTITIONS}-{arm}", arm, None, True) for arm in ARMS] + [
        (f"timed-r{rnd:02d}-p{PARTITIONS}-{arm}", arm, rnd, False)
        for rnd in range(ROUNDS) for arm in (ARMS if rnd % 2 == 0 else ARMS[::-1])]
    samples, plan = [], None
    for number, (label, arm, rnd, verify) in enumerate(jobs, 1):
        entry, stdout = invoke(label, binaries[arm], [str(input_dir), str(sql)], out_dir, verify)
        problems, entry["elapsed_ns"], block = validate(stdout, verify)
        problems += need(entry["rc"] == 0, f"rc={entry['rc']}")
        problems += need(plan in (None, block), "physical_plan differs from the first invocation")
        plan = plan or block
        entry.update(arm=arm, round=rnd, verify=verify, problems=problems)
        print(f"[{number}/{len(jobs)}] {label} rc={entry['rc']} wall={entry['wall_s']}s"
              f" elapsed_ns={entry['elapsed_ns']}", flush=True)
        if problems:
            sys.exit(f"measure: {label}: {problems}\nraw logs in {out_dir}")
        samples.append(entry)

    raw = {arm: [s["elapsed_ns"] for s in samples if s["arm"] == arm and s["round"] is not None]
           for arm in ARMS}
    paired = [100.0 * tls / manual for tls, manual in zip(raw["tls"], raw["manual"])]
    wins = sum(1 for tls, manual in zip(raw["tls"], raw["manual"]) if tls < manual)
    stats = {arm: dict(elapsed_ns=v, median=statistics.median(v), min=min(v), max=max(v))
             for arm, v in raw.items()}
    checks = [f"{len(samples)} invocations: rc=0, every phase status ok, {SOURCE_ROWS} source "
              f"rows, {GROUPED_ROWS} grouped rows, no spill, pool 0; covar_samp non-native in "
              "verify; 8 formatted grouped partition labels; one max(c) Float64 row; same plan"]
    job = {"binary_dir": str(binary_dir), "input_dir": str(input_dir), "sql": str(sql),
           "partitions": PARTITIONS, "rounds": ROUNDS, "stats": stats, "paired_percent": paired,
           "paired_median_percent": statistics.median(paired), "tls_wins": wins,
           "paired_min_percent": min(paired), "paired_max_percent": max(paired),
           "checks": checks, "physical_plan": plan, "samples": samples}
    summary = "\n".join([
        "# df-q15 group_memory: tls vs manual", "",
        f"- `{binary_dir}` (tls.bin, manual.bin), input `{input_dir}`, sql `{sql}`",
        f"- partitions {PARTITIONS}, {ROUNDS} alternating paired rounds, fresh process per sample "
        f"(1 warmup + phase=measure), physical_plan identical in all {len(samples)}",
        "", "| arm | median / min / max | raw elapsed_ns |", "| --- | --- | --- |",
        *[f"| {arm} | {row['median'] / 1e9:.3f} / {row['min'] / 1e9:.3f} / "
          f"{row['max'] / 1e9:.3f} s | {' '.join(map(str, row['elapsed_ns']))} |"
          for arm, row in stats.items()], "",
        f"paired tls/manual: median {statistics.median(paired):.2f}% min {min(paired):.2f}% "
        f"max {max(paired):.2f}%, tls wins {wins}/{ROUNDS} rounds", "", "## checks", "",
        *[f"- {check}" for check in checks], ""])
    (out_dir / "results.json").write_text(json.dumps(job, indent=2) + "\n", encoding="utf-8")
    (out_dir / "summary.md").write_text(summary, encoding="utf-8")
    with open(os.environ.get("GITHUB_STEP_SUMMARY") or os.devnull, "a", encoding="utf-8") as sink:
        sink.write(summary)
    print(summary, flush=True)
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv))
