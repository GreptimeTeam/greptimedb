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

"""Run metric table CREATE against an older metasrv and current datanodes."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("legacy_greptime", type=Path, help="Older greptime executable")
    parser.add_argument("current_bins", type=Path, help="Directory with both current binaries")
    args = parser.parse_args()
    legacy = args.legacy_greptime.resolve()
    current = args.current_bins.resolve() / "greptime"
    runner = current.with_name("sqlness-runner")
    for binary in (legacy, current, runner):
        if not binary.is_file() or not os.access(binary, os.X_OK):
            parser.error(f"Expected an executable at {binary}")
    if legacy.samefile(current):
        parser.error("Use separate legacy and current binaries")

    repo = Path(__file__).resolve().parents[4]
    case = repo / "tests/cases/standalone/common/create/create_metric_table.sql"
    expected = case.with_suffix(".result").read_text(encoding="utf-8")
    for column in ("val", "host"):
        diagnostic = f"Column '{column}' type mismatch:"
        specific = f"Error: 1011(SchemaTypeMismatch), {diagnostic}"
        if expected.count(specific) != 1:
            parser.error(f"Expected one schema mismatch for {column} in the SQLness snapshot")
        expected = expected.replace(specific, f"Error: 1004(InvalidArguments), {diagnostic}", 1)

    with TemporaryDirectory(prefix="schema-type-mismatch-") as temp:
        work = Path(temp)
        cases = work / "cases"
        distributed = cases / "distributed"
        distributed.mkdir(parents=True)
        shutil.copyfile(case, distributed / case.name)
        (distributed / case.with_suffix(".result").name).write_text(expected, encoding="utf-8")

        launcher = work / "greptime"
        # SQLness runs the binary with a log option followed by "<role> start".
        launcher.write_text(
            '#!/bin/sh\n'
            'if [ "${2:-}" = metasrv ] && [ "${3:-}" = start ]; then\n'
            '    exec "$GREPTIME_COMPAT_LEGACY_METASRV" "$@"\n'
            'fi\n'
            'exec "$GREPTIME_COMPAT_CURRENT" "$@"\n',
            encoding="utf-8",
        )
        launcher.chmod(0o755)
        result = subprocess.run(
            [
                str(runner),
                "bare",
                "--bins-dir",
                str(work),
                "--case-dir",
                str(cases),
                "-t",
                "create_metric_table",
            ],
            cwd=repo,
            env=dict(
                os.environ,
                GREPTIME_COMPAT_LEGACY_METASRV=str(legacy),
                GREPTIME_COMPAT_CURRENT=str(current),
            ),
            check=False,
        )
        return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
