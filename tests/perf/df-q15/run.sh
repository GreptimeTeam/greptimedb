#!/usr/bin/env bash
# DataFusion ClickBench q15: build the pinned source twice (TLS accounting, then
# manual.patch) and hand both binaries to measure.py. One isolated run on a
# disposable runner; nothing here caches or cleans up between runs.
set -euo pipefail

readonly DOWNLOAD_ROOT="https://datasets.clickhouse.com/hits_compatible/athena_partitioned"
readonly DATAFUSION_COMMIT="2fe78d5adce70f906e9c3f7310b0cc6f7cbb5dfd"
readonly DATAFUSION_ARCHIVE="https://codeload.github.com/apache/datafusion/tar.gz/${DATAFUSION_COMMIT}"
readonly TOOLCHAIN="1.99.1"
readonly MBX_ARCHIVE="https://github.com/jdx/mr-boxington/releases/download/v1.31.0/mbx-x86_64-unknown-linux-gnu.tar.gz"
readonly MBX_SHA256="f692bf576fdcf0d9e98e0f2b2bd6fb6236c452556646b9b782feeb244f388f4d"
readonly PROFILE="release-nonlto"
readonly SQL_SUBPATH="benchmarks/queries/clickbench/extended/q15.sql"

[[ $# -eq 2 ]] || { echo "usage: $0 <work-dir> <results-dir>" >&2; exit 2; }
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
patch_file="${script_dir}/manual.patch"
measure_py="${script_dir}/measure.py"
mkdir -p "$1" "$2/logs"
work_dir="$(cd "$1" && pwd)"
results_dir="$(cd "$2" && pwd)"
src_dir="${work_dir}/src"
data_dir="${work_dir}/input"
bin_dir="${work_dir}/bin"
log_dir="${results_dir}/logs"

export CARGO_TARGET_DIR="${work_dir}/target"
export CARGO_BUILD_JOBS=2
export CARGO_INCREMENTAL=0
export MBX_CACHE_DIR="${work_dir}/mbx-cache"
export MBX_TARGET_LANES=0
export RUSTUP_HOME="${work_dir}/rustup"
export RUSTUP_TOOLCHAIN="${TOOLCHAIN}"
export RUSTUP_AUTO_INSTALL=0

log() { printf '[df-q15 %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() { printf '[df-q15] ERROR: %s\n' "$*" >&2; exit 1; }
fetch() { curl --fail --location --silent --show-error --retry 5 --retry-delay 5 --retry-all-errors --output "$2" "$1"; }

fetch_partition() {
  local out="$2/hits_$3.parquet"
  curl --fail --location --silent --show-error --retry 5 --retry-delay 5 \
    --retry-all-errors --output "${out}" "$1/hits_$3.parquet" || return 1
  [[ "$(head -c 4 "${out}")" == "PAR1" && "$(tail -c 4 "${out}")" == "PAR1" ]]
}

build() {
  local variant="$1"
  (
    cd "${src_dir}"
    MBX_STATS_REPORT="${results_dir}/mbx-stats-${variant}.json" \
      mbx build --locked --profile "${PROFILE}" -p datafusion-benchmarks --bin group_memory
  ) 2>&1 | tee "${log_dir}/build-${variant}.log"
  cp "${CARGO_TARGET_DIR}/${PROFILE}/group_memory" "${bin_dir}/${variant}.bin"
  log "built ${bin_dir}/${variant}.bin"
}

rustup toolchain install "${TOOLCHAIN}" --profile minimal --no-self-update
toolchain_bin="$(dirname "$(rustup which --toolchain "${TOOLCHAIN}" cargo)")"
export PATH="${toolchain_bin}:${PATH}"

mkdir -p "${work_dir}/tools"
fetch "${MBX_ARCHIVE}" "${work_dir}/mbx.tar.gz"
printf '%s  %s\n' "${MBX_SHA256}" "${work_dir}/mbx.tar.gz" | sha256sum --check --strict -
tar -xzf "${work_dir}/mbx.tar.gz" -C "${work_dir}/tools"
export PATH="${work_dir}/tools:${PATH}"

fetch "${DATAFUSION_ARCHIVE}" "${work_dir}/datafusion.tar.gz"
mkdir "${src_dir}"
tar -xzf "${work_dir}/datafusion.tar.gz" --strip-components=1 -C "${src_dir}"
# git apply resolves paths against the enclosing repository prefix, and the
# extracted tree lives under the runner checkout, so give it its own root.
git init -q "${src_dir}"
[[ -f "${src_dir}/${SQL_SUBPATH}" ]] || die "missing ${SQL_SUBPATH} in ${DATAFUSION_COMMIT}"
(cd "${src_dir}" && git apply -p1 --check "${patch_file}")

mkdir "${data_dir}"
export -f fetch_partition
seq 0 99 | xargs -P 8 -n 1 bash -c 'fetch_partition "$@"' _ "${DOWNLOAD_ROOT}" "${data_dir}"
[[ "$(find "${data_dir}" -name 'hits_*.parquet' | wc -l)" == 100 ]] || die "dataset: incomplete"

mkdir "${bin_dir}"
build tls
log "patch: git apply -p1 ${patch_file}"
(
  cd "${src_dir}"
  git apply -p1 "${patch_file}"
  git apply -p1 --reverse --check "${patch_file}"
) 2>&1 | tee "${log_dir}/apply-manual-patch.log"
build manual
if cmp -s "${bin_dir}/tls.bin" "${bin_dir}/manual.bin"; then
  die "tls.bin and manual.bin are identical; manual.patch had no effect"
fi

{
  printf 'datafusion_commit=%s\n' "${DATAFUSION_COMMIT}"
  uname -a
  printf 'cargo=%s rustc=%s mbx=%s python=%s\n' "$(cargo --version)" "$(rustc --version)" \
    "$(mbx --version)" "$(python3 --version)"
  sha256sum "${bin_dir}/tls.bin" "${bin_dir}/manual.bin"
} >"${results_dir}/versions.txt" 2>&1

PYTHONUNBUFFERED=1 python3 "${measure_py}" \
  "${bin_dir}" "${data_dir}" "${src_dir}/${SQL_SUBPATH}" "${results_dir}" \
  2>&1 | tee "${log_dir}/measure.log"
log "done"
