#!/usr/bin/env bash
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

# Build GreptimeDB with selective ThinLTO, tiered codegen, and cached rust-lld linking.
# Usage:
#   ./scripts/build/build-tiered.sh [--profile nightly] [cargo build args...]
#   GREPTIME_SELECTIVE_LTO=0 ./scripts/build/build-tiered.sh --release -p cmd --bin greptime

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TARGET_DIR="${CARGO_TARGET_DIR:-${REPO_ROOT}/target}"
WRAPPER_SRC="${REPO_ROOT}/scripts/build/rustc_wrapper.rs"
WRAPPER_BIN="${TARGET_DIR}/greptime-rustc-wrapper"

mkdir -p "${TARGET_DIR}"
if [[ ! -x "${WRAPPER_BIN}" || "${WRAPPER_SRC}" -nt "${WRAPPER_BIN}" ]]; then
    rustc --edition 2024 -O "${WRAPPER_SRC}" -o "${WRAPPER_BIN}"
fi

# Auto-discover rustc's bundled ld.lld so linker-plugin-lto works without system lld.
if [[ -z "${GREPTIME_LLD_PATH:-}" ]]; then
    SYSROOT="$(rustc --print sysroot)"
    HOST_TRIPLE="$(rustc -vV | awk '/^host:/ {print $2}')"
    BUNDLED_LLD="${SYSROOT}/lib/rustlib/${HOST_TRIPLE}/bin/gcc-ld/ld.lld"
    if [[ -x "${BUNDLED_LLD}" ]]; then
        export GREPTIME_LLD_PATH="${BUNDLED_LLD}"
    fi
fi

export RUSTC_WRAPPER="${WRAPPER_BIN}"
export GREPTIME_TIERED_BUILD=1
export GREPTIME_THINLTO_CACHE_DIR="${GREPTIME_THINLTO_CACHE_DIR:-${TARGET_DIR}/thinlto-cache}"
export GREPTIME_THINLTO_JOBS="${GREPTIME_THINLTO_JOBS:-$(nproc 2>/dev/null || echo 8)}"

if [[ $# -eq 0 ]]; then
    exec cargo build --profile nightly -p cmd --bin greptime --locked
else
    exec cargo build "$@"
fi
