#!/usr/bin/env bash
# Checks WritePipeline.tla under every *.cfg next to it and compares each result with
# the cfg's `\* expect:` line: `pass`, or the name of the property that must fail.
# Usage: run.sh [cfg ...]   (default: every cfg)
# TLC's output for each config, with any counterexample, is kept in $cache/out/<cfg>.out.

set -euo pipefail

dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
version=1.7.4
sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
cache="${XDG_CACHE_HOME:-$HOME/.cache}/greptimedb/tla"
jar="$cache/tla2tools-$version.jar"

hash_of() {
    if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

command -v java >/dev/null || { echo "FAIL: java (11 or later) is not on PATH"; exit 1; }
if [[ ! -f "$jar" ]] || [[ "$(hash_of "$jar")" != "$sha256" ]]; then
    mkdir -p "$cache"
    curl -fsSL -o "$jar.tmp" \
        "https://github.com/tlaplus/tlaplus/releases/download/v$version/tla2tools.jar"
    if [[ "$(hash_of "$jar.tmp")" != "$sha256" ]]; then
        rm -f "$jar.tmp"
        echo "FAIL: tla2tools.jar does not match sha256 $sha256"
        exit 1
    fi
    mv "$jar.tmp" "$jar"
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
cp "$dir/WritePipeline.tla" "$work/"
mkdir -p "$cache/out"

if [[ $# -gt 0 ]]; then cfgs=("$@"); else cfgs=("$dir"/*.cfg); fi
failures=0
start=$SECONDS
for cfg in "${cfgs[@]}"; do
    name="$(basename "$cfg" .cfg)"
    expect="$(sed -n 's/^\\\* expect: *//p' "$cfg")"
    cp "$cfg" "$work/$name.cfg"
    out="$cache/out/$name.out"
    (cd "$work" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers 1 -deadlock \
        -metadir "$work/states-$name" -config "$name.cfg" WritePipeline.tla >"$out" 2>&1) || true
    if grep -q "Model checking completed. No error has been found." "$out"; then
        actual=pass
    elif grep -q "is violated" "$out"; then
        actual="$(sed -n 's/^Error: Invariant \([A-Za-z]*\) is violated.*/\1/p' "$out" | head -1)"
    elif grep -q "Temporal properties were violated" "$out"; then
        actual="$(sed -n 's/^PROPERTY *//p' "$cfg")"
    else
        actual=error
    fi
    states="$(grep -o '[0-9,]* distinct states found' "$out" | tail -1 || true)"
    if [[ "$actual" == "$expect" ]]; then verdict=ok; else verdict=MISMATCH; failures=$((failures + 1)); fi
    printf '%-20s expect %-26s actual %-26s %-8s (%s)\n' "$name" "$expect" "$actual" "$verdict" "$states"
    if [[ "$verdict" != ok ]]; then echo "  TLC output: $out"; fi
done

if [[ $failures -eq 0 ]]; then
    echo "PASS: ${#cfgs[@]} configs as expected in $((SECONDS - start))s"
else
    echo "FAIL: $failures of ${#cfgs[@]} configs not as expected in $((SECONDS - start))s"
    exit 1
fi
