#!/usr/bin/env bash
# Checks WritePipeline.tla under every *.cfg next to it and compares each result with
# the cfg's `\* expect:` line: `pass`, or the name of the property that must fail.
# Usage: run.sh [cfg ...]   (default: every cfg)
# Each run keeps TLC's output for every config, traces included, in its own directory
# under $cache/runs/, and prints that directory.

set -uo pipefail

dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
version=1.7.4
sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
cache="${XDG_CACHE_HOME:-$HOME/.cache}/greptimedb/tla"
jar="$cache/tla2tools-$version.jar"

fail() { echo "FAIL: $*"; exit 1; }
hash_of() {
    if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

command -v java >/dev/null || fail "java (11 or later) is not on PATH"
mkdir -p "$cache/runs" || fail "cannot create $cache"
if [[ ! -f "$jar" ]] || [[ "$(hash_of "$jar")" != "$sha256" ]]; then
    tmp="$(mktemp "$cache/tla2tools.XXXXXX")" || fail "cannot create a file in $cache"
    curl -fsSL -o "$tmp" "https://github.com/tlaplus/tlaplus/releases/download/v$version/tla2tools.jar" \
        || { rm -f "$tmp"; fail "cannot download tla2tools.jar v$version"; }
    [[ "$(hash_of "$tmp")" == "$sha256" ]] || { rm -f "$tmp"; fail "tla2tools.jar does not match sha256 $sha256"; }
    mv -f "$tmp" "$jar" || fail "cannot install $jar"
fi

run="$(mktemp -d "$cache/runs/$(date +%Y%m%d-%H%M%S)-XXXXXX")" || fail "cannot create a run directory"
trap 'rm -rf "$run/states"' EXIT
cp "$dir/WritePipeline.tla" "$run/" || fail "cannot copy WritePipeline.tla"

if [[ $# -gt 0 ]]; then cfgs=("$@"); else cfgs=("$dir"/*.cfg); fi
failures=0
start=$SECONDS
for i in "${!cfgs[@]}"; do
    cfg="${cfgs[$i]}"
    name="$i-$(basename "$cfg" .cfg)"
    expect="" outcome=error prop="" states=""
    if [[ -r "$cfg" ]] && tr -d '\r' <"$cfg" >"$run/$name.cfg"; then
        # Exactly one `\* expect:` line holding one token; anything else leaves expect empty.
        if [[ "$(grep -c '^\\\* expect:' "$run/$name.cfg")" -eq 1 ]]; then
            expect="$(sed -n 's/^\\\* expect:[[:blank:]]*\([^[:blank:]]\{1,\}\)[[:blank:]]*$/\1/p' "$run/$name.cfg")"
        fi
        (cd "$run" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers 1 -deadlock \
            -metadir "$run/states/$name" -config "$name.cfg" WritePipeline.tla >"$name.out" 2>&1)
        status=$?
        out="$run/$name.out"
        # Names listed after PROPERTY or PROPERTIES, up to the next cfg keyword.
        # Replace (* ... *) block comments, nested or spanning lines, with a space and drop \* line
        # comments, as TLC does, outside "..." strings.
        props="$(awk '
            {
                out = ""
                for (i = 1; i <= length($0); i++) {
                    two = substr($0, i, 2)
                    if (instr) {
                        out = out substr($0, i, 1)
                        if (two ~ /^\\./) { out = out substr($0, i + 1, 1); i++ }
                        else if (substr($0, i, 1) == "\"") instr = 0
                    }
                    else if (depth == 0 && substr($0, i, 1) == "\"") { instr = 1; out = out "\"" }
                    else if (two == "(*") { if (depth == 0) out = out " "; depth++; i++ }
                    else if (depth > 0 && two == "*)") { depth--; i++ }
                    else if (depth == 0 && two == "\\*") break
                    else if (depth == 0) out = out substr($0, i, 1)
                }
                print out
            }' "$run/$name.cfg" | tr -s ' \t' '\n\n' | awk '
            /^(PROPERTY|PROPERTIES)$/ { on = 1; next }
            /^(SPECIFICATION|INIT|NEXT|INVARIANTS?|CONSTANTS?|CONSTRAINTS?|ACTION_CONSTRAINTS?|SYMMETRY|VIEW|CHECK_DEADLOCK|POSTCONDITION|ALIAS)$/ { on = 0 }
            on && NF')"
        # outcome is pass, violated (with the property in prop) or error.
        if [[ $status -eq 0 ]] && grep -q "^Model checking completed. No error has been found." "$out"; then
            outcome=pass
        elif [[ $status -eq 12 ]]; then
            prop="$(sed -n 's/^Error: Invariant \([A-Za-z0-9_]*\) is violated\( by the initial state\)\{0,1\}[.:].*/\1/p' "$out" | head -1)"
        elif [[ $status -eq 13 ]] && grep -q "^Error: Temporal properties were violated." "$out" \
            && [[ "$props" =~ ^[A-Za-z0-9_]+$ ]]; then
            prop="$props"
        fi
        [[ $outcome == pass || -z "$prop" ]] || outcome=violated
        states="$(grep -o '[0-9,]* distinct states found' "$out" | tail -1)"
    fi
    case $outcome in pass) actual="no violation" ;; violated) actual="$prop" ;; *) actual="TLC error" ;; esac
    if [[ $expect == pass && $outcome == pass ]] \
        || [[ $expect != pass && $outcome == violated && "$prop" == "$expect" ]]; then
        verdict=ok
    else
        verdict=MISMATCH; failures=$((failures + 1))
    fi
    printf '%-20s expect %-26s actual %-26s %-8s (%s)\n' \
        "$(basename "$cfg" .cfg)" "${expect:-?}" "$actual" "$verdict" "$states"
done

echo "TLC output: $run"
if [[ $failures -eq 0 ]]; then
    echo "PASS: ${#cfgs[@]} configs as expected in $((SECONDS - start))s"
else
    fail "$failures of ${#cfgs[@]} configs not as expected in $((SECONDS - start))s"
fi
