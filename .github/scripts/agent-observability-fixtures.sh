#!/usr/bin/env bash
# Run from the pinned fixture checkout. Keep extra evidence outside the three-target report.
set -euo pipefail

fixtures=$ARTIFACT_ROOT-fixtures
corpus=$fixtures/es
mkdir "$fixtures"
git rev-parse HEAD > "$fixtures/o11ybench-ref.txt"
pull="$(dirname "$0")/pull-benchmark-image.sh"

ensure_image() {
    docker image inspect "$1" >/dev/null 2>&1 || bash "$pull" "$1"
}

es=(python3 scripts/run_logbench_agent_observability_elasticsearch_smoke.py
    --output-root "$fixtures/es" --port 19272 --measure
    --container-name "o11ybench-elasticsearch-$OWNER")
"${es[@]}" > "$fixtures/es-plan.json"
ensure_image "$(jq -er .image "$fixtures/es-plan.json")"
"${es[@]}" --execute
# The runtime summary names a container path. Bind Loki to the byte-identical host copy.
cmp "$ARTIFACT_ROOT/corpus/agent_observations.jsonl" "$corpus/observations.jsonl"

# Use the exact startup arguments checked by the Loki loader.
workload=$PWD/workloads/logbench-agent-observability
identity=$workload/targets/loki-3.5.json
name=$OWNER-loki
volume=$name-data
port=19653
endpoint=http://127.0.0.1:$port
jq -er --arg name "$name" --arg volume "$volume" --arg port "$port" --arg root "$PWD" '
    .config.repository_path as $config | .startup.ordered_inputs[] |
    sub("<container_name>"; $name) | sub("<data_volume_name>"; $volume) |
    sub("<host_port>"; $port) | sub("<absolute_config_path>"; $root + "/" + $config)
' "$identity" > "$fixtures/loki-startup.txt"
mapfile -t startup < "$fixtures/loki-startup.txt"
common=(--dataset agentobs-s --endpoint "$endpoint" --profile-summary "$corpus/summary.json"
    --evidence "$corpus/evidence.json" --schema "$workload/schema.json")
load=(python3 scripts/load_agent_observations_loki.py "${common[@]}"
    --data "$corpus/observations.jsonl" --output "$fixtures/load.json"
    --transcript-output "$fixtures/load.jsonl" --target-metadata-output "$fixtures/target.json")
for arg in "${startup[@]}"; do load+=("--startup-input=$arg"); done
query=(python3 scripts/log_query_bench_agent_observations_loki.py "${common[@]}"
    --loader-transcript "$fixtures/load.jsonl" --target-metadata "$fixtures/target.json"
    --request-timeout-seconds 30 --output "$fixtures/loki.json" --measure)
"${load[@]}" --dry-run > "$fixtures/load-plan.json"
"${query[@]}" --dry-run > "$fixtures/loki-plan.json"
ensure_image "$(jq -er .image.immutable_ref "$identity")"

if docker container inspect "$name" >/dev/null 2>&1 || docker volume inspect "$volume" >/dev/null 2>&1; then
    echo "Refusing to reuse $name or $volume" >&2
    exit 1
fi
(
    cleanup() {
        docker rm -f "$name"
        docker volume rm "$volume"
    }
    trap cleanup EXIT
    docker "${startup[@]}"
    curl -fsS --retry 45 --retry-delay 1 --retry-all-errors --max-time 5 "$endpoint/ready"
    "${load[@]}" > "$fixtures/load-output.json"
    "${query[@]}"
)

python3 scripts/build_query_performance_report.py --agent "$ARTIFACT_ROOT" --agent-fixtures "$fixtures" \
    --output "$ARTIFACT_ROOT-five.html" --json-output "$ARTIFACT_ROOT-five.json"
