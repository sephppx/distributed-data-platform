#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo "Usage: $0 {uniform|zipf|cache_2mb|cache_5mb|cache_10mb|policy_lru|policy_random|ttl_30s|ttl_300s|ttl_900s} [--smoke]" >&2
    exit 2
}
[[ $# -ge 1 && $# -le 2 ]] || usage
scenario="$1"
mode="${2:-}"
[[ -z "$mode" || "$mode" == "--smoke" ]] || usage

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
compose=(docker compose -f "$ROOT/compose.cache.yml")
export REDIS_MEMORY=10mb REDIS_POLICY=allkeys-lru TTL_SECONDS=300
export EXPERIMENTO_CACHE=false CACHE_PADDING_BYTES=0 SOCCERWAY_OFFLINE=true
n=1000
distribution=uniforme
name="$scenario"
case "$scenario" in
    uniform) name=uniforme ;;
    zipf) distribution=zipf ;;
    cache_2mb|cache_5mb|cache_10mb) REDIS_MEMORY="${scenario#cache_}" ;;
    policy_lru) REDIS_MEMORY=2mb; name=politica_lru ;;
    policy_random) REDIS_MEMORY=2mb; REDIS_POLICY=allkeys-random; name=politica_random ;;
    ttl_30s|ttl_300s|ttl_900s)
        REDIS_MEMORY=2mb
        TTL_SECONDS="${scenario#ttl_}"
        TTL_SECONDS="${TTL_SECONDS%s}"
        ;;
    *) usage ;;
esac
case "$scenario" in
    cache_*|policy_*|ttl_*)
        EXPERIMENTO_CACHE=true
        CACHE_PADDING_BYTES=5000
        n=10000
        csv="$name.csv"
        ;;
    *) csv="${name}_consultas.csv" ;;
esac
if [[ "$mode" == "--smoke" ]]; then n=30; fi

mkdir -p "$ROOT/runtime/cache/runs" "$ROOT/runtime/cache/data"
export CACHE_DATA_DIR
CACHE_DATA_DIR="$(mktemp -d "$ROOT/runtime/cache/runs/${scenario}.XXXXXX")"
metrics=http://127.0.0.1:9000
cache=http://127.0.0.1:8000
http() { curl -fsS --max-time 10 "$@"; }
wait_for() {
    local url="$1" i
    for ((i=1; i<=60; i++)); do
        if http "$url" >/dev/null 2>&1; then return 0; fi
        sleep 2
    done
    echo "Service did not become ready: $url" >&2
    return 1
}
redis_cli() { "${compose[@]}" exec -T redis redis-cli --raw "$@"; }

printf 'Scenario: %s\nMode: %s\nRedis: %s\nPolicy: %s\nTTL: %s\nDistribution: %s\nQueries: %s\nPadding: %s\nSeed: 42\nArrival rate: 20\nOffline: true\n' \
    "$scenario" "${mode:-full}" "$REDIS_MEMORY" "$REDIS_POLICY" "$TTL_SECONDS" \
    "$distribution" "$n" "$CACHE_PADDING_BYTES" | tee "$CACHE_DATA_DIR/config.txt"
echo "Run directory: $CACHE_DATA_DIR"

# Only this Compose project's cache stack is affected. Do not run concurrently.
"${compose[@]}" stop traffic-generator
"${compose[@]}" up -d --build --force-recreate redis source-api cache-api metrics-api
wait_for "$metrics/health"
# Remove cached objects from previous experiments.
redis_cli FLUSHALL | grep -qx OK
wait_for "$cache/consulta?tipo=Q5"
# Verify that the API actually applies the requested padding before the run.
http "$cache/consulta?tipo=Q5" | python3 -c '
import json, sys
r = json.load(sys.stdin)
assert r["cache"] in ("hit", "miss"), r
assert len(r["data"].get("_padding_experimento", "")) == int(sys.argv[1]), "Unexpected cache padding"
print("Cache padding verified.")
' "$CACHE_PADDING_BYTES"

# Clear the dedicated Redis instance and reset the warm-up counters.
redis_cli FLUSHALL | grep -qx OK
redis_cli CONFIG RESETSTAT | grep -qx OK
http "$metrics/reset" | python3 -c 'import json,sys; r=json.load(sys.stdin); assert r["ok"] is True and r["eventos"] == 0, r'

"${compose[@]}" run --rm --no-deps --build \
    -e "EXPERIMENTO_CACHE=$EXPERIMENTO_CACHE" \
    -e "DISTRIBUCION=$distribution" -e ZIPF_S=1.0 \
    -e LLEGADAS=poisson -e "N_CONSULTAS=$n" \
    -e TASA_ARRIBO=20 -e SEED=42 \
    -e "CSV_SALIDA=/app/data/$csv" traffic-generator

http "$metrics/resumen" > "$CACHE_DATA_DIR/resumen_$name.json"
http "$metrics/resumen/tipos" > "$CACHE_DATA_DIR/resumen_${name}_tipos.json"
redis_cli INFO stats | tr -d '\r' > "$CACHE_DATA_DIR/redis_stats_$name.txt"
grep '^evicted_keys:' "$CACHE_DATA_DIR/redis_stats_$name.txt" > "$CACHE_DATA_DIR/evicted_$name.txt"
grep '^expired_keys:' "$CACHE_DATA_DIR/redis_stats_$name.txt" > "$CACHE_DATA_DIR/expired_$name.txt"
redis_cli DBSIZE > "$CACHE_DATA_DIR/dbsize_$name.txt"
case "$scenario" in
    cache_*) redis_cli CONFIG GET maxmemory > "$CACHE_DATA_DIR/memory_$name.txt" ;;
    *) redis_cli INFO memory | tr -d '\r' | grep '^used_memory_human:' > "$CACHE_DATA_DIR/memory_$name.txt" ;;
esac

python3 - "$CACHE_DATA_DIR" "$name" "$csv" "$n" <<'PY'
import csv, json, sys
from pathlib import Path
path, name, filename, count = sys.argv[1:]
path, count = Path(path), int(count)
r = json.loads((path / f"resumen_{name}.json").read_text())
if r["consultas"] != count or r["hits"] + r["misses"] != count:
    raise SystemExit(f"Invalid metrics: expected {count} successful queries; got {r}")
with (path / filename).open(newline="") as f:
    rows = sum(1 for row in csv.DictReader(f) if row)
if rows != count:
    raise SystemExit(f"Invalid CSV: expected {count} rows, got {rows}")
print(f"Validated {count} queries: {r['hits']} hits, {r['misses']} misses.")
PY

# Keep every run separately. Publish only validated full runs for plotting.
if [[ "$mode" != "--smoke" ]]; then
    for file in "$CACHE_DATA_DIR"/*.json "$CACHE_DATA_DIR"/*.txt "$CACHE_DATA_DIR"/*.csv; do
        [[ "$(basename "$file")" == config.txt ]] && continue
        cp "$file" "$ROOT/runtime/cache/data/"
    done
fi
echo "Experiment completed successfully: $CACHE_DATA_DIR"
