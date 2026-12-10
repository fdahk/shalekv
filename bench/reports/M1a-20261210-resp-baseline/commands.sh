#!/usr/bin/env bash
# 复跑 M1a RESP 基线，结果 JSON 写在当前脚本旁边。
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
ROOT="$(cd ../../.. && pwd)"
ADDR="${ADDR:-127.0.0.1:7394}"
DATA="${DATA:-/tmp/shalekv-bench-m1a}"
SERVER="$ROOT/bin/shalekv"
BENCH="$ROOT/bin/shalekv-bench"

cd "$ROOT"
go build -o "$SERVER" ./cmd/shalekv
go build -o "$BENCH" ./cmd/shalekv-bench
cd - >/dev/null

rm -rf "$DATA"
"$SERVER" -dir "$DATA" -addr "$ADDR" serve >server.log 2>&1 &
SRV=$!
trap 'kill -TERM "$SRV" 2>/dev/null || true; wait "$SRV" 2>/dev/null || true' EXIT

for _ in $(seq 1 100); do
  if nc -z 127.0.0.1 "${ADDR##*:}" >/dev/null 2>&1; then break; fi
  sleep 0.1
done

"$BENCH" -addr "$ADDR" -keys 100000 -value-size 100 -concurrency 16 -duration 5s -read-ratio 0 -dist uniform -json >write.json
"$BENCH" -addr "$ADDR" -keys 100000 -value-size 100 -concurrency 16 -duration 5s -read-ratio 0.5 -dist uniform -json >mixed-uniform.json
"$BENCH" -addr "$ADDR" -keys 100000 -value-size 100 -concurrency 16 -duration 5s -read-ratio 0.5 -dist zipf -json >mixed-zipf.json
"$BENCH" -addr "$ADDR" -keys 100000 -value-size 100 -concurrency 16 -duration 3s -read-ratio 1 -dist uniform -json >read-only.json

kill -TERM "$SRV"
wait "$SRV" 2>/dev/null || true
trap - EXIT
echo "done; results in $(pwd)"
