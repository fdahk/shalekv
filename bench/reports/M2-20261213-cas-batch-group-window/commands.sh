#!/usr/bin/env bash
# 复跑 group commit window 对比（0 / 500us / 2ms）。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
BIN="/tmp/shalekv-window"
BENCH="/tmp/shalekv-bench"

for cmd in go nc; do
  command -v "$cmd" >/dev/null 2>&1 || { echo "缺少依赖: $cmd" >&2; exit 1; }
done

cd "$ROOT"
go build -o "$BIN" ./cmd/shalekv
go build -o "$BENCH" ./cmd/shalekv-bench

wait_port() {
  for _ in $(seq 1 100); do
    if nc -z 127.0.0.1 "$1" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "服务未在端口 $1 启动" >&2
  return 1
}

run_case() {
  local name="$1" port="$2" window="$3" out="$4"
  local dir="/tmp/gc-window-$name"
  rm -rf "$dir"
  local extra=()
  if [[ "$window" != "0" ]]; then extra=(-sync-window "$window"); fi
  "$BIN" -dir "$dir" -addr "127.0.0.1:$port" -sync always "${extra[@]}" serve >"$HERE/$name-server.log" 2>&1 &
  local srv=$!
  wait_port "$port"
  "$BENCH" -addr "127.0.0.1:$port" -keys 10000 -value-size 16 \
    -concurrency 16 -duration 3s -read-ratio 0 -dist uniform -json >"$out"
  kill -TERM "$srv" 2>/dev/null || true
  wait "$srv" 2>/dev/null || true
}

run_case window-0    7431 0    "$HERE/window-0.json"
run_case window-500us 7432 500us "$HERE/window-500us.json"
run_case window-2ms   7433 2ms   "$HERE/window-2ms.json"
echo "done: $HERE"
