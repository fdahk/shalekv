#!/usr/bin/env bash
# 复跑嵌入式引擎对比（LSM vs bbolt vs Badger）。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT/bench/compare"
go run . \
  -keys 100000 \
  -ops 100000 \
  -sync-ops 3000 \
  -sync both \
  -dir /tmp/shalekv-compare-m1a \
  -json >"$HERE/compare.json"

echo "done: $HERE/compare.json"
