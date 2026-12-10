#!/usr/bin/env bash
# 复跑 M1b 放大与停顿实验。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"

cd "$ROOT"
go run ./bench/amplification \
  -keys 100000 \
  -value-size 16 \
  -gets 1000 \
  -memtable-mb 1 \
  -flush \
  -compact \
  -json >"$HERE/stats.json"

echo "done: $HERE/stats.json"
