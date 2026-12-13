#!/usr/bin/env bash
# 复跑 Put 热路径分配 benchmark（after 版本）。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
go test ./internal/storage/lsm \
  -run '^$' \
  -bench 'BenchmarkPutPayloadAllocs' \
  -benchmem \
  -benchtime=1s \
  -count=3 >"$HERE/benchmark-after.txt"

echo "done: $HERE/benchmark-after.txt"
