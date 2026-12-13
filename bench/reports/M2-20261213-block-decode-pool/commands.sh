#!/usr/bin/env bash
# 复跑点查 block 解码分配 benchmark（after 版本）。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
go test ./internal/storage/lsm \
  -run '^$' \
  -bench 'BenchmarkGetPointAllocs' \
  -benchmem \
  -benchtime=1s \
  -count=3 >"$HERE/benchmark-after.txt"

echo "done: $HERE/benchmark-after.txt"
