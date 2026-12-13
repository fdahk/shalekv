#!/usr/bin/env bash
# 复跑 block 编码分配对比 benchmark。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
go test ./internal/storage/lsm \
  -run '^$' \
  -bench 'BenchmarkEncodeBlock' \
  -benchmem \
  -benchtime=1s \
  -count=3 >"$HERE/benchmark.txt"

echo "done: $HERE/benchmark.txt"
