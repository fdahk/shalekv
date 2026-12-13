#!/usr/bin/env bash
# 复跑线性一致读测试。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
go test -race ./internal/raftkv -run 'TestRaftKVLinearizableRead' -count=1 -v >"$HERE/test.log"
echo "done: $HERE/test.log"
