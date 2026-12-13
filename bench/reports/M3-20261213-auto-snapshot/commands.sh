#!/usr/bin/env bash
# 复跑自动快照测试。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
go test -race ./internal/raftkv -run 'TestRaftKVAutomaticSnapshot' -count=1 -v >"$HERE/test.log"
echo "done: $HERE/test.log"
