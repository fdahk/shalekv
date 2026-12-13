#!/usr/bin/env bash
# 复跑 TCP transport 与三节点 Raft KV 测试。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
{
  echo '== transport =='
  go test -race ./internal/raft -run 'TestMessage|TestReadMessage|TestTCP' -count=1 -v
  echo '== tcp kv =='
  go test -race ./internal/raftkv -run 'TestRaftKVOverTCP' -count=1 -v
} >"$HERE/test.log" 2>&1
echo "done: $HERE/test.log"
