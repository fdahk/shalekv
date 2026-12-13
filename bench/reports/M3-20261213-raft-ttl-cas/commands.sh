#!/usr/bin/env bash
# 复跑 Raft TTL/CAS 单元与三进程测试。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
{
  echo '== raftkv =='
  go test -race ./internal/raftkv -run 'TestRaftKVTTLAndCAS|TestCommandCodec' -count=1 -v
  echo '== command =='
  go test -race ./internal/command -run 'TestRaftExecutor' -count=1 -v
  echo '== 3-process e2e =='
  ./scripts/raft-cluster-test.sh
} >"$HERE/test.log" 2>&1
echo "done: $HERE/test.log"
