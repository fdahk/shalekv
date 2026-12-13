#!/usr/bin/env bash
# 复跑 Raft 快照与 InstallSnapshot 测试。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
{
  echo '== storage =='
  go test -race ./internal/raft -run 'TestStorageSnapshot' -count=1 -v
  echo '== raftkv snapshot =='
  go test -race ./internal/raftkv -run 'TestRaftKVSnapshotRestart|TestRaftKVInstallSnapshot' -count=1 -v
} >"$HERE/test.log" 2>&1
echo "done: $HERE/test.log"
