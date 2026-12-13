#!/usr/bin/env bash
# 复跑成员配置与增删测试。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
{
  echo '== config =='
  go test -race ./internal/raft -run 'TestStorageConfig' -count=1 -v
  echo '== membership =='
  go test -race ./internal/raft -run 'TestRaftMembershipChange' -count=1 -v
} >"$HERE/test.log" 2>&1
echo "done: $HERE/test.log"
