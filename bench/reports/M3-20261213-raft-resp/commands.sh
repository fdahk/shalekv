#!/usr/bin/env bash
# 复跑 Raft RESP 命令测试与三进程端到端。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
{
  echo '== command tests =='
  go test ./cmd/shalekv ./internal/command -run 'TestParseRaftPeers|TestRaftExecutor' -count=1 -v
  echo '== 3-process e2e =='
  ./scripts/raft-cluster-test.sh
} >"$HERE/test.log" 2>&1
echo "done: $HERE/test.log"
