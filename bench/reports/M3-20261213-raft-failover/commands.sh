#!/usr/bin/env bash
# 复跑 kill -9 leader 故障注入。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"

cd "$ROOT"
./scripts/raft-failover-test.sh >"$HERE/test.log" 2>&1
echo "done: $HERE/test.log"
