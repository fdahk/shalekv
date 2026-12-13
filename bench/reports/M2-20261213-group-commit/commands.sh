#!/usr/bin/env bash
# 复跑 group commit 前后对比：old=c67428b，new=当前工作区。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
OLD_TREE="/tmp/shalekv-old"
OLD_BIN="/tmp/shalekv-old-bin"
NEW_BIN="/tmp/shalekv-new-bin"
BENCH="/tmp/shalekv-bench"

cleanup() {
  git -C "$ROOT" worktree remove --force "$OLD_TREE" 2>/dev/null || true
}
trap cleanup EXIT

for cmd in go nc; do
  command -v "$cmd" >/dev/null 2>&1 || { echo "缺少依赖: $cmd" >&2; exit 1; }
done

echo "构建 old/new/bench..."
# 上次中断可能留下同名 worktree；先清理再创建，保证脚本可重复执行。
git -C "$ROOT" worktree remove --force "$OLD_TREE" 2>/dev/null || true
rm -rf "$OLD_TREE"
git -C "$ROOT" worktree add --detach "$OLD_TREE" c67428b >/dev/null
(cd "$OLD_TREE" && go build -o "$OLD_BIN" ./cmd/shalekv)
(cd "$ROOT" && go build -o "$NEW_BIN" ./cmd/shalekv)
(cd "$ROOT" && go build -o "$BENCH" ./cmd/shalekv-bench)

wait_port() {
  for _ in $(seq 1 100); do
    if nc -z 127.0.0.1 "$1" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "服务未在端口 $1 启动" >&2
  return 1
}

run_case() {
  local name="$1" bin="$2" port="$3" conns="$4" out="$5"
  local dir="/tmp/gc-$name"
  rm -rf "$dir"
  "$bin" -dir "$dir" -addr "127.0.0.1:$port" -sync always serve >"$HERE/$name-server.log" 2>&1 &
  local srv=$!
  wait_port "$port"
  "$BENCH" -addr "127.0.0.1:$port" -keys 10000 -value-size 16 \
    -concurrency "$conns" -duration 3s -read-ratio 0 -dist uniform -json >"$out"
  kill -TERM "$srv" 2>/dev/null || true
  wait "$srv" 2>/dev/null || true
}

echo "old / 16 conns..."
run_case old-16conn "$OLD_BIN" 7411 16 "$HERE/old-16conn.json"
echo "new / 1 conn..."
run_case new-1conn "$NEW_BIN" 7412 1 "$HERE/new-1conn.json"
echo "new / 16 conns..."
run_case new-16conn "$NEW_BIN" 7413 16 "$HERE/new-16conn.json"
echo "done: $HERE"
