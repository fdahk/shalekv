#!/usr/bin/env bash
# kill -9 崩溃恢复测试：通过 RESP 写 key，杀掉服务端，重启后逐个读回校验。
#
#   KEYS=2000 SYNC=interval ./scripts/crash-test.sh
#   KEYS=500  SYNC=always   ./scripts/crash-test.sh
#   KEEP_DATA=1 ./scripts/crash-test.sh   # 保留数据与日志，便于排查
#
# 依赖：go、nc（BSD 或 GNU）、seq、grep、tr。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${PORT:-$((20000 + RANDOM % 20000))}"
KEYS="${KEYS:-2000}"
SYNC="${SYNC:-interval}"
ADDR="127.0.0.1:$PORT"

for cmd in go nc seq grep tr; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "missing dependency: $cmd" >&2
    exit 1
  fi
done

WORK="$(mktemp -d -t shalekv-crash.XXXXXX)"
BIN="$WORK/shalekv"
DB="$WORK/db"
LOG1="$WORK/server-1.log"
LOG2="$WORK/server-2.log"
SET_OUT="$WORK/set.out"
GET_OUT="$WORK/get.out"
SRV=""

cleanup() {
  if [[ -n "${SRV:-}" ]]; then
    kill -TERM "$SRV" 2>/dev/null || true
    wait "$SRV" 2>/dev/null || true
  fi
  if [[ "${KEEP_DATA:-0}" == "1" ]]; then
    echo "artifacts kept in $WORK"
  else
    rm -rf "$WORK"
  fi
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  echo "--- server 1 ---" >&2
  cat "$LOG1" >&2 || true
  echo "--- server 2 ---" >&2
  cat "$LOG2" >&2 || true
  exit 1
}

wait_port() {
  for _ in $(seq 1 100); do
    if nc -z 127.0.0.1 "$PORT" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  fail "server did not listen on $ADDR"
}

echo "building shalekv..."
go build -C "$ROOT" -o "$BIN" ./cmd/shalekv

echo "case: sync=$SYNC keys=$KEYS addr=$ADDR"
"$BIN" -dir "$DB" -addr "$ADDR" -sync "$SYNC" serve >"$LOG1" 2>&1 &
SRV=$!
wait_port

for i in $(seq 1 "$KEYS"); do
  echo "SET crash:$i v"
done | nc -w 5 127.0.0.1 "$PORT" >"$SET_OUT"
set_ok="$(grep -c '^+OK' "$SET_OUT" || true)"
echo "acknowledged SETs: $set_ok/$KEYS"
if [[ "$set_ok" -ne "$KEYS" ]]; then
  fail "only $set_ok/$KEYS SETs were acknowledged"
fi

echo "kill -9 $SRV"
kill -9 "$SRV"
wait "$SRV" 2>/dev/null || true
SRV=""

"$BIN" -dir "$DB" -addr "$ADDR" -sync "$SYNC" serve >"$LOG2" 2>&1 &
SRV=$!
wait_port

for i in $(seq 1 "$KEYS"); do
  echo "GET crash:$i"
done | nc -w 5 127.0.0.1 "$PORT" >"$GET_OUT"
get_ok="$(tr -d '\r' <"$GET_OUT" | grep -c '^v$' || true)"
echo "recovered GETs: $get_ok/$KEYS"
if [[ "$get_ok" -ne "$KEYS" ]]; then
  fail "data loss after kill -9: $get_ok/$KEYS keys recovered"
fi

kill -TERM "$SRV"
wait "$SRV" 2>/dev/null || true
SRV=""
echo "PASS: $KEYS/$KEYS acknowledged keys survived kill -9 (sync=$SYNC)"
