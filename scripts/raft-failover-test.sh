#!/usr/bin/env bash
# 三进程 Raft 故障注入：
#   1. 启动 3 节点，探测 leader；
#   2. kill -9 leader，剩余 2 节点必须重选并继续写；
#   3. 重启旧 leader，必须追平故障期间的新写入。
#
# 依赖：go、nc。仅监听 127.0.0.1。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
BIN="${BIN:-/tmp/shalekv-raft-failover}"
DATA="${DATA:-/tmp/shalekv-raft-failover-data}"
RESP_BASE="${RESP_BASE:-7601}"
RAFT_BASE="${RAFT_BASE:-8601}"
PEERS="1=127.0.0.1:${RAFT_BASE},2=127.0.0.1:$((RAFT_BASE + 1)),3=127.0.0.1:$((RAFT_BASE + 2))"

rm -rf "$DATA"
mkdir -p "$DATA"

pids=(0 0 0)
cleanup() {
	for p in "${pids[@]:-}"; do
		if [ "$p" != "0" ]; then
			kill -TERM "$p" 2>/dev/null || true
		fi
	done
	for p in "${pids[@]:-}"; do
		if [ "$p" != "0" ]; then
			wait "$p" 2>/dev/null || true
		fi
	done
}
trap cleanup EXIT

start_node() {
	local idx=$1 # 0..2
	local node=$((idx + 1))
	local resp_port=$((RESP_BASE + idx))
	local raft_port=$((RAFT_BASE + idx))
	"$BIN" \
		-dir "$DATA/n$node" \
		-addr "127.0.0.1:${resp_port}" \
		-raft-id "$node" \
		-raft-listen "127.0.0.1:${raft_port}" \
		-raft-peers "$PEERS" \
		-raft-tick 20ms \
		serve >>"$DATA/n$node.log" 2>&1 &
	pids[$idx]=$!
}

wait_port() {
	local port=$1
	for _ in $(seq 1 100); do
		if nc -z 127.0.0.1 "$port" >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.05
	done
	return 1
}

# 通过 SET 探测 leader，成功返回 0..2，失败返回 255。
find_leader() {
	local skip=${1:-99}
	for _ in $(seq 1 100); do
		for idx in 0 1 2; do
			if [ "$idx" = "$skip" ]; then
				continue
			fi
			local port=$((RESP_BASE + idx))
			local out
			out=$(printf 'SET probe:%d 1\r\n' "$idx" | nc -w 2 127.0.0.1 "$port" | tr -d '\r' || true)
			if [[ "$out" == *"+OK"* ]]; then
				echo "$idx"
				return 0
			fi
		done
		sleep 0.1
	done
	return 255
}

cd "$ROOT"
go build -o "$BIN" ./cmd/shalekv

for idx in 0 1 2; do start_node "$idx"; done
for idx in 0 1 2; do
	if ! wait_port $((RESP_BASE + idx)); then
		echo "node $((idx + 1)) not ready" >&2
		exit 1
	fi
done

leader=$(find_leader)
if [ "$leader" = "255" ]; then
	echo "no initial leader" >&2
	exit 1
fi
echo "initial leader: node $((leader + 1)) (RESP $((RESP_BASE + leader)))"

# 先写一个基线值，确保三个节点都跟上。
out=$(printf 'SET base before\r\n' | nc -w 2 127.0.0.1 $((RESP_BASE + leader)) | tr -d '\r' || true)
if [[ "$out" != *"+OK"* ]]; then
	echo "baseline SET failed: $out" >&2
	exit 1
fi
sleep 0.3

# 故障：kill -9 leader。
kill -9 "${pids[$leader]}" 2>/dev/null || true
wait "${pids[$leader]}" 2>/dev/null || true
pids[$leader]=0
echo "killed leader node $((leader + 1))"

new_leader=$(find_leader "$leader")
if [ "$new_leader" = "255" ]; then
	echo "no new leader after kill" >&2
	for idx in 0 1 2; do echo "--- n$((idx + 1))" >&2; cat "$DATA/n$((idx + 1)).log" >&2; done
	exit 1
fi
echo "new leader: node $((new_leader + 1)) (RESP $((RESP_BASE + new_leader)))"

# 新 leader 写入，剩余节点必须读到。
out=$(printf 'SET after crash\r\n' | nc -w 2 127.0.0.1 $((RESP_BASE + new_leader)) | tr -d '\r' || true)
if [[ "$out" != *"+OK"* ]]; then
	echo "SET after crash failed: $out" >&2
	exit 1
fi
sleep 0.5
for idx in 0 1 2; do
	if [ "$idx" = "$leader" ]; then
		continue
	fi
	out=$(printf 'GET after\r\n' | nc -w 2 127.0.0.1 $((RESP_BASE + idx)) | tr -d '\r' || true)
	if [[ "$out" != *"crash"* ]]; then
		echo "surviving node $((idx + 1)) GET after = $out" >&2
		exit 1
	fi
done

# 重启旧 leader，必须追平 after=crash。
start_node "$leader"
if ! wait_port $((RESP_BASE + leader)); then
	echo "restarted node $((leader + 1)) not ready" >&2
	exit 1
fi
ok=0
for _ in $(seq 1 100); do
	out=$(printf 'GET after\r\n' | nc -w 2 127.0.0.1 $((RESP_BASE + leader)) | tr -d '\r' || true)
	if [[ "$out" == *"crash"* ]]; then
		ok=1
		break
	fi
	sleep 0.1
done
if [ "$ok" -ne 1 ]; then
	echo "restarted node $((leader + 1)) did not catch up" >&2
	cat "$DATA/n$((leader + 1)).log" >&2
	exit 1
fi

echo "PASS: kill -9 leader, re-election, write, restart and catch-up"
