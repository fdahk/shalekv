#!/usr/bin/env bash
# 三进程 Raft RESP 集群冒烟：
#   1. 启动 3 个 shalekv 进程（独立 RESP/transport/data）；
#   2. 通过 SET 探测 leader；
#   3. leader 写 dist=hello，三个节点本地 GET 都必须读到。
#
# 依赖：go、nc。仅监听 127.0.0.1，不触碰外部网络。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
BIN="${BIN:-/tmp/shalekv-raft-cluster}"
DATA="${DATA:-/tmp/shalekv-raft-cluster-data}"
RESP_BASE="${RESP_BASE:-7501}"
RAFT_BASE="${RAFT_BASE:-8501}"

rm -rf "$DATA"
mkdir -p "$DATA"

pids=()
cleanup() {
	for p in "${pids[@]:-}"; do
		kill -TERM "$p" 2>/dev/null || true
	done
	for p in "${pids[@]:-}"; do
		wait "$p" 2>/dev/null || true
	done
}
trap cleanup EXIT

cd "$ROOT"
go build -o "$BIN" ./cmd/shalekv

peers="1=127.0.0.1:${RAFT_BASE},2=127.0.0.1:$((RAFT_BASE + 1)),3=127.0.0.1:$((RAFT_BASE + 2))"
for i in 1 2 3; do
	resp_port=$((RESP_BASE + i - 1))
	raft_port=$((RAFT_BASE + i - 1))
	"$BIN" \
		-dir "$DATA/n$i" \
		-addr "127.0.0.1:${resp_port}" \
		-raft-id "$i" \
		-raft-listen "127.0.0.1:${raft_port}" \
		-raft-peers "$peers" \
		-raft-tick 20ms \
		serve >"$DATA/n$i.log" 2>&1 &
	pids+=("$!")
done

for i in 1 2 3; do
	port=$((RESP_BASE + i - 1))
	ready=0
	for _ in $(seq 1 100); do
		if nc -z 127.0.0.1 "$port" >/dev/null 2>&1; then
			ready=1
			break
		fi
		sleep 0.05
	done
	if [ "$ready" -ne 1 ]; then
		echo "node $i RESP port $port not ready" >&2
		exit 1
	fi
done

leader=""
for _ in $(seq 1 100); do
	for i in 1 2 3; do
		port=$((RESP_BASE + i - 1))
		out=$(printf 'SET probe:%d 1\r\n' "$i" | nc -w 2 127.0.0.1 "$port" | tr -d '\r' || true)
		if [[ "$out" == *"+OK"* ]]; then
			leader="$port"
			break
		fi
	done
	[ -n "$leader" ] && break
	sleep 0.1
done
if [ -z "$leader" ]; then
	echo "no leader elected; logs:" >&2
	for i in 1 2 3; do echo "--- n$i" >&2; cat "$DATA/n$i.log" >&2; done
	exit 1
fi

out=$(printf 'SET dist hello\r\n' | nc -w 2 127.0.0.1 "$leader" | tr -d '\r' || true)
if [[ "$out" != *"+OK"* ]]; then
	echo "leader $leader SET failed: $out" >&2
	exit 1
fi

sleep 0.3
for i in 1 2 3; do
	port=$((RESP_BASE + i - 1))
	out=$(printf 'GET dist\r\n' | nc -w 2 127.0.0.1 "$port" | tr -d '\r' || true)
	if [[ "$out" != *"hello"* ]]; then
		echo "node $i GET dist = $out, want hello" >&2
		exit 1
	fi
done

# CAS：leader 上 hello -> world，再校验三节点。
out=$(printf 'CAS dist hello world\r\n' | nc -w 2 127.0.0.1 "$leader" | tr -d '\r' || true)
if [[ "$out" != *":1"* ]]; then
	echo "leader $leader CAS failed: $out" >&2
	exit 1
fi
sleep 0.3
for i in 1 2 3; do
	port=$((RESP_BASE + i - 1))
	out=$(printf 'GET dist\r\n' | nc -w 2 127.0.0.1 "$port" | tr -d '\r' || true)
	if [[ "$out" != *"world"* ]]; then
		echo "node $i GET dist after CAS = $out, want world" >&2
		exit 1
	fi
done

# TTL：EX 100 -> TTL 正数；EXPIRE 0 删除。
out=$(printf 'SET exp v EX 100\r\n' | nc -w 2 127.0.0.1 "$leader" | tr -d '\r' || true)
if [[ "$out" != *"+OK"* ]]; then
	echo "leader $leader SET EX failed: $out" >&2
	exit 1
fi
out=$(printf 'TTL exp\r\n' | nc -w 2 127.0.0.1 "$leader" | tr -d '\r' || true)
ttl=${out#:}
if [[ "$out" != :* ]] || ! [[ "$ttl" =~ ^[0-9]+$ ]] || [ "$ttl" -le 0 ]; then
	echo "leader $leader TTL exp = $out" >&2
	exit 1
fi
out=$(printf 'EXPIRE exp 0\r\n' | nc -w 2 127.0.0.1 "$leader" | tr -d '\r' || true)
if [[ "$out" != *":1"* ]]; then
	echo "leader $leader EXPIRE exp 0 = $out" >&2
	exit 1
fi
out=$(printf 'EXISTS exp\r\n' | nc -w 2 127.0.0.1 "$leader" | tr -d '\r' || true)
if [[ "$out" != *":0"* ]]; then
	echo "leader $leader EXISTS exp after expire = $out" >&2
	exit 1
fi

echo "PASS: leader=$leader, dist converged (hello->world), TTL/CAS ok"
