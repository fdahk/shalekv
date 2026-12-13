# M3 Raft TTL/EXPIRE/CAS 报告（2026-12-13）

> 本轮把 TTL、EXPIRE、CAS 纳入 Raft 命令编码，并让状态机记录 apply 结果；RESP 模式不再拒绝这些命令。
> 环境见 [`env.txt`](M3-20261213-raft-ttl-cas/env.txt)，原始测试见 [`test.log`](M3-20261213-raft-ttl-cas/test.log)，复跑见 [`commands.sh`](M3-20261213-raft-ttl-cas/commands.sh)。

## 1. 结论

| 场景 | 结果 |
|---|---|
| `SET k v EX 100` | 经 Raft 复制，`TTL k` 返回正数 |
| `EXPIRE k 0` | 返回 `1`，随后 `EXISTS k` 返回 `0` |
| `CAS k v v2` | 匹配返回 `1`，值变为 `v2` |
| `CAS k wrong v3` | 不匹配返回 `0` |
| `CAS missing - x` | key 不存在返回 `1` |
| 三进程 RESP | `dist` 由 `hello` CAS 成 `world`，三节点都读到；TTL/CAS 命令通过 |

## 2. 命令编码

```text
op(1) | keyLen(4) | key
Put:      valueLen(4) | value
Delete:   -
PutTTL:   valueLen(4) | value | ttlNanos(8)
Expire:   ttlNanos(8)
CAS:      expectedLen(4) | expected | valueLen(4) | value
          expectedLen=0xffffffff 表示“key 必须不存在”
```

- TTL 用 int64 纳秒，负值表示立即删除；
- CAS 的 expected 为 nil 时用 `0xffffffff` 哨兵，和空字符串区分；
- 所有长度都做越界检查，非法编码返回 `ErrBadCommand`。

## 3. apply 结果

CAS/EXPIRE 需要把“是否成功”返回给客户端：

```mermaid
sequenceDiagram
    participant C as Client
    participant KV as raftkv.KV
    participant R as Raft
    participant SM as stateMachine
    C->>KV: CAS(key, expected, value)
    KV->>R: Propose(encodeCAS)
    R->>SM: Apply(entry, index)
    SM->>SM: engine.CAS -> ok
    SM->>SM: results[index]=ok
    R-->>KV: applied >= index
    KV->>SM: result(index)
    KV-->>C: ok
```

- `stateMachine.results` 只保留最近 2048 条，避免无限增长；
- 超时 5s 内正常不会读到被清理的结果；缺失时返回 `ErrNoResult`；
- 重启重放会重新计算并记录结果，但旧 index 的等待者已超时/断开。

## 4. 测试

```text
TestRaftKVTTLAndCAS       PASS
TestCommandCodec          PASS
TestRaftExecutorBasic     PASS
TestRaftExecutorTTLAndCAS PASS
TestRaftExecutorNotLeader PASS
TestRaftExecutorErrors    PASS
TestRaftExecutorDeleteMissing PASS
3-process e2e             PASS
```

## 5. 限制

- **TTL 到期依赖各节点本地时钟**：Raft 只复制 ttl 时长，不复制绝对过期时间；时钟偏差会导致节点间短暂不一致；
- **GET/TTL 读本地状态机**：follower 可能落后；
- **DEL 计数仍不精确**：先本地 Get 再 Delete，并发下可能多计数；
- **结果 map 有界**：只适合当前客户端等待模型，不是通用 request-id 去重；
- **Batch/MGET 未编码**；
- 没有快照/日志压缩，重启仍全量重放。

下一步：Batch/请求去重、快照与日志压缩、ReadIndex、分片。
