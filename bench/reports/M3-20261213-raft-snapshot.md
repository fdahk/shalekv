# M3 Raft 快照与日志压缩报告（2026-12-13）

> 本轮实现快照持久化、日志压缩、InstallSnapshot，以及 raftkv 状态机快照/恢复；落后 follower 可直接从快照补齐。
> 环境见 [`env.txt`](M3-20261213-raft-snapshot/env.txt)，原始测试见 [`test.log`](M3-20261213-raft-snapshot/test.log)，复跑见 [`commands.sh`](M3-20261213-raft-snapshot/commands.sh)。

## 1. 结论

| 场景 | 结果 |
|---|---|
| 存储快照压缩 | `SaveSnapshot(Index=3)` 后 `FirstIndex=4`，`Term(3)` 可读，`Term(2)` 返回 `ErrCompacted` |
| 快照重启 | 快照索引/Term/Data 与压缩后的日志都恢复 |
| 快照损坏 | magic/CRC 错误在 Open 时返回 `ErrCorruptLog` |
| 单节点快照重启 | 引擎数据与 TTL 从快照恢复，`FirstIndex=snap+1` |
| 三节点 InstallSnapshot | 节点 3 丢包落后，leader 快照后被强制通过快照补齐；节点 3 的 `FirstIndex=snap+1` |
| 竞态 | `-race` 通过（修正了测试 `dropTo` map 的并发读写） |

## 2. 存储设计

### 快照文件

```text
SHSNAP01 (8B)
index (8B) | term (8B) | len (8B)
payload (len B)
CRC32C (4B, 覆盖 header+payload)
```

- 临时文件 + fsync + rename + 目录 fsync；
- 先写快照、再压缩日志；崩溃在两者之间时，打开会丢弃日志中 `<= snapshot.Index` 的旧条目；
- `FirstIndex = snapIndex+1`，`LastIndex = snapIndex`（无后续日志时）；
- `Term(snapIndex)` 返回快照 Term，`Term(< snapIndex)` 返回 `ErrCompacted`。

### 快照与日志的关系

```mermaid
flowchart LR
    S["snapshot index=3"] --> L4["log 4,5"]
    L4 --> A["append 6"]
    A --> C["compact <=3"]
    C --> S2["snapshot 3 + log 4,5,6"]
```

坑点：

- **顺序不能反**：先删日志再写快照，崩溃后状态机无法恢复；
- 快照索引小于已有快照时拒绝，避免回退；
- 日志压缩是重写文件（教学实现），大日志下 O(n)；
- 没有快照时仍从 index 1 开始，兼容旧测试。

## 3. Raft InstallSnapshot

- leader 的 `sendAppend` 发现 `follower.Next <= snapIndex`，改发 `MsgSnapshot`；
- follower 收到后：
  1. 先 `StateMachine.Restore(data)` 覆盖本地状态机；
  2. `SaveSnapshot` 落盘并压缩日志；
  3. `Truncate(snap.Index+1)` 丢弃可能冲突的后缀；
  4. 更新 `applied/snapIndex/snapTerm/commit`，回复 `MsgSnapshotResp`；
- leader 收到成功响应后把 `Match` 推到快照索引，再继续发后续日志。

时序：

```mermaid
sequenceDiagram
    participant L as Leader
    participant F as Follower
    L->>F: AppendEntries(next=1)
    F-->>L: reject (log compacted)
    L->>F: InstallSnapshot(index=42)
    F->>F: Restore + SaveSnapshot + Truncate
    F-->>L: SnapshotResp(match=42)
    L->>F: AppendEntries(next=43)
```

## 4. raftkv 状态机快照

- 遍历引擎一致性快照，编码 `key/value/expireAt`；
- TTL 存绝对过期时间，恢复时换算剩余时长；
- 恢复前先删除本地全部 key，避免已删除 key 复活；
- 结果 map 清空，避免旧 index 的 CAS/EXPIRE 结果污染新状态。

## 5. 测试

```text
TestStorageSnapshotCompactRestart PASS
TestStorageSnapshotTruncateSuffix   PASS
TestStorageSnapshotCorrupt          PASS
TestRaftKVSnapshotRestart           PASS
TestRaftKVInstallSnapshot           PASS
```

`TestRaftKVInstallSnapshot` 明确断言节点 3 的 `SnapshotIndex == leader snapshot index` 且 `FirstIndex == snap+1`，确保它确实走的是快照路径，而不是碰巧通过日志追上。

## 6. 局限性

- **整包快照**：一次性序列化全部 key，内存/网络压力大；没有分块/流式传输；
- **TCP 帧上限 64MiB**：超大快照会发不出去，需要 chunk；
- **快照触发是手动调用**：没有按日志条数/字节阈值自动触发；
- **恢复清空全表**：大状态机恢复慢；
- **TTL 仍依赖各节点本地时钟**；
- **没有成员变更/ReadIndex**；
- 快照期间持有 Raft 锁，会阻塞心跳/复制，后续应改为后台快照 + 引用计数。

下一步：成员变更、ReadIndex、快照分块/自动触发、分片。
