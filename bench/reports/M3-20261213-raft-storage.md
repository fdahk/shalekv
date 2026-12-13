# M3 Raft 持久化存储报告（2026-12-13）

> 本轮开始 M3：先落地 Raft 的持久化边界 `Storage`（日志 + HardState），保证 Append/Truncate/投票状态先 fsync 再返回。
> 环境见 [`env.txt`](M3-20261213-raft-storage/env.txt)，原始测试见 [`test.log`](M3-20261213-raft-storage/test.log)，复跑见 [`commands.sh`](M3-20261213-raft-storage/commands.sh)。

## 1. 结论

| 项 | 实现 |
|---|---|
| 日志格式 | `[4B len][4B CRC32C][JSON payload]` 追加写 |
| 日志持久化 | `Append`/`Truncate` 返回前 `fsync`；截断用临时文件 + rename + 目录 fsync |
| HardState | 临时文件 + rename + 目录 fsync |
| 崩溃恢复 | 尾部半条/CRC 错误截断到最后一条好记录；中间损坏返回 `ErrCorruptLog` |
| 测试 | 追加/读取/重启、截断/冲突覆盖、HardState、尾部撕裂、中间损坏、非法 append 全通过 |

## 2. 设计

### 日志记录

```text
+--------+--------+------------------+
| 4B len | 4B crc | JSON LogEntry    |
+--------+--------+------------------+
```

- `LogEntry` 含 Term/Index/Type/Data；
- 索引必须连续；`Append` 允许从已有范围开始，先截断冲突后缀，符合 Raft “冲突则删除旧条目”的语义；
- 无快照时日志从 index 1 开始；快照接入后再扩展 firstIndex。

### 持久化顺序

```mermaid
flowchart LR
    A["Term/Vote 变更"] --> B["SaveHardState: temp+fsync+rename+dir fsync"]
    B --> C["发送 RequestVote/AppendEntries"]
    D["Append entries"] --> E["逐条写 record"]
    E --> F["file.Sync"]
    F --> G["更新内存日志"]
    H["Truncate"] --> I["重写 temp 文件"]
    I --> J["fsync + rename + dir fsync"]
```

坑点：

- HardState 必须先于依赖它的消息发送，否则崩溃后可能重复投票/选出旧 leader；
- 日志半写失败要回滚到旧文件长度，避免后续记录接在坏记录后面；
- 只 rename 不 fsync 目录，崩溃后可能看不到新文件；
- 中间记录损坏不能静默截断，否则会丢掉后续已提交日志；只有尾部半条才允许截断。

## 3. 测试

```text
TestStorageAppendReadRestart     PASS
TestStorageTruncateAndConflict   PASS
TestStorageHardState             PASS
TestStorageTornTail              PASS
TestStorageCorruptMiddle         PASS
TestStorageRejectInvalidAppend   PASS
```

覆盖点：

- 关闭重开后日志与 Term 保持；
- `Truncate` 删除后缀，随后追加新 Term 条目；
- 冲突追加从指定 index 覆盖旧后缀；
- HardState 初始为零、保存后重启可读；
- 尾部半条记录被截断，后续还能继续 Append；
- 中间 CRC 损坏返回 `ErrCorruptLog`，不静默丢数据；
- index 0、空日志从 2 开始、跳号 append 被拒绝。

## 4. 局限性

- 截断会重写整个日志文件，O(n)，只适合教学/中小日志；
- 没有快照，`FirstIndex` 固定从 1 开始；
- JSON 编码比二进制 protobuf 大，后续可换成固定头 + 原始 Data；
- 没有日志批量 fsync/group commit，Raft 层按 Append 调用同步；
- 单机文件存储，未做磁盘故障注入。

## 5. 下一步

1. Raft 节点：选举、RequestVote、AppendEntries、commit/apply；
2. 三节点内存网络测试：选主、复制、leader 故障重选、日志冲突；
3. Raft-backed KV：状态机应用 Put/Delete，客户端按 log index 等待；
4. 快照/成员变更/ReadIndex 后置。
