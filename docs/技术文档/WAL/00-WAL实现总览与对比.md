# 01 WAL 实现方案与业界对比

> 本文回答：WAL 到底要保证什么？RocksDB、etcd、TiKV raft-engine、Kafka、PostgreSQL、SQLite、Badger 各自怎么做？shalekv 现在的 WAL 有哪些缺口？下一版怎么改、怎么测？

---

## 1. WAL 的职责与边界

WAL（Write-Ahead Log）解决的是**崩溃恢复**：

- 写操作先追加日志，再改内存/数据文件；
- 崩溃后重放日志，恢复未落盘的状态；
- 日志必须能检测截断/损坏，并决定“丢尾部”还是“报错”。

WAL **不解决**：

- 多副本一致性（Raft 日志是另一层）；
- 事务隔离（事务层）；
- 数据文件布局（SST/Manifest）。

> 注意区分三种“日志”：
> - **WAL**：本地持久化日志，保证单机崩溃恢复；
> - **Raft log**：复制日志，保证多副本一致；
> - **Value log**：大 value 的单独存储（Badger/WiscKey），不是 WAL。

---

## 2. 业界实现对比

| 系统 | 日志形态 | 记录格式 | 同步策略 | 轮转/清理 | 恢复 | 特点 |
|---|---|---|---|---|---|---|
| **RocksDB WAL** | 每 DB 一个 WAL，可多 CF | checksum + length + type，32KB block，分片 | `sync` / `manual_wal_flush` / `WALMinSyncInterval` | 按文件轮转，flush 后 obsolete | `WALRecoveryMode`，可容忍尾部损坏 | 工业标准；`track_and_verify_wals_in_manifest` |
| **etcd WAL** | 64MB segment | protobuf record + CRC | 每次提交 fsync（可配置） | segment 轮转，snapshot 后清理 | `wal.ReadAll`，支持 repair | Raft 专用；与 snapshot 强绑定 |
| **TiKV raft-engine** | 专用日志存储 | 自定义 batch/record | 批量 fsync | rewrite/purge | 按 Raft group 恢复 | 为 Raft 日志优化，替代 RocksDB WAL |
| **Kafka log** | segment + index | record batch + CRC | 按配置 flush | 按时间/大小保留 | 按 offset 恢复 | 不是 WAL，是消息日志 |
| **PostgreSQL WAL** | 16MB segment | record + LSN | `fsync`/`fdatasync` | checkpoint 后回收 | redo/undo | 关系库 WAL，full-page writes |
| **SQLite WAL** | WAL 文件 + frame | frame header + checksum | `synchronous` | checkpoint | 按 frame 恢复 | 嵌入式；读快照 |
| **Badger** | 无 WAL | value log entry | `SyncWrites` | value log GC | 重放 vlog | KV 分离，省一次写 |
| **Pebble WAL** | 每 DB 一个 WAL | record + CRC | `Sync`/`WALMinSyncInterval`/`DisableWAL` | 文件轮转 | 可容忍尾部损坏 | Go LSM；`WALFailover` |

### 2.1 RocksDB WAL 的关键设计

- 记录格式：`checksum (4B) + length (2B) + type (1B) + payload`；按 32KB block 组织；大记录分片（FIRST/MIDDLE/LAST）。
- 写路径：先写 WAL，再写 MemTable；`WriteOptions.sync` 控制是否 fsync。
- 同步优化：`manual_wal_flush` 允许应用控制 flush；`WALMinSyncInterval` 合并 fsync；`two_write_queues` 分离 WAL 与 MemTable 写入。
- 恢复：`WALRecoveryMode` 有 `kTolerateCorruptedTailRecords`、`kAbsoluteConsistency` 等模式；尾部损坏可截断，中间损坏报错。
- 元数据：`track_and_verify_wals_in_manifest` 把 WAL 文件登记到 Manifest，避免“WAL 被删但 Manifest 还引用”。

### 2.2 etcd WAL 的关键设计

- 每个 WAL 文件 64MB；记录是 protobuf（`walpb.Record`），带 CRC。
- WAL 与 snapshot 强绑定：snapshot 之后的日志才能被截断；`wal.ReadAll` 按顺序恢复。
- 支持 `Repair`：截断损坏尾部，尽量恢复。
- 设计要点：**WAL 只服务 Raft**；状态机快照由 snapshot 文件负责。

### 2.3 TiKV raft-engine 的关键设计

- 专用日志存储引擎，替代 RocksDB 写 Raft 日志。
- 批量写、批量 fsync、按 Raft group 管理、支持 rewrite/purge。
- 设计动机：RocksDB WAL 为通用 KV 设计，Raft 日志有“按组、可截断、批量”的特殊需求。

### 2.4 Badger：没有 WAL 的路线

- Badger 去掉 LSM WAL，直接用 value log 作为恢复日志；value log 里存完整 key-value。
- 恢复时重放 value log，重建 LSM 索引。
- 代价：value log GC、随机读、恢复时间；适合大 value，不适合小 value 高写。

---

## 3. WAL 的设计维度

| 维度 | 选项 | 关键问题 |
|---|---|---|
| 记录格式 | 固定头 / protobuf / 自定义 | 长度、类型、CRC、分片 |
| 校验 | CRC32C / xxhash / 无 | 头部是否校验、payload 是否校验 |
| 同步 | fsync / fdatasync / 批量 / 不同步 | 已确认写的持久性 |
| 轮转 | 固定大小 / 按时间 / 按 MemTable | 文件数、清理、Manifest |
| 恢复 | 截断尾部 / 报错 / 修复 | 丢多少、是否可接受 |
| 并发 | 单写者 / 多写者 / group commit | 吞吐、延迟、锁 |
| 元数据 | Manifest / 独立元数据 | WAL 与 SST 的引用关系 |
| 清理 | flush 后删 / 快照后删 | 不能删还在用的 WAL |

---

## 4. shalekv 当前 WAL 的实现与缺口

### 4.1 当前实现

- 记录格式：8 字节头（CRC32C + length）+ payload（```32:48:internal/storage/lsm/wal.go```）；
- 写入：`O_CREATE|O_EXCL|O_WRONLY|O_APPEND`，先写头再写 payload（```23:30:internal/storage/lsm/wal.go```）；
- 同步：`f.Sync()`，由 `SyncMode` 控制 `SyncAlways` / `SyncInterval` / `SyncNever`（```50:57:internal/storage/lsm/wal.go```）；
- 恢复：逐条读，CRC 校验；尾部不完整/校验失败则截断；中间损坏报错（```71:124:internal/storage/lsm/wal.go```）；
- 轮转：MemTable 满时创建新 WAL，旧 WAL sync + close（```459:517:internal/storage/lsm/db.go```）；
- 清理：flush 成功、Manifest 提交后删除旧 WAL（```795:874:internal/storage/lsm/db.go```）；
- 写路径：`writeMu` 串行化，append WAL → 写 MemTable → 可选 sync（```425:457:internal/storage/lsm/db.go```）。

### 4.2 优点

- 简单、可读，崩溃恢复语义清晰；
- CRC32C 覆盖 payload，能检测 torn write；
- 尾部截断 + 中间报错，符合常见 WAL 语义；
- WAL 与 MemTable 一一对应，清理逻辑简单。

### 4.3 缺口

| 缺口 | 影响 | 优先级 |
|---|---|---|
| 没有 segment 轮转 | 单个 WAL 可能很大；恢复慢 | P0 |
| 没有 group commit | `SyncAlways` 下每次写都 fsync，吞吐低 | P0 |
| 头部没有 magic/version | 无法识别格式版本/误读 | P1 |
| 头部本身没有 CRC | 长度字段损坏可能误读 | P1 |
| 没有分片（大记录） | 单条记录上限 64MB；大 value 不友好 | P1 |
| 没有目录 fsync | 新建 WAL 的目录项可能不持久 | P0 |
| 没有 WAL 文件校验/清单 | 无法发现“WAL 丢失但 Manifest 引用” | P1 |
| `SyncNever` 语义未文档化 | 用户不知道会丢多少 | P1 |
| 没有恢复指标 | 恢复时间/截断位置不可观测 | P2 |

---

## 5. 下一版 WAL 方案

### 5.1 记录格式

```text
segment header:
  magic   [8]byte  "SHALEWAL"
  version uint32
  number  uint64
  crc     uint32   // header crc

record header:
  length  uint32   // payload length
  type    uint8    // FULL / FIRST / MIDDLE / LAST
  crc     uint32   // crc32c(payload)
  reserved uint8

payload:
  batch encoding (seq + ops)
```

- 大记录按 block（如 32KB）分片；`FIRST/MIDDLE/LAST` 标记；
- 头部 CRC 防止 length 字段损坏；
- magic/version 支持未来格式升级；
- segment number 与 Manifest `LogNumber` 对应。

### 5.2 同步策略

| 模式 | 行为 | 语义 |
|---|---|---|
| `SyncAlways` | 每次写后 fsync | 返回成功即持久 |
| `SyncInterval` | 后台每 N ms fsync | 崩溃可能丢最后 N ms |
| `SyncNever` | 交给 OS | 崩溃可能丢更多 |
| group commit | 合并多个写一次 fsync | 吞吐/延迟折中 |

- 用 `sync.Cond` 或 channel 实现 group commit：第一个写者触发 fsync，其他写者等待同一批；
- 优先 `fdatasync`（只同步数据，不同步元数据），新建文件/rename 时做目录 fsync；
- `SyncInterval` 后台循环要可停止、可观测。

### 5.3 轮转与清理

- segment 大小：64MB（可配置）；
- MemTable 满 → 创建新 segment；旧 segment 继续保留到 flush 完成；
- Manifest 记录 `LogNumber`（当前 WAL）与 `MinLogNumber`（最老未 flush 的 WAL）；
- flush 成功后，删除 `< MinLogNumber` 的 segment；
- 启动时扫描 segment，按 number 排序重放。

### 5.4 恢复

1. 读取所有 segment header，校验 magic/version/CRC；
2. 按 number 排序；
3. 逐条读 record：长度合法、CRC 通过、类型序列合法；
4. 尾部不完整/CRC 失败 → 截断该 segment 尾部；
5. 中间损坏 → 报错，拒绝启动（或按配置截断）；
6. 重放 batch：按 seq 幂等，避免重复应用；
7. 恢复完成后，创建新 segment，写 Manifest。

### 5.5 测试

| 测试 | 注入 | 期望 |
|---|---|---|
| torn write | 写一半 kill | 截断尾部，已确认写不丢 |
| 头损坏 | 翻转 length/CRC | 检测并截断/报错 |
| 中间损坏 | 翻转中间 record | 报错，不静默丢 |
| 目录项丢失 | 新建后崩溃 | 目录 fsync 保证可见 |
| 磁盘满 | ENOSPC | 写入失败，不破坏已有日志 |
| 轮转 | 小 segment 强制轮转 | 跨 segment 恢复正确 |
| 清理 | flush 后删除 | 不删还在用的 segment |

---

## 6. 路线图与风险

| 周 | 工作 | 交付 |
|---|---|---|
| W1 | segment 格式 + 轮转 | 跨 segment 恢复 |
| W2 | group commit + fdatasync | 吞吐对比 |
| W3 | 恢复/截断/校验 | 崩溃注入报告 |
| W4 | Manifest 集成 + 清理 | 不丢不删错 |
| W5 | 指标 + 压测 | WAL 报告 |

**风险**：

- fsync 语义：`fdatasync` 不保证目录项，新建/rename 要目录 fsync；
- WAL 与 Manifest 顺序：先落 WAL 再写 MemTable，先提交 Manifest 再删 WAL；
- group commit 实现错误：批次边界/唤醒要小心；
- 恢复幂等：batch seq 必须能去重；
- 性能：group commit 会增加延迟，需要压测权衡。
