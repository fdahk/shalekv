# 01 RocksDB WAL

> 一句话：RocksDB 的 WAL 是 LSM KV 的工业标准：记录带 checksum/length/type，按 32KB block 组织，大记录分片；写 WAL 后再写 MemTable，支持多种恢复模式与同步策略。

---

## 1. 记录格式

```text
record = checksum(4B) + length(2B) + type(1B) + payload
block  = 32KB
type   = FULL / FIRST / MIDDLE / LAST
```

- 大记录跨 block 分片；
- checksum 覆盖 payload + type；
- length 最大 65535（block 内）；
- 尾部损坏可按恢复模式截断。

---

## 2. 写路径

1. `WriteBatch` 编码；
2. 追加 WAL；
3. 写 MemTable；
4. 根据 `WriteOptions.sync` 决定是否 fsync；
5. 返回。

关键选项：

| 选项 | 作用 |
|---|---|
| `sync` | 每次写 fsync |
| `manual_wal_flush` | 应用控制 flush |
| `WALMinSyncInterval` | 合并 fsync |
| `two_write_queues` | WAL 与 MemTable 分离队列 |
| `WALRecoveryMode` | 恢复策略 |
| `track_and_verify_wals_in_manifest` | WAL 登记到 Manifest |
| `WALFailover` | WAL 写失败切换 |

---

## 3. 恢复模式

| 模式 | 行为 |
|---|---|
| `kTolerateCorruptedTailRecords` | 尾部损坏截断 |
| `kAbsoluteConsistency` | 任何损坏都报错 |
| `kPointInTimeRecovery` | 恢复到某个点 |
| `kSkipAnyCorruptedRecords` | 跳过损坏（危险） |

- 默认通常是容忍尾部；
- 中间损坏默认报错；
- Manifest 记录 WAL 文件，避免删除/引用不一致。

---

## 4. 优点

- 格式成熟，工业验证；
- 分片记录支持大 value；
- 同步策略丰富，吞吐/持久性可调；
- 恢复模式覆盖多种场景；
- WAL 与 Manifest 关联，减少“WAL 丢失”问题。

## 5. 缺点/代价

- 选项多，调优复杂；
- 32KB block + 分片实现细节多；
- WAL 文件轮转/清理与 flush 强耦合；
- 通用 WAL 对 Raft 日志不是最优（TiKV 才做 raft-engine）。

---

## 6. 对 shalekv 的启示

1. **记录格式照抄思路**：checksum + length + type + payload；大记录分片。
2. **恢复模式要显式**：尾部截断 vs 中间报错，写进文档。
3. **WAL 登记到 Manifest**：避免“WAL 删了但 Manifest 引用”。
4. **同步策略可配置**：`SyncAlways`/`SyncInterval`/`SyncNever` + group commit。
5. **不要照搬所有选项**：第一版只做必要项，保持可读。

---

## 7. 读源码/文档入口

- RocksDB Wiki：Write-Ahead Log、WAL Recovery、`track_and_verify_wals_in_manifest`；
- 源码：`db/log_writer.cc`、`db/log_reader.cc`、`db/db_impl_write.cc`。
