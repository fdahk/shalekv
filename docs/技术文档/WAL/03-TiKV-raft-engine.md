# 03 TiKV raft-engine

> 一句话：raft-engine 是 TiKV 为 Raft 日志专门做的存储引擎：按 Raft group 管理日志，批量写/批量 fsync，支持 rewrite/purge，替代 RocksDB WAL 的通用路径。

---

## 1. 动机

RocksDB WAL 是通用 KV 的 WAL，而 Raft 日志有不同特点：

- 按 Raft group 组织；
- 可截断（snapshot 之后）；
- 批量写/批量 fsync；
- 需要快速 purge 旧日志；
- 写放大/延迟要求不同。

所以 TiKV 做了 raft-engine，而不是直接用 RocksDB WAL。

---

## 2. 结构

| 概念 | 含义 |
|---|---|
| LogBatch | 一批日志条目 |
| LogFile | 日志文件，按 group/segment 组织 |
| Rewrite | 重写日志，回收空间 |
| Purge | 删除已截断的日志 |
| Sync | 批量 fsync |

---

## 3. 写路径

1. Raft 产生日志；
2. 攒成 `LogBatch`；
3. 追加到日志文件；
4. 批量 fsync；
5. 返回。

- 批量写降低 syscall/fsync 次数；
- 按 group 隔离，避免互相影响；
- rewrite 把有效日志搬到新文件，回收旧文件；
- purge 删除已 snapshot 的日志。

---

## 4. 优点

- 为 Raft 日志优化，写放大低；
- 批量写/fsync，吞吐高；
- 按 group 管理，适合 Multi-Raft；
- rewrite/purge 空间回收清晰；
- 与 TiKV 的 Region/raft-rs 配合好。

## 5. 缺点/代价

- 专用引擎，通用性差；
- 实现复杂（文件格式/rewrite/purge）；
- 与 TiKV 生态耦合；
- 不适合直接拿来做 KV WAL；
- 资料偏源码。

---

## 6. 对 shalekv 的启示

1. **Raft 日志和 KV WAL 分开**：shalekv 可以先共用 WAL，但接口要能替换。
2. **批量写/批量 fsync**：Multi-Raft 必须做。
3. **rewrite/purge**：日志空间回收要设计，不能只靠删文件。
4. **按 group 隔离**：一个 shard 的日志不要影响其他 shard。
5. **第一版不要做专用引擎**：先把 WAL 的 segment/group commit 做好。

---

## 7. 读源码/文档入口

- TiKV 文档：raft-engine；
- 源码：`components/raft-engine`（`src/log_batch.rs`、`src/file_pipe_log.rs`、`src/purge.rs`、`src/rewrite.rs`）。
