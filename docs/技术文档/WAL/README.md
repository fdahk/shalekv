# WAL：业界实现逐篇分析

> 本目录按「一个业界实现一篇」组织。先读 `00` 总览，再按需读具体实现。
> 统一关注：记录格式、校验、同步、轮转、恢复、清理、与上层（LSM/Raft）的关系。

| 文档 | 系统 | 日志形态 | 一句话 |
|---|---|---|---|
| [00 WAL 实现总览与对比](00-WAL实现总览与对比.md) | — | — | 记录格式/同步/恢复/轮转的取舍 |
| [01 RocksDB WAL](01-RocksDB-WAL.md) | RocksDB | 每 DB 一个 WAL | 工业标准；分片记录 + 多种恢复模式 |
| [02 etcd WAL](02-etcd-WAL.md) | etcd | 64MB segment | Raft 专用；与 snapshot 强绑定 |
| [03 TiKV raft-engine](03-TiKV-raft-engine.md) | TiKV | 专用日志引擎 | 为 Raft 日志优化；批量/rewrite/purge |
| [04 PostgreSQL WAL](04-PostgreSQL-WAL.md) | PostgreSQL | 16MB segment | 关系库 WAL；LSN + checkpoint + full-page writes |
| [05 SQLite WAL](05-SQLite-WAL.md) | SQLite | WAL 文件 + frame | 嵌入式；frame 校验 + checkpoint |

## 阅读建议

- 想做 **通用 LSM WAL**：读 01。
- 想做 **Raft 日志**：读 02/03。
- 想理解 **LSN/checkpoint/full-page write**：读 04。
- 想做 **嵌入式/轻量 WAL**：读 05。
