# 04 PostgreSQL WAL

> 一句话：PostgreSQL 的 WAL 是关系库的经典实现：16MB segment、LSN 定位、redo 重放、full-page writes 防 torn page、checkpoint 控制恢复起点。

---

## 1. 结构

| 概念 | 含义 |
|---|---|
| WAL segment | 16MB 文件 |
| LSN | Log Sequence Number，日志位置 |
| Redo | 重放日志 |
| Checkpoint | 控制恢复起点 |
| Full-page write | 首次修改页时写整页，防 torn page |
| `wal_level` | 日志级别（minimal/replica/logical） |

---

## 2. 写路径

1. 修改数据页；
2. 生成 WAL record（带 LSN）；
3. 写 WAL buffer；
4. commit 时 flush WAL（`fsync`/`fdatasync`）；
5. 后台 checkpoint 把脏页刷盘；
6. 崩溃后从 checkpoint 的 LSN 开始 redo。

---

## 3. 关键机制

- **LSN**：单调递增，标识日志位置；
- **Full-page writes**：页第一次修改后写整页，防止半页写；
- **Checkpoint**：记录 redo 起点，控制恢复时间；
- **WAL 归档/复制**：物理复制、PITR；
- **fsync/fdatasync**：提交持久性。

---

## 4. 优点

- 关系库工业标准；
- LSN/checkpoint/redo 语义清晰；
- full-page writes 解决 torn page；
- 支持 PITR/物理复制；
- 恢复时间可控。

## 5. 缺点/代价

- 为页式存储设计，不是 LSM；
- full-page writes 增加写放大；
- 16MB segment 固定；
- WAL 与数据页/checkpoint 强耦合；
- 不适合 KV 的小记录高吞吐。

---

## 6. 对 shalekv 的启示

1. **LSN 思想可借用**：shalekv 的 sequence 类似，但要区分“日志位置”和“数据版本”。
2. **full-page write 不适用 LSM**：SST 不可变，不需要整页写；但 WAL 记录要防 torn write。
3. **checkpoint 控制恢复时间**：shalekv 的 Manifest/flush 类似。
4. **WAL 归档/复制**：如果做备份/PITR，可以参考。
5. **不要照搬页式 WAL**：LSM 的 WAL 是记录级，不是页级。

---

## 7. 读源码/文档入口

- PostgreSQL 文档：WAL、Checkpoint、Continuous Archiving；
- 源码：`src/backend/access/transam/xlog.c`、`src/backend/access/transam/xloginsert.c`。
