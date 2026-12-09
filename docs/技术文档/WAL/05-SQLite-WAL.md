# 05 SQLite WAL

> 一句话：SQLite 的 WAL 用 frame 追加写，frame 带 checksum；读快照与 checkpoint 配合，实现“读写并发 + 崩溃恢复”。

---

## 1. 结构

| 概念 | 含义 |
|---|---|
| WAL file | 追加的 frame 序列 |
| Frame | 页号 + 页数据 + checksum + salt |
| WAL header | magic/version/page size/checksum |
| Checkpoint | 把 WAL frame 写回主数据库 |
| `-wal`/`-shm` | WAL 文件与共享内存索引 |

---

## 2. 写路径

1. 修改页；
2. 追加 frame 到 WAL；
3. 更新 `-shm` 的索引；
4. commit 时根据 `synchronous` 决定 fsync；
5. 读操作按 frame 的 snapshot 读。

---

## 3. 恢复与 checkpoint

- 崩溃后重放 WAL frame；
- frame checksum 检测损坏；
- checkpoint 把 WAL 写回主库，截断 WAL；
- 读事务持有 snapshot，checkpoint 不能越过最老读者；
- `synchronous=FULL/NORMAL/OFF` 控制持久性。

---

## 4. 优点

- 嵌入式、单文件、部署简单；
- 读写并发好（WAL 模式）；
- frame checksum 检测 torn write；
- checkpoint 控制 WAL 大小；
- 工业验证（SQLite 无处不在）。

## 5. 缺点/代价

- 页级 WAL，不是记录级；
- 单写者（WAL 模式）；
- checkpoint 会阻塞/影响读；
- `-shm` 依赖共享内存；
- 不适合分布式/多节点。

---

## 6. 对 shalekv 的启示

1. **frame/checksum 思路**：shalekv 的 WAL record 已有 CRC，保持。
2. **checkpoint 控制日志大小**：shalekv 用 flush + WAL 删除，类似。
3. **读快照不能阻塞回收**：shalekv 的 snapshot 会阻止 compaction 丢旧版本，要明确语义。
4. **单写者模型**：shalekv 目前也是单写锁，和 SQLite 类似。
5. **不要做页级 WAL**：LSM 是记录级。

---

## 7. 读源码/文档入口

- SQLite 文档：WAL mode、Checkpoint、`synchronous`；
- 源码：`src/wal.c`、`src/wal.h`。
