# 02 etcd WAL

> 一句话：etcd 的 WAL 是 Raft 专用日志：每个 segment 64MB，记录用 protobuf + CRC，`wal.ReadAll` 顺序恢复，snapshot 之后才能截断。

---

## 1. 结构

| 概念 | 含义 |
|---|---|
| Segment | 64MB 日志文件 |
| Record | protobuf（`walpb.Record`）+ CRC |
| Snapshot | 状态机快照，决定日志截断点 |
| `ReadAll` | 顺序读取所有 segment |
| Repair | 截断损坏尾部 |

---

## 2. 写路径

1. Raft 产生日志条目；
2. 编码成 `walpb.Record`；
3. 追加到当前 segment；
4. 根据配置 fsync；
5. 返回。

- 每条记录带 CRC；
- segment 满 64MB 轮转；
- snapshot 完成后，删除旧 segment。

---

## 3. 恢复

1. `ReadAll` 按 segment 顺序读；
2. 校验 CRC；
3. 尾部损坏可 `Repair` 截断；
4. 从 snapshot 恢复状态机；
5. 重放 snapshot 之后的日志。

---

## 4. 优点

- 为 Raft 设计，语义简单；
- segment 固定大小，恢复/清理直观；
- 与 snapshot 强绑定，不会误删；
- `Repair` 能处理尾部损坏；
- 工业验证（etcd/K8s）。

## 5. 缺点/代价

- 只适合 Raft 日志，不适合通用 KV WAL；
- 每条记录 protobuf 编码开销；
- segment 64MB 固定，不灵活；
- 没有 group commit（依赖上层 batch）；
- 不是为高吞吐 LSM 设计。

---

## 6. 对 shalekv 的启示

1. **Raft 日志和 KV WAL 可以分开**：etcd 用 WAL 存 Raft，状态机用 bbolt；shalekv 也可以分开。
2. **segment + snapshot 截断**：简单可靠。
3. **Repair 尾部**：shalekv 的 replay 截断逻辑类似。
4. **CRC 每条记录**：shalekv 已有，保持。
5. **不要用 protobuf 做 KV WAL**：shalekv 的 batch 编码更紧凑。

---

## 7. 读源码/文档入口

- etcd 文档：WAL、Snapshot、Disaster Recovery；
- 源码：`server/storage/wal`（`wal.go`、`decoder.go`、`repair.go`）、`server/storage/wal/walpb`。
