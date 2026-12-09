# 04 CockroachDB Raft

> 一句话：CockroachDB 每个 Range 一个 Raft 组，Raft 与 leaseholder、closed timestamp、SQL 事务深度耦合；它是「Go + Range + Raft」的工业实现。

---

## 1. 核心模型

| 概念 | 含义 |
|---|---|
| Range | 分片单位，默认上限约 512 MiB |
| Replica | Range 的副本 |
| Raft leader | 负责写/日志复制 |
| Leaseholder | 负责读，持有 lease |
| Store | 节点，管理多个 Replica |
| Closed timestamp | 保证 follower 读不会读到未来 |

---

## 2. 写路径

1. 请求到 leaseholder/leader；
2. leader 追加 Raft 日志；
3. 复制到多数派；
4. commit 后 apply 到 Pebble；
5. 返回。

如果 lease 变更，返回 `NotLeaseHolderError`，DistSender 刷新重试。

---

## 3. 读路径

- 读默认走 leaseholder；
- lease 有效期内本地读，不必走 Raft；
- lease 依赖时钟；时钟漂移超过阈值会 panic/退出；
- closed timestamp 支持 follower 读（有界 stale）；
- 强一致读可以用 ReadIndex。

---

## 4. 成员变更与快照

- 成员变更用 joint consensus；
- Range split/merge 是 Raft 命令；
- 快照通过 `Snapshot` RPC 分块传输；
- 新副本先追日志/快照，再参与投票；
- Replica 迁移由 allocator 调度。

---

## 5. 优点

- Go 实现，和 shalekv 语言一致；
- Range + Raft + lease 组合清晰；
- leaseholder 读降低延迟；
- joint consensus/快照/迁移完整；
- 工业验证充分。

## 6. 缺点/代价

- 与 SQL/事务层深度耦合；
- lease/clock 的假设复杂；
- Range cache/重试逻辑多；
- 代码体量大；
- 不适合直接裁剪。

---

## 7. 对 shalekv 的启示

1. **Raft 与 lease 解耦**：先 ReadIndex，再 lease read。
2. **Range split 走 Raft 日志**：保证副本一致。
3. **快照分块**：大快照不能一次 RPC。
4. **成员变更先单步**：joint consensus 后续再做。
5. **Go 代码结构可参考**：`pkg/kv/kvserver`（Replica/Store）、`pkg/raft`（Raft 实现）。

---

## 8. 读源码/文档入口

- CockroachDB 文档：Architecture > Replication Layer；
- 源码：`pkg/raft`、`pkg/kv/kvserver`（Replica/lease/range）、`pkg/kv/kvclient/kvcoord`（DistSender）。
