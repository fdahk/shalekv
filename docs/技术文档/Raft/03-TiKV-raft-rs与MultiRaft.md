# 03 TiKV raft-rs 与 Multi-Raft

> 一句话：raft-rs 是 TiKV 的 Rust Raft 库，围绕 `RawNode` 提供 Multi-Raft、批处理、异步和 `ConfChangeV2`；TiKV 用 `raft-engine` 存日志，一个 Region 一个 Raft 组。

---

## 1. 核心抽象

| 概念 | 含义 |
|---|---|
| `RawNode` | 单组 Raft 的入口：`step`/`ready`/`advance` |
| `Ready` | 待持久化日志/待发送消息/待 apply 条目 |
| `Peer` | 组内成员 |
| `Progress` | 每个成员的 match/next |
| `ConfChangeV2` | 联合共识/批量变更 |
| `raft-engine` | 专用日志存储（batch/rewrite/purge） |

---

## 2. Multi-Raft 模型

- 一个 TiKV 节点上有多个 Region，每个 Region 一个 `RawNode`；
- 所有组共享网络/线程池，但状态/日志隔离；
- 心跳/日志批量发送，降低组数多时的开销；
- leader 均衡由 PD 负责，Raft 本身不做；
- 组数可达数十万，必须有资源隔离/限流。

---

## 3. 日志与快照

- 日志存 `raft-engine`：批量写、批量 fsync、按组 purge；
- 快照由状态机生成，分块传输；
- 日志截断与快照绑定；
- `raft-engine` 为 Raft 日志优化，避免 RocksDB WAL 的通用开销。

---

## 4. 优点

- Multi-Raft 工业验证（TiKV）；
- Rust 性能/内存安全；
- 批处理/异步设计适合高吞吐；
- `ConfChangeV2` 支持联合共识；
- 与 `raft-engine` 配合，日志写入优化。

## 5. 缺点/代价

- Rust 学习成本；
- 与 TiKV 生态耦合；
- Multi-Raft 的资源隔离/调度复杂；
- 文档偏源码；
- 不适合小团队快速上手。

---

## 6. 对 shalekv 的启示

1. **Multi-Raft 的组模型可照搬**：每组一个 Raft 实例，共享 Transport。
2. **日志要批量化**：每组独立 fsync 会很慢，必须 batch。
3. **心跳要批量**：组数多时，单独心跳会打爆网络。
4. **日志存储可以专用化**：shalekv 先复用 WAL，后续再考虑 raft-engine 类优化。
5. **leader 均衡放上层**：Raft 只管复制，不管调度。

---

## 7. 读源码/文档入口

- TiKV Deep Dive：Multi-Raft、Region、raft-engine；
- 源码：`components/raft`（raft-rs）、`components/raftstore`（Region/Peer）、`components/engine_rocks`/`raft-engine`。
