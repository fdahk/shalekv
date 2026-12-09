# 05 Dragonboat

> 一句话：Dragonboat 是一个 Go 的多组 Raft 库，用 `NodeHost` 管理大量 Raft 组，提供 `StateMachine`/`Snapshot` 接口，主打高吞吐、低延迟和易用的多组管理。

---

## 1. 核心抽象

| 概念 | 含义 |
|---|---|
| `NodeHost` | 一个进程内的 Raft 管理器，管理多组 |
| `Node`/`Group` | 一个 Raft 组 |
| `StateMachine` | 状态机接口：Update/Snapshot/Restore |
| `IStateMachine` | 用户实现的状态机 |
| `Snapshot` | 快照 |
| `Transport` | 网络传输 |

---

## 2. 多组模型

- 一个 `NodeHost` 管理多个 Raft 组；
- 每组独立状态机/日志；
- 共享网络/线程池；
- 支持组成员变更、快照、流水线；
- 适合需要大量小 Raft 组的场景。

---

## 3. 日志与快照

- 日志存本地（可配置存储）；
- 批量写/批量 fsync；
- 快照由状态机生成，分块传输；
- 日志压缩/截断；
- 支持 `OnDiskStateMachine` 高性能模式。

---

## 4. 优点

- Go 生态，易集成；
- 多组管理成熟；
- 高吞吐/低延迟；
- 状态机接口清晰；
- 适合分片 KV/流处理。

## 5. 缺点/代价

- 社区/生态比 etcd/raft 小；
- 与 TiKV/CockroachDB 相比，资料少；
- 多组资源隔离要自己调；
- 不是“极简库”，学习曲线较陡。

---

## 6. 对 shalekv 的启示

1. **NodeHost 模型适合 Multi-Raft**：一个进程管理多组，组 ID = shard ID。
2. **状态机接口**：`Update/Snapshot/Restore` 三分法，和 shalekv 的 apply 逻辑匹配。
3. **批量写/fsync**：多组场景必须批量。
4. **OnDiskStateMachine**：如果状态机自己管理磁盘，可以少一次拷贝。
5. **先单组再 NodeHost**：不要一开始就上多组框架。

---

## 7. 读源码/文档入口

- Dragonboat 文档：Overview、NodeHost、StateMachine、Snapshot；
- 源码：`raftdb`、`nodehost`、`statemachine`、`transport`。
