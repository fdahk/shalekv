# 01 etcd-io/raft

> 一句话：etcd 的 Raft 是一个纯状态机库——你喂它消息/配置，它吐出 `Ready`（要持久化的日志/状态、要发的消息、要 apply 的条目、要创建/安装的快照）；存储和网络由调用方实现。

---

## 1. 模块与关键文件

| 文件/包 | 职责 |
|---|---|
| `raft.go` | 状态机 switch：Follower/Candidate/Leader |
| `log.go` | `raftLog`：unstable、committed、applied |
| `read_only.go` | ReadIndex 的 read-only 请求队列 |
| `confchange/` | 成员变更（单步/联合） |
| `tracker/` | Progress：每个 follower 的 match/next |
| `quorum/` | 多数派计算 |
| `storage.go` | `Storage` 接口：Term/Entries/Snapshot |

---

## 2. `Ready` 契约

一次 `Ready` 可能包含：

- `SoftState`：leader/state 变化；
- `HardState`：term/vote/commit；
- `Entries`：要追加的日志；
- `CommittedEntries`：要 apply 的日志；
- `Messages`：要发送的 RPC；
- `Snapshot`：要持久化/安装的快照。

调用方必须：

1. 先持久化 `HardState` + `Entries`（+ Snapshot）；
2. 再发送 `Messages`；
3. 再 apply `CommittedEntries`；
4. 最后 `Advance`。

这个顺序是 Raft 安全性的核心：**先持久化，再对外可见**。

---

## 3. 读路径

- `ReadIndex`：leader 记录 commit index → 发 heartbeat 确认多数派 → 等待 apply 到该 index → 返回读；
- `read_only.go` 用队列管理并发的 read-only 请求；
- 支持 lease read（由上层用时钟实现）；
- follower 可以通过 `ReadIndex` 向 leader 请求读索引。

---

## 4. 成员变更

- 单步变更：一次加/删一个节点；
- 联合共识：`C_old,new`，保证变更期间 quorum 交集；
- `ConfChangeV2` 支持批量/联合；
- learner/non-voter：先追日志，不参与投票。

---

## 5. 优点

- 接口分层清晰，`Ready` 契约值得照抄；
- 工业验证最广（etcd/K8s）；
- 代码相对小，适合学习；
- 支持 ReadIndex、联合共识、learner。

## 6. 缺点/代价

- 不含存储/网络，调用方要自己实现；
- `Ready` 处理顺序容易写错；
- Multi-Raft 支持有限（需要上层多实例）；
- 文档偏少，很多细节要读源码。

---

## 7. 对 shalekv 的启示

1. **照抄 `Ready` 分层**：把“持久化/发送/apply/快照”拆成显式步骤。
2. **持久化顺序不能错**：hard state + log 先于消息。
3. **ReadIndex 先用**：lease read 依赖时钟，第一版不做。
4. **单组先跑稳**：Multi-Raft 用多个 `raft.Node` 实例，不要一开始改库。
5. **测试用 Porcupine**：检查线性一致读历史。

---

## 8. 读源码入口

- `raft.go`：状态机 switch；
- `log.go`：`raftLog`；
- `read_only.go`：ReadIndex；
- `confchange/`：成员变更；
- `tracker/`：Progress。
